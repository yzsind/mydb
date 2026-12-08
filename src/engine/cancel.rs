//! Statement-level cancellation.
//!
//! Owns the data path for `KILL [CONNECTION|QUERY] N` and
//! `max_execution_time` deadlines. Replaces the older thread-local
//! borrowed-pointer design with a cross-thread-shareable
//! [`QueryCancelToken`] so parallel workers, the vectorized scheduler,
//! and any future detached worker (async DDL backfill, event scheduler)
//! see the same cancellation signal as the main statement thread.
//!
//! Design choices, in case future agents wonder why:
//!
//! - `QueryCancelToken` is `Clone` and backed by `Arc<Inner>`. Cloning is a
//!   single relaxed atomic increment; `MYDB_PARALLEL_DEGREE` ≤ 4, so the
//!   total clone traffic per query is trivial.
//! - The hot path is `token.check()`: one Relaxed bool load (sticky
//!   short-circuit) + one Instant compare + two Acquire u64 loads against
//!   the live `SessionHandle`. Zero allocation, zero borrow checks once
//!   the sticky bit flips.
//! - Worker threads pull a clone before `thread::scope` and call
//!   [`enter`] in the worker body — that just replaces a thread-local
//!   `Option<QueryCancelToken>`, no atomic-refcount traffic on the
//!   check path.
//! - The legacy `Arc<dyn Fn() -> Option<QueryError>>` fallback slot is
//!   gone — it had no remaining writer and only added a `RefCell::borrow`
//!   to every hot-path check.

use std::cell::{Cell, RefCell};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::engine::session_registry::{ProcessStageGuard, ProcessState, SessionHandle};
use crate::types::QueryError;

/// Amortize deadline/TLS checks across bounded scalar input batches.
/// Side effects and long-running kernels also keep their own checkpoints.
pub(crate) const SCALAR_ROW_CANCEL_MASK: usize = 255;

/// Process-wide KILL telemetry. Read by `SHOW ENGINE MYDB STATUS`.
static KILLED_QUERIES: AtomicU64 = AtomicU64::new(0);
static KILLED_CONNECTIONS: AtomicU64 = AtomicU64::new(0);
static KILL_OBSERVED: AtomicU64 = AtomicU64::new(0);

pub fn record_killed_query() {
    KILLED_QUERIES.fetch_add(1, Ordering::Relaxed);
}

pub fn record_killed_connection() {
    KILLED_CONNECTIONS.fetch_add(1, Ordering::Relaxed);
}

fn record_kill_observed() {
    KILL_OBSERVED.fetch_add(1, Ordering::Relaxed);
}

#[derive(Debug, Clone, Copy, Default)]
pub struct KillStats {
    pub killed_queries: u64,
    pub killed_connections: u64,
    pub kill_observed: u64,
}

pub fn snapshot_kill_stats() -> KillStats {
    KillStats {
        killed_queries: KILLED_QUERIES.load(Ordering::Relaxed),
        killed_connections: KILLED_CONNECTIONS.load(Ordering::Relaxed),
        kill_observed: KILL_OBSERVED.load(Ordering::Relaxed),
    }
}

pub fn interrupted_error() -> QueryError {
    crate::error::catalog::ER_QUERY_INTERRUPTED.error("Query execution was interrupted")
}

pub fn execution_time_exceeded_error() -> QueryError {
    crate::error::catalog::ER_QUERY_TIMEOUT
        .error("Query execution was interrupted, maximum statement execution time exceeded")
}

/// Shared state behind a [`QueryCancelToken`]. The single `Arc` is the
/// unit of sharing across all worker threads cooperating on one
/// statement: cloning a token just bumps this Arc's refcount.
struct Inner {
    base_query_generation: u64,
    base_connection_generation: u64,
    session: Option<Arc<SessionHandle>>,
    /// Parent cancellation scope for cursor-owned workers. Cancelling the
    /// child stops its worker tree without poisoning the statement token;
    /// KILL/deadline state still propagates from parent to child.
    parent: Option<QueryCancelToken>,
    /// Latches `true` the first time `check()` reports cancelled. Once
    /// latched, every subsequent `check()` short-circuits on a single
    /// relaxed bool load — no atomic Acquire loads against the session.
    sticky: AtomicBool,
    /// An opened protocol cursor outlives EXECUTE. Its workers retain
    /// connection/local cancellation, while FETCH owns statement cancellation.
    detached_cursor: AtomicBool,
}

/// Statement-level cancel handle. Cheap to clone; worker threads take a
/// clone before spawning and call [`enter`] in the worker body so
/// [`check_cancelled`] reports the same KILL signal as the main thread.
#[derive(Clone)]
pub struct QueryCancelToken {
    inner: Arc<Inner>,
    statement: u64,
}

impl std::fmt::Debug for QueryCancelToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QueryCancelToken")
            .field("has_session", &self.inner.session.is_some())
            .field("sticky", &self.inner.sticky.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

impl QueryCancelToken {
    /// Build a token bound to `session` with cancellation generations
    /// snapshotted at construction time. Any KILL issued *after* this
    /// call will be observed.
    pub fn from_session(session: Arc<SessionHandle>) -> Self {
        let base_query_generation = session.query_cancel_generation();
        let base_connection_generation = session.connection_kill_generation();
        Self {
            statement: session.process_statement(),
            inner: Arc::new(Inner {
                base_query_generation,
                base_connection_generation,
                session: Some(session),
                parent: None,
                sticky: AtomicBool::new(false),
                detached_cursor: AtomicBool::new(false),
            }),
        }
    }

    /// Whether this token can serve as the fresh statement token for a
    /// session whose current generations are (`query_generation`,
    /// `connection_generation`) and whose registry handle is `session`.
    /// True only when the token was minted from the same handle with the
    /// same baselines and has not latched — i.e. re-minting would produce
    /// a semantically identical token. Lets the per-command
    /// `refresh_cancel_generations` skip one `Arc<Inner>` alloc/free per
    /// statement in the no-KILL steady state.
    pub fn is_reusable_for(
        &self,
        session: &Arc<SessionHandle>,
        query_generation: u64,
        connection_generation: u64,
    ) -> bool {
        let inner = &*self.inner;
        inner.base_query_generation == query_generation
            && inner.base_connection_generation == connection_generation
            && !inner.sticky.load(Ordering::Relaxed)
            && !inner.detached_cursor.load(Ordering::Acquire)
            && inner
                .session
                .as_ref()
                .is_some_and(|held| Arc::ptr_eq(held, session))
    }

    /// A token that never reports cancelled. Used for tests, internal
    /// background jobs that have no owning session, and the initial
    /// `Default` of `SessionContext` before the session is bound.
    pub fn noop() -> Self {
        Self {
            statement: 0,
            inner: Arc::new(Inner {
                base_query_generation: 0,
                base_connection_generation: 0,
                session: None,
                parent: None,
                sticky: AtomicBool::new(false),
                detached_cursor: AtomicBool::new(false),
            }),
        }
    }

    /// Create an independently cancellable child scope. The child observes
    /// its parent's KILL/local cancellation, while cancelling the child does
    /// not change the parent statement token.
    pub fn fork_local(&self) -> Self {
        Self {
            statement: self.statement,
            inner: Arc::new(Inner {
                base_query_generation: 0,
                base_connection_generation: 0,
                session: None,
                parent: Some(self.clone()),
                sticky: AtomicBool::new(false),
                detached_cursor: AtomicBool::new(false),
            }),
        }
    }

    fn process_handle(&self) -> Option<&Arc<SessionHandle>> {
        self.inner
            .session
            .as_ref()
            .or_else(|| self.inner.parent.as_ref().and_then(Self::process_handle))
    }

    fn bind_process_statement(mut self) -> Self {
        self.statement = self
            .process_handle()
            .map_or(0, |handle| handle.process_statement());
        self
    }

    /// Cancel work that shares this token without recording a user-issued
    /// `KILL`. Streaming cursors use this when their consumer disappears so
    /// detached producers stop at the next cancellation point.
    pub fn cancel_local(&self) {
        self.inner.sticky.store(true, Ordering::Release);
    }

    /// Preserve the command's original generation baseline without sharing
    /// its reusable root with previously opened cursors.
    pub(crate) fn isolated_statement(&self) -> Self {
        let inner = &*self.inner;
        Self {
            statement: self.statement,
            inner: Arc::new(Inner {
                base_query_generation: inner.base_query_generation,
                base_connection_generation: inner.base_connection_generation,
                session: inner.session.clone(),
                parent: inner.parent.clone(),
                sticky: AtomicBool::new(inner.sticky.load(Ordering::Acquire)),
                detached_cursor: AtomicBool::new(false),
            }),
        }
    }

    pub(crate) fn detach_open_cursor(&self) -> Result<(), QueryError> {
        self.check()?;
        self.inner.detached_cursor.store(true, Ordering::Release);
        Ok(())
    }

    fn is_detached_cursor(&self) -> bool {
        self.inner.detached_cursor.load(Ordering::Acquire)
            || self
                .inner
                .parent
                .as_ref()
                .is_some_and(Self::is_detached_cursor)
    }

    /// Check whether the owning session has been KILLed since this
    /// token was minted. Latches on first hit.
    #[inline]
    pub fn check(&self) -> Result<(), QueryError> {
        let inner = &*self.inner;
        if inner.sticky.load(Ordering::Relaxed) {
            return Err(interrupted_error());
        }
        if let Some(parent) = &inner.parent {
            if let Err(err) = parent.check() {
                inner.sticky.store(true, Ordering::Relaxed);
                return Err(err);
            }
        }
        if let Some(handle) = &inner.session {
            if handle.is_connection_killed_since(inner.base_connection_generation)
                || (!inner.detached_cursor.load(Ordering::Acquire)
                    && handle.is_query_cancelled_since(inner.base_query_generation))
            {
                inner.sticky.store(true, Ordering::Relaxed);
                record_kill_observed();
                return Err(interrupted_error());
            }
        }
        Ok(())
    }
}

thread_local! {
    /// Currently active token on this thread. Replaced by [`enter`] for
    /// the duration of its `CancelScope`. Worker threads start empty
    /// and must `enter` a token they cloned from the main thread.
    static CURRENT_TOKEN: RefCell<Option<QueryCancelToken>> = const { RefCell::new(None) };

    /// `max_execution_time` deadline for the current statement (or any
    /// outer statement on this thread). Lives separately from the token
    /// so a nested subquery's deadline guard can restore the outer
    /// deadline on Drop without touching the token.
    static STATEMENT_DEADLINE: Cell<Option<Instant>> = const { Cell::new(None) };
    // Distinguish an outer query with an explicitly disabled deadline from
    // a thread that has not entered a query deadline scope yet.
    static STATEMENT_DEADLINE_INSTALLED: Cell<bool> = const { Cell::new(false) };
}

/// The single entry point operators call from anywhere in the synchronous
/// executor stack. Returns immediately when no token / deadline is in
/// scope — the cost on the no-cancellation hot path is one RefCell
/// borrow and one `Cell::get`.
#[inline]
pub fn check_cancelled() -> Result<(), QueryError> {
    // A terminal memory failure is the statement's primary error. Check it
    // before KILL/deadline state so sibling workers cannot overwrite 1037
    // with the generic 1317 interruption while unwinding.
    crate::engine::executor::mem_budget::check_terminal_oom()?;
    CURRENT_TOKEN.with(|cell| {
        let token = cell.borrow();
        let token = token.as_ref();
        if STATEMENT_DEADLINE
            .with(Cell::get)
            .is_some_and(|deadline| Instant::now() >= deadline)
            && !token.is_some_and(QueryCancelToken::is_detached_cursor)
        {
            return Err(execution_time_exceeded_error());
        }
        token.map_or(Ok(()), QueryCancelToken::check)
    })
}

/// Clone the current thread's token, if any. Worker threads call this
/// before spawning so each child can `enter` its own clone.
pub fn current_token() -> Option<QueryCancelToken> {
    CURRENT_TOKEN.with(|cell| cell.borrow().clone())
}

/// Enter an observable MySQL process-list phase for this worker's statement.
pub(crate) fn enter_process_stage(state: ProcessState) -> Option<ProcessStageGuard> {
    CURRENT_TOKEN.with(|cell| {
        let slot = cell.borrow();
        let token = slot.as_ref()?;
        token
            .inner
            .session
            .as_ref()?
            .try_enter_stage(state, Some(token.statement))
    })
}

pub(crate) fn set_process_base_state(state: ProcessState) {
    CURRENT_TOKEN.with(|cell| {
        if let Some(token) = cell.borrow().as_ref() {
            if let Some(handle) = token.inner.session.as_ref() {
                handle.set_statement_base_state(token.statement, state);
            }
        }
    });
}

pub(crate) fn enter_wait(
    event: super::process_diagnostics::WaitEvent,
) -> Option<super::process_diagnostics::WaitGuard> {
    enter_wait_since(event, super::process_diagnostics::WaitTarget::None, None)
}

pub(crate) fn enter_wait_since(
    event: super::process_diagnostics::WaitEvent,
    target: super::process_diagnostics::WaitTarget,
    started: Option<Instant>,
) -> Option<super::process_diagnostics::WaitGuard> {
    CURRENT_TOKEN.with(|cell| {
        let slot = cell.borrow();
        let token = slot.as_ref().filter(|token| token.statement != 0)?;
        token.process_handle()?.enter_process_wait(
            token.statement,
            event,
            target,
            started.unwrap_or_else(Instant::now),
        )
    })
}

pub(crate) fn enter_work(
    stage: &'static str,
    unit: &'static str,
    total: Option<u64>,
) -> Option<super::process_diagnostics::WorkGuard> {
    CURRENT_TOKEN.with(|cell| {
        let slot = cell.borrow();
        let token = slot.as_ref().filter(|token| token.statement != 0)?;
        token
            .process_handle()?
            .enter_process_work(token.statement, stage, unit, total)
    })
}

pub(crate) fn enter_blocking_work(
    stage: &'static str,
    unit: &'static str,
    total: Option<u64>,
) -> Option<super::process_diagnostics::WorkGuard> {
    CURRENT_TOKEN.with(|cell| {
        let slot = cell.borrow();
        let token = slot.as_ref().filter(|token| token.statement != 0)?;
        token.process_handle()?.enter_process_work_with_priority(
            token.statement,
            stage,
            unit,
            total,
            super::process_diagnostics::WorkPriority::Blocking,
        )
    })
}

pub(crate) fn add_stage_work(stage: Option<&str>, unit: &'static str, amount: u64) {
    CURRENT_TOKEN.with(|cell| {
        let slot = cell.borrow();
        if let Some(token) = slot.as_ref().filter(|token| token.statement != 0) {
            if let Some(handle) = token.process_handle() {
                handle.add_stage_process_work(token.statement, stage, unit, amount);
            }
        }
    });
}

pub(crate) fn set_diagnostic_stage(stage: &'static str) {
    CURRENT_TOKEN.with(|cell| {
        if let Some(token) = cell.borrow().as_ref().filter(|token| token.statement != 0) {
            if let Some(handle) = token.process_handle() {
                handle.set_diagnostic_stage(token.statement, stage);
            }
        }
    });
}

pub(super) fn identify_executing_stage(stage: &'static str) {
    CURRENT_TOKEN.with(|cell| {
        if let Some(token) = cell.borrow().as_ref().filter(|token| token.statement != 0) {
            if let Some(handle) = token.process_handle() {
                handle.identify_executing_stage(token.statement, stage);
            }
        }
    });
}

/// Cancellation state inherited by a worker spawned for the current
/// statement. The deadline is absolute, so moving execution to another
/// thread never restarts `max_execution_time`.
#[derive(Clone, Debug)]
pub struct CancellationSnapshot {
    token: QueryCancelToken,
    deadline: Option<Instant>,
    deadline_installed: bool,
}

thread_local! {
    static CURSOR_COMMAND: RefCell<Option<CancellationSnapshot>> = const { RefCell::new(None) };
}

/// A FETCH command owns cancellation/deadline state even when its iterator
/// re-enters an execution context captured by the earlier EXECUTE command.
pub(crate) struct CursorCommandScope {
    previous: Option<CancellationSnapshot>,
    _scope: CancellationSnapshotScope,
}
impl Drop for CursorCommandScope {
    fn drop(&mut self) {
        CURSOR_COMMAND.with(|current| current.replace(self.previous.take()));
    }
}
pub(crate) fn enter_cursor_command(
    token: QueryCancelToken,
    duration: Duration,
) -> CursorCommandScope {
    let current = CancellationSnapshot {
        token: token.bind_process_statement(),
        deadline: (!duration.is_zero()).then(|| Instant::now() + duration),
        deadline_installed: true,
    };
    let previous = CURSOR_COMMAND.with(|slot| slot.replace(Some(current.clone())));
    CursorCommandScope {
        previous,
        _scope: current.enter(),
    }
}

/// FETCH may wait on a producer that started during EXECUTE. Poll only in
/// that command scope so a blocked receive observes its fresh deadline/KILL;
/// ordinary query pipelines retain their blocking channel fast path.
pub(crate) fn recv_cursor_command<T>(
    receiver: &std::sync::mpsc::Receiver<T>,
    mut check: impl FnMut() -> Result<(), QueryError>,
) -> Result<Result<T, std::sync::mpsc::RecvError>, QueryError> {
    let cursor = CURSOR_COMMAND.with(|slot| slot.borrow().is_some());
    if cursor {
        check()?;
    }
    match receiver.try_recv() {
        Ok(value) => {
            if cursor {
                check()?;
            }
            return Ok(Ok(value));
        }
        Err(std::sync::mpsc::TryRecvError::Disconnected) => {
            return Ok(Err(std::sync::mpsc::RecvError))
        }
        Err(std::sync::mpsc::TryRecvError::Empty) => {}
    }
    let _wait = enter_wait(super::process_diagnostics::WaitEvent::ParallelWorker);
    if !cursor {
        return Ok(receiver.recv());
    }
    loop {
        check()?;
        match receiver.recv_timeout(Duration::from_millis(10)) {
            Ok(value) => {
                check()?;
                return Ok(Ok(value));
            }
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                return Ok(Err(std::sync::mpsc::RecvError))
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
        }
    }
}

impl CancellationSnapshot {
    pub fn capture() -> Self {
        Self {
            token: current_token().unwrap_or_else(QueryCancelToken::noop),
            deadline: STATEMENT_DEADLINE.with(Cell::get),
            deadline_installed: STATEMENT_DEADLINE_INSTALLED.with(Cell::get),
        }
    }

    /// Install this statement's cancellation state on the current thread.
    pub fn enter(&self) -> CancellationSnapshotScope {
        let current = CURSOR_COMMAND.with(|slot| slot.borrow().clone());
        let effective = current.as_ref().unwrap_or(self);
        let token_scope = enter(effective.token.clone());
        let previous_deadline = STATEMENT_DEADLINE.with(|cell| cell.replace(effective.deadline));
        let previous_deadline_installed =
            STATEMENT_DEADLINE_INSTALLED.with(|cell| cell.replace(effective.deadline_installed));
        CancellationSnapshotScope {
            token_scope: Some(token_scope),
            previous_deadline,
            previous_deadline_installed,
        }
    }

    /// Derive a cursor/worker-owned cancellation scope from this statement.
    /// The absolute deadline and external KILL ancestry are preserved.
    pub fn fork_local(&self) -> Self {
        Self {
            token: self.token.fork_local(),
            deadline: self.deadline,
            deadline_installed: self.deadline_installed,
        }
    }

    /// Stop workers owned by a cursor whose consumer has gone away.
    pub fn cancel_local(&self) {
        self.token.cancel_local();
    }

    /// Cancel unfinished work, close its consumer channel, then join the worker.
    /// Closing first releases a producer blocked on a full bounded channel.
    pub(crate) fn finish_channel_worker<T>(
        &self,
        receiver: &mut Option<std::sync::mpsc::Receiver<T>>,
        worker: &mut Option<std::thread::JoinHandle<()>>,
    ) {
        if worker.as_ref().is_some_and(|worker| !worker.is_finished()) {
            self.cancel_local();
        }
        drop(receiver.take());
        if let Some(worker) = worker.take() {
            let _ = worker.join();
        }
    }

    /// Check captured cancellation state without relying on the caller's
    /// thread-locals. Cursors call this before returning buffered rows.
    pub fn check(&self) -> Result<(), QueryError> {
        let current = CURSOR_COMMAND.with(|slot| slot.borrow().clone());
        let effective = current.as_ref().unwrap_or(self);
        if effective
            .deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
            && !effective.token.is_detached_cursor()
        {
            return Err(execution_time_exceeded_error());
        }
        effective.token.check()
    }
}

pub struct CancellationSnapshotScope {
    token_scope: Option<CancelScope>,
    previous_deadline: Option<Instant>,
    previous_deadline_installed: bool,
}

impl Drop for CancellationSnapshotScope {
    fn drop(&mut self) {
        STATEMENT_DEADLINE.with(|cell| cell.set(self.previous_deadline));
        STATEMENT_DEADLINE_INSTALLED.with(|cell| cell.set(self.previous_deadline_installed));
        drop(self.token_scope.take());
    }
}

/// Install `token` as the current thread's cancel context. The returned
/// guard restores the previous value on Drop.
pub fn enter(token: QueryCancelToken) -> CancelScope {
    let prev = CURRENT_TOKEN.with(|cell| cell.replace(Some(token)));
    CancelScope { prev }
}

/// Detach obligatory storage work from the initiating statement's token and
/// deadline. Workers spawned inside this scope inherit neither. Memory budget
/// checks still apply, and both statement cancellation sources resume on drop.
pub(crate) fn suspend_statement_cancellation() -> (CancelScope, StatementDeadlineGuard) {
    let prev = CURRENT_TOKEN.with(RefCell::take);
    (
        CancelScope { prev },
        install_statement_deadline(Duration::ZERO),
    )
}

pub struct CancelScope {
    prev: Option<QueryCancelToken>,
}

impl Drop for CancelScope {
    fn drop(&mut self) {
        CURRENT_TOKEN.with(|cell| {
            *cell.borrow_mut() = self.prev.take();
        });
    }
}

/// Install a statement deadline of `dur` from now. `dur == 0` clears
/// the deadline. The returned RAII guard restores the prior deadline
/// (typically `None`, or an outer statement's deadline for nested
/// subqueries) on Drop.
pub fn install_statement_deadline(dur: Duration) -> StatementDeadlineGuard {
    let deadline = if dur.is_zero() {
        None
    } else {
        Some(Instant::now() + dur)
    };
    let prev = STATEMENT_DEADLINE.with(|c| c.replace(deadline));
    let prev_installed = STATEMENT_DEADLINE_INSTALLED.with(|c| c.replace(true));
    StatementDeadlineGuard {
        prev,
        prev_installed,
    }
}

/// Bound a nested storage phase without extending an existing query deadline.
/// Workers inherit the tighter absolute deadline through CancellationSnapshot.
pub(crate) fn limit_statement_deadline(deadline: Instant) -> StatementDeadlineGuard {
    let prev = STATEMENT_DEADLINE.with(|cell| {
        let previous = cell.get();
        cell.set(Some(previous.map_or(deadline, |outer| outer.min(deadline))));
        previous
    });
    let prev_installed = STATEMENT_DEADLINE_INSTALLED.with(|cell| cell.replace(true));
    StatementDeadlineGuard {
        prev,
        prev_installed,
    }
}

/// Only the outer query chooses a deadline. Nested SELECT/CTE dispatch must
/// neither restart its clock nor re-enable a cap disabled by an outer hint.
pub fn install_query_deadline(dur: Duration) -> Option<StatementDeadlineGuard> {
    if STATEMENT_DEADLINE_INSTALLED.with(Cell::get) {
        None
    } else {
        Some(install_statement_deadline(dur))
    }
}

pub struct StatementDeadlineGuard {
    prev: Option<Instant>,
    prev_installed: bool,
}

impl Drop for StatementDeadlineGuard {
    fn drop(&mut self) {
        STATEMENT_DEADLINE.with(|c| c.set(self.prev));
        STATEMENT_DEADLINE_INSTALLED.with(|c| c.set(self.prev_installed));
    }
}

/// Compatibility wrapper: install the session's [`QueryCancelToken`]
/// (already present on `session`) onto this thread. The session-bound
/// token is built once at the top-level statement entry in
/// `mysql::session`; nested `execute_with_session` calls (subqueries,
/// stored programs, triggers) reuse the same token rather than
/// re-snapshotting generations — that way a KILL that fires *after*
/// the statement starts but *before* the nested call begins is still
/// observed.
pub fn install_session_cancel_context(session: &crate::engine::api::SessionContext) -> CancelScope {
    let token = session
        .current_cancel_token()
        .cloned()
        .unwrap_or_else(QueryCancelToken::noop);
    enter(token.bind_process_statement())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::session_registry::SessionRegistry;

    #[test]
    fn noop_token_never_reports_cancelled() {
        let token = QueryCancelToken::noop();
        assert!(token.check().is_ok());
        // sticky stays false
        assert!(token.check().is_ok());
    }

    #[test]
    fn session_token_observes_kill_query() {
        let registry = SessionRegistry::new();
        let handle = registry.register(42, "root".into(), "localhost".into(), "test".into());
        let token = QueryCancelToken::from_session(Arc::clone(&handle));
        assert!(token.check().is_ok());
        registry.kill_query(42).unwrap();
        let err = token.check().unwrap_err();
        assert_eq!(err.code(), 1317);
        // sticky: subsequent calls still fail
        assert!(token.check().is_err());
    }

    #[test]
    fn session_token_observes_kill_connection() {
        let registry = SessionRegistry::new();
        let handle = registry.register(43, "root".into(), "localhost".into(), "test".into());
        let token = QueryCancelToken::from_session(Arc::clone(&handle));
        registry.kill_connection(43).unwrap();
        assert!(token.check().is_err());
    }

    #[test]
    fn enter_scope_restores_previous_token() {
        let outer = QueryCancelToken::noop();
        let _outer_scope = enter(outer.clone());
        {
            let inner = QueryCancelToken::noop();
            let _inner_scope = enter(inner);
            assert!(current_token().is_some());
        }
        assert!(current_token().is_some());
    }

    #[test]
    fn cloned_token_shares_sticky_bit() {
        let registry = SessionRegistry::new();
        let _handle = registry.register(44, "root".into(), "localhost".into(), "test".into());
        let a = QueryCancelToken::from_session(Arc::clone(&_handle));
        let b = a.clone();
        registry.kill_query(44).unwrap();
        assert!(a.check().is_err());
        // The sticky bit set via `a` is also observed via `b` because
        // both share the same Inner.
        assert!(b.check().is_err());
    }

    #[test]
    fn statement_deadline_fires() {
        let _g = install_statement_deadline(Duration::from_millis(1));
        std::thread::sleep(Duration::from_millis(20));
        let err = check_cancelled().unwrap_err();
        assert_eq!(err.code(), 3024);
    }

    #[test]
    fn storage_completion_suspends_and_restores_statement_cancellation() {
        let token = QueryCancelToken::noop();
        token.cancel_local();
        let _token = enter(token);
        assert_eq!(check_cancelled().unwrap_err().code(), 1317);
        let _deadline = StatementDeadlineGuard {
            prev: STATEMENT_DEADLINE.with(|cell| cell.replace(Some(Instant::now()))),
            prev_installed: STATEMENT_DEADLINE_INSTALLED.with(|cell| cell.replace(true)),
        };
        assert_eq!(check_cancelled().unwrap_err().code(), 3024);
        {
            let _completion = suspend_statement_cancellation();
            assert!(check_cancelled().is_ok());
            assert!(CancellationSnapshot::capture().check().is_ok());
            assert!(install_query_deadline(Duration::from_secs(1)).is_none());
        }
        assert_eq!(check_cancelled().unwrap_err().code(), 3024);
        drop(_deadline);
        assert_eq!(check_cancelled().unwrap_err().code(), 1317);
    }

    #[test]
    fn nested_query_deadlines_preserve_absolute_and_disabled_scopes_across_workers() {
        for duration in [Duration::ZERO, Duration::from_secs(1)] {
            let outer = install_query_deadline(duration).expect("outer query owns deadline");
            let deadline = STATEMENT_DEADLINE.with(Cell::get);
            let snapshot = CancellationSnapshot::capture();
            crate::util::thread_spawn::spawn(move || {
                let _scope = snapshot.enter();
                for nested in [
                    Duration::ZERO,
                    Duration::from_millis(1),
                    Duration::from_secs(10),
                ] {
                    assert!(install_query_deadline(nested).is_none());
                    assert_eq!(STATEMENT_DEADLINE.with(Cell::get), deadline);
                }
            })
            .join()
            .unwrap();
            drop(outer);
            assert!(!STATEMENT_DEADLINE_INSTALLED.with(Cell::get));
            assert!(STATEMENT_DEADLINE.with(Cell::get).is_none());
        }
    }

    #[test]
    fn nested_storage_deadline_preserves_outer_limit_and_restores_scope() {
        let _outer = install_statement_deadline(Duration::from_secs(10));
        let outer = STATEMENT_DEADLINE.with(Cell::get).unwrap();
        {
            let _later = limit_statement_deadline(outer + Duration::from_secs(1));
            assert_eq!(STATEMENT_DEADLINE.with(Cell::get), Some(outer));
        }
        let past = Instant::now() - Duration::from_millis(1);
        {
            let _earlier = limit_statement_deadline(past);
            let snapshot = CancellationSnapshot::capture();
            crate::util::thread_spawn::spawn(move || {
                let _scope = snapshot.enter();
                assert!(check_cancelled()
                    .unwrap_err()
                    .is(crate::error::catalog::ER_QUERY_TIMEOUT));
            })
            .join()
            .unwrap();
        }
        assert_eq!(STATEMENT_DEADLINE.with(Cell::get), Some(outer));
        check_cancelled().unwrap();
    }

    #[test]
    fn cancellation_snapshot_keeps_absolute_deadline_across_threads() {
        let _g = install_statement_deadline(Duration::from_millis(10));
        let snapshot = CancellationSnapshot::capture();
        std::thread::sleep(Duration::from_millis(20));
        let code = crate::util::thread_spawn::spawn(move || {
            let _scope = snapshot.enter();
            check_cancelled().unwrap_err().code()
        })
        .join()
        .unwrap();
        assert_eq!(code, 3024);
    }

    #[test]
    fn local_snapshot_cancel_stops_worker_without_kill_telemetry() {
        let before = snapshot_kill_stats();
        let snapshot = CancellationSnapshot::capture();
        let worker_snapshot = snapshot.clone();
        snapshot.cancel_local();
        let code = crate::util::thread_spawn::spawn(move || {
            let _scope = worker_snapshot.enter();
            check_cancelled().unwrap_err().code()
        })
        .join()
        .unwrap();
        assert_eq!(code, 1317);
        let after = snapshot_kill_stats();
        assert_eq!(after.kill_observed, before.kill_observed);
    }

    #[test]
    fn child_cancel_does_not_poison_parent_statement() {
        let parent = CancellationSnapshot::capture();
        let child = parent.fork_local();
        child.cancel_local();
        assert_eq!(child.check().unwrap_err().code(), 1317);
        assert!(parent.check().is_ok());
    }

    /// Regression: the P0 audit finding was that parallel `thread::scope`
    /// workers had an empty thread-local cancel context, so the
    /// `check_cancelled()` calls inside their inner loops became no-ops.
    /// This test wires a token across a `thread::scope` worker exactly the
    /// way the parallel-scan operators do and verifies that a KILL issued
    /// on the main thread is observed by the worker via
    /// `crate::engine::cancel::check_cancelled()`.
    #[test]
    fn worker_inheriting_token_observes_kill() {
        let registry = SessionRegistry::new();
        let handle = registry.register(101, "root".into(), "localhost".into(), "test".into());
        let token = QueryCancelToken::from_session(Arc::clone(&handle));
        let started = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));

        let observed: std::sync::Mutex<Option<u16>> = std::sync::Mutex::new(None);
        let observed_ref = &observed;
        let started_ref = &started;
        crate::util::thread_spawn::scope(|s| {
            let token = token.clone();
            s.spawn(move || {
                let _scope = enter(token);
                started_ref.store(true, Ordering::Release);
                let deadline = std::time::Instant::now() + Duration::from_secs(2);
                loop {
                    if let Err(e) = check_cancelled() {
                        *observed_ref.lock().unwrap() = Some(e.code());
                        return;
                    }
                    if std::time::Instant::now() >= deadline {
                        *observed_ref.lock().unwrap() = Some(u16::MAX);
                        return;
                    }
                    std::thread::sleep(Duration::from_millis(5));
                }
            });
            while !started.load(Ordering::Acquire) {
                std::thread::sleep(Duration::from_millis(1));
            }
            std::thread::sleep(Duration::from_millis(20));
            registry.kill_query(101).unwrap();
        });
        assert_eq!(*observed.lock().unwrap(), Some(1317));
    }

    /// Companion to the above: `worker_inheriting_token` must NOT trip on
    /// a KILL targeted at *another* connection.
    #[test]
    fn worker_inheriting_token_ignores_other_session_kill() {
        let registry = SessionRegistry::new();
        let h1 = registry.register(201, "root".into(), "localhost".into(), "test".into());
        let _h2 = registry.register(202, "root".into(), "localhost".into(), "test".into());
        let token = QueryCancelToken::from_session(Arc::clone(&h1));

        let started = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let observed: std::sync::Mutex<Option<u16>> = std::sync::Mutex::new(None);
        let observed_ref = &observed;
        let started_ref = &started;
        crate::util::thread_spawn::scope(|s| {
            let token = token.clone();
            s.spawn(move || {
                let _scope = enter(token);
                started_ref.store(true, Ordering::Release);
                let deadline = std::time::Instant::now() + Duration::from_millis(200);
                while std::time::Instant::now() < deadline {
                    if let Err(e) = check_cancelled() {
                        *observed_ref.lock().unwrap() = Some(e.code());
                        return;
                    }
                    std::thread::sleep(Duration::from_millis(2));
                }
                *observed_ref.lock().unwrap() = Some(0);
            });
            while !started.load(Ordering::Acquire) {
                std::thread::sleep(Duration::from_millis(1));
            }
            registry.kill_query(202).unwrap();
        });
        assert_eq!(*observed.lock().unwrap(), Some(0));
    }

    #[test]
    fn kill_stats_counter_increments() {
        let before = snapshot_kill_stats();
        let registry = SessionRegistry::new();
        let _h = registry.register(301, "root".into(), "localhost".into(), "test".into());
        registry.kill_query(301).unwrap();
        registry.kill_query(301).unwrap();
        registry.kill_connection(301).unwrap();
        let after = snapshot_kill_stats();
        assert_eq!(after.killed_queries - before.killed_queries, 2);
        assert_eq!(after.killed_connections - before.killed_connections, 1);
    }
}

#[cfg(test)]
mod release1202_tests {
    use super::*;

    #[test]
    fn release1202_open_cursor_workers_ignore_later_query_kills_and_execute_deadline() {
        let registry = crate::engine::session_registry::SessionRegistry::new();
        let handle = registry.register(901, "root".into(), "localhost".into(), "test".into());
        let reused = QueryCancelToken::from_session(handle.clone());
        let execute = reused.isolated_statement();
        let worker = {
            let _token = enter(execute.clone());
            let _deadline = install_statement_deadline(Duration::from_nanos(1));
            CancellationSnapshot::capture().fork_local()
        };
        execute.detach_open_cursor().unwrap();
        assert!(!execute.is_reusable_for(
            &handle,
            handle.query_cancel_generation(),
            handle.connection_kill_generation()
        ));
        registry.kill_query(901).unwrap();
        assert_eq!(reused.check().unwrap_err().code(), 1317);
        let snapshot = worker.clone();
        crate::util::thread_spawn::spawn(move || {
            let _scope = snapshot.enter();
            snapshot.check().unwrap();
            check_cancelled().unwrap();
        })
        .join()
        .unwrap();
        // The next FETCH is independently cancellable and does not inherit
        // either the idle cursor's old baseline or its expired EXECUTE deadline.
        let fetch = QueryCancelToken::from_session(handle.clone());
        {
            let _fetch = enter_cursor_command(fetch.clone(), Duration::ZERO);
            let _saved = worker.enter();
            check_cancelled().unwrap();
            registry.kill_query(901).unwrap();
            assert_eq!(check_cancelled().unwrap_err().code(), 1317);
        }
        worker.check().unwrap();
        registry.kill_connection(901).unwrap();
        assert_eq!(worker.check().unwrap_err().code(), 1317);
    }

    #[test]
    fn release1202_cursor_isolation_keeps_pending_kill_and_local_worker_cancel() {
        let registry = crate::engine::session_registry::SessionRegistry::new();
        let handle = registry.register(902, "root".into(), "localhost".into(), "test".into());
        let original = QueryCancelToken::from_session(handle.clone());
        registry.kill_query(902).unwrap();
        let isolated = original.isolated_statement();
        assert_eq!(isolated.detach_open_cursor().unwrap_err().code(), 1317);
        let cursor = QueryCancelToken::from_session(handle);
        cursor.detach_open_cursor().unwrap();
        let child = cursor.fork_local();
        child.cancel_local();
        assert_eq!(child.check().unwrap_err().code(), 1317);
        cursor.check().unwrap();
    }

    #[test]
    fn release1202_fetch_rebinds_saved_context_to_its_own_deadline_and_token() {
        let old_token = QueryCancelToken::noop();
        let old = {
            let _token = enter(old_token.clone());
            CancellationSnapshot::capture()
        };
        old_token.cancel_local();
        assert!(old.check().is_err());
        {
            let _fetch = enter_cursor_command(QueryCancelToken::noop(), Duration::ZERO);
            let _saved = old.enter();
            old.check().unwrap();
            check_cancelled().unwrap();
            {
                let _expired =
                    enter_cursor_command(QueryCancelToken::noop(), Duration::from_nanos(1));
                let _saved = old.enter();
                assert_eq!(check_cancelled().unwrap_err().code(), 3024);
                assert_eq!(old.check().unwrap_err().code(), 3024);
            }
            old.check().unwrap();
        }
        assert_eq!(old.check().unwrap_err().code(), 1317);
    }
}
