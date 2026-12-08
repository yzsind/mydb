//! Statement-cost admission. Permits describe active execution, not connections
//! or cursor lifetime. The blocking pool supplies the same weighted dispatch
//! order; admission keeps parked analytical requests out of its worker threads.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};
use tokio::sync::Notify;

use crate::engine::executor::mem_budget::{ControlledMemoryCategory, ControlledMemoryCharge};
use crate::types::QueryError;
use crate::util::striped_counter::StripedCounter;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(usize)]
pub enum Priority {
    High,
    Normal,
    Low,
}

impl Priority {
    pub const ALL: [Self; 3] = [Self::High, Self::Normal, Self::Low];

    pub const fn name(self) -> &'static str {
        match self {
            Self::High => "HIGH",
            Self::Normal => "NORMAL",
            Self::Low => "LOW",
        }
    }
}

pub const DISPATCH_ORDER: [Priority; 12] = [
    Priority::High,
    Priority::High,
    Priority::High,
    Priority::High,
    Priority::High,
    Priority::High,
    Priority::High,
    Priority::High,
    Priority::Normal,
    Priority::Normal,
    Priority::Normal,
    Priority::Low,
];

static HIGH_DEMAND_UNTIL_MS: AtomicU64 = AtomicU64::new(0);
fn record_high_demand() {
    let until = crate::util::coarse_clock::coarse_elapsed_ms().saturating_add(200);
    if HIGH_DEMAND_UNTIL_MS.load(Ordering::Relaxed) < until {
        HIGH_DEMAND_UNTIL_MS.fetch_max(until, Ordering::Relaxed);
    }
}
pub(crate) fn higher_priority_demand(priority: Priority) -> bool {
    if priority == Priority::High {
        return false;
    }
    global().counters[Priority::High as usize]
        .active
        .load(Ordering::Relaxed)
        != 0
        || crate::util::coarse_clock::coarse_elapsed_ms()
            < HIGH_DEMAND_UNTIL_MS.load(Ordering::Relaxed)
        || (priority == Priority::Low
            && global().counters[Priority::Normal as usize]
                .active
                .load(Ordering::Relaxed)
                != 0)
}

#[derive(Clone, Copy, Debug)]
pub struct Config {
    pub enabled: bool,
    pub high_limit: f64,
    pub normal_limit: f64,
}

impl Config {
    fn load() -> Self {
        let number = |key: &str, default| {
            crate::util::env::var(key)
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(default)
        };
        Self {
            enabled: !crate::util::env::is_disabled("MYDB_WORKLOAD_PRIORITY_ENABLED"),
            high_limit: number("MYDB_WORKLOAD_HIGH_COST_LIMIT", 100.0),
            normal_limit: number("MYDB_WORKLOAD_NORMAL_COST_LIMIT", 10_000.0),
        }
    }

    pub fn classify(self, cost: Option<f64>) -> Priority {
        match cost.filter(|cost| cost.is_finite() && *cost >= 0.0) {
            Some(cost) if cost <= self.high_limit => Priority::High,
            Some(cost) if cost <= self.normal_limit => Priority::Normal,
            _ => Priority::Low,
        }
    }
}

pub fn config() -> Config {
    #[cfg(not(test))]
    {
        static CONFIG: OnceLock<Config> = OnceLock::new();
        *CONFIG.get_or_init(Config::load)
    }
    #[cfg(test)]
    Config::load()
}

#[derive(Default)]
struct Counters {
    classified: StripedCounter,
    queued: AtomicUsize,
    active: AtomicUsize,
    waits: AtomicU64,
    wait_us: AtomicU64,
    completed: StripedCounter,
    cancelled: StripedCounter,
}

#[derive(Debug, Default, Clone, Copy)]
pub struct Status {
    pub classified: u64,
    pub queued: usize,
    pub active: usize,
    pub waits: u64,
    pub wait_us: u64,
    pub completed: u64,
    pub cancelled: u64,
}

struct Waiter {
    granted: AtomicBool,
    notify: Notify,
    _charge: ControlledMemoryCharge,
}

#[derive(Default)]
struct State {
    queues: [VecDeque<Arc<Waiter>>; 3],
    next: usize,
}

pub struct Scheduler {
    state: Mutex<State>,
    changed: Condvar,
    active: AtomicUsize,
    queued: AtomicUsize,
    total_limit: usize,
    limits: [usize; 3],
    counters: [Counters; 3],
    bypasses: StripedCounter,
}

impl Scheduler {
    fn new(cpus: usize, degree: usize, workers: usize) -> Arc<Self> {
        let workers = workers.max(1);
        Arc::new(Self {
            state: Mutex::new(State::default()),
            changed: Condvar::new(),
            active: AtomicUsize::new(0),
            queued: AtomicUsize::new(0),
            total_limit: workers,
            limits: [workers, cpus.max(1), cpus.max(1).div_ceil(degree.max(1))],
            counters: std::array::from_fn(|_| Counters::default()),
            bypasses: StripedCounter::new(),
        })
    }

    fn try_reserve(&self, priority: Priority) -> bool {
        let index = priority as usize;
        if self.counters[index].active.load(Ordering::Acquire) >= self.limits[index] {
            return false;
        }
        // Non-HIGH work never consumes the final worker needed to prepare a
        // new request or release a transaction's locks. A one-worker process
        // serializes all ordinary work instead.
        let limit = if priority == Priority::High {
            self.total_limit
        } else {
            self.total_limit.saturating_sub(1).max(1)
        };
        if self
            .active
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |active| {
                (active < limit).then_some(active + 1)
            })
            .is_err()
        {
            return false;
        }
        self.counters[index].active.fetch_add(1, Ordering::Release);
        true
    }

    fn drain(&self, state: &mut State) {
        loop {
            let mut selected = None;
            for offset in 0..DISPATCH_ORDER.len() {
                let position = (state.next + offset) % DISPATCH_ORDER.len();
                let priority = DISPATCH_ORDER[position];
                if !state.queues[priority as usize].is_empty() && self.try_reserve(priority) {
                    selected = Some((priority, position));
                    break;
                }
            }
            let Some((priority, position)) = selected else {
                break;
            };
            state.next = (position + 1) % DISPATCH_ORDER.len();
            let waiter = state.queues[priority as usize]
                .pop_front()
                .expect("queued waiter");
            if state.queues[priority as usize].is_empty() {
                state.queues[priority as usize].shrink_to_fit();
            }
            self.queued.fetch_sub(1, Ordering::Release);
            self.counters[priority as usize]
                .queued
                .fetch_sub(1, Ordering::Release);
            waiter.granted.store(true, Ordering::Release);
            waiter.notify.notify_one();
            self.changed.notify_all();
        }
    }

    fn release(&self, priority: Priority) {
        self.counters[priority as usize]
            .active
            .fetch_sub(1, Ordering::Release);
        self.active.fetch_sub(1, Ordering::Release);
        if self.queued.load(Ordering::Acquire) != 0 {
            self.drain(&mut self.state.lock());
        }
    }

    fn try_request(self: &Arc<Self>, priority: Priority) -> Option<Request> {
        // HIGH is the point-query hot path. No queue lock or allocation when
        // capacity is immediately available and nobody is already waiting.
        let reserved = if priority == Priority::High {
            self.queued.load(Ordering::Acquire) == 0 && self.try_reserve(priority)
        } else {
            let state = self.state.lock();
            state.queues.iter().all(VecDeque::is_empty) && self.try_reserve(priority)
        };
        reserved.then(|| Request {
            scheduler: Arc::clone(self),
            priority,
            waiter: None,
            started: None,
            transferred: false,
        })
    }

    fn request(self: &Arc<Self>, priority: Priority) -> Result<Request, QueryError> {
        if let Some(request) = self.try_request(priority) {
            return Ok(request);
        }
        let charge = ControlledMemoryCharge::try_new(
            ControlledMemoryCategory::ProtocolTransient,
            std::mem::size_of::<Waiter>() + std::mem::size_of::<Arc<Waiter>>() * 2,
        )?;
        let waiter = Arc::new(Waiter {
            granted: AtomicBool::new(false),
            notify: Notify::new(),
            _charge: charge,
        });
        let mut state = self.state.lock();
        state.queues[priority as usize].push_back(Arc::clone(&waiter));
        self.queued.fetch_add(1, Ordering::Release);
        self.counters[priority as usize]
            .queued
            .fetch_add(1, Ordering::Release);
        self.drain(&mut state);
        let started = (!waiter.granted.load(Ordering::Acquire)).then(Instant::now);
        Ok(Request {
            scheduler: Arc::clone(self),
            priority,
            waiter: Some(waiter),
            started,
            transferred: false,
        })
    }

    pub fn status(&self, priority: Priority) -> Status {
        let counters = &self.counters[priority as usize];
        Status {
            classified: counters.classified.sum(),
            queued: counters.queued.load(Ordering::Acquire),
            active: counters.active.load(Ordering::Acquire),
            waits: counters.waits.load(Ordering::Relaxed),
            wait_us: counters.wait_us.load(Ordering::Relaxed),
            completed: counters.completed.sum(),
            cancelled: counters.cancelled.sum(),
        }
    }
}

pub fn global() -> &'static Arc<Scheduler> {
    static SCHEDULER: OnceLock<Arc<Scheduler>> = OnceLock::new();
    SCHEDULER.get_or_init(|| {
        let cpus = crate::util::thread_spawn::available_parallelism()
            .map(usize::from)
            .unwrap_or(4);
        let degree = crate::util::env::var("MYDB_PARALLEL_DEGREE")
            .ok()
            .and_then(|s| s.parse().ok())
            .filter(|n| *n > 0)
            .unwrap_or(2);
        Scheduler::new(
            cpus,
            degree,
            crate::util::blocking_pool::configured_max_workers(),
        )
    })
}

struct Request {
    scheduler: Arc<Scheduler>,
    priority: Priority,
    waiter: Option<Arc<Waiter>>,
    started: Option<Instant>,
    transferred: bool,
}

impl Request {
    fn ready(&self) -> bool {
        self.waiter
            .as_ref()
            .is_none_or(|waiter| waiter.granted.load(Ordering::Acquire))
    }

    fn take(mut self) -> Permit {
        self.transferred = true;
        Permit(Arc::new(PermitInner {
            scheduler: Arc::clone(&self.scheduler),
            priority: self.priority,
        }))
    }
}

impl Drop for Request {
    fn drop(&mut self) {
        if let Some(started) = self.started {
            let counters = &self.scheduler.counters[self.priority as usize];
            counters.waits.fetch_add(1, Ordering::Relaxed);
            counters.wait_us.fetch_add(
                started.elapsed().as_micros().min(u64::MAX as u128) as u64,
                Ordering::Relaxed,
            );
        }
        if self.transferred {
            return;
        }
        let mut state = self.scheduler.state.lock();
        if self.ready() {
            self.scheduler.counters[self.priority as usize]
                .active
                .fetch_sub(1, Ordering::Release);
            self.scheduler.active.fetch_sub(1, Ordering::Release);
        } else if let Some(waiter) = &self.waiter {
            state.queues[self.priority as usize].retain(|queued| !Arc::ptr_eq(queued, waiter));
            state.queues[self.priority as usize].shrink_to_fit();
            self.scheduler.queued.fetch_sub(1, Ordering::Release);
            self.scheduler.counters[self.priority as usize]
                .queued
                .fetch_sub(1, Ordering::Release);
        }
        self.scheduler.drain(&mut state);
    }
}

struct PermitInner {
    scheduler: Arc<Scheduler>,
    priority: Priority,
}

impl Drop for PermitInner {
    fn drop(&mut self) {
        self.scheduler.release(self.priority);
    }
}

#[derive(Clone)]
pub struct Permit(Arc<PermitInner>);

impl std::fmt::Debug for Permit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("WorkloadPermit")
            .field(&self.0.priority)
            .finish()
    }
}

/// Shared identity inherited by nested operators and parallel workers. A
/// weak permit avoids keeping a cursor admitted while its client is idle.
pub struct Ticket {
    pub priority: Priority,
    pub bypass: bool,
    pub(crate) external_io: bool,
    scheduler: Arc<Scheduler>,
    active: Mutex<Weak<PermitInner>>,
    terminal: AtomicBool,
    cancellation: Option<crate::engine::cancel::QueryCancelToken>,
}

impl std::fmt::Debug for Ticket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkloadTicket")
            .field("priority", &self.priority)
            .field("bypass", &self.bypass)
            .finish()
    }
}

impl Ticket {
    /// Reuse connection-local storage only after every execution/cursor owner
    /// has left. Arc uniqueness is checked by the caller before this reset.
    pub(crate) fn reset(
        &mut self,
        priority: Priority,
        bypass: bool,
        cancellation: Option<crate::engine::cancel::QueryCancelToken>,
    ) -> bool {
        if !self.terminal.load(Ordering::Acquire) || self.active.get_mut().upgrade().is_some() {
            return false;
        }
        self.priority = priority;
        self.bypass = bypass;
        self.external_io = false;
        self.cancellation = cancellation;
        *self.active.get_mut() = Weak::new();
        self.terminal.store(false, Ordering::Release);
        if priority == Priority::High {
            record_high_demand();
        }
        self.scheduler.counters[priority as usize].classified.add(1);
        if bypass {
            self.scheduler.bypasses.add(1);
        }
        true
    }

    pub fn new(priority: Priority, bypass: bool) -> Arc<Self> {
        Self::with_scheduler(Arc::clone(global()), priority, bypass)
    }

    fn with_scheduler(scheduler: Arc<Scheduler>, priority: Priority, bypass: bool) -> Arc<Self> {
        if priority == Priority::High {
            record_high_demand();
        }
        scheduler.counters[priority as usize].classified.add(1);
        if bypass {
            scheduler.bypasses.add(1);
        }
        Arc::new(Self {
            priority,
            bypass,
            external_io: false,
            scheduler,
            active: Mutex::new(Weak::new()),
            terminal: AtomicBool::new(false),
            cancellation: None,
        })
    }

    pub fn cancellable(
        priority: Priority,
        bypass: bool,
        cancellation: Option<crate::engine::cancel::QueryCancelToken>,
    ) -> Arc<Self> {
        let mut ticket = Self::new(priority, bypass);
        Arc::get_mut(&mut ticket).expect("new ticket").cancellation = cancellation;
        ticket
    }

    /// Try a speculative execution path without parking its caller or joining
    /// the queue. The caller can use ordinary admission for its fallback.
    pub(crate) fn try_admit(
        priority: Priority,
        bypass: bool,
        cancellation: Option<crate::engine::cancel::QueryCancelToken>,
    ) -> Option<(Arc<Self>, Option<Permit>)> {
        let request = if bypass {
            None
        } else {
            Some(global().try_request(priority)?)
        };
        let ticket = Self::cancellable(priority, bypass, cancellation);
        let permit = request.map(|request| ticket.publish(request.take()));
        Some((ticket, permit))
    }
    fn check_cancellation(&self) -> Result<(), QueryError> {
        self.cancellation
            .as_ref()
            .map_or(Ok(()), |cancel| cancel.check())
    }

    fn inherited(&self) -> Option<Permit> {
        self.active.lock().upgrade().map(Permit)
    }

    fn publish(&self, permit: Permit) -> Permit {
        let mut active = self.active.lock();
        if let Some(existing) = active.upgrade() {
            return Permit(existing);
        }
        *active = Arc::downgrade(&permit.0);
        permit
    }

    pub fn acquire_sync(
        &self,
        check: impl Fn() -> Result<(), QueryError>,
    ) -> Result<Option<Permit>, QueryError> {
        if self.bypass || self.external_io || !config().enabled {
            return Ok(None);
        }
        if let Some(permit) = self.inherited() {
            return Ok(Some(permit));
        }
        let request = self.scheduler.request(self.priority)?;
        let _wait = (!request.ready()).then(|| {
            crate::engine::cancel::enter_wait(
                crate::engine::process_diagnostics::WaitEvent::ExecutionAdmission,
            )
        });
        while !request.ready() {
            check()?;
            self.check_cancellation()?;
            // A sibling can publish the query's lease after our initial
            // lookup. Share it instead of waiting for another query slot.
            if let Some(permit) = self.inherited() {
                return Ok(Some(permit));
            }
            let mut state = self.scheduler.state.lock();
            if !request.ready() {
                self.scheduler
                    .changed
                    .wait_for(&mut state, Duration::from_millis(20));
            }
        }
        check()?;
        self.check_cancellation()?;
        Ok(Some(self.publish(request.take())))
    }

    pub async fn acquire(
        &self,
        check: impl Fn() -> Result<(), QueryError>,
    ) -> Result<Option<Permit>, QueryError> {
        if self.bypass || self.external_io || !config().enabled {
            return Ok(None);
        }
        if let Some(permit) = self.inherited() {
            return Ok(Some(permit));
        }
        let request = self.scheduler.request(self.priority)?;
        while !request.ready() {
            check()?;
            self.check_cancellation()?;
            if let Some(permit) = self.inherited() {
                return Ok(Some(permit));
            }
            let waiter = request.waiter.as_ref().expect("pending request");
            tokio::select! {
                _ = waiter.notify.notified() => {},
                _ = tokio::time::sleep(Duration::from_millis(20)) => {},
            }
        }
        check()?;
        self.check_cancellation()?;
        Ok(Some(self.publish(request.take())))
    }

    /// Publish an execution wait only when admission actually suspends. Cheap
    /// statements must not churn process-state latches for an immediate grant.
    pub async fn acquire_observed(
        &self,
        handle: Option<&Arc<crate::engine::session_registry::SessionHandle>>,
        check: impl Fn() -> Result<(), QueryError>,
    ) -> Result<Option<Permit>, QueryError> {
        let mut acquire = std::pin::pin!(self.acquire(check));
        let first = std::future::poll_fn(|cx| {
            std::task::Poll::Ready(std::future::Future::poll(acquire.as_mut(), cx))
        })
        .await;
        match first {
            std::task::Poll::Ready(result) => result,
            std::task::Poll::Pending => {
                let _wait = handle.and_then(|handle| {
                    handle.wait(crate::engine::process_diagnostics::WaitEvent::ExecutionAdmission)
                });
                acquire.await
            }
        }
    }

    pub fn finish(&self, cancelled: bool) {
        if !self.terminal.load(Ordering::Relaxed) && !self.terminal.swap(true, Ordering::AcqRel) {
            let counters = &self.scheduler.counters[self.priority as usize];
            if cancelled {
                counters.cancelled.add(1);
            } else {
                counters.completed.add(1);
            }
        }
    }
}

impl Drop for Ticket {
    fn drop(&mut self) {
        self.finish(true);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::Future;

    #[test]
    fn thresholds_include_boundaries_and_reject_unknown_costs() {
        let config = Config {
            enabled: true,
            high_limit: 100.0,
            normal_limit: 10_000.0,
        };
        for (cost, expected) in [
            (Some(0.0), Priority::High),
            (Some(100.0), Priority::High),
            (Some(100.01), Priority::Normal),
            (Some(10_000.0), Priority::Normal),
            (Some(10_000.01), Priority::Low),
            (None, Priority::Low),
            (Some(f64::NAN), Priority::Low),
            (Some(f64::INFINITY), Priority::Low),
            (Some(-1.0), Priority::Low),
        ] {
            assert_eq!(config.classify(cost), expected);
        }
    }

    #[test]
    fn weighted_fifo_dispatch_and_idle_capacity_reuse() {
        let scheduler = Scheduler::new(1, 1, 1);
        let starter = scheduler.request(Priority::High).unwrap().take();
        let mut requests: [VecDeque<Request>; 3] = std::array::from_fn(|_| VecDeque::new());
        for priority in Priority::ALL {
            for _ in 0..24 {
                requests[priority as usize].push_back(scheduler.request(priority).unwrap());
            }
        }
        drop(starter);
        for expected in DISPATCH_ORDER.into_iter().cycle().take(24) {
            assert!(
                requests[expected as usize].front().unwrap().ready(),
                "expected {expected:?}"
            );
            let request = requests[expected as usize].pop_front().unwrap();
            drop(request.take());
        }
        drop(requests);
        assert_eq!(scheduler.queued.load(Ordering::Acquire), 0);
        assert_eq!(scheduler.active.load(Ordering::Acquire), 0);
        for _ in 0..20 {
            let request = scheduler.request(Priority::Low).unwrap();
            assert!(
                request.ready(),
                "empty HIGH and NORMAL queues cannot waste a turn"
            );
            drop(request.take());
        }
    }

    #[test]
    fn analytical_limits_preserve_progress_and_cancelled_waits_release_ownership() {
        let scheduler = Scheduler::new(2, 2, 4);
        let low = scheduler.request(Priority::Low).unwrap().take();
        let waiting = scheduler.request(Priority::Low).unwrap();
        assert!(!waiting.ready());
        let normal1 = scheduler.request(Priority::Normal).unwrap().take();
        let normal2 = scheduler.request(Priority::Normal).unwrap().take();
        let normal3 = scheduler.request(Priority::Normal).unwrap();
        assert!(!normal3.ready());
        let high = scheduler.request(Priority::High).unwrap();
        assert!(
            high.ready(),
            "analytical work must leave a worker for progress"
        );
        drop(waiting);
        assert_eq!(scheduler.status(Priority::Low).queued, 0);
        drop((low, normal1, normal2, normal3, high));
        assert_eq!(scheduler.active.load(Ordering::Acquire), 0);
        assert_eq!(scheduler.queued.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn abandoned_async_wait_and_granted_but_unconsumed_request_release_slots() {
        let scheduler = Scheduler::new(1, 1, 1);
        let active = scheduler.request(Priority::High).unwrap().take();
        let ticket = Ticket::with_scheduler(Arc::clone(&scheduler), Priority::Low, false);
        let mut future = Box::pin(ticket.acquire(|| Ok(())));
        assert!(
            std::future::poll_fn(|cx| std::task::Poll::Ready(future.as_mut().poll(cx)))
                .await
                .is_pending()
        );
        assert_eq!(scheduler.status(Priority::Low).queued, 1);
        drop(future);
        assert_eq!(scheduler.status(Priority::Low).queued, 0);
        let granted = scheduler.request(Priority::Normal).unwrap();
        drop(active);
        assert!(granted.ready());
        drop(granted);
        assert_eq!(scheduler.active.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn parallel_waiter_adopts_its_query_lease_published_after_enqueue() {
        let scheduler = Scheduler::new(2, 2, 4);
        let ticket = Ticket::with_scheduler(Arc::clone(&scheduler), Priority::Low, false);
        // Pause a sibling between its reservation and publishing the shared
        // lease. Another helper must not require a second statement slot.
        let reservation = scheduler.request(Priority::Low).unwrap().take();
        let mut waiting = Box::pin(ticket.acquire(|| Ok(())));
        assert!(
            std::future::poll_fn(|cx| std::task::Poll::Ready(waiting.as_mut().poll(cx)))
                .await
                .is_pending()
        );
        let waiter = Arc::clone(
            scheduler.state.lock().queues[Priority::Low as usize]
                .front()
                .unwrap(),
        );
        let owner = ticket.publish(reservation);
        waiter.notify.notify_one();
        let polled =
            std::future::poll_fn(|cx| std::task::Poll::Ready(waiting.as_mut().poll(cx))).await;
        let std::task::Poll::Ready(Ok(Some(shared))) = polled else {
            panic!("a sibling must share the live query lease while its owner is still active");
        };
        assert_eq!(scheduler.status(Priority::Low).active, 1);
        assert_eq!(scheduler.status(Priority::Low).queued, 0);
        drop((shared, owner));
        assert_eq!(scheduler.status(Priority::Low).active, 0);
    }

    #[test]
    fn nested_and_parallel_owners_share_one_slot_and_weak_cursor_does_not_pin_it() {
        let scheduler = Scheduler::new(1, 1, 1);
        let ticket = Ticket::with_scheduler(Arc::clone(&scheduler), Priority::Low, false);
        let first = ticket.acquire_sync(|| Ok(())).unwrap().unwrap();
        let nested = ticket.acquire_sync(|| Ok(())).unwrap().unwrap();
        assert_eq!(scheduler.status(Priority::Low).active, 1);
        drop(first);
        assert_eq!(scheduler.status(Priority::Low).active, 1);
        drop(nested);
        assert_eq!(scheduler.status(Priority::Low).active, 0);
        let next = ticket.acquire_sync(|| Ok(())).unwrap().unwrap();
        assert_eq!(scheduler.status(Priority::Low).active, 1);
        drop(next);
    }

    #[test]
    fn a_backpressured_producer_releases_its_only_admission_slot() {
        let scheduler = Scheduler::new(1, 1, 1);
        let ticket = Ticket::with_scheduler(Arc::clone(&scheduler), Priority::Low, false);
        let (sender, receiver) = std::sync::mpsc::sync_channel(0);
        let (started_tx, started_rx) = std::sync::mpsc::sync_channel(0);
        let worker = std::thread::spawn(move || {
            let permit = ticket.acquire_sync(|| Ok(())).unwrap();
            let _scope = enter(Some(Arc::clone(&ticket)));
            let _active = enter_activity(permit);
            // Nested evaluation must not retain an invisible second lease.
            let nested = ticket.acquire_sync(|| Ok(())).unwrap();
            let _nested = enter_activity(nested);
            started_tx.send(()).unwrap();
            send(&sender, 42).unwrap();
        });
        started_rx.recv().unwrap();
        let next = Ticket::with_scheduler(Arc::clone(&scheduler), Priority::Low, false);
        let permit = next.acquire_sync(|| Ok(())).unwrap();
        assert_eq!(receiver.recv().unwrap(), 42);
        drop(permit);
        worker.join().unwrap();
        assert_eq!(scheduler.status(Priority::Low).active, 0);
        assert_eq!(scheduler.status(Priority::Low).queued, 0);
    }
}

thread_local! {
    static CURRENT: RefCell<Option<Arc<Ticket>>> = const { RefCell::new(None) };
    static ACTIVITY: RefCell<Option<Permit>> = const { RefCell::new(None) };
}

/// A producer owns its execution lease only while doing work. Channel
/// backpressure may suspend this lease without losing the query identity.
pub struct Activity(bool);

pub fn enter_activity(permit: Option<Permit>) -> Activity {
    let installed = ACTIVITY.with(|slot| {
        let mut slot = slot.borrow_mut();
        if slot.is_some() {
            false
        } else {
            *slot = permit;
            true
        }
    });
    Activity(installed)
}

impl Drop for Activity {
    fn drop(&mut self) {
        if self.0 {
            ACTIVITY.with(|slot| slot.borrow_mut().take());
        }
    }
}

pub fn suspend_activity() -> bool {
    ACTIVITY.with(|slot| slot.borrow_mut().take().is_some())
}

pub fn resume_activity() -> Result<(), QueryError> {
    if let Some(ticket) = current() {
        let permit = ticket.acquire_sync(crate::engine::cancel::check_cancelled)?;
        ACTIVITY.with(|slot| *slot.borrow_mut() = permit);
    }
    Ok(())
}

#[derive(Debug)]
pub enum ChannelSendError<T> {
    Disconnected(T),
    Admission(QueryError),
}

/// A producer blocked on its consumer is not active CPU work. The receiver
/// owns the same ticket and will reacquire admission before the next pull.
pub fn send<T>(
    sender: &std::sync::mpsc::SyncSender<T>,
    value: T,
) -> Result<(), ChannelSendError<T>> {
    let value = match sender.try_send(value) {
        Ok(()) => return Ok(()),
        Err(std::sync::mpsc::TrySendError::Disconnected(value)) => {
            return Err(ChannelSendError::Disconnected(value));
        }
        Err(std::sync::mpsc::TrySendError::Full(value)) => value,
    };
    let suspended = suspend_activity();
    sender
        .send(value)
        .map_err(|error| ChannelSendError::Disconnected(error.0))?;
    if suspended {
        resume_activity().map_err(ChannelSendError::Admission)?;
    }
    Ok(())
}

pub struct Scope(Option<Arc<Ticket>>);

pub fn current() -> Option<Arc<Ticket>> {
    CURRENT.with(|current| current.borrow().clone())
}

pub fn enter(ticket: Option<Arc<Ticket>>) -> Scope {
    Scope(CURRENT.with(|current| std::mem::replace(&mut *current.borrow_mut(), ticket)))
}

/// For fresh compute helpers whose parent retains admission until join.
/// Storage I/O, WAL and reusable pool threads must use their own policies.
pub fn enter_native(ticket: Option<Arc<Ticket>>) -> Scope {
    if let Some(ticket) = &ticket {
        crate::util::thread_priority::set_native_query_priority(ticket.priority);
    }
    enter(ticket)
}

impl Drop for Scope {
    fn drop(&mut self) {
        CURRENT.with(|current| *current.borrow_mut() = self.0.take());
    }
}

pub fn metrics() -> Vec<(String, String)> {
    let scheduler = global();
    let mut rows = Vec::new();
    for priority in Priority::ALL {
        let status = scheduler.status(priority);
        let prefix = format!("workload_{}", priority.name().to_ascii_lowercase());
        for (name, value) in [
            ("classified", status.classified),
            ("queued", status.queued as u64),
            ("active", status.active as u64),
            ("waits", status.waits),
            ("wait_us", status.wait_us),
            ("completed", status.completed),
            ("cancelled", status.cancelled),
        ] {
            rows.push((format!("{prefix}_{name}"), value.to_string()));
        }
    }
    rows.push((
        "workload_progress_bypasses".into(),
        scheduler.bypasses.sum().to_string(),
    ));
    rows
}
