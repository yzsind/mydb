//! Per-statement live diagnostics. All state is protected by the session entry
//! latch. Guards carry the statement identity across workers and async waits.
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::session_registry::SessionHandle;

const MAX_WAITS: usize = 16;
const PUBLISH_INTERVAL_MS: u64 = 100;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WaitEvent {
    RowLock,
    UniqueKeyLock,
    TableLock,
    MetadataLock,
    UserLock,
    CatalogAdmission,
    TransactionAdmission,
    ExecutionAdmission,
    BlockingPool,
    WalSync,
    CommitVisibility,
    BufferRead,
    SpillIo,
    ClientRead,
    ClientWrite,
    Http,
    Sleep,
    ParallelWorker,
}

impl WaitEvent {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::RowLock => "row_lock",
            Self::UniqueKeyLock => "unique_key_lock",
            Self::TableLock => "table_lock",
            Self::MetadataLock => "metadata_lock",
            Self::UserLock => "user_lock",
            Self::CatalogAdmission => "catalog_admission",
            Self::TransactionAdmission => "transaction_admission",
            Self::ExecutionAdmission => "execution_admission",
            Self::BlockingPool => "blocking_pool",
            Self::WalSync => "wal_sync",
            Self::CommitVisibility => "commit_visibility",
            Self::BufferRead => "buffer_read",
            Self::SpillIo => "spill_io",
            Self::ClientRead => "client_read",
            Self::ClientWrite => "client_write",
            Self::Http => "http",
            Self::Sleep => "sleep",
            Self::ParallelWorker => "parallel_worker",
        }
    }

    fn priority(self) -> u8 {
        match self {
            Self::RowLock
            | Self::UniqueKeyLock
            | Self::TableLock
            | Self::MetadataLock
            | Self::UserLock => 5,
            Self::CatalogAdmission
            | Self::TransactionAdmission
            | Self::ExecutionAdmission
            | Self::BlockingPool => 4,
            Self::WalSync | Self::CommitVisibility => 3,
            Self::BufferRead
            | Self::SpillIo
            | Self::ClientRead
            | Self::ClientWrite
            | Self::Http
            | Self::Sleep => 2,
            Self::ParallelWorker => 1,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub(crate) enum WaitTarget {
    #[default]
    None,
    Transaction(u64),
    MetadataOwner(u64),
    Connection(u32),
}

#[derive(Clone, Copy)]
pub(crate) struct ActiveWait {
    pub(crate) id: u64,
    pub(crate) event: WaitEvent,
    pub(crate) started: Instant,
    pub(crate) target: WaitTarget,
}

#[derive(Clone, Copy)]
struct Work {
    id: u64,
    display_id: u64,
    stage: &'static str,
    unit: &'static str,
    done: u64,
    total: Option<u64>,
}

#[derive(Default)]
pub(super) struct Diagnostics {
    started: Option<Instant>,
    next_id: u64,
    base_id: u64,
    stage: &'static str,
    waits: smallvec::SmallVec<[ActiveWait; 1]>,
    excess_waits: usize,
    work: smallvec::SmallVec<[Work; 1]>,
    base_work: Option<Work>,
}

#[derive(Clone, Copy)]
pub(crate) struct Snapshot {
    pub(crate) elapsed_ms: u64,
    pub(crate) stage: &'static str,
    pub(crate) stage_id: u64,
    pub(crate) unit: Option<&'static str>,
    pub(crate) done: Option<u64>,
    pub(crate) total: Option<u64>,
    pub(crate) wait: Option<ActiveWait>,
    pub(crate) wait_ms: Option<u64>,
    pub(crate) excess_waits: bool,
}

fn millis(duration: Duration) -> u64 {
    duration.as_millis().min(u128::from(u64::MAX)) as u64
}

impl Diagnostics {
    pub(super) fn reset(&mut self, started: Option<Instant>) {
        self.started = started;
        self.next_id = 1;
        self.base_id = 1;
        self.stage = "starting";
        self.waits.clear();
        self.excess_waits = 0;
        self.work.clear();
        self.base_work = None;
    }

    pub(super) fn end(&mut self) {
        // A stale worker cannot update this slot after the session clears its
        // active statement. Reuse the buffers on the next command.
        self.started = None;
    }

    fn issue_id(&mut self) -> u64 {
        self.next_id += 1;
        self.next_id
    }

    pub(super) fn set_stage(&mut self, stage: &'static str) {
        if self.stage != stage {
            self.stage = stage;
            self.base_id = self.issue_id();
            self.base_work = None;
        }
    }

    pub(super) fn push_wait(
        &mut self,
        event: WaitEvent,
        target: WaitTarget,
        started: Instant,
    ) -> u64 {
        if self.waits.len() == MAX_WAITS {
            self.excess_waits += 1;
            return 0;
        }
        let id = self.issue_id();
        self.waits.push(ActiveWait {
            id,
            event,
            started,
            target,
        });
        id
    }

    pub(super) fn pop_wait(&mut self, id: u64) {
        if id == 0 {
            self.excess_waits -= 1;
        } else if let Some(index) = self.waits.iter().position(|wait| wait.id == id) {
            self.waits.swap_remove(index);
        }
    }

    pub(super) fn wait_is_active(&self, id: u64) -> bool {
        self.waits.iter().any(|wait| wait.id == id)
    }

    pub(super) fn push_work(
        &mut self,
        stage: &'static str,
        unit: &'static str,
        total: Option<u64>,
    ) -> u64 {
        let id = self.issue_id();
        self.work.push(Work {
            id,
            display_id: id,
            stage,
            unit,
            done: 0,
            total,
        });
        id
    }

    pub(super) fn pop_work(&mut self, id: u64) {
        if let Some(index) = self.work.iter().position(|work| work.id == id) {
            let was_visible = index + 1 == self.work.len();
            self.work.remove(index);
            if was_visible {
                // Resuming a suspended phase starts a new observable instance.
                let next = self.issue_id();
                if let Some(work) = self.work.last_mut() {
                    work.display_id = next;
                } else {
                    self.base_id = next;
                    if let Some(work) = &mut self.base_work {
                        work.display_id = next;
                    }
                }
            }
        }
    }

    pub(super) fn add_work(&mut self, id: u64, amount: u64) {
        if let Some(work) = self.work.iter_mut().find(|work| work.id == id) {
            work.done = work.done.saturating_add(amount);
        }
    }

    pub(super) fn add_stage_work(&mut self, stage: Option<&str>, unit: &'static str, amount: u64) {
        if let Some(stage) = stage {
            if let Some(work) = self
                .work
                .iter_mut()
                .rev()
                .find(|work| work.stage == stage && work.unit == unit)
            {
                work.done = work.done.saturating_add(amount);
            }
            return;
        }
        if self.base_work.is_none() && self.stage == "executing" && unit == "rows_examined" {
            self.set_stage("scan");
        }
        let work = self.base_work.get_or_insert(Work {
            id: self.base_id,
            display_id: self.base_id,
            stage: self.stage,
            unit,
            done: 0,
            total: None,
        });
        if work.unit == unit {
            work.done = work.done.saturating_add(amount);
        }
    }

    #[cfg(test)]
    pub(super) fn age_for_test(&mut self, age: Duration) {
        self.started = Some(Instant::now() - age);
    }

    pub(super) fn snapshot(&self, now: Instant) -> Option<Snapshot> {
        let elapsed = now.saturating_duration_since(self.started?);
        if elapsed <= Duration::from_secs(1) {
            return None;
        }
        let wait = self.waits.iter().copied().max_by_key(|wait| {
            (
                wait.event.priority(),
                std::cmp::Reverse(wait.started),
                std::cmp::Reverse(wait.id),
            )
        });
        let work = (self.stage != "killed")
            .then(|| self.work.last().or(self.base_work.as_ref()))
            .flatten();
        Some(Snapshot {
            elapsed_ms: millis(elapsed),
            stage: work.map_or(self.stage, |work| work.stage),
            stage_id: work.map_or(self.base_id, |work| work.display_id),
            unit: work.map(|work| work.unit),
            done: work.map(|work| work.done),
            total: work.and_then(|work| work.total),
            wait,
            wait_ms: wait.map(|wait| millis(now.saturating_duration_since(wait.started))),
            excess_waits: self.excess_waits > 0,
        })
    }
}

pub(crate) struct WaitGuard {
    pub(super) handle: Arc<SessionHandle>,
    pub(super) statement: u64,
    pub(super) id: u64,
}

impl Drop for WaitGuard {
    fn drop(&mut self) {
        self.handle.leave_process_wait(self.statement, self.id);
    }
}

#[derive(Clone)]
pub(super) struct WorkTicket {
    pub(super) handle: Arc<SessionHandle>,
    pub(super) statement: u64,
    pub(super) id: u64,
}

pub(crate) struct WorkMeter {
    ticket: WorkTicket,
    last_publish: Option<u64>,
    pending: u64,
}

impl WorkMeter {
    fn new(ticket: WorkTicket) -> Self {
        Self {
            ticket,
            last_publish: None,
            pending: 0,
        }
    }

    /// Called with a completed batch, never once per input row.
    pub(crate) fn advance(&mut self, amount: u64) {
        self.pending = self.pending.saturating_add(amount);
        let now = crate::util::coarse_clock::coarse_elapsed_ms();
        if self
            .last_publish
            .is_none_or(|last| now.saturating_sub(last) >= PUBLISH_INTERVAL_MS)
        {
            self.flush();
            self.last_publish = Some(now);
        }
    }

    fn flush(&mut self) {
        if self.pending != 0 {
            self.ticket.handle.add_process_work(
                self.ticket.statement,
                self.ticket.id,
                std::mem::take(&mut self.pending),
            );
        }
    }
}

impl Drop for WorkMeter {
    fn drop(&mut self) {
        self.flush();
    }
}

pub(crate) struct WorkGuard {
    meter: WorkMeter,
}

impl WorkGuard {
    pub(super) fn new(ticket: WorkTicket) -> Self {
        Self {
            meter: WorkMeter::new(ticket),
        }
    }

    pub(crate) fn advance(&mut self, amount: u64) {
        self.meter.advance(amount);
    }

    pub(crate) fn worker_meter(&self) -> WorkMeter {
        WorkMeter::new(self.meter.ticket.clone())
    }
}

impl Drop for WorkGuard {
    fn drop(&mut self) {
        self.meter.flush();
        let ticket = &self.meter.ticket;
        ticket
            .handle
            .leave_process_work(ticket.statement, ticket.id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn processlist_diagnostics_use_statement_age_and_scoped_progress() {
        let started = Instant::now();
        let mut diagnostics = Diagnostics::default();
        diagnostics.reset(Some(started));
        diagnostics.set_stage("executing");
        let scan = diagnostics.push_work("scan", "pages", Some(3));
        diagnostics.add_work(scan, 1);
        let wait = diagnostics.push_wait(WaitEvent::RowLock, WaitTarget::Transaction(41), started);
        assert!(diagnostics
            .snapshot(started + Duration::from_millis(999))
            .is_none());
        assert!(diagnostics
            .snapshot(started + Duration::from_secs(1))
            .is_none());
        let now = started + Duration::from_secs(1) + Duration::from_nanos(1);
        let view = diagnostics.snapshot(now).unwrap();
        assert_eq!(view.elapsed_ms, 1000);
        assert_eq!(
            (view.stage, view.unit, view.done, view.total),
            ("scan", Some("pages"), Some(1), Some(3))
        );
        assert_eq!(view.wait.unwrap().id, wait);
        assert_eq!(view.wait_ms, Some(1000));

        let sort = diagnostics.push_work("sort", "rows_consumed", None);
        diagnostics.add_work(scan, 1);
        assert_eq!(diagnostics.snapshot(now).unwrap().stage, "sort");
        diagnostics.pop_work(sort);
        let resumed = diagnostics.snapshot(now).unwrap();
        assert!(resumed.stage_id > view.stage_id);
        assert_eq!(resumed.done, Some(2));
        diagnostics.pop_wait(wait);
        assert!(diagnostics.snapshot(now).unwrap().wait.is_none());
        diagnostics.reset(None);
        assert!(diagnostics.snapshot(now).is_none());
    }

    #[test]
    fn processlist_diagnostics_choose_oldest_high_priority_wait_and_bound_overflow() {
        let started = Instant::now();
        let now = started + Duration::from_secs(2);
        let mut diagnostics = Diagnostics::default();
        diagnostics.reset(Some(started));
        let mut waits =
            vec![diagnostics.push_wait(WaitEvent::ParallelWorker, WaitTarget::None, started)];
        let oldest_lock = diagnostics.push_wait(
            WaitEvent::RowLock,
            WaitTarget::None,
            started + Duration::from_millis(50),
        );
        waits.push(oldest_lock);
        for _ in 2..MAX_WAITS {
            waits.push(diagnostics.push_wait(
                WaitEvent::MetadataLock,
                WaitTarget::None,
                started + Duration::from_millis(60),
            ));
        }
        let excess = diagnostics.push_wait(WaitEvent::WalSync, WaitTarget::None, started);
        assert_eq!(excess, 0);
        let view = diagnostics.snapshot(now).unwrap();
        assert_eq!(view.wait.unwrap().id, oldest_lock);
        assert_eq!(view.wait_ms, Some(1950));
        for wait in waits {
            diagnostics.pop_wait(wait);
        }
        let view = diagnostics.snapshot(now).unwrap();
        assert!(view.wait.is_none() && view.excess_waits);
        diagnostics.pop_wait(excess);
        assert!(!diagnostics.snapshot(now).unwrap().excess_waits);
    }
}
