use std::time::{Duration, Instant};

#[inline]
pub(super) fn record(clock: &mut Option<Instant>, elapsed: &mut Duration) {
    if let Some(previous) = clock {
        let now = Instant::now();
        *elapsed += now - *previous;
        *previous = now;
    }
}

#[derive(Default)]
pub(super) struct WorkerTimes {
    pub(super) roots: Duration,
    pub(super) mark: Duration,
    pub(super) scan: Duration,
    pub(super) small: Duration,
    pub(super) resieve: Duration,
    pub(super) cofactor: Duration,
    pub(super) candidates: usize,
    pub(super) resieved: usize,
}

impl WorkerTimes {
    pub(super) fn report<'a>(workers: impl Iterator<Item = &'a Self>) {
        let mut sum = Self::default();
        for worker in workers {
            sum.roots += worker.roots;
            sum.mark += worker.mark;
            sum.scan += worker.scan;
            sum.small += worker.small;
            sum.resieve += worker.resieve;
            sum.cofactor += worker.cofactor;
            sum.candidates += worker.candidates;
            sum.resieved += worker.resieved;
        }
        eprintln!(
            "siqs: worker_seconds roots={:.3} mark={:.3} scan={:.3} small={:.3} resieve={:.3} cofactor={:.3} candidates={} resieved={}",
            sum.roots.as_secs_f64(),
            sum.mark.as_secs_f64(),
            sum.scan.as_secs_f64(),
            sum.small.as_secs_f64(),
            sum.resieve.as_secs_f64(),
            sum.cofactor.as_secs_f64(),
            sum.candidates,
            sum.resieved,
        );
    }
}

#[derive(Default)]
pub(super) struct WallTimes {
    pub(super) setup: Duration,
    pub(super) screening: Duration,
    pub(super) merge: Duration,
    pub(super) filter: Duration,
    pub(super) linear: Duration,
    pub(super) extract: Duration,
}

impl WallTimes {
    pub(super) fn report(&self, total: Duration) {
        let recorded =
            self.setup + self.screening + self.merge + self.filter + self.linear + self.extract;
        eprintln!(
            "siqs: wall_seconds setup={:.3} screening={:.3} merge={:.3} filter={:.3} linear={:.3} extract={:.3} other={:.3} total={:.3}",
            self.setup.as_secs_f64(),
            self.screening.as_secs_f64(),
            self.merge.as_secs_f64(),
            self.filter.as_secs_f64(),
            self.linear.as_secs_f64(),
            self.extract.as_secs_f64(),
            total.saturating_sub(recorded).as_secs_f64(),
            total.as_secs_f64(),
        );
    }
}
