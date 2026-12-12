//! Bound automatic failure diagnostics independently of SQL shape/connection.
use std::borrow::Cow;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

const WINDOW: Duration = Duration::from_secs(1);
const MAX_FAILURES: u32 = 8;
const MAX_TEXT_BYTES: usize = 4096;

struct FailureLimit {
    start: Instant,
    emitted: u32,
    suppressed: u64,
}
impl FailureLimit {
    fn new(now: Instant) -> Self {
        Self {
            start: now,
            emitted: 0,
            suppressed: 0,
        }
    }
    fn admit(&mut self, now: Instant) -> (bool, u64) {
        let summary = if now.duration_since(self.start) >= WINDOW {
            self.start = now;
            self.emitted = 0;
            std::mem::take(&mut self.suppressed)
        } else {
            0
        };
        if self.emitted < MAX_FAILURES {
            self.emitted += 1;
            (true, summary)
        } else {
            self.suppressed = self.suppressed.saturating_add(1);
            (false, summary)
        }
    }
}

/// Admit before redaction/formatting. The short lock protects counters only;
/// log I/O remains on the asynchronous writer after releasing it.
pub(crate) fn admit_failure() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    if !*ENABLED.get_or_init(|| {
        crate::util::env::var("WB_FAILED_SQL_LOG").is_ok_and(|value| {
            matches!(
                value.to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
        })
    }) {
        return false;
    }
    static LIMIT: OnceLock<Mutex<FailureLimit>> = OnceLock::new();
    let now = Instant::now();
    let (admitted, suppressed) = LIMIT
        .get_or_init(|| Mutex::new(FailureLimit::new(now)))
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .admit(now);
    if suppressed != 0 {
        super::log_message(format_args!("[failed-sql] suppressed {suppressed} failure diagnostics during the previous rate-limit window"));
    }
    admitted
}

pub(crate) fn bounded_text(text: &str) -> Cow<'_, str> {
    if text.len() <= MAX_TEXT_BYTES {
        return Cow::Borrowed(text);
    }
    let mut end = MAX_TEXT_BYTES;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    Cow::Owned(format!("{} [truncated]", &text[..end]))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn failure_log_limit_bounds_distinct_errors_and_reports_suppression() {
        let now = Instant::now();
        let mut limit = FailureLimit::new(now);
        for _ in 0..MAX_FAILURES {
            assert_eq!(limit.admit(now), (true, 0));
        }
        for _ in 0..100_000 {
            assert_eq!(limit.admit(now), (false, 0));
        }
        assert_eq!(limit.admit(now + WINDOW), (true, 100_000));
        assert_eq!(limit.admit(now + WINDOW), (true, 0));
    }
    #[test]
    fn failure_log_text_limit_preserves_utf8_boundaries() {
        assert_eq!(bounded_text("small"), "small");
        let long = "界".repeat(5000);
        let bounded = bounded_text(&long);
        assert!(bounded.len() <= MAX_TEXT_BYTES + 12);
        assert!(bounded.ends_with(" [truncated]"));
    }
}
