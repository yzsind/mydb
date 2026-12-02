//! Shared counters follow prepared result cursors without materializing them.
use super::api::{QueryResponse, ResultChunk, ResultCursor, SqlWarnings};
use super::status_counters::{SessionCounter, SessionStatus};
use crate::types::{QueryError, Value};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};

#[derive(Debug, Default)]
pub(crate) struct PreparedCounters {
    pub rows_sent: AtomicU64,
    pub rows_affected: AtomicU64,
    pub rows_examined: AtomicU64,
    pub warnings: AtomicU64,
}
pub(crate) fn examined(status: Option<&Arc<SessionStatus>>) -> u64 {
    status.map_or(0, |status| {
        status.snapshot().value(SessionCounter::RowsRead)
    })
}
impl PreparedCounters {
    pub(crate) fn observe(
        self: &Arc<Self>,
        response: &mut QueryResponse,
        status: Option<Arc<SessionStatus>>,
    ) -> bool {
        let mut streamed = matches!(response, QueryResponse::StreamingResultSet(_));
        match response {
            QueryResponse::ResultSet(result) => {
                self.rows_sent
                    .fetch_add(result.rows.len() as u64, Ordering::Relaxed);
            }
            QueryResponse::SharedResultSet(result) => {
                self.rows_sent
                    .fetch_add(result.rows.len() as u64, Ordering::Relaxed);
            }
            QueryResponse::OkAffected { affected_rows } => {
                self.rows_affected
                    .fetch_add(*affected_rows, Ordering::Relaxed);
            }
            QueryResponse::StreamingResultSet(result) => {
                let inner = std::mem::replace(
                    &mut result.cursor,
                    Box::new(super::api::VecResultCursor::new(Vec::new())),
                );
                result.cursor = Box::new(CountCursor {
                    inner,
                    counts: Arc::clone(self),
                    status,
                    pending: 0,
                });
            }
            QueryResponse::MultiResult(results) => {
                for result in results {
                    streamed |= self.observe(result, status.clone());
                }
            }
            QueryResponse::Ok => {}
        }
        streamed
    }
}
#[derive(Debug)]
struct CountCursor {
    inner: Box<dyn ResultCursor>,
    counts: Arc<PreparedCounters>,
    status: Option<Arc<SessionStatus>>,
    pending: u64,
}
impl CountCursor {
    fn flush(&mut self) {
        if self.pending != 0 {
            self.counts
                .rows_sent
                .fetch_add(std::mem::take(&mut self.pending), Ordering::Relaxed);
        }
    }
    fn read_delta(&self, before: u64) {
        let delta = examined(self.status.as_ref()).saturating_sub(before);
        if delta != 0 {
            self.counts
                .rows_examined
                .fetch_add(delta, Ordering::Relaxed);
        }
    }
}
impl Drop for CountCursor {
    fn drop(&mut self) {
        self.flush();
    }
}
impl ResultCursor for CountCursor {
    fn external_http_io(&self) -> bool {
        self.inner.external_http_io()
    }
    fn external_io(&self) -> bool {
        self.inner.external_io()
    }
    fn external_batch_rows(&self) -> usize {
        self.inner.external_batch_rows()
    }
    fn next_row(&mut self) -> Result<Option<Vec<Value>>, QueryError> {
        let before = examined(self.status.as_ref());
        let result = self.inner.next_row();
        self.read_delta(before);
        if matches!(&result, Ok(Some(_))) {
            self.pending += 1;
        }
        if self.pending >= 256 || !matches!(&result, Ok(Some(_))) {
            self.flush();
        }
        result
    }
    fn next_chunk(&mut self) -> Result<Option<ResultChunk>, QueryError> {
        let before = examined(self.status.as_ref());
        let result = self.inner.next_chunk();
        self.read_delta(before);
        if let Ok(Some(chunk)) = &result {
            self.pending += chunk.rows() as u64;
        }
        self.flush();
        result
    }
    fn take_warnings(&mut self) -> SqlWarnings {
        let warnings = self.inner.take_warnings();
        self.counts.warnings.fetch_add(
            warnings.total_len().saturating_sub(warnings.error_count()) as u64,
            Ordering::Relaxed,
        );
        warnings
    }
}
