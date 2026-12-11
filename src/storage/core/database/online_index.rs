static ONLINE_INDEX_PREPARE_US: AtomicU64 = AtomicU64::new(0);
static ONLINE_INDEX_REPLAY_US: AtomicU64 = AtomicU64::new(0);
static ONLINE_INDEX_VALIDATION_US: AtomicU64 = AtomicU64::new(0);
static ONLINE_INDEX_PUBLISH_US: AtomicU64 = AtomicU64::new(0);
static ONLINE_INDEX_BARRIER_WAIT_US: AtomicU64 = AtomicU64::new(0);
static ONLINE_INDEX_TAIL_ENTRIES_PEAK: AtomicU64 = AtomicU64::new(0);
static ONLINE_INDEX_TAIL_BYTES_PEAK: AtomicU64 = AtomicU64::new(0);
static ONLINE_INDEX_LOG_BYTES_PEAK: AtomicU64 = AtomicU64::new(0);
static ONLINE_INDEX_WRITE_DRAIN_US: AtomicU64 = AtomicU64::new(0);

struct OnlineIndexTimer<'a>(&'a AtomicU64, Instant);
impl Drop for OnlineIndexTimer<'_> {
    fn drop(&mut self) {
        self.0.fetch_add(
            self.1.elapsed().as_micros().min(u64::MAX as u128) as u64,
            Ordering::Relaxed,
        );
    }
}

// Disjoint from the ordinary COPY job sequence; catalog version compatibility
// gates the interpretation of this existing DdlCommit payload.
const PRIMARY_PUBLICATION_JOB_TAG: u64 = 1 << 63;

/// The log contains physical key changes, including undo compensation. A
/// prepare barrier drains old writers before installation; a publish barrier
/// drains new writers before the final replay. Thus an unordered heap scan
/// followed by this ordered, idempotent log produces the final committed tree.
/// It is deliberately not durable: recovery discards BUILDING indexes.
#[derive(Debug)]
struct OnlineIndexBuildLog {
    state: parking_lot::Mutex<OnlineIndexBuildLogState>,
    data_dir: PathBuf,
}

#[derive(Debug)]
struct OnlineIndexBuildLogState {
    entries: Vec<IndexBatchEntry>,
    charge: crate::engine::executor::mem_budget::ControlledMemoryCharge,
    failed: bool,
    failure: Option<QueryError>,
    limit_bytes: usize,
    count: usize,
    bytes: usize,
    spool: Option<OnlineIndexLogSpool>,
    reader: Option<std::vec::IntoIter<IndexBatchEntry>>,
    read_count: usize,
}

const ONLINE_INDEX_LOG_MEMORY_BYTES: usize = 8 * 1024 * 1024;
const ONLINE_INDEX_LOG_BUFFER_BYTES: usize = 64 * 1024;
static ONLINE_INDEX_LOG_FILE_SEQUENCE: AtomicU64 = AtomicU64::new(0);

#[derive(Debug)]
struct OnlineIndexLogSpool {
    writer: Option<std::io::BufWriter<File>>,
    reader: Option<std::io::BufReader<File>>,
    max_key_bytes: usize,
    charge: crate::engine::executor::mem_budget::ControlledMemoryCharge,
}

impl OnlineIndexLogSpool {
    fn new(data_dir: &Path) -> Result<Self, QueryError> {
        use crate::engine::executor::mem_budget::{
            ControlledMemoryCategory, ControlledMemoryCharge,
        };
        let charge = ControlledMemoryCharge::try_new_optional(
            ControlledMemoryCategory::DdlOnlineLog,
            ONLINE_INDEX_LOG_BUFFER_BYTES,
        )
        .ok_or_else(OnlineIndexBuildLogState::memory_error)?;
        let sequence = ONLINE_INDEX_LOG_FILE_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let path = data_dir.join(format!(
            ".online-index-log-{}-{sequence}",
            std::process::id()
        ));
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .map_err(io_err)?;
        // BUILDING indexes are discarded during recovery. Unlink their scratch
        // log immediately so cancellation and crashes cannot leak spill files.
        fs::remove_file(path).map_err(io_err)?;
        Ok(Self {
            writer: Some(std::io::BufWriter::with_capacity(
                ONLINE_INDEX_LOG_BUFFER_BYTES,
                file,
            )),
            reader: None,
            max_key_bytes: 0,
            charge,
        })
    }

    fn record(&mut self, entry: &IndexBatchEntry) -> Result<(), QueryError> {
        use crate::engine::executor::mem_budget::{
            ControlledMemoryCategory, ControlledMemoryCharge,
        };
        let length = encoded_index_key_len(&entry.key)?;
        let frame_length = u32::try_from(length).map_err(|_| {
            error(
                crate::error::catalog::ER_TOO_BIG_ROWSIZE,
                "online index log key is too large",
            )
        })?;
        let _charge = ControlledMemoryCharge::try_new_optional(
            ControlledMemoryCategory::DdlOnlineLog,
            length,
        )
        .ok_or_else(OnlineIndexBuildLogState::memory_error)?;
        let mut encoded = Vec::new();
        encoded
            .try_reserve_exact(length)
            .map_err(|_| OnlineIndexBuildLogState::memory_error())?;
        encode_index_key_into(&entry.key, &mut encoded)?;
        let mut header = [0u8; 11];
        header[..4].copy_from_slice(&frame_length.to_le_bytes());
        header[4] = entry.kind as u8;
        header[5..9].copy_from_slice(&entry.row_id.page_id.to_le_bytes());
        header[9..].copy_from_slice(&entry.row_id.slot_id.to_le_bytes());
        let writer = self.writer.as_mut().expect("capture precedes replay");
        writer.write_all(&header).map_err(io_err)?;
        writer.write_all(&encoded).map_err(io_err)?;
        self.max_key_bytes = self.max_key_bytes.max(length);
        Ok(())
    }

    fn next(
        &mut self,
    ) -> Result<
        (
            IndexBatchEntry,
            crate::engine::executor::mem_budget::ControlledMemoryCharge,
        ),
        QueryError,
    > {
        use crate::engine::executor::mem_budget::{
            ControlledMemoryCategory, ControlledMemoryCharge,
        };
        if let Some(writer) = self.writer.take() {
            // Rotation detached this batch from the capture latch. Flush and
            // read outside that latch; the next generation already admits DML.
            let mut file = writer.into_inner().map_err(|e| io_err(e.into_error()))?;
            file.seek(SeekFrom::Start(0)).map_err(io_err)?;
            self.reader = Some(std::io::BufReader::with_capacity(
                ONLINE_INDEX_LOG_BUFFER_BYTES,
                file,
            ));
        }
        let reader = self.reader.as_mut().unwrap();
        let mut header = [0u8; 11];
        reader.read_exact(&mut header).map_err(io_err)?;
        let length = u32::from_le_bytes(header[..4].try_into().unwrap()) as usize;
        if length < 4 || length > self.max_key_bytes {
            return Err(error(
                crate::error::catalog::ER_GET_ERRNO,
                "corrupt online index change log frame",
            ));
        }
        let kind = match header[4] {
            1 => WalIndexOpKind::Insert,
            2 => WalIndexOpKind::Delete,
            _ => {
                return Err(error(
                    crate::error::catalog::ER_GET_ERRNO,
                    "corrupt online index change log operation",
                ))
            }
        };
        let mut prefix = [0u8; 4];
        reader.read_exact(&mut prefix).map_err(io_err)?;
        let parts = u32::from_le_bytes(prefix) as usize;
        if parts > length - 4 {
            return Err(error(
                crate::error::catalog::ER_GET_ERRNO,
                "corrupt online index change log key",
            ));
        }
        let bytes = length
            .saturating_mul(2)
            .saturating_add(parts.saturating_mul(std::mem::size_of::<KeyPart>()));
        let charge =
            ControlledMemoryCharge::try_new(ControlledMemoryCategory::DdlOnlineLog, bytes)?;
        let mut encoded = Vec::new();
        encoded
            .try_reserve_exact(length)
            .map_err(|_| OnlineIndexBuildLogState::memory_error())?;
        encoded.resize(length, 0);
        encoded[..4].copy_from_slice(&prefix);
        reader.read_exact(&mut encoded[4..]).map_err(io_err)?;
        let mut offset = 0;
        let key = decode_index_key_from(&encoded, &mut offset)?;
        if offset != length {
            return Err(error(
                crate::error::catalog::ER_GET_ERRNO,
                "trailing online index change log key bytes",
            ));
        }
        Ok((
            IndexBatchEntry {
                kind,
                key,
                row_id: RowId::new(
                    u32::from_le_bytes(header[5..9].try_into().unwrap()),
                    u16::from_le_bytes(header[9..].try_into().unwrap()),
                ),
            },
            charge,
        ))
    }
}

struct OnlineIndexLogChunk {
    entries: Vec<IndexBatchEntry>,
    _charge: crate::engine::executor::mem_budget::ControlledMemoryCharge,
}

fn coalesce_online_index_entries(entries: &mut Vec<IndexBatchEntry>) {
    if entries.len() < 2 { return; }
    // Every physical (key, row) is an idempotent set member. Its last operation
    // determines the final state, even for rollback compensation. Keep the
    // relative order of retained operations. Cancelling opposite pairs alone
    // would be wrong when an INSERT was already present in the baseline.
    let Some(_charge) = crate::engine::executor::mem_budget::ControlledMemoryCharge::try_new_optional(
        crate::engine::executor::mem_budget::ControlledMemoryCategory::DdlOnlineLog,
        entries.len().saturating_mul(64),
    ) else { return; };
    let mut seen = HashSet::new();
    let mut keep = Vec::new();
    if seen.try_reserve(entries.len()).is_err() || keep.try_reserve_exact(entries.len()).is_err() { return; }
    keep.resize(entries.len(), false);
    for (position, entry) in entries.iter().enumerate().rev() {
        // Collation equality can hide different covering payloads. Preserve
        // their complete ordered history, including case/accent replacements.
        keep[position] = entry.key.0.iter().any(|part| matches!(part, KeyPart::CollatedString { .. } | KeyPart::Param { .. } | KeyPart::Statement { .. }))
            || seen.insert((&entry.key, entry.row_id));
    }
    drop(seen);
    let mut position = 0;
    entries.retain(|_| {
        let retained = keep[position];
        position += 1;
        retained
    });
}

fn online_index_entry_payload_bytes(entry: &IndexBatchEntry) -> usize {
    entry
        .key
        .0
        .iter()
        .map(key_part_payload_capacity)
        .sum::<usize>()
        + if entry.key.0.spilled() {
            entry.key.0.capacity() * std::mem::size_of::<KeyPart>()
        } else {
            0
        }
}

impl OnlineIndexBuildLogState {
    fn memory_error() -> QueryError {
        error(
            crate::error::catalog::ER_OUTOFMEMORY,
            "online index change log could not reserve memory",
        )
    }

    fn new() -> Self {
        use crate::engine::executor::mem_budget::{
            ControlledMemoryCategory, ControlledMemoryCharge,
        };
        Self {
            entries: Vec::new(),
            charge: ControlledMemoryCharge::try_new(ControlledMemoryCategory::DdlOnlineLog, 0)
                .expect("zero byte charge"),
            failed: false,
            failure: None,
            limit_bytes: 64 * 1024 * 1024,
            count: 0,
            bytes: 0,
            spool: None,
            reader: None,
            read_count: 0,
        }
    }

    fn resident_bytes(&self) -> usize {
        self.charge.bytes() + self.spool.as_ref().map_or(0, |spool| spool.charge.bytes())
    }

    fn spill(&mut self, data_dir: &Path) -> Result<(), QueryError> {
        ONLINE_INDEX_LOG_BYTES_PEAK.fetch_max(self.resident_bytes() as u64, Ordering::Relaxed);
        self.spool = Some(OnlineIndexLogSpool::new(data_dir)?);
        let entries = std::mem::take(&mut self.entries);
        let _charge = self.charge.split(self.charge.bytes());
        for entry in entries {
            self.spool.as_mut().unwrap().record(&entry)?;
        }
        Ok(())
    }

    fn record(&mut self, entry: IndexBatchEntry, data_dir: &Path) -> Result<(), QueryError> {
        if self.limit_bytes == 0 {
            return Err(Self::memory_error());
        }
        let payload = online_index_entry_payload_bytes(&entry);
        let logical_bytes = payload.saturating_add(std::mem::size_of::<IndexBatchEntry>());
        if self.spool.is_none() {
            let growth = if self.entries.len() == self.entries.capacity() {
                self.entries.capacity().max(64) * std::mem::size_of::<IndexBatchEntry>()
            } else {
                0
            };
            let bytes = payload.saturating_add(growth);
            if self.charge.bytes().saturating_add(bytes)
                > self.limit_bytes.min(ONLINE_INDEX_LOG_MEMORY_BYTES)
                || !self.charge.try_grow_optional(bytes)
            {
                self.spill(data_dir)?;
            } else if growth != 0 {
                let extra = self.entries.capacity().max(64);
                if self.entries.try_reserve_exact(extra).is_err() {
                    self.charge.shrink(bytes);
                    self.spill(data_dir)?;
                }
            }
        }
        if let Some(spool) = &mut self.spool {
            spool.record(&entry)?;
        } else {
            self.entries.push(entry);
        }
        self.count += 1;
        self.bytes = self.bytes.saturating_add(logical_bytes);
        Ok(())
    }

    #[cfg(test)]
    fn next_chunk(&mut self) -> Result<Option<OnlineIndexLogChunk>, QueryError> {
        self.next_chunk_bounded(4096)
    }

    fn next_chunk_bounded(&mut self, limit: usize) -> Result<Option<OnlineIndexLogChunk>, QueryError> {
        use crate::engine::executor::mem_budget::{ControlledMemoryCategory, ControlledMemoryCharge};
        let count = (self.count - self.read_count).min(limit);
        if count == 0 {
            return Ok(None);
        }
        let vector_bytes = count * std::mem::size_of::<IndexBatchEntry>();
        let mut charge =
            ControlledMemoryCharge::try_new(ControlledMemoryCategory::DdlOnlineLog, vector_bytes)?;
        let mut entries = Vec::new();
        entries
            .try_reserve_exact(count)
            .map_err(|_| Self::memory_error())?;
        if self.spool.is_none() && self.reader.is_none() {
            self.reader = Some(std::mem::take(&mut self.entries).into_iter());
        }
        for _ in 0..count {
            let entry = if let Some(spool) = &mut self.spool {
                let (entry, mut entry_charge) = spool.next()?;
                charge.absorb(&mut entry_charge);
                entry
            } else {
                self.reader
                    .as_mut()
                    .unwrap()
                    .next()
                    .expect("captured count")
            };
            entries.push(entry);
            self.read_count += 1;
            if charge.bytes().saturating_sub(vector_bytes) >= 1024 * 1024 {
                break;
            }
        }
        Ok(Some(OnlineIndexLogChunk {
            entries,
            _charge: charge,
        }))
    }
}

impl OnlineIndexBuildLog {
    fn new(data_dir: &Path) -> Self {
        Self {
            state: parking_lot::Mutex::new(OnlineIndexBuildLogState::new()),
            data_dir: data_dir.to_owned(),
        }
    }

    fn record(&self, entries: impl IntoIterator<Item = IndexBatchEntry>) {
        let mut state = self.state.lock();
        if state.failed {
            return;
        }
        for entry in entries {
            // A capture I/O/resource failure cancels the candidate, never DML.
            if let Err(err) = state.record(entry, &self.data_dir) {
                state.failed = true;
                state.failure = Some(err);
                return;
            }
        }
    }

    fn take(&self) -> Result<OnlineIndexBuildLogState, QueryError> {
        let mut state = self.state.lock();
        ONLINE_INDEX_LOG_BYTES_PEAK.fetch_max(state.resident_bytes() as u64, Ordering::Relaxed);
        if state.failed {
            return Err(state
                .failure
                .clone()
                .unwrap_or_else(OnlineIndexBuildLogState::memory_error));
        }
        let mut empty = OnlineIndexBuildLogState::new();
        empty.limit_bytes = state.limit_bytes;
        Ok(std::mem::replace(&mut *state, empty))
    }
}

#[cfg(test)]
mod online_index_log_spill_tests {
    use super::*;

    fn entry(n: u32) -> IndexBatchEntry {
        IndexBatchEntry {
            kind: if n % 3 == 0 {
                WalIndexOpKind::Delete
            } else {
                WalIndexOpKind::Insert
            },
            row_id: RowId::new(n, n as u16),
            key: IndexKey::from(vec![
                KeyPart::Null,
                KeyPart::Int(i64::MIN),
                KeyPart::UInt(u64::MAX),
                KeyPart::Float32(u32::MAX),
                KeyPart::Float64(u64::MAX),
                KeyPart::Decimal {
                    value: i128::MIN,
                    scale: 38,
                },
                KeyPart::DecimalWide {
                    value: num_bigint::BigInt::from(10u32).pow(60),
                    scale: 30,
                },
                KeyPart::Bytes(vec![0, 255, 0]),
                KeyPart::String("a\0中文".into()),
                KeyPart::CollatedString {
                    collation_id: 45,
                    value: "É\0a".into(),
                },
                KeyPart::Date(i32::MIN),
                KeyPart::Time(i64::MIN),
                KeyPart::DateTime(i64::MAX),
                KeyPart::Year(255),
                KeyPart::Int(i64::from(n)),
            ]),
        }
    }

    #[test]
    fn online_index_replay_coalescing_matches_set_oracle_for_every_short_history() {
        let mut identity = [entry(1), entry(1)];
        for item in &mut identity {
            item.key.0.retain(|part| !matches!(part, KeyPart::CollatedString { .. }));
        }
        identity[1].row_id = RowId::new(2, 3);
        for encoded in 0..4096u32 {
            let mut operations = Vec::new();
            let mut remaining = encoded;
            for _ in 0..6 {
                let choice = remaining & 3;
                remaining >>= 2;
                let mut operation = identity[(choice >> 1) as usize].clone();
                operation.kind = if choice & 1 == 0 { WalIndexOpKind::Insert } else { WalIndexOpKind::Delete };
                operations.push(operation);
            }
            let mut coalesced = operations.clone();
            coalesce_online_index_entries(&mut coalesced);
            assert!(coalesced.len() <= 2);
            for initial in 0..4 {
                let mut expected = HashSet::new();
                for (position, item) in identity.iter().enumerate() {
                    if initial & (1 << position) != 0 { expected.insert((item.key.clone(), item.row_id)); }
                }
                let mut actual = expected.clone();
                for (state, log) in [(&mut expected, &operations), (&mut actual, &coalesced)] {
                    for operation in log {
                        let item = (operation.key.clone(), operation.row_id);
                        match operation.kind {
                            WalIndexOpKind::Insert => { state.insert(item); }
                            WalIndexOpKind::Delete => { state.remove(&item); }
                        }
                    }
                }
                assert_eq!(actual, expected, "history={encoded}, initial={initial}");
            }
            let last_positions = coalesced.iter().map(|operation| operations.iter().rposition(|candidate| candidate.row_id == operation.row_id && candidate.key == operation.key).unwrap()).collect::<Vec<_>>();
            assert!(last_positions.windows(2).all(|pair| pair[0] < pair[1]));
        }
        // Physical keys remain independent even when their row identity matches.
        let mut different_keys = vec![entry(1), entry(2)];
        different_keys[1].row_id = different_keys[0].row_id;
        coalesce_online_index_entries(&mut different_keys);
        assert_eq!(different_keys.len(), 2);
        let mut covering = ["é", "E", "e "].into_iter().flat_map(|value| {
            [WalIndexOpKind::Delete, WalIndexOpKind::Insert].into_iter().map(move |kind| IndexBatchEntry {
                kind, row_id: RowId::new(9, 0),
                key: IndexKey::from(vec![KeyPart::CollatedString { collation_id: 45, value: if kind == WalIndexOpKind::Delete { "e".into() } else { value.into() } }, KeyPart::Int(7)]),
            })
        }).collect::<Vec<_>>();
        let expected = covering.iter().map(|e| (e.kind, format!("{:?}", e.key))).collect::<Vec<_>>();
        coalesce_online_index_entries(&mut covering);
        assert_eq!(covering.iter().map(|e| (e.kind, format!("{:?}", e.key))).collect::<Vec<_>>(), expected);
    }

    #[test]
    fn online_index_log_spill_preserves_keys_order_and_capture_rotation() {
        let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
        let log = OnlineIndexBuildLog::new(dir.path());
        log.state.lock().limit_bytes = 4096;
        log.record((0..6000).map(entry));
        let mut first = log.take().unwrap();
        assert!(first.spool.is_some());
        assert!(first.resident_bytes() <= ONLINE_INDEX_LOG_BUFFER_BYTES);
        assert_eq!(first.count, 6000);
        log.record((6000..7000).map(entry));
        let mut next = 0;
        while let Some(chunk) = first.next_chunk().unwrap() {
            for actual in chunk.entries {
                let expected = entry(next);
                assert_eq!(actual.kind, expected.kind);
                assert_eq!(actual.key, expected.key);
                assert_eq!(actual.row_id, expected.row_id);
                next += 1;
            }
        }
        assert_eq!(next, 6000);
        let mut second = log.take().unwrap();
        while let Some(chunk) = second.next_chunk().unwrap() {
            for actual in chunk.entries {
                let expected = entry(next);
                assert_eq!(actual.kind, expected.kind);
                assert_eq!(actual.key, expected.key);
                assert_eq!(actual.row_id, expected.row_id);
                next += 1;
            }
        }
        assert_eq!(next, 7000);
        assert_eq!(log.take().unwrap().count, 0);
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    #[test]
    fn online_index_log_spill_reports_io_failure_and_truncated_frames() {
        let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
        let absent = OnlineIndexBuildLog::new(&dir.path().join("absent"));
        absent.state.lock().limit_bytes = 1;
        absent.record([entry(1)]);
        assert!(absent.take().is_err());
        let log = OnlineIndexBuildLog::new(dir.path());
        log.state.lock().limit_bytes = 1;
        log.record([entry(1)]);
        let mut batch = log.take().unwrap();
        let writer = batch.spool.as_mut().unwrap().writer.as_mut().unwrap();
        writer.flush().unwrap();
        writer.get_mut().set_len(3).unwrap();
        assert!(batch.next_chunk().is_err());
    }
}

/// How long a non-exclusive online-index barrier waits without queueing ahead
/// of new DML before it fences new writers to let in-flight statements drain.
const ONLINE_INDEX_BARRIER_UNFENCED_GRACE: Duration = Duration::from_millis(50);

struct OnlineIndexTarget {
    table: TableSchema,
    index: IndexSchema,
    log: Arc<OnlineIndexBuildLog>,
    // Prevent cache eviction until the captured handle is replaced at publish.
    _capture: IndexHandle,
    file: Option<IndexFile>,
    validation_initialized: bool,
    null_key_groups: u64,
    duplicate_key_groups: u64,
}

#[derive(Debug)]
struct PinnedOnlineIndexDescriptor {
    schema: Arc<TableSchema>,
    _charge: crate::engine::executor::mem_budget::ControlledMemoryCharge,
}

struct OnlineIndexDescriptorGuard<'a> {
    db: &'a Database,
    table_id: u64,
}
impl Drop for OnlineIndexDescriptorGuard<'_> {
    fn drop(&mut self) {
        self.db
            .catalog
            .online_pinned_ids
            .write()
            .remove(&self.table_id);
        self.db
            .online_index_descriptors
            .write()
            .remove(&self.table_id);
    }
}

struct OnlineIndexMdlGuard<'a> {
    db: &'a Database,
    owner: u64,
}

// Retain the read admission fence across writable final-tail retries. Without
// this, each retry admits new long readers while writers replenish the tail,
// so a short publication budget may never converge. No data lock is retained.
struct OnlineReaderDrainGuard<'a> {
    db: &'a Database,
    owner: u64,
    key: MdlObjectKey,
}
impl Drop for OnlineReaderDrainGuard<'_> {
    fn drop(&mut self) {
        if self.db.mdl.clear_reader_drain(self.owner, &self.key) {
            self.db.notify_non_row_lock_waiters();
        }
    }
}

/// Cooperative budget for a complete write-admission fence, including its
/// drain wait, replay and flushes. Expiry aborts the private build before
/// publication; synchronous storage operations are checked on both sides.
const ONLINE_INDEX_CUTOVER_BUDGET: Duration = Duration::from_millis(100);

#[cfg(test)]
pub(crate) mod online_index_cutover_test_hook {
    thread_local! {
        pub(crate) static BEFORE_BARRIER: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
        pub(crate) static AFTER_REPLAY_CHUNK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
    }
}


struct OnlineIndexCutoverBudget {
    started: std::cell::Cell<Option<Instant>>,
}

impl OnlineIndexCutoverBudget {
    fn new() -> Self { Self { started: std::cell::Cell::new(None) } }
    fn start(&self) { if self.started.get().is_none() { self.started.set(Some(Instant::now())); } }
    fn deadline(&self) -> Instant {
        self.started.get().expect("cutover admission is fenced") + ONLINE_INDEX_CUTOVER_BUDGET
    }
    fn check(&self) -> Result<(), QueryError> {
        if self.started.get().is_some_and(|started| started.elapsed() >= ONLINE_INDEX_CUTOVER_BUDGET) {
            return Err(error(crate::error::catalog::ER_LOCK_WAIT_TIMEOUT,
                "online index build exceeded its write-pause time budget"));
        }
        Ok(())
    }
    fn reopened(&self) {
        if let Some(started) = self.started.take() {
            ONLINE_INDEX_WRITE_DRAIN_US.fetch_add(
                started.elapsed().as_micros().min(u64::MAX as u128) as u64, Ordering::Relaxed,
            );
        }
    }
}

impl Drop for OnlineIndexCutoverBudget {
    fn drop(&mut self) { self.reopened(); }
}

/// Keep raw storage writers out as well as SQL writers, until the executor
/// has either durably published the candidate or restored its schema snapshot.
struct ReadCompatibleDefinitionGuard<'a> {
    descriptor: OnlineIndexDescriptorGuard<'a>,
    _txn: OnlineIndexTxnGuard<'a>,
    key: String,
}

impl Drop for ReadCompatibleDefinitionGuard<'_> {
    fn drop(&mut self) {
        let db = self.descriptor.db;
        let current = db
            .catalog_read()
            .ok()
            .and_then(|catalog| catalog.tables.get(&self.key).cloned());
        if let Some(table) = current {
            for id in table.storage_ids().into_iter().chain([table.id]) {
                db.table_locks_sharded
                    .set_schema_floor(id, table.schema_version);
            }
        }
        // Fields drop after this body, so the version fence is installed
        // before the data S locks are released. An aborted ALTER fences only
        // the restored version, never the rejected candidate's version.
    }
}

impl Drop for OnlineIndexMdlGuard<'_> {
    fn drop(&mut self) {
        self.db
            .release_mdl_duration(self.owner, MdlDuration::Transaction);
    }
}

type OnlineIndexTxnGuard<'a> = RollbackTxnGuard<'a>;

impl Database {
    #[cfg(test)]
    pub(crate) fn insert_bound_primary_test_row(
        &self,
        txn: TxnView,
        table: &TableSchema,
        values: Vec<Value>,
    ) -> Result<RowId, QueryError> {
        self.insert_row_in_table(txn, table, values)
    }
    #[cfg(test)]
    pub(crate) fn install_online_index_validation_test_hook(&self) -> Arc<DdlBackfillTestHook> {
        let hook = Arc::new(DdlBackfillTestHook::new());
        *self.online_index_validation_test_hook.lock().unwrap() = Some(hook.clone());
        hook
    }

    #[cfg(test)]
    pub(crate) fn force_cold_online_descriptor_for_test(&self, name: &str) {
        let table = self.table(name).unwrap();
        self.catalog.write().unwrap().tables.insert(
            table.qualified_name(),
            CatalogManager::object_header(&table),
        );
    }
    pub(crate) fn primary_definition_changed_since(&self, txn: TxnView) -> bool {
        !txn.dirty_read
            && txn.snapshot_scn < self.primary_definition_highwater.load(Ordering::Acquire)
    }

    pub(crate) fn read_definition_changed_since(&self, txn: TxnView) -> bool {
        !txn.dirty_read && txn.snapshot_scn < self.read_definition_highwater.load(Ordering::Acquire)
    }

    pub(crate) fn check_index_read_view(
        &self,
        table: &TableSchema,
        index: &IndexSchema,
        txn: TxnView,
    ) -> Result<(), QueryError> {
        self.check_primary_read_view(table, txn)?;
        if !txn.dirty_read && txn.snapshot_scn < index.readable_from_scn {
            return Err(error(
                crate::error::catalog::ER_TABLE_DEF_CHANGED,
                "index does not cover this read snapshot; replan using a snapshot-compatible access path",
            ));
        }
        Ok(())
    }

    pub(crate) fn check_primary_read_view(
        &self,
        table: &TableSchema,
        txn: TxnView,
    ) -> Result<(), QueryError> {
        if !txn.dirty_read
            && table.row_generation_txn_id != 0
            && !self.row_version_visible(RowHeader::visible(table.row_generation_txn_id), txn)?
        {
            return Err(error(
                crate::error::catalog::ER_TABLE_DEF_CHANGED,
                "table row generation changed after this read view; retry the transaction",
            ));
        }
        if !txn.dirty_read && txn.snapshot_scn < table.primary_definition_scn {
            return Err(error(
                crate::error::catalog::ER_TABLE_DEF_CHANGED,
                "primary key definition changed after this read view; retry the transaction",
            ));
        }
        Ok(())
    }
    pub(crate) fn pin_read_compatible_ddl_definition(
        &self,
        schema: &TableSchema,
    ) -> Result<impl Drop + '_, QueryError> {
        let txn = self.begin_read_only_txn()?;
        let txn_guard = OnlineIndexTxnGuard {
            db: self,
            txn_id: txn.txn_id,
        };
        let mut ids = schema.storage_ids();
        ids.push(schema.id);
        ids.sort_unstable();
        ids.dedup();
        for id in ids {
            self.acquire_table_shared(txn.txn_id, id)?;
        }
        self.pin_online_index_descriptor(schema)?;
        Ok(ReadCompatibleDefinitionGuard {
            descriptor: OnlineIndexDescriptorGuard {
                db: self,
                table_id: schema.id,
            },
            _txn: txn_guard,
            key: schema.qualified_name(),
        })
    }

    fn pin_online_index_descriptor(&self, schema: &TableSchema) -> Result<(), QueryError> {
        let charge = crate::engine::executor::mem_budget::ControlledMemoryCharge::try_new(
            crate::engine::executor::mem_budget::ControlledMemoryCategory::SystemMetadata,
            CatalogManager::descriptor_bytes(schema),
        )?;
        self.online_index_descriptors.write().insert(
            schema.id,
            PinnedOnlineIndexDescriptor {
                schema: Arc::new(schema.clone()),
                _charge: charge,
            },
        );
        self.catalog.online_pinned_ids.write().insert(schema.id);
        self.catalog_write()?.tables.insert(
            table_key(&schema.database, &schema.name),
            Arc::new(schema.clone()),
        );
        Ok(())
    }

    fn sync_online_index_descriptor(&self, table_id: u64) -> Result<(), QueryError> {
        if !self.online_index_descriptors.read().contains_key(&table_id) {
            return Ok(());
        }
        let key = self.catalog.table_key_by_id(table_id).ok_or_else(|| {
            error(
                crate::error::catalog::ER_NO_SUCH_TABLE,
                "online index source disappeared",
            )
        })?;
        let schema = self
            .catalog_read()?
            .tables
            .get(&key)
            .cloned()
            .ok_or_else(|| {
                error(
                    crate::error::catalog::ER_NO_SUCH_TABLE,
                    "online index source disappeared",
                )
            })?;
        self.pin_online_index_descriptor(&schema)
    }
    #[cfg(test)]
    pub(crate) fn install_online_index_replay_test_hook(&self) -> Arc<DdlBackfillTestHook> {
        let hook = Arc::new(DdlBackfillTestHook::new());
        *self.online_index_replay_test_hook.lock().unwrap() = Some(hook.clone());
        hook
    }

    pub(crate) fn online_index_type_supported(kind: &str) -> bool {
        kind.eq_ignore_ascii_case("BTREE")
            || kind.eq_ignore_ascii_case("FULLTEXT")
            || kind.eq_ignore_ascii_case("SPATIAL")
            || kind.eq_ignore_ascii_case("HNSW")
            || kind.eq_ignore_ascii_case("VECTOR")
            || kind.eq_ignore_ascii_case("IVF")
    }

    pub(crate) fn add_indexes_for_sql(
        self: &Arc<Self>,
        table: &str,
        indexes: Vec<IndexSchema>,
        options: IndexBuildOptions,
        owner: u64,
        online_allowed: bool,
    ) -> Result<(), QueryError> {
        if indexes
            .iter()
            .all(|i| Self::online_index_type_supported(&i.index_type))
        {
            // Shared builds use the same private target and short barriers,
            // with a shared data lock during scanning. The offline builder's
            // table-X lock would silently violate LOCK=SHARED for readers.
            self.add_indexes_online(table, indexes, options, owner, online_allowed)
        } else {
            self.add_indexes_with_async_options(table, indexes, options)
        }
    }

    /// SQL calls this only after implicit commit, holding statement SU MDL.
    /// Transaction-duration MDL is therefore free for the two short barriers.
    pub(crate) fn add_indexes_online(
        &self,
        table_name: &str,
        indexes: Vec<IndexSchema>,
        options: IndexBuildOptions,
        owner: u64,
        allow_dml: bool,
    ) -> Result<(), QueryError> {
        self.build_indexes_online(table_name, indexes, options, owner, allow_dml, None)
    }

    pub(crate) fn replace_index_scope_online(
        &self,
        table_name: &str,
        old_name: &str,
        index: IndexSchema,
        options: IndexBuildOptions,
        owner: u64,
        allow_dml: bool,
    ) -> Result<(), QueryError> {
        let source = self.table(table_name)?;
        let old = source.iter_public_indexes().find(|old| old.name.eq_ignore_ascii_case(old_name))
            .ok_or_else(|| error(crate::error::catalog::ER_CANT_DROP_FIELD_OR_KEY, format!("index '{old_name}' does not exist")))?;
        if !source.is_partitioned() || old.is_global() == index.is_global() || old.primary != index.primary
            || !old.index_type.eq_ignore_ascii_case("BTREE") || !index.index_type.eq_ignore_ascii_case("BTREE")
        {
            return Err(error(crate::error::catalog::ER_NOT_SUPPORTED_YET, "scope replacement requires compatible BTREE index kinds on a partitioned table"));
        }
        validate_mysql_identifier(&index.name)?;
        if !index.primary && index.name.eq_ignore_ascii_case("PRIMARY") {
            return Err(error(crate::error::catalog::ER_WRONG_NAME_FOR_INDEX, "Incorrect index name 'PRIMARY'"));
        }
        if source.indexes.iter().any(|other| other.index_id != old.index_id && other.name.eq_ignore_ascii_case(&index.name)) {
            return Err(error(crate::error::catalog::ER_DUP_KEYNAME, format!("duplicate index '{}'", index.name)));
        }
        self.fk_reject_index_drop(&source, &old.name)?;
        if let Some(auto) = source.auto_increment_column_index() {
            let name = &source.columns[auto].name;
            if !source.iter_public_indexes().filter(|other| other.index_id != old.index_id)
                .chain(std::iter::once(&index)).any(|candidate| candidate.columns.first().is_some_and(|column| column.eq_ignore_ascii_case(name)))
            {
                return Err(error(crate::error::catalog::ER_WRONG_AUTO_KEY, "AUTO_INCREMENT column must remain indexed"));
            }
        }
        self.build_indexes_online(table_name, vec![index.clone()], options, owner, allow_dml,
            Some((old.clone(), index.name)))
    }

    pub(crate) fn repair_global_indexes_online(
        &self,
        table_name: &str,
        owner: u64,
    ) -> Result<(), QueryError> {
        self.acquire_alter_execution_mdl(
            owner, table_name, MdlLockType::SharedUpgradable, self.config.lock_wait,
        )?;
        let source = self.table(table_name)?;
        let options = IndexBuildOptions::from_environment();
        for old in source.iter_public_indexes().filter(|index| index.is_global()) {
            let mut replacement = old.clone();
            let generation = self.catalog_write()?.allocate_table_id()?;
            self.ensure_table_id_highwater(self.current_next_table_id()?)?;
            replacement.global.as_mut().unwrap().file_generation = generation;
            self.build_indexes_online(
                table_name, vec![replacement], options, owner, true,
                Some((old.clone(), old.name.clone())),
            )?;
        }
        Ok(())
    }

    fn build_indexes_online(
        &self,
        table_name: &str,
        mut indexes: Vec<IndexSchema>,
        options: IndexBuildOptions,
        owner: u64,
        allow_dml: bool,
        replacement: Option<(IndexSchema, String)>,
    ) -> Result<(), QueryError> {
        if indexes.is_empty() {
            return Ok(());
        }
        if indexes
            .iter()
            .any(|i| !Self::online_index_type_supported(&i.index_type))
        {
            return Err(error(
                crate::error::catalog::ER_NOT_SUPPORTED_YET,
                "online index build requires BTREE, FULLTEXT, SPATIAL, HNSW or IVF indexes",
            ));
        }
        let has_global_indexes = indexes.iter().any(IndexSchema::is_global);
        let _capture = self.guard_global_index_publication(has_global_indexes)?;
        let source = self.table(table_name)?;
        if !allow_dml {
            // Retain both DDL ownership (SU) and writer exclusion (SNW) for
            // LOCK=SHARED builds. A table S lock alone lets SQL writers hold
            // SW MDL while waiting for us, creating a publication lock cycle.
            self.acquire_alter_execution_mdl(
                owner,
                table_name,
                MdlLockType::SharedNoWrite,
                self.config.lock_wait,
            )?;
        }
        // Index addition preserves heap slots/encoding, including a primary
        // key. Read-side snapshot fences hide newly established key and NOT
        // NULL facts until the reader's snapshot is covered by publication.
        let read_compatible = replacement.is_none();
        let barrier_mode = if read_compatible { MdlLockType::SharedNoWrite } else { MdlLockType::Exclusive };
        let mut lock_ids = source.storage_ids();
        lock_ids.push(source.id);
        lock_ids.sort_unstable();
        lock_ids.dedup();
        let _barrier_guard = OnlineIndexMdlGuard { db: self, owner };
        self.online_index_barrier_mode(&source, owner, false, barrier_mode)?;
        let prepare_timer = OnlineIndexTimer(&ONLINE_INDEX_PREPARE_US, Instant::now());
        // Vector candidates journal their tail and Public metadata in this
        // transaction. A read-only slot would skip CommitTxn WAL entirely.
        let ddl_txn = if indexes.iter().any(IndexSchema::is_vector) {
            self.begin_txn()?
        } else {
            self.begin_read_only_txn()?
        };
        let _txn_guard = OnlineIndexTxnGuard {
            db: self,
            txn_id: ddl_txn.txn_id,
        };
        if let Some(index) = indexes.first_mut().filter(|index| replacement.is_some() && !index.primary) {
            let mut ordinal = 0;
            loop {
                let name = format!("__wb_scope_{}_{ordinal}", ddl_txn.txn_id);
                if !source.indexes.iter().any(|current| current.name.eq_ignore_ascii_case(&name)) {
                    index.name = name;
                    break;
                }
                ordinal += 1;
            }
        }
        let _descriptor_guard = OnlineIndexDescriptorGuard {
            db: self,
            table_id: source.id,
        };
        let mut prepared_version = source.schema_version;
        let mut names = Vec::new();
        let mut targets = Vec::new();
        let mut vector_builds = Vec::new();
        let mut vector_wal = None;
        let key = table_key(&source.database, &source.name);
        let mut publication_started = false;
        let mut duplicate_target = None;
        let mut retired_indexes = Vec::new();
        let subjects = indexes
            .iter()
            .map(|index| index.name.as_str())
            .collect::<Vec<_>>()
            .join(",");
        let job = self.register_ddl_job_with_subject(&source, "INDEX", false, subjects);
        let _global_wal = has_global_indexes.then(|| self.pin_global_index_build_wal(job.job_id));
        Self::set_alter_copy_job_total(&job, self.index_build_row_count_hint(&source) as u64);
        let _job_cancel_scope = crate::engine::cancel::enter(job.cancel_token.clone());
        Self::set_alter_copy_job_state(&job, "INDEX_BUILD");
        let mut result: Result<(), QueryError> = (|| {
            let prepared = (|| {
                self.try_online_index_data_barrier_mode(
                    ddl_txn.txn_id,
                    &lock_ids,
                    read_compatible,
                )?;
                self.pin_online_index_descriptor(&source)?;
                for index in indexes {
                    let (_, table, name) =
                        self.prepare_index_build(table_name, index, Some(ddl_txn.txn_id), true, true,
                            replacement.as_ref().map(|(old, _)| old.index_id))?;
                    names.push(name.clone());
                    let mut index = table
                        .indexes
                        .iter()
                        .find(|i| i.name == name)
                        .unwrap()
                        .clone();
                    if table
                        .pending_primary_key
                        .as_ref()
                        .is_some_and(|p| p.capture_name == name)
                    {
                        index.primary = true;
                        index.unique = true;
                    }
                    prepared_version = table.schema_version;
                    let storage_ids = if index.is_global() {
                        vec![table.id]
                    } else {
                        table.storage_ids()
                    };
                    for storage_id in storage_ids {
                        let mut leaf = table.clone();
                        leaf.id = storage_id;
                        leaf.active_generation = self.storage_generation(storage_id);
                        // R-tree opens require a complete empty page format;
                        // the logical root prepared above is not a data leaf.
                        if index.is_spatial() && storage_id != table.id {
                            self.prepare_empty_index_file_at_path(
                                storage_id,
                                &name,
                                self.index_path_for_table_schema(&table, storage_id, &name),
                            )?;
                        }
                        let capture = self.index_handle(storage_id, &name)?;
                        let log = Arc::new(OnlineIndexBuildLog::new(self.data_dir()));
                        {
                            let mut handle = capture.write();
                            handle.flush()?;
                            handle.online_build_log = Some(log.clone());
                            handle.retain_buffered_pages_on_drop();
                        }
                        targets.push(OnlineIndexTarget {
                            table: leaf,
                            index: index.clone(),
                            log,
                            _capture: capture,
                            file: None,
                            validation_initialized: false,
                            null_key_groups: 0,
                            duplicate_key_groups: 0,
                        });
                    }
                }
                Ok(())
            })();
            prepared?;
            // The FULLTEXT baseline is scanned after scalar and ANN builds.
            // A vector DDL needs a writable WAL transaction, which does not
            // pin a read snapshot. Retain the prepare frontier independently
            // until the deferred statistics scan finishes, before admitting
            // any source writer that could obsolete its required versions.
            let statistics_snapshot = targets
                .iter()
                .any(|target| target.index.is_fulltext())
                .then(|| StorageReadSnapshot::new(self));
            // Source writers are drained. The allocation frontier covers all
            // committed source rows even if another table holds back visible_scn.
            let statistics_view = TxnView {
                snapshot_scn: self
                    .next_scn_atomic
                    .load(Ordering::Acquire)
                    .saturating_sub(1),
                snapshot_registered: statistics_snapshot.is_some() || ddl_txn.snapshot_registered,
                ..ddl_txn
            };
            let prepared_schema = self.table(table_name)?;
            for index in prepared_schema
                .indexes
                .iter()
                .filter(|i| i.is_vector() && names.contains(&i.name))
            {
                if vector_wal.is_none() {
                    vector_wal = Some(OnlineVectorWalGuard::begin(self, ddl_txn.txn_id));
                }
                for storage_id in prepared_schema.storage_ids() {
                    vector_builds.push(PrivateVectorIndexBuild::new(
                        self,
                        prepared_schema.clone(),
                        index.clone(),
                        storage_id,
                        ddl_txn.txn_id,
                    ));
                }
            }
            for id in &lock_ids {
                self.table_locks_sharded
                    .set_schema_floor(*id, prepared_version);
            }
            for id in &lock_ids {
                self.table_locks_sharded
                    .downgrade_exclusive_to_shared_mode(
                        ddl_txn.txn_id,
                        *id,
                        if allow_dml {
                            TableLockMode::IntentShared
                        } else {
                            TableLockMode::Shared
                        },
                    )?;
            }
            self.notify_non_row_lock_waiters();
            self.release_mdl_duration(owner, MdlDuration::Transaction);
            drop(prepare_timer);
            #[cfg(test)]
            self.pause_ddl_backfill_for_test();

            // The snapshot keeps undo and deleted slots alive during scanning
            // and replay; writers still use their ordinary IX/row locks.
            self.build_online_index_targets(&mut targets, options)?;
            for target in targets.iter().filter(|target| target.index.is_global()) {
                let path = self.index_path_for_table_schema(
                    &target.table, target.table.id, &target.index.name,
                );
                self.log_global_index_baseline(&path)?;
            }
            for candidate in &mut vector_builds {
                candidate.build()?;
            }
            self.build_online_fulltext_statistics(&source, &prepared_schema, &names, statistics_view)?;
            drop(statistics_snapshot);
            #[cfg(test)]
            if vector_wal.is_some() {
                self.test_vector_crash_point(21, self.log_state_atomics.next_lsn().saturating_sub(1))?;
            }
            if let Ok(mut progress) = job.progress.lock() {
                progress.total_rows = Some(progress.copied_rows);
            }
            Self::set_alter_copy_job_state(&job, "CATCH_UP");
            #[cfg(test)]
            if let Some(hook) = self.online_index_replay_test_hook.lock().unwrap().clone() {
                hook.pause();
            }
            #[cfg(test)]
            if targets.iter().any(|target| target.index.is_global()) {
                partition_reorg_crash_at("global_index_before_publish");
            }
            self.replay_online_index_targets(&mut targets, false)?;
            for target in &mut targets {
                Self::initialize_online_index_validation(target)?;
            }
            #[cfg(test)]
            {
                let hook = self
                    .online_index_validation_test_hook
                    .lock()
                    .unwrap()
                    .take();
                if let Some(hook) = hook {
                    hook.pause();
                }
            }
            // Continue replay outside the barrier. Only a bounded final batch
            // is admitted to the publication window.
            let cutover_budget = OnlineIndexCutoverBudget::new();
            for attempt in 0..64 {
                crate::engine::cancel::check_cancelled()?;
                self.replay_online_index_targets(&mut targets, true)?;
                for candidate in &mut vector_builds {
                    candidate.replay()?;
                    candidate.flush()?;
                }
                for target in &targets {
                    target.file.as_ref().unwrap().flush()?;
                }
                #[cfg(test)]
                if !vector_builds.is_empty() {
                    let hook = VECTOR_BUILD_BEFORE_PUBLISH_HOOK.lock().take();
                    if let Some(hook) = hook { hook(); }
                }
                #[cfg(test)]
                if let Some(hook) = online_index_cutover_test_hook::BEFORE_BARRIER.with(|hook| hook.borrow_mut().take()) {
                    hook();
                }
                self.online_index_barrier_checked_with_budget(
                    &source, owner, false, barrier_mode, Some(&cutover_budget), || Ok(()),
                )?;
                cutover_budget.check()?;
                // Admission checks and retry windows also exclude writers.
                // Count them alongside the final cutover, without counting
                // the outside replay/training between barrier attempts.
                let _admission_timer = OnlineIndexTimer(&ONLINE_INDEX_PUBLISH_US, Instant::now());
                self.try_online_index_data_barrier_mode(ddl_txn.txn_id, &lock_ids, read_compatible)?;
                let pending: usize = targets
                    .iter()
                    .map(|t| t.log.state.lock().count)
                    .sum();
                let pending_bytes: usize = targets
                    .iter()
                    .map(|t| t.log.state.lock().bytes)
                    .sum();
                let vector_pending =
                    vector_builds
                        .iter()
                        .try_fold((0usize, 0usize), |(rows, bytes), c| {
                            let (r, b) = c.pending()?;
                            Ok::<_, QueryError>((rows.saturating_add(r), bytes.saturating_add(b)))
                        })?;
                // ANN replacements can relink neighbours and train a pending
                // model. Give them a smaller final budget than scalar keys.
                if pending.saturating_add(vector_pending.0) <= 4096
                    && pending_bytes.saturating_add(vector_pending.1) <= 1024 * 1024
                    && vector_pending.0 <= 64
                    && vector_pending.1 <= 256 * 1024
                {
                    ONLINE_INDEX_TAIL_ENTRIES_PEAK.fetch_max(
                        pending.saturating_add(vector_pending.0) as u64,
                        Ordering::Relaxed,
                    );
                    ONLINE_INDEX_TAIL_BYTES_PEAK.fetch_max(
                        pending_bytes.saturating_add(vector_pending.1) as u64,
                        Ordering::Relaxed,
                    );
                    // First-model training may revisit the whole raw graph.
                    // Release the source barrier and train in the next outside
                    // catch-up iteration, even when this tail itself is small.
                    let training = vector_builds.iter().try_fold(false, |needed, candidate| {
                        Ok::<_, QueryError>(needed || candidate.needs_model_training()?)
                    })?;
                    if !training { break; }
                    #[cfg(test)]
                    ONLINE_VECTOR_MODEL_RETRIES.fetch_add(1, Ordering::Relaxed);
                } else {
                    #[cfg(test)]
                    ONLINE_INDEX_TAIL_RETRIES.fetch_add(1, Ordering::Relaxed);
                }
                // Reopen all admission before replaying another generation.
                // Retaining a drain ticket here turns outside work into an
                // unbounded write pause, even after releasing transaction MDL.
                for id in &lock_ids {
                    self.table_locks_sharded
                        .downgrade_exclusive_to_intent_shared(ddl_txn.txn_id, *id)?;
                }
                self.notify_non_row_lock_waiters();
                self.release_mdl_duration(owner, MdlDuration::Transaction);
                cutover_budget.reopened();
                if attempt == 63 {
                    return Err(error(
                        crate::error::catalog::ER_LOCK_WAIT_TIMEOUT,
                        "online index build could not converge within its final-tail budget",
                    ));
                }
            }
            #[cfg(test)]
            if vector_wal.is_some() {
                self.test_vector_crash_point(22, self.log_state_atomics.next_lsn().saturating_sub(1))?;
            }
            let publish_timer = OnlineIndexTimer(&ONLINE_INDEX_PUBLISH_US, Instant::now());
            let published = (|| {
                let replayed: Result<(), QueryError> = (|| {
                    // ANN and page traversal loops already cooperate with
                    // statement cancellation. Give those inner loops the same
                    // fence deadline, while preserving any tighter query cap.
                    let _deadline = crate::engine::cancel::limit_statement_deadline(cutover_budget.deadline());
                    cutover_budget.check()?;
                    self.try_online_index_data_barrier_mode(ddl_txn.txn_id, &lock_ids, read_compatible)?;
                    self.replay_online_index_targets_with_budget(&mut targets, true, Some(&cutover_budget))?;
                    for candidate in &mut vector_builds {
                        cutover_budget.check()?;
                        candidate.replay_with_budget(Some(&cutover_budget))?;
                        candidate.flush_pages()?;
                        cutover_budget.check()?;
                    }
                    for target in &targets {
                        cutover_budget.check()?;
                        target.file.as_ref().unwrap().flush()?;
                        cutover_budget.check()?;
                    }
                    Ok(())
                })();
                replayed.map_err(|err| {
                    if err.is(crate::error::catalog::ER_QUERY_TIMEOUT) {
                        if let Err(timeout) = cutover_budget.check() { return timeout; }
                    }
                    err
                })?;
                if targets.iter().any(|t| t.null_key_groups != 0) {
                    return Err(error(
                        crate::error::catalog::ER_INVALID_USE_OF_NULL,
                        "invalid use of NULL value for primary key",
                    ));
                }
                if let Some(position) = targets
                    .iter()
                    .position(|target| target.duplicate_key_groups != 0)
                {
                    duplicate_target = Some(position);
                    return Err(error(
                        crate::error::catalog::ER_DUP_ENTRY,
                        "duplicate index key",
                    ));
                }
                cutover_budget.check()?;
                Self::enter_alter_copy_finalizing(&job)?;
                {
                    let current = self.table(table_name)?;
                    if current.schema_version != prepared_version
                        || current.active_generation != source.active_generation
                    {
                        return Err(error(
                            crate::error::catalog::ER_TABLE_DEF_CHANGED,
                            "online index source definition changed",
                        ));
                    }
                }
                if targets.iter().any(|t| t.index.primary) {
                    self.append_wal(
                        txn_id_for_ddl(),
                        WalPayload::DdlCommit {
                            job_id: PRIMARY_PUBLICATION_JOB_TAG | ddl_txn.txn_id,
                            retired_paths: Vec::new(),
                        },
                    )?;
                }
                let mut retirement = None;
                if let Some((old, _)) = &replacement {
                    let storage_ids = if old.is_global() { vec![source.id] } else { source.storage_ids() };
                    retirement = Some(self.index_retirement_intent(&source, old, &storage_ids)?);
                    for storage_id in storage_ids {
                        retired_indexes.extend(self.detach_retired_index(storage_id, &old.name));
                    }
                }
                for target in &mut targets {
                    let file = target.file.take().unwrap();
                    let mut cache = self.index_cache.write();
                    self.invalidate_storage_handle_open_epoch(target.table.id);
                    let name = if target.index.primary {
                        "PRIMARY"
                    } else if let Some((_, final_name)) = &replacement {
                        final_name
                    } else {
                        &target.index.name
                    };
                    if target.index.primary || replacement.is_some() {
                        cache.remove(&(target.table.id, normalize_name(&target.index.name)));
                    }
                    cache.insert(
                        (target.table.id, normalize_name(name)),
                        Arc::new(parking_lot::RwLock::new(file)),
                    );
                }
                // Candidates stay private until source commits (including ANN
                // completion) have drained. Install and dirty-mark together
                // against checkpoint capture; the WAL guard retains all tails.
                if !vector_builds.is_empty() {
                    let _checkpoint = self.vector_purge_snapshot_gate.read();
                    let mut map = self.vector_indexes.write();
                    for candidate in &mut vector_builds {
                        candidate.publish(&mut map)?;
                    }
                }
                // Once publication starts, an ambiguous catalog I/O error
                // must not delete the flushed tree: recovery can see Public.
                publication_started = true;
                // Drain table writers first; a commit on a different table
                // can leave a hole in the visible frontier. Use the allocation
                // highwater, not visible_scn, as a conservative coverage bound.
                let readable_from_scn = self.next_scn_atomic.load(Ordering::Acquire);
                self.read_definition_highwater
                    .fetch_max(readable_from_scn, Ordering::Release);
                {
                    let mut catalog = self.catalog_write()?;
                    let table = Arc::make_mut(catalog.tables.get_mut(&key).ok_or_else(|| {
                        error(
                            crate::error::catalog::ER_NO_SUCH_TABLE,
                            "index source disappeared",
                        )
                    })?);
                    if let Some((old, _)) = &replacement {
                        table.indexes.retain(|index| index.state != IndexState::Public || index.index_id != old.index_id);
                        table.stats.indexes.remove(&normalize_name(&old.name));
                        for stats in table.stats.partition_stats.values_mut() {
                            stats.indexes.remove(&normalize_name(&old.name));
                        }
                    }
                    for index in &mut table.indexes {
                        if names.contains(&index.name) {
                            index.state = IndexState::Public;
                            if let Some((old, final_name)) = &replacement {
                                if !old.primary {
                                    index.name.clone_from(final_name);
                                }
                            }
                            if index.is_fulltext() {
                                // MATCH still needs the tokenizer definition for
                                // a pre-publication snapshot's heap fallback.
                                index.readable_from_scn = 0;
                                index.fulltext.as_mut().unwrap().snapshot_origin_txn_id = u64::MAX;
                            } else {
                                index.readable_from_scn = readable_from_scn;
                            }
                        }
                    }
                    if let Some(pending) = table.pending_primary_key.take() {
                        let slot = table
                            .indexes
                            .iter_mut()
                            .find(|i| i.name == pending.capture_name)
                            .ok_or_else(|| {
                                error(
                                    crate::error::catalog::ER_GET_ERRNO,
                                    "missing primary capture index",
                                )
                            })?;
                        *slot = pending.final_index;
                        slot.state = IndexState::Public;
                        slot.readable_from_scn = readable_from_scn;
                        table.primary_key = slot.columns.clone();
                        for id in pending.column_ids {
                            let col = table
                                .columns
                                .iter_mut()
                                .find(|c| c.column_id == id)
                                .ok_or_else(|| {
                                    error(
                                        crate::error::catalog::ER_TABLE_DEF_CHANGED,
                                        "primary column disappeared",
                                    )
                                })?;
                            col.nullable = false;
                            col.not_null_from_scn = readable_from_scn;
                        }
                        table.primary_publication_job_id = PRIMARY_PUBLICATION_JOB_TAG | ddl_txn.txn_id;
                        table.primary_definition_scn = self.visible_scn();
                        self.primary_definition_highwater
                            .fetch_max(table.primary_definition_scn, Ordering::Release);
                    }
                    table.bump_schema_version();
                    table.build_column_index();
                    for id in &lock_ids {
                        self.table_locks_sharded
                            .set_schema_floor(*id, table.schema_version);
                    }
                }
                self.sync_online_index_descriptor(source.id)?;
                for id in source.storage_ids() {
                    self.refresh_heap_codec(id)?;
                }
                self.refresh_heap_codec(source.id)?;
                self.note_catalog_table(source.id);
                if vector_wal.is_some() {
                    // The baseline is already durable. Logical candidate tails
                    // and Public metadata share this single commit decision.
                    #[cfg(test)]
                    self.test_vector_crash_point(
                        23,
                        self.log_state_atomics.next_lsn().saturating_sub(1),
                    )?;
                    self.commit_catalog_txn_existing(ddl_txn)?;
                    #[cfg(test)]
                    self.test_vector_crash_point(
                        24,
                        self.log_state_atomics.next_lsn().saturating_sub(1),
                    )?;
                } else if let Some(intent) = &retirement {
                    self.prepare_index_retirement(intent)?.commit_ddl()?;
                    self.request_catalog_retirement_cleanup();
                } else {
                    self.commit_ddl_catalog_txn()?;
                }
                #[cfg(test)]
                if targets.iter().any(|target| target.index.is_global()) {
                    partition_reorg_crash_at("global_index_after_publish");
                }
                Ok(())
            })();
            drop(publish_timer);
            published?;
            Ok(())
        })();
        if result.is_ok() && !retired_indexes.is_empty() {
            self.table_locks_sharded.release_txn(ddl_txn.txn_id);
            self.release_mdl_duration(owner, MdlDuration::Transaction);
            self.notify_non_row_lock_waiters();
            for handle in retired_indexes {
                handle.write().discard_without_flush();
            }
        }
        if let Some(position) = duplicate_target {
            // The candidate file is private and replay has stopped. Looking
            // up the diagnostic key may visit the entire candidate tree.
            self.table_locks_sharded.release_txn(ddl_txn.txn_id);
            self.release_mdl_duration(owner, MdlDuration::Transaction);
            self.notify_non_row_lock_waiters();
            #[cfg(test)]
            {
                let hook = self
                    .online_index_validation_test_hook
                    .lock()
                    .unwrap()
                    .take();
                if let Some(hook) = hook {
                    hook.pause();
                }
            }
            if let Err(err) = Self::finish_online_index_validation(&targets[position]) {
                result = Err(err);
            }
        }
        if result.is_err() && !publication_started {
            if let Err(err) = &result {
                crate::util::logging::log_message(format_args!(
                    "online index build failed before cleanup: {}",
                    err.message()
                ));
            }
            if let Ok(current) = self.table(table_name) {
                for index in &current.indexes {
                    if index.state == IndexState::Building
                        && !source
                            .indexes
                            .iter()
                            .any(|old| old.name.eq_ignore_ascii_case(&index.name))
                        && !names.contains(&index.name)
                    {
                        names.push(index.name.clone());
                    }
                }
            }
        }
        if result.is_err() && !publication_started && !names.is_empty() {
            // Cleanup is a separate correctness operation, not another part
            // of the cancelled/OOM statement. It still uses governed memory.
            self.table_locks_sharded.release_txn(ddl_txn.txn_id);
            self.release_mdl_duration(owner, MdlDuration::Transaction);
            self.notify_non_row_lock_waiters();
            for target in &mut targets {
                target.file.take();
            }
            vector_builds.clear();
            let _cancel =
                crate::engine::cancel::enter(crate::engine::cancel::QueryCancelToken::noop());
            let _deadline = crate::engine::cancel::install_statement_deadline(Duration::ZERO);
            let cleanup = crate::engine::executor::mem_budget::with_query_budget(
                Arc::new(crate::engine::executor::mem_budget::MemBudget::new(
                    crate::engine::executor::mem_budget::query_mem_limit_bytes(),
                )),
                || {
                    crate::engine::executor::mem_budget::with_critical_memory_reservations(|| {
                        self.online_index_barrier_mode(&source, owner, true, barrier_mode)?;
                        loop {
                            match self.try_online_index_data_barrier_mode(
                                ddl_txn.txn_id,
                                &lock_ids,
                                read_compatible,
                            ) {
                                Ok(()) => break,
                                Err(err) if is_lock_wait_pending_error(&err) => {
                                    self.wait_for_ddl_signal(Duration::from_millis(10))?
                                }
                                Err(err) => return Err(err),
                            }
                        }
                        self.discard_online_index_candidates(table_name, &names)
                    })
                },
            );
            if let Err(err) = cleanup {
                self.quarantine_mvcc(format!("online index cleanup failed: {}", err.message()));
                self.unregister_alter_copy_job(source.id, Some(&err));
                return Err(err);
            }
        }
        if publication_started {
            if let Err(err) = &result {
                self.quarantine_mvcc(format!(
                    "online index publication failed; recovery required: {}",
                    err.message()
                ));
            }
        }
        let result = result.map_err(|err| {
            if err.is(crate::error::catalog::ER_QUERY_INTERRUPTED) {
                Self::check_alter_copy_cancelled(&job).err().unwrap_or(err)
            } else {
                err
            }
        });
        self.unregister_alter_copy_job(source.id, result.as_ref().err());
        result
    }

    /// The intent remains durable until private files have been unlinked.
    /// Thus a crash anywhere in cleanup repeats the operation safely.
    fn discard_online_index_candidates(
        &self,
        table_name: &str,
        names: &[String],
    ) -> Result<(), QueryError> {
        let schema = self.table(table_name)?;
        let mut storage_ids = schema.storage_ids();
        storage_ids.push(schema.id);
        storage_ids.sort_unstable();
        storage_ids.dedup();
        for index in schema
            .indexes
            .iter()
            .filter(|i| names.iter().any(|n| n.eq_ignore_ascii_case(&i.name)))
        {
            if index.state != IndexState::Building {
                return Err(error(
                    crate::error::catalog::ER_GET_ERRNO,
                    "refusing to discard a published index",
                ));
            }
            if index.is_vector() {
                self.evict_vector_graphs(schema.storage_ids().into_iter().map(|id| (
                    schema.id, id, schema.active_generation.max(1), normalize_name(&index.name)
                )).collect());
                for id in schema.storage_ids() {
                    for path in self.owned_vector_files(&schema, index, id)? {
                        self.buffer_pool.discard_pages_for_path(&path)?;
                        self.delete_logged_file(txn_id_for_ddl(), path)?;
                    }
                }
            }
            for id in &storage_ids {
                if index.is_global() && *id != schema.id {
                    continue;
                }
                let path = if index.is_global() {
                    self.index_path_for_table_schema(&schema, *id, &index.name)
                } else {
                    self.index_path(*id, &index.name)
                };
                self.remove_index_cache_entry(*id, &index.name)?;
                // A failed online build can leave pages for the candidate
                // index in the buffer pool. Windows refuses to unlink a file
                // while such a mapping is still open, which used to turn a
                // recoverable build failure into a database-wide fail-stop.
                if let Err(err) = self.buffer_pool.discard_pages_for_path(&path) {
                    crate::util::logging::log_message(format_args!(
                        "online index cleanup: could not evict buffer pages for {}: {}",
                        path.display(),
                        err.message()
                    ));
                }
                if index.is_global() {
                    self.remove_private_global_files(&[self.relative_path(&path)])?;
                } else {
                    self.delete_logged_file(txn_id_for_ddl(), path.clone())?;
                }
                match fs::remove_file(&path) {
                    Ok(()) => {}
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                    Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => {
                        // The catalog entry is removed below; an orphaned
                        // candidate file is preferable to quarantining the
                        // whole database. It is unreferenced and can be
                        // removed once the last OS handle is gone.
                        crate::util::logging::log_message(format_args!(
                            "online index cleanup: could not remove {} yet: {}; leaving orphan candidate",
                            path.display(),
                            err
                        ));
                    }
                    Err(err) => return Err(io_err(err)),
                }
            }
        }
        {
            let mut catalog = self.catalog_write()?;
            let table = Arc::make_mut(
                catalog
                    .tables
                    .get_mut(&table_key(&schema.database, &schema.name))
                    .ok_or_else(|| {
                        error(
                            crate::error::catalog::ER_NO_SUCH_TABLE,
                            "online index source disappeared",
                        )
                    })?,
            );
            table
                .indexes
                .retain(|i| !names.iter().any(|n| n.eq_ignore_ascii_case(&i.name)));
            if table
                .pending_primary_key
                .as_ref()
                .is_some_and(|p| names.contains(&p.capture_name))
            {
                table.pending_primary_key = None;
            }
            table.bump_schema_version();
            for id in &storage_ids {
                self.table_locks_sharded
                    .set_schema_floor(*id, table.schema_version);
            }
        }
        self.sync_online_index_descriptor(schema.id)?;
        self.note_catalog_table(schema.id);
        self.commit_catalog_txn()
    }

    fn recover_pending_primary_keys(&self) -> Result<(), QueryError> {
        if self.physical_replica_mode() {
            return Ok(());
        }
        let ids = std::mem::take(&mut *self.pending_primary_recovery.lock());
        for id in ids {
            let Some(table) = self.decode_table_descriptor_rows_with_building(id, true)? else {
                continue;
            };
            let Some(pending) = table.pending_primary_key.as_ref() else {
                continue;
            };
            if pending.source_generation != table.active_generation {
                return Err(error(
                    crate::error::catalog::ER_GET_ERRNO,
                    "inconsistent pending primary-key definition",
                ));
            }
            let names = table
                .indexes
                .iter()
                .filter(|i| i.state == IndexState::Building)
                .map(|i| i.name.clone())
                .collect::<Vec<_>>();
            let _pin = OnlineIndexDescriptorGuard {
                db: self,
                table_id: id,
            };
            self.pin_online_index_descriptor(&table)?;
            self.discard_online_index_candidates(&table.qualified_name(), &names)?;
        }
        Ok(())
    }

    fn recover_published_primary_keys(
        &self,
        replayed_jobs: &HashSet<u64>,
    ) -> Result<(), QueryError> {
        let headers = self
            .catalog_read()?
            .tables
            .values()
            .filter(|t| t.primary_publication_job_id != 0)
            .cloned()
            .collect::<Vec<_>>();
        for header in headers {
            let replayed = (self.physical_replica_mode()
                || self.recovery_context.redo_floor().is_some())
                && replayed_jobs.contains(&header.primary_publication_job_id);
            let identities = self.catalog_rows_for_selector(
                crate::storage::data_dictionary::DD_INDEXES,
                CatalogRowSelector::PrimaryValues(vec![
                    Value::UInt(header.id),
                    Value::String("PRIMARY".into()),
                ]),
            )?;
            let Some((_, index_id)) = identities
                .first()
                .and_then(|row| crate::storage::data_dictionary::index_storage_identity(row))
            else {
                continue;
            };
            let storage_ids = header.storage_ids();
            let missing = storage_ids.iter().any(|id| {
                !crate::storage::naming::index_object_path_by_id(
                    &self.data_dir,
                    *id,
                    self.storage_generation(*id),
                    index_id,
                    "idx",
                )
                .exists()
            });
            if !replayed && !missing {
                continue;
            }
            let table = self.table_descriptor(&header.qualified_name())?;
            let Some(primary) = table
                .indexes
                .iter()
                .find(|i| i.primary && i.state == IndexState::Public)
            else {
                continue;
            };
            if primary.is_global() {
                // Global generations have a private WAL baseline and are
                // validated by global startup recovery.
                continue;
            }
            for id in storage_ids {
                let path = self.index_path(id, &primary.name);
                // A received commit can be replayed before the applier ever
                // materialized its private bulk tree. Rebuild from committed
                // heap even when startup validation is disabled. Backup's
                // PITR may contain only the capture initialization plus later
                // DML, never the source's private bulk pages. Rebuild a replayed
                // publication during restore even if that partial file exists.
                if replayed || !path.exists() {
                    let mut leaf = table.as_ref().clone();
                    leaf.id = id;
                    leaf.active_generation = self.storage_generation(id);
                    self.rebuild_index_offline_bulk(&leaf, primary)?;
                }
            }
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn exhaust_online_index_log_for_test(&self, name: &str) {
        self.set_online_index_log_limit_for_test(name, 0);
    }

    #[cfg(test)]
    pub(crate) fn set_online_index_log_limit_for_test(&self, name: &str, bytes: usize) {
        let table = self.table(name).unwrap();
        for index in table
            .indexes
            .iter()
            .filter(|i| i.state == IndexState::Building)
        {
            for id in table.storage_ids() {
                let handle = self.index_handle(id, &index.name).unwrap();
                handle
                    .read()
                    .online_build_log
                    .as_ref()
                    .unwrap()
                    .state
                    .lock()
                    .limit_bytes = bytes;
            }
        }
    }

    fn try_online_index_data_barrier(&self, txn_id: u64, ids: &[u64]) -> Result<(), QueryError> {
        self.try_online_index_data_barrier_mode(txn_id, ids, false)
    }

    fn try_online_index_data_barrier_mode(
        &self,
        txn_id: u64,
        ids: &[u64],
        read_compatible: bool,
    ) -> Result<(), QueryError> {
        for (position, id) in ids.iter().enumerate() {
            let result = if read_compatible {
                self.acquire_table_shared(txn_id, *id)
            } else {
                self.acquire_table_exclusive(txn_id, *id)
            };
            if let Err(err) = result {
                for acquired in &ids[..position] {
                    self.table_locks_sharded
                        .downgrade_exclusive_to_intent_shared(txn_id, *acquired)?;
                }
                self.notify_non_row_lock_waiters();
                return Err(err);
            }
        }
        Ok(())
    }

    fn online_index_barrier(
        &self,
        table: &TableSchema,
        owner: u64,
        cleanup: bool,
    ) -> Result<(), QueryError> {
        self.online_index_barrier_mode(table, owner, cleanup, MdlLockType::Exclusive)
    }

    fn online_index_barrier_mode(
        &self,
        table: &TableSchema,
        owner: u64,
        cleanup: bool,
        mode: MdlLockType,
    ) -> Result<(), QueryError> {
        self.online_index_barrier_checked(table, owner, cleanup, mode, || Ok(()))
    }

    #[cfg(test)]
    pub(crate) fn install_online_index_long_lived_wait_test_hook(
        &self,
    ) -> Arc<DdlBackfillTestHook> {
        let hook = Arc::new(DdlBackfillTestHook::new());
        *self.online_index_long_lived_wait_test_hook.lock().unwrap() = Some(hook.clone());
        hook
    }

    fn online_index_barrier_checked(
        &self,
        table: &TableSchema,
        owner: u64,
        cleanup: bool,
        mode: MdlLockType,
        check: impl FnMut() -> Result<(), QueryError>,
    ) -> Result<(), QueryError> {
        self.online_index_barrier_checked_with_budget(table, owner, cleanup, mode, None, check)
    }

    fn online_index_barrier_checked_with_budget(
        &self,
        table: &TableSchema,
        owner: u64,
        cleanup: bool,
        mode: MdlLockType,
        budget: Option<&OnlineIndexCutoverBudget>,
        check: impl FnMut() -> Result<(), QueryError>,
    ) -> Result<(), QueryError> {
        let _timer = OnlineIndexTimer(&ONLINE_INDEX_BARRIER_WAIT_US, Instant::now());
        self.wait_for_online_ddl_mdl_with_budget(
            owner,
            &[MdlRequest {
                key: MdlObjectKey::table(&table.database, &table.name),
                lock_type: mode,
            }],
            (!cleanup).then(crate::storage::txn::metadata_wait_timeout),
            "ddl/online-index/barrier",
            check,
            budget,
        )
    }

    fn wait_for_online_ddl_mdl(
        &self,
        owner: u64,
        requests: &[MdlRequest],
        timeout: Option<Duration>,
        context: &str,
        check: impl FnMut() -> Result<(), QueryError>,
    ) -> Result<(), QueryError> {
        self.wait_for_online_ddl_mdl_with_budget(owner, requests, timeout, context, check, None)
    }

    fn wait_for_online_ddl_mdl_with_budget(
        &self,
        owner: u64,
        requests: &[MdlRequest],
        timeout: Option<Duration>,
        context: &str,
        mut check: impl FnMut() -> Result<(), QueryError>,
        budget: Option<&OnlineIndexCutoverBudget>,
    ) -> Result<(), QueryError> {
        let started = Instant::now();
        let timed_out = || timeout.is_some_and(|limit| started.elapsed() >= limit);
        let timeout_error = || {
            error(
                crate::error::catalog::ER_LOCK_WAIT_TIMEOUT,
                "online DDL timed out waiting for metadata locks",
            )
        };
        let mut check_cancelled = || {
            if timeout.is_some() {
                self.ensure_operational()?;
                crate::engine::cancel::check_cancelled()?;
                if let Some(budget) = budget { budget.check()?; }
                check()?;
            }
            Ok(())
        };
        // Yield to one stable cohort, not to an endlessly renewed population
        // of short transactions. Existing holders can still reacquire/upgrade
        // past our pending ticket to finish their transactions normally.
        let long_lived_highwater = requests
            .iter()
            .map(|request| {
                self.mdl
                    .long_lived_blocker_highwater(&request.key, owner, request.lock_type)
            })
            .max()
            .unwrap_or(0);
        let long_lived_blocker = || {
            requests.iter().any(|request| {
                self.mdl.has_long_lived_blocker(
                    &request.key,
                    owner,
                    request.lock_type,
                    long_lived_highwater,
                )
            })
        };
        let poll = || {
            let interval = Duration::from_millis(10);
            self.wait_for_ddl_signal(timeout.map_or(interval, |limit| {
                interval.min(limit.saturating_sub(started.elapsed()))
            }))
        };
        let result = (|| {
            let mut attempted = false;
            let mut readers_drained = !requests
                .iter()
                .any(|request| request.lock_type == MdlLockType::Exclusive);
            let mut wait_stage = None;
            loop {
                check_cancelled()?;
                if attempted && timed_out() {
                    return Err(timeout_error());
                }
                attempted = true;
                if let Some(budget) = budget { budget.start(); }
                let waiting_readers = if !readers_drained && !long_lived_blocker() {
                    readers_drained = self
                        .mdl
                        .prepare_exclusive_reader_drain(owner, requests, context)?;
                    !readers_drained
                } else {
                    false
                };
                if !waiting_readers {
                    match self.acquire_mdl(
                        owner,
                        Some(owner),
                        MdlDuration::Transaction,
                        requests.to_vec(),
                        context,
                    ) {
                        Ok(()) => return Ok(()),
                        Err(err) if is_lock_wait_pending_error(&err) => {}
                        Err(err) => return Err(err),
                    }
                }
                if timed_out() {
                    return Err(timeout_error());
                }
                wait_stage.get_or_insert_with(|| {
                    use crate::engine::process_diagnostics::{WaitEvent, WaitTarget};
                    let stage = crate::engine::cancel::enter_process_stage(
                        crate::engine::session_registry::ProcessState::WaitingTableMetadataLock,
                    );
                    let retry = crate::storage::mdl::MdlRetryWait {
                        owner,
                        requests: requests.to_vec(),
                    };
                    let wait = crate::engine::cancel::enter_wait_since(
                        WaitEvent::MetadataLock,
                        WaitTarget::MetadataRetry(Arc::new(retry)),
                        Some(started),
                    );
                    (stage, wait)
                });
                if long_lived_blocker() {
                    // Give diagnostics and deadlock detection one turn to see the
                    // request, then admit new statements until the original holders
                    // have left. Preserve the statement's retained read fence:
                    // reopening reads here makes every final-tail retry refill.
                    // Acquire the full transaction request set atomically on retry.
                    poll()?;
                    self.mdl.clear_pending_duration(owner, MdlDuration::Transaction);
                    if let Some(budget) = budget { budget.reopened(); }
                    readers_drained = !requests
                        .iter()
                        .any(|request| request.lock_type == MdlLockType::Exclusive);
                    self.notify_non_row_lock_waiters();
                    #[cfg(test)]
                    {
                        let hook = self
                            .online_index_long_lived_wait_test_hook
                            .lock()
                            .unwrap()
                            .take();
                        if let Some(hook) = hook {
                            hook.pause();
                        }
                    }
                    while long_lived_blocker() {
                        check_cancelled()?;
                        if timed_out() {
                            return Err(timeout_error());
                        }
                        poll()?;
                    }
                    continue;
                }
                // Fence new short statements once the initial grace expires.
                // Exclusive publication needs this immediately to drain readers.
                if !requests
                    .iter()
                    .any(|request| request.lock_type == MdlLockType::Exclusive)
                    && started.elapsed() < ONLINE_INDEX_BARRIER_UNFENCED_GRACE
                {
                    self.mdl.clear_pending_duration(owner, MdlDuration::Transaction);
                    if let Some(budget) = budget { budget.reopened(); }
                    self.notify_non_row_lock_waiters();
                }
                poll()?;
            }
        })();
        if result.is_err() && self.mdl.clear_pending_for_owner(owner) {
            self.notify_non_row_lock_waiters();
        }
        result
    }

    fn retain_online_reader_drain<'a>(
        &'a self,
        table: &TableSchema,
        owner: u64,
    ) -> Result<OnlineReaderDrainGuard<'a>, QueryError> {
        let key = MdlObjectKey::table(&table.database, &table.name);
        self.mdl.retain_reader_drain(
            owner,
            &[MdlRequest {
                key: key.clone(),
                lock_type: MdlLockType::Exclusive,
            }],
        )?;
        Ok(OnlineReaderDrainGuard { db: self, owner, key })
    }

    fn online_table_exclusive_barrier(
        &self,
        table: &TableSchema,
        owner: u64,
        timeout: Duration,
        check: impl Fn() -> Result<(), QueryError>,
    ) -> Result<(), QueryError> {
        self.wait_for_online_ddl_mdl(
            owner,
            &[MdlRequest {
                key: MdlObjectKey::table(&table.database, &table.name),
                lock_type: MdlLockType::Exclusive,
            }],
            Some(timeout),
            "ddl/partition/publication",
            check,
        )
    }

    fn report_index_build_progress(&self, storage_id: u64, rows: u64) {
        if rows == 0 {
            return;
        }
        let job = self.active_alter_copy_job(storage_id).or_else(|| {
            self.table_by_id(storage_id)
                .and_then(|table| self.active_alter_copy_job(table.id))
        });
        if let Some(job) = job.filter(|job| job.operation == "INDEX") {
            Self::advance_alter_copy_job_copied_by(&job, rows);
        }
    }

    fn build_online_index_targets(
        &self,
        targets: &mut [OnlineIndexTarget],
        options: IndexBuildOptions,
    ) -> Result<(), QueryError> {
        INDEX_BUILD_REQUESTED_WORKERS.fetch_add(options.requested_degree as u64, Ordering::Relaxed);
        INDEX_BUILD_EFFECTIVE_WORKERS.fetch_add(options.effective_degree as u64, Ordering::Relaxed);
        if options.effective_degree > 1 {
            INDEX_BUILD_PARALLEL_BUILDS.fetch_add(1, Ordering::Relaxed);
        } else {
            INDEX_BUILD_SERIAL_BUILDS.fetch_add(1, Ordering::Relaxed);
        }
        if options.effective_degree < options.requested_degree {
            INDEX_BUILD_DEGREE_DOWNGRADES.fetch_add(1, Ordering::Relaxed);
        }
        let storage_ids = targets.iter().map(|t| t.table.id).collect::<BTreeSet<_>>();
        for storage_id in storage_ids {
            let group = targets
                .iter()
                .filter(|t| t.table.id == storage_id)
                .collect::<Vec<_>>();
            let mut table = group[0].table.clone();
            let names = group
                .iter()
                .map(|t| t.index.name.clone())
                .collect::<Vec<_>>();
            table.indexes = group
                .iter()
                .map(|t| {
                    let mut index = t.index.clone();
                    // Validate after replay: concurrent changes may resolve keys
                    // duplicated in a non-snapshot physical scan.
                    index.unique = false;
                    index.primary = false;
                    index
                })
                .collect();
            if self.config.durability != DurabilityMode::Memory
                && table
                    .indexes
                    .iter()
                    .all(|index| !index.is_global() && encoded_btree_build_eligible(index))
            {
                let validation_indexes = group
                    .iter()
                    .filter(|target| target.index.unique)
                    .map(|target| target.index.name.clone())
                    .collect::<Vec<_>>();
                let mut validations = self.rebuild_indexes_encoded_batch(
                    &table,
                    &names,
                    options,
                    true,
                    &validation_indexes,
                )?;
                for target in targets.iter_mut().filter(|t| t.table.id == storage_id) {
                    if let Some(validation) = validations.remove(&target.index.name) {
                        target.null_key_groups = if target.index.primary {
                            validation.null_key_groups
                        } else {
                            0
                        };
                        target.duplicate_key_groups = validation.duplicate_key_groups;
                        target.validation_initialized = true;
                    }
                }
            } else {
                for index in &table.indexes {
                    if index.is_fulltext() && self.config.durability != DurabilityMode::Memory {
                        let _generation =
                            btree_logical_wal::LsnScope::new(Some(self.log.lock().last_lsn()));
                        let file = self.build_fulltext_index_file(&table, index, options, true)?;
                        targets.iter_mut()
                            .find(|target| target.table.id == storage_id && target.index.name == index.name)
                            .expect("FULLTEXT build target exists")
                            .file = Some(file);
                        continue;
                    }
                    let minimum = 16 * 1024 * 1024;
                    let (_lease, _charge, scratch) = reserve_offline_index_build_scratch(
                        self,
                        crate::engine::executor::mem_budget::query_mem_limit_bytes().max(minimum),
                        minimum,
                    )?;
                    let entries = self.collect_sorted_index_entries_with_degree(
                        &table,
                        index,
                        options.effective_degree,
                        scratch,
                    )?;
                    let path = self.index_path_for_table_schema(&table, storage_id, &index.name);
                    let stream: Box<dyn Iterator<Item = Result<IndexEntry, QueryError>>> =
                        match entries {
                            SortedIndexEntries::Memory(entries) => {
                                Box::new(entries.into_iter().map(Ok))
                            }
                            SortedIndexEntries::Spilled(runs) => Box::new(runs.into_merger()?),
                        };
                    let _generation =
                        btree_logical_wal::LsnScope::new(Some(self.log.lock().last_lsn()));
                    let file = IndexFile::create_rebuilt_from_sorted_stream_with_durability(
                        path,
                        stream,
                        self.log.clone(),
                        self.config.durability,
                        self.buffer_pool.clone(),
                    )?;
                    file.flush()?;
                    targets
                        .iter_mut()
                        .find(|t| t.table.id == storage_id && t.index.name == index.name)
                        .unwrap()
                        .file = Some(file);
                }
            }
        }
        for target in targets {
            if target.file.is_some() {
                continue;
            }
            target.file = Some(IndexFile::open_with_durability(
                self.index_path_for_table_schema(
                    &target.table,
                    target.table.id,
                    &target.index.name,
                ),
                self.log.clone(),
                self.config.durability,
                self.buffer_pool.clone(),
            )?);
        }
        Ok(())
    }

    fn replay_online_index_targets(
        &self,
        targets: &mut [OnlineIndexTarget],
        validate: bool,
    ) -> Result<(), QueryError> {
        self.replay_online_index_targets_with_budget(targets, validate, None)
    }

    fn replay_online_index_targets_with_budget(
        &self,
        targets: &mut [OnlineIndexTarget],
        validate: bool,
        budget: Option<&OnlineIndexCutoverBudget>,
    ) -> Result<(), QueryError> {
        let _timer = OnlineIndexTimer(&ONLINE_INDEX_REPLAY_US, Instant::now());
        for target in targets {
            if let Some(budget) = budget { budget.check()?; }
            // Streamed counts describe the pre-replay tree. Every replay,
            // including the first, must update them before publication.
            let validate = validate || target.validation_initialized;
            let mut batch = target.log.take()?;
            let file = target.file.as_ref().unwrap();
            loop {
                if let Some(budget) = budget { budget.check()?; }
                let Some(mut chunk) = batch.next_chunk_bounded(if budget.is_some() { 32 } else { 4096 })? else { break };
                coalesce_online_index_entries(&mut chunk.entries);
                let _validation_charge = if validate && target.index.unique {
                    Some(crate::engine::executor::mem_budget::ControlledMemoryCharge::try_new(
                    crate::engine::executor::mem_budget::ControlledMemoryCategory::StorageScratch,
                    chunk.entries.iter().map(|e| online_index_entry_payload_bytes(e)
                        .saturating_add(std::mem::size_of::<IndexBatchEntry>()))
                        .sum::<usize>().saturating_mul(2),
                )?)
                } else {
                    None
                };
                let keys = if validate && target.index.unique {
                    chunk
                        .entries
                        .iter()
                        .map(|e| Self::online_index_logical_key(&target.index, &e.key))
                        .collect::<Result<BTreeSet<_>, QueryError>>()?
                } else {
                    BTreeSet::new()
                };
                let before = keys
                    .into_iter()
                    .map(|key| Self::online_index_key_state(target, &key).map(|state| (key, state)))
                    .collect::<Result<Vec<_>, _>>()?;
                crate::engine::cancel::check_cancelled()?;
                file.apply_batch_deferred(txn_id_for_ddl(), chunk.entries, None)?;
                #[cfg(test)]
                if budget.is_some() {
                    if let Some(hook) = online_index_cutover_test_hook::AFTER_REPLAY_CHUNK.with(|hook| hook.borrow_mut().take()) {
                        hook();
                    }
                }
                if let Some(budget) = budget { budget.check()?; }
                for (key, old) in before {
                    let new = Self::online_index_key_state(target, &key)?;
                    Self::adjust_online_index_count(&mut target.null_key_groups, old.0, new.0)?;
                    Self::adjust_online_index_count(
                        &mut target.duplicate_key_groups,
                        old.1,
                        new.1,
                    )?;
                }
            }
        }
        Ok(())
    }

    fn online_index_key_state(
        target: &OnlineIndexTarget,
        key: &IndexKey,
    ) -> Result<(bool, bool), QueryError> {
        let bound = IndexBound {
            key: key.clone(),
            inclusive: true,
        };
        let entries = target.file.as_ref().unwrap().range_entries_chunk(
            Some(&bound),
            Some(&bound),
            None,
            2,
        )?;
        let null = key.0.iter().any(|part| matches!(part, KeyPart::Null));
        Ok((
            target.index.primary && null && !entries.is_empty(),
            !null && entries.len() > 1,
        ))
    }

    fn online_index_logical_key(
        index: &IndexSchema,
        key: &IndexKey,
    ) -> Result<IndexKey, QueryError> {
        if index.is_global() {
            return split_global_index_key(
                key.clone(),
                index.columns.len() + index.included_columns.len(),
            )
            .map(|(key, _)| key);
        }
        Ok(key.clone())
    }

    fn adjust_online_index_count(
        count: &mut u64,
        before: bool,
        after: bool,
    ) -> Result<(), QueryError> {
        if before == after {
            return Ok(());
        }
        *count = if after {
            count.checked_add(1)
        } else {
            count.checked_sub(1)
        }
        .ok_or_else(|| {
            error(
                crate::error::catalog::ER_GET_ERRNO,
                "online index validation count is inconsistent",
            )
        })?;
        Ok(())
    }

    fn initialize_online_index_validation(
        target: &mut OnlineIndexTarget,
    ) -> Result<(), QueryError> {
        let _timer = OnlineIndexTimer(&ONLINE_INDEX_VALIDATION_US, Instant::now());
        if !target.index.unique || target.validation_initialized {
            return Ok(());
        }
        let file = target.file.as_ref().unwrap();
        let mut resume = None;
        let mut previous = None;
        let mut repeated = false;
        loop {
            crate::engine::cancel::check_cancelled()?;
            let entries = file.range_entries_chunk(None, None, resume.as_ref(), 4096)?;
            if entries.is_empty() {
                return Ok(());
            }
            for (key, _) in &entries {
                let key = Self::online_index_logical_key(&target.index, key)?;
                let null = key.0.iter().any(|p| matches!(p, KeyPart::Null));
                if previous.as_ref() == Some(&key) {
                    if !null && !repeated {
                        target.duplicate_key_groups += 1;
                    }
                    repeated = true;
                } else {
                    if target.index.primary && null {
                        target.null_key_groups += 1;
                    }
                    repeated = false;
                }
                previous = Some(key);
            }
            resume = entries.last().cloned();
        }
    }

    fn finish_online_index_validation(target: &OnlineIndexTarget) -> Result<(), QueryError> {
        if target.null_key_groups != 0 {
            return Err(error(
                crate::error::catalog::ER_INVALID_USE_OF_NULL,
                "invalid use of NULL value for primary key",
            ));
        }
        if target.duplicate_key_groups != 0 {
            // Recover the offending value only on the error path; normal
            // online builds retain their bounded streaming validation state.
            let file = target.file.as_ref().expect("validated index file");
            let mut resume = None;
            let mut previous = None;
            loop {
                let entries = file.range_entries_chunk(None, None, resume.as_ref(), 4096)?;
                if entries.is_empty() {
                    break;
                }
                for (key, _) in &entries {
                    let key = Self::online_index_logical_key(&target.index, key)?;
                    if !key.contains_null() && previous.as_ref() == Some(&key) {
                        return Err(duplicate_entry_error(&target.table, &target.index, &key));
                    }
                    previous = Some(key);
                }
                resume = entries.last().cloned();
            }
            return Err(crate::error::catalog::ER_GET_ERRNO
                .error("online index duplicate count disagrees with physical entries"));
        }
        Ok(())
    }
}
