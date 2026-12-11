/// Schema-compiled, type-complete index-key encoding shared by every B-tree
/// build path. Sort order bytes are deliberately separate from the canonical
/// materialization payload: collation weights are order-preserving but cannot
/// reconstruct the original string stored in an index-only leaf.
#[derive(Clone)]
pub(crate) struct CompiledIndexKeyProgram {
    index: IndexSchema,
    // Shared by validators so row loops never format or clone diagnostic names.
    diagnostic_name: String,
    direct_parts: Option<Vec<CompiledIndexKeyPart>>,
    decode_schema: Vec<ParamTarget>,
    fixed_ops: Option<Vec<FixedKeyOp>>,
    fixed_signed_widths: Option<smallvec::SmallVec<[u8; 4]>>,
    physical_lane: EncodedPhysicalLane,
}

#[derive(Clone)]
struct CompiledIndexKeyPart {
    source_column_idx: usize,
    value_offset: usize,
    key_pos: usize,
}

#[derive(Debug, Clone, Copy)]
enum FixedKeyOp {
    Signed(u8),
    Unsigned(u8),
    Float32,
    Float64,
    DecimalI128 { scale: u8 },
    DecimalWide { scale: u8 },
    Date,
    Time,
    DateTime,
    Year,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EncodedPhysicalLane {
    Generic,
    SingleInt,
    PairInt,
    Date,
}

#[derive(Debug, Clone, Copy)]
enum OfflineProjectedScalar {
    Missing,
    Null,
    Signed(i64),
    Unsigned(u64),
    Float32(f32),
    Float64(f64),
    Decimal(i128, u8),
    Date(i32),
    Time(i64),
    DateTime(i64),
    Year(u8),
    Unsupported,
}

/// Typed projection target used by the encoded offline scan. Keeping it next
/// to the compiled key program gives every supported scalar type one common
/// decode-to-key route.
struct OfflineFixedDecodeSink<'a> {
    values: &'a mut [OfflineProjectedScalar],
}

impl OfflineFixedDecodeSink<'_> {
    #[inline]
    fn unsupported(&mut self, col: usize) {
        self.values[col] = OfflineProjectedScalar::Unsupported;
    }
}

impl crate::storage::RowDecodeSink for OfflineFixedDecodeSink<'_> {
    #[inline]
    fn put_null(&mut self, col: usize) {
        self.values[col] = OfflineProjectedScalar::Null;
    }
    #[inline]
    fn put_i64(&mut self, col: usize, value: i64) {
        self.values[col] = OfflineProjectedScalar::Signed(value);
    }
    #[inline]
    fn put_u64(&mut self, col: usize, value: u64) {
        self.values[col] = OfflineProjectedScalar::Unsigned(value);
    }
    #[inline]
    fn put_f32(&mut self, col: usize, value: f32) {
        self.values[col] = OfflineProjectedScalar::Float32(value);
    }
    #[inline]
    fn put_f64(&mut self, col: usize, value: f64) {
        self.values[col] = OfflineProjectedScalar::Float64(value);
    }
    #[inline]
    fn put_decimal_compact(&mut self, col: usize, magnitude: i64, scale: u8) {
        self.values[col] = OfflineProjectedScalar::Decimal(i128::from(magnitude), scale);
    }
    #[inline]
    fn put_decimal_wide(&mut self, col: usize, magnitude: i128, scale: u8) {
        self.values[col] = OfflineProjectedScalar::Decimal(magnitude, scale);
    }
    #[inline]
    fn put_date(&mut self, col: usize, days: i32) {
        self.values[col] = OfflineProjectedScalar::Date(days);
    }
    #[inline]
    fn put_year(&mut self, col: usize, year: u8) {
        self.values[col] = OfflineProjectedScalar::Year(year);
    }
    #[inline]
    fn put_time(&mut self, col: usize, micros: i64) {
        self.values[col] = OfflineProjectedScalar::Time(micros);
    }
    #[inline]
    fn put_datetime(&mut self, col: usize, micros: i64) {
        self.values[col] = OfflineProjectedScalar::DateTime(micros);
    }
    #[inline]
    fn put_bytes(&mut self, col: usize, _bytes: &[u8]) {
        self.unsupported(col);
    }
    #[inline]
    fn put_string(&mut self, col: usize, _bytes: &[u8]) {
        self.unsupported(col);
    }
    #[inline]
    fn put_json(&mut self, col: usize, _bytes: &[u8]) {
        self.unsupported(col);
    }
    #[inline]
    fn put_geometry(&mut self, col: usize, _bytes: &[u8]) {
        self.unsupported(col);
    }
    #[inline]
    fn put_vector(&mut self, col: usize, _bytes: &[u8]) {
        self.unsupported(col);
    }
    #[inline]
    fn put_value(&mut self, col: usize, value: Value) {
        self.values[col] = match value {
            Value::Int(value) => OfflineProjectedScalar::Signed(value),
            Value::Date(days) => OfflineProjectedScalar::Date(days),
            Value::Null => OfflineProjectedScalar::Null,
            _ => OfflineProjectedScalar::Unsupported,
        };
    }
}

impl FixedKeyOp {
    fn width(self) -> usize {
        1 + match self {
            Self::Signed(bytes) | Self::Unsigned(bytes) => usize::from(bytes),
            Self::Float32 | Self::Date => 4,
            Self::Float64 | Self::Time | Self::DateTime => 8,
            Self::DecimalI128 { .. } => 17,
            Self::DecimalWide { .. } => 29,
            Self::Year => 1,
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct EncodedPendingIndexRecord {
    order_key: smallvec::SmallVec<[u8; 32]>,
    materialized_key: Option<Vec<u8>>,
    has_null: bool,
}

impl EncodedPendingIndexRecord {
    pub(crate) fn capacity_bytes(&self) -> usize {
        self.order_key
            .spilled()
            .then_some(self.order_key.capacity())
            .unwrap_or(0)
            + self.materialized_key.as_ref().map_or(0, Vec::capacity)
    }
}

#[derive(Debug, Clone)]
struct EncodedIndexRecord {
    // Merge/validation streams need only a few live records. Keep short
    // encoded keys inline instead of allocating and cloning them per row;
    // arbitrary-width keys retain SmallVec's ordinary heap-backed storage.
    order_key: smallvec::SmallVec<[u8; 32]>,
    materialized_key: Option<Vec<u8>>,
    row_id: RowId,
    has_null: bool,
}

impl PartialEq for EncodedIndexRecord {
    fn eq(&self, other: &Self) -> bool {
        self.order_key == other.order_key && self.row_id == other.row_id
    }
}

impl Eq for EncodedIndexRecord {}

impl PartialOrd for EncodedIndexRecord {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for EncodedIndexRecord {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.order_key
            .cmp(&other.order_key)
            .then_with(|| self.row_id.cmp(&other.row_id))
    }
}

#[derive(Clone, Copy)]
struct EncodedVarDescriptor {
    order_start: u32,
    order_len: u32,
    payload_start: u32,
    payload_len: u32,
    row_id: RowId,
    has_null: bool,
}

// Both the starts and the ends of ranges are represented as u32.
const MAX_ENCODED_VAR_ARENA_BYTES: usize = u32::MAX as usize;

fn encoded_var_arena_capacity(run_bytes: usize) -> usize {
    (run_bytes.saturating_mul(2) / 3).min(MAX_ENCODED_VAR_ARENA_BYTES)
}

fn encoded_var_record_fits(used: usize, order: usize, payload: usize, capacity: usize) -> bool {
    used.saturating_add(order).saturating_add(payload)
        <= capacity.min(MAX_ENCODED_VAR_ARENA_BYTES)
}

const VARIABLE_DICTIONARY_SAMPLE_ROWS: usize = 65_536;
const VARIABLE_DICTIONARY_SAMPLE_DISTINCT_MAX: usize = VARIABLE_DICTIONARY_SAMPLE_ROWS / 8;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct EncodedInternedKey {
    order_key: Vec<u8>,
    materialized_key: Option<Vec<u8>>,
    has_null: bool,
}

type EncodedInternedLookup = hashbrown::HashMap<EncodedInternedKey, u32, ahash::RandomState>;

fn interned_key_capacity_bytes(key: &EncodedInternedKey) -> usize {
    // Both the dictionary and hash lookup own a copy. Include descriptor and
    // hash-table slack, rather than counting only initialized string bytes.
    512 + 2 * (key.order_key.capacity() + key.materialized_key.as_ref().map_or(0, Vec::capacity))
}

/// Packed low-cardinality variable record. The high 32 bits are the
/// collation-order rank, followed by the six-byte RowId and the original
/// dictionary id. Keeping the complete sort identity in one `u128` lets the
/// existing parallel comparison sorter operate without per-row key objects.
#[inline]
fn pack_interned_record(rank: u32, key_id: u32, row_id: RowId) -> u128 {
    (u128::from(rank) << 96)
        | (u128::from(row_id.page_id) << 64)
        | (u128::from(row_id.slot_id) << 48)
        | (u128::from(key_id) << 16)
}

#[inline]
fn interned_record_rank(record: u128) -> u32 {
    (record >> 96) as u32
}

#[inline]
fn interned_record_key_id(record: u128) -> u32 {
    ((record >> 16) & u128::from(u32::MAX)) as u32
}

#[inline]
fn interned_record_row_id(record: u128) -> RowId {
    RowId {
        page_id: ((record >> 64) & u128::from(u32::MAX)) as u32,
        slot_id: ((record >> 48) & u128::from(u16::MAX)) as u16,
    }
}

enum EncodedSortStorage {
    Fixed128 {
        key_width: usize,
        stride: usize,
        records: Vec<u128>,
    },
    Fixed {
        key_width: usize,
        stride: usize,
        bytes: Vec<u8>,
        order: Vec<u32>,
    },
    Variable {
        arena: Vec<u8>,
        records: Vec<EncodedVarDescriptor>,
        dictionary_sampled: bool,
    },
    Interned {
        keys: Vec<EncodedInternedKey>,
        lookup: EncodedInternedLookup,
        records: Vec<u128>,
        dictionary_budget: usize,
        dictionary_bytes: usize,
    },
}

struct EncodedIndexSorter {
    program: Arc<CompiledIndexKeyProgram>,
    storage: EncodedSortStorage,
    run_bytes: usize,
    tmp: Option<IndexSortTmpDir>,
    runs: Vec<PathBuf>,
    sort_degree: usize,
    tail_read_buffer: usize,
}

enum EncodedSortedRecords {
    Fixed128 {
        key_width: usize,
        stride: usize,
        records: Vec<u128>,
    },
    Fixed {
        key_width: usize,
        stride: usize,
        bytes: Vec<u8>,
        order: Vec<u32>,
    },
    Variable {
        arena: Vec<u8>,
        records: Vec<EncodedVarDescriptor>,
    },
    Interned {
        keys: Vec<EncodedInternedKey>,
        records: Vec<u128>,
    },
    Spilled {
        tmp: IndexSortTmpDir,
        runs: Vec<PathBuf>,
        fixed128: Option<(usize, usize)>,
        tail: Vec<u128>,
        read_buffer_bytes: usize,
    },
}

enum EncodedSortedRecordIter {
    Fixed128(EncodedFixed128MemoryIter),
    Fixed(EncodedFixedMemoryIter),
    Variable(EncodedVariableMemoryIter),
    Interned(EncodedInternedMemoryIter),
    Spilled(EncodedRunMerger),
    Fixed128Spilled(EncodedFixed128RunIter),
}

struct EncodedFixed128MemoryIter {
    program: Arc<CompiledIndexKeyProgram>,
    key_width: usize,
    stride: usize,
    records: std::vec::IntoIter<u128>,
}

struct EncodedInternedMemoryIter {
    keys: Arc<[EncodedInternedKey]>,
    records: std::vec::IntoIter<u128>,
}

struct EncodedFixed128RunIter {
    merger: EncodedFixed128RunMerger,
    program: Arc<CompiledIndexKeyProgram>,
    key_width: usize,
}

struct ValidatedEncodedIndexIter {
    inner: ValidatedEncodedRecordIter,
    program: Arc<CompiledIndexKeyProgram>,
}

enum ValidatedEncodedIndexStream {
    Fixed128(ValidatedFixed128IndexIter),
    Fixed(ValidatedFixedIndexIter),
    Other(ValidatedEncodedIndexIter),
}

struct ValidatedFixed128IndexIter {
    records: std::vec::IntoIter<u128>,
    key_width: usize,
    stride: usize,
    program: Arc<CompiledIndexKeyProgram>,
    unique: bool,
    primary: bool,
    previous_key: Option<u128>,
}

struct ValidatedFixedIndexIter {
    records: ValidatedFixedRecordCursor,
    program: Arc<CompiledIndexKeyProgram>,
}

/// Validate resident fixed keys by their arena ordinals. A borrowed key is
/// consumed before advancing, so neither the key nor its predecessor needs
/// a per-record materialization or copy.
struct ValidatedFixedRecordCursor {
    bytes: Vec<u8>,
    order: std::vec::IntoIter<u32>,
    key_width: usize,
    stride: usize,
    program: Arc<CompiledIndexKeyProgram>,
    unique: bool,
    primary: bool,
    previous_ordinal: Option<u32>,
}

struct ValidatedFixedPairIntIter {
    records: ValidatedFixedRecordCursor,
    left_bytes: u8,
    right_bytes: u8,
}

impl Iterator for ValidatedEncodedIndexStream {
    type Item = Result<IndexEntry, QueryError>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Fixed128(iter) => iter.next(),
            Self::Fixed(iter) => iter.next(),
            Self::Other(iter) => iter.next(),
        }
    }
}

impl Iterator for ValidatedFixed128IndexIter {
    type Item = Result<IndexEntry, QueryError>;

    fn next(&mut self) -> Option<Self::Item> {
        let encoded = self.records.next()?;
        let bytes = encoded.to_be_bytes();
        let key_bytes = &bytes[..self.key_width];
        let has_null = (self.primary || self.unique)
            && self
                .program
                .fixed_ops
                .as_ref()
                .is_some_and(|ops| fixed_order_key_has_null(key_bytes, ops));
        if self.primary && has_null {
            return Some(Err(error(
                crate::error::catalog::ER_INVALID_USE_OF_NULL,
                "invalid use of NULL value for primary key",
            )));
        }
        let identity = encoded >> ((16 - self.key_width) * 8);
        if self.unique && !has_null && self.previous_key == Some(identity) {
            return Some(Err(encoded_duplicate_entry_error(
                &self.program.diagnostic_name,
                key_bytes,
                &self.program,
            )));
        }
        if self.unique && !has_null {
            self.previous_key = Some(identity);
        }
        let key = match decode_compiled_fixed_order_key(key_bytes, &self.program) {
            Ok(key) => key,
            Err(err) => return Some(Err(err)),
        };
        debug_assert!(self.stride <= 16);
        Some(Ok(IndexEntry {
            key,
            row_id: decode_fixed128_row_id(&bytes, self.key_width),
        }))
    }
}

impl ValidatedFixedRecordCursor {
    fn new(
        bytes: Vec<u8>,
        order: Vec<u32>,
        key_width: usize,
        stride: usize,
        program: Arc<CompiledIndexKeyProgram>,
        index: &IndexSchema,
    ) -> Self {
        Self {
            bytes,
            order: order.into_iter(),
            key_width,
            stride,
            program,
            unique: index.unique,
            primary: index.primary,
            previous_ordinal: None,
        }
    }

    #[inline]
    fn next_record(&mut self) -> Option<Result<(&[u8], RowId), QueryError>> {
        let ordinal = self.order.next()?;
        let start = ordinal as usize * self.stride;
        let record = &self.bytes[start..start + self.stride];
        let key_bytes = &record[..self.key_width];
        let has_null = (self.primary || self.unique)
            && self
                .program
                .fixed_ops
                .as_ref()
                .is_some_and(|ops| fixed_order_key_has_null(key_bytes, ops));
        if self.primary && has_null {
            return Some(Err(error(
                crate::error::catalog::ER_INVALID_USE_OF_NULL,
                "invalid use of NULL value for primary key",
            )));
        }
        let duplicate = self.unique
            && !has_null
            && self.previous_ordinal.is_some_and(|previous| {
                let previous = previous as usize * self.stride;
                self.bytes[previous..previous + self.key_width] == *key_bytes
            });
        if duplicate {
            return Some(Err(encoded_duplicate_entry_error(
                &self.program.diagnostic_name,
                key_bytes,
                &self.program,
            )));
        }
        if self.unique && !has_null {
            self.previous_ordinal = Some(ordinal);
        }
        Some(Ok((
            key_bytes,
            RowId {
                page_id: u32::from_be_bytes(
                    record[self.key_width..self.key_width + 4]
                        .try_into()
                        .unwrap(),
                ),
                slot_id: u16::from_be_bytes(
                    record[self.key_width + 4..self.stride].try_into().unwrap(),
                ),
            },
        )))
    }
}

impl Iterator for ValidatedFixedIndexIter {
    type Item = Result<IndexEntry, QueryError>;

    fn next(&mut self) -> Option<Self::Item> {
        let (key_bytes, row_id) = match self.records.next_record()? {
            Ok(record) => record,
            Err(err) => return Some(Err(err)),
        };
        Some(
            decode_compiled_fixed_order_key(key_bytes, &self.program)
                .map(|key| IndexEntry { key, row_id }),
        )
    }
}

impl ValidatedFixedPairIntIter {
    fn new(records: ValidatedFixedRecordCursor) -> Self {
        let [FixedKeyOp::Signed(left), FixedKeyOp::Signed(right)] =
            records.program.fixed_ops.as_deref().unwrap()
        else {
            unreachable!("pair-int stream requires two signed key parts")
        };
        let (left_bytes, right_bytes) = (*left, *right);
        Self {
            records,
            left_bytes,
            right_bytes,
        }
    }
}

impl Iterator for ValidatedFixedPairIntIter {
    type Item = Result<((i64, i64), RowId), QueryError>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        let (key, row_id) = match self.records.next_record()? {
            Ok(record) => record,
            Err(err) => return Some(Err(err)),
        };
        let split = 1 + usize::from(self.left_bytes);
        Some(Ok((
            (
                decode_fixed_signed(&key[..split], self.left_bytes),
                decode_fixed_signed(&key[split..], self.right_bytes),
            ),
            row_id,
        )))
    }
}

struct ValidatedEncodedRecordIter {
    inner: EncodedSortedRecordIter,
    program: Arc<CompiledIndexKeyProgram>,
    unique: bool,
    primary: bool,
    previous: Option<smallvec::SmallVec<[u8; 32]>>,
}

struct ValidatedFixed128Iter {
    records: Fixed128Source,
    key_width: usize,
    stride: usize,
    program: Arc<CompiledIndexKeyProgram>,
    unique: bool,
    primary: bool,
    previous_key: Option<u128>,
}

enum Fixed128Source {
    Resident(std::vec::IntoIter<u128>),
    Runs(EncodedFixed128RunMerger),
}

impl Iterator for Fixed128Source {
    type Item = Result<u128, QueryError>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Resident(records) => records.next().map(Ok),
            Self::Runs(merger) => merger.next(),
        }
    }
}

enum PrefetchedFixedEntries<I, T> {
    Direct(I),
    Buffered {
        receiver: std::sync::mpsc::Receiver<Result<Vec<T>, QueryError>>,
        current: std::vec::IntoIter<T>,
    },
}

impl<I, T> Iterator for PrefetchedFixedEntries<I, T>
where
    I: Iterator<Item = Result<T, QueryError>>,
{
    type Item = Result<T, QueryError>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Direct(entries) => entries.next(),
            Self::Buffered { receiver, current } => loop {
                if let Some(entry) = current.next() {
                    return Some(Ok(entry));
                }
                match receiver.recv().ok()? {
                    Ok(batch) => *current = batch.into_iter(),
                    Err(error) => return Some(Err(error)),
                }
            },
        }
    }
}

/// Overlap fixed-width sorted-record decode with the existing direct page
/// writer. The bounded channel is charged to StorageScratch, and a failed
/// reservation uses the original serial stream without changing DDL outcome.
fn build_with_prefetched_fixed_entries<I, T, R>(
    entries: I,
    prefetch: bool,
    build: impl FnOnce(PrefetchedFixedEntries<I, T>) -> Result<R, QueryError>,
) -> Result<R, QueryError>
where
    I: Iterator<Item = Result<T, QueryError>> + Send,
    T: Send,
{
    const BATCH_ROWS: usize = 8192;
    const QUEUED_BATCHES: usize = 2;
    let reservation = prefetch
        .then(|| {
            crate::engine::executor::mem_budget::ControlledMemoryCharge::try_new_optional(
                crate::engine::executor::mem_budget::ControlledMemoryCategory::StorageScratch,
                (QUEUED_BATCHES + 2) * BATCH_ROWS * std::mem::size_of::<T>()
                    + (QUEUED_BATCHES + 2) * std::mem::size_of::<Result<Vec<T>, QueryError>>(),
            )
        })
        .flatten();
    let Some(_reservation) = reservation else {
        return build(PrefetchedFixedEntries::Direct(entries));
    };
    crate::util::thread_spawn::scope(|scope| {
        let (sender, receiver) = std::sync::mpsc::sync_channel(QUEUED_BATCHES);
        let producer = crate::util::thread_spawn::Builder::new()
            .name("wodenbase-index-merge-read".into())
            .spawn_scoped(scope, move || {
                let mut batch = Vec::with_capacity(BATCH_ROWS);
                let mut merge_started = Instant::now();
                for entry in entries {
                    let entry = match entry {
                        Ok(entry) => entry,
                        Err(error) => {
                            // Publish every earlier value before the terminal
                            // error without reserving an error-sized slot for
                            // every successful fixed-width row.
                            if !batch.is_empty() && sender.send(Ok(batch)).is_err() {
                                return;
                            }
                            let _ = sender.send(Err(error));
                            return;
                        }
                    };
                    batch.push(entry);
                    if batch.len() == BATCH_ROWS {
                        INDEX_BUILD_MERGE_US.fetch_add(
                            merge_started.elapsed().as_micros() as u64,
                            Ordering::Relaxed,
                        );
                        if sender
                            .send(Ok(std::mem::replace(
                                &mut batch,
                                Vec::with_capacity(BATCH_ROWS),
                            )))
                            .is_err()
                        {
                            return;
                        }
                        merge_started = Instant::now();
                    }
                }
                INDEX_BUILD_MERGE_US.fetch_add(
                    merge_started.elapsed().as_micros() as u64,
                    Ordering::Relaxed,
                );
                if !batch.is_empty() {
                    let _ = sender.send(Ok(batch));
                }
            })
            .map_err(|err| {
                error(
                    crate::error::catalog::ER_GET_ERRNO,
                    format!("failed to spawn index merge reader: {err}"),
                )
            })?;
        let result = build(PrefetchedFixedEntries::Buffered {
            receiver,
            current: Vec::new().into_iter(),
        });
        producer.join().map_err(|_| {
            error(
                crate::error::catalog::ER_UNKNOWN_ERROR,
                "index merge reader panicked",
            )
        })?;
        result
    })
}

impl Iterator for ValidatedFixed128Iter {
    type Item = Result<[u8; 16], QueryError>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        let encoded = match self.records.next()? {
            Ok(encoded) => encoded,
            Err(err) => return Some(Err(err)),
        };
        let bytes = encoded.to_be_bytes();
        if self.primary || self.unique {
            let key = &bytes[..self.key_width];
            let has_null = self
                .program
                .fixed_ops
                .as_ref()
                .is_some_and(|ops| fixed_order_key_has_null(key, ops));
            if self.primary && has_null {
                return Some(Err(error(
                    crate::error::catalog::ER_INVALID_USE_OF_NULL,
                    "invalid use of NULL value for primary key",
                )));
            }
            let key_identity = encoded >> ((16 - self.key_width) * 8);
            if self.unique && !has_null && self.previous_key == Some(key_identity) {
                return Some(Err(encoded_duplicate_entry_error(
                    &self.program.diagnostic_name,
                    key,
                    &self.program,
                )));
            }
            if self.unique && !has_null {
                self.previous_key = Some(key_identity);
            }
        }
        debug_assert!(self.stride <= 16);
        Some(Ok(bytes))
    }
}

fn validated_fixed128_from_sorted(
    sorted: EncodedSortedRecords,
    program: Arc<CompiledIndexKeyProgram>,
    index: &IndexSchema,
) -> Result<ValidatedFixed128Iter, QueryError> {
    let (records, key_width, stride) = match sorted {
        EncodedSortedRecords::Fixed128 {
            key_width,
            stride,
            records,
        } => (
            Fixed128Source::Resident(records.into_iter()),
            key_width,
            stride,
        ),
        EncodedSortedRecords::Spilled {
            tmp,
            runs,
            fixed128: Some((key_width, stride)),
            read_buffer_bytes,
            tail,
        } => (
            Fixed128Source::Runs(EncodedFixed128RunMerger::open_with_tail(
                tmp,
                runs,
                read_buffer_bytes,
                tail,
            )?),
            key_width,
            stride,
        ),
        _ => unreachable!("fixed128 source was checked before conversion"),
    };
    Ok(ValidatedFixed128Iter {
        records,
        key_width,
        stride,
        program,
        unique: index.unique,
        primary: index.primary,
        previous_key: None,
    })
}

impl Iterator for ValidatedEncodedIndexIter {
    type Item = Result<IndexEntry, QueryError>;

    fn next(&mut self) -> Option<Self::Item> {
        let record = match self.inner.next()? {
            Ok(record) => record,
            Err(err) => return Some(Err(err)),
        };
        Some(self.program.into_index_entry(record))
    }
}

impl Iterator for ValidatedEncodedRecordIter {
    type Item = Result<EncodedIndexRecord, QueryError>;

    fn next(&mut self) -> Option<Self::Item> {
        let record = match self.inner.next()? {
            Ok(record) => record,
            Err(err) => return Some(Err(err)),
        };
        if self.primary && record.has_null {
            return Some(Err(error(
                crate::error::catalog::ER_INVALID_USE_OF_NULL,
                "invalid use of NULL value for primary key",
            )));
        }
        if self.unique
            && !record.has_null
            && self
                .previous
                .as_ref()
                .is_some_and(|key| key.as_slice() == record.order_key.as_slice())
        {
            return Some(Err(match self.program.materialize_key(&record) {
                Ok(key) => duplicate_entry_error_for_index(&self.program.diagnostic_name, &key),
                Err(err) => err,
            }));
        }
        if self.unique && !record.has_null {
            self.previous = Some(record.order_key.clone());
        }
        Some(Ok(record))
    }
}

fn validated_encoded_record_iter(
    sorted: EncodedSortedRecords,
    program: Arc<CompiledIndexKeyProgram>,
    index: &IndexSchema,
) -> Result<ValidatedEncodedRecordIter, QueryError> {
    Ok(ValidatedEncodedRecordIter {
        inner: sorted.into_record_iter(program.clone())?,
        program,
        unique: index.unique,
        primary: index.primary,
        previous: None,
    })
}

fn validated_encoded_index_iter(
    sorted: EncodedSortedRecords,
    program: Arc<CompiledIndexKeyProgram>,
    index: &IndexSchema,
) -> Result<ValidatedEncodedIndexStream, QueryError> {
    Ok(match sorted {
        EncodedSortedRecords::Fixed128 {
            key_width,
            stride,
            records,
        } => ValidatedEncodedIndexStream::Fixed128(ValidatedFixed128IndexIter {
            records: records.into_iter(),
            key_width,
            stride,
            program,
            unique: index.unique,
            primary: index.primary,
            previous_key: None,
        }),
        EncodedSortedRecords::Fixed {
            key_width,
            stride,
            bytes,
            order,
        } => ValidatedEncodedIndexStream::Fixed(ValidatedFixedIndexIter {
            records: ValidatedFixedRecordCursor::new(
                bytes,
                order,
                key_width,
                stride,
                program.clone(),
                index,
            ),
            program,
        }),
        sorted => ValidatedEncodedIndexStream::Other(ValidatedEncodedIndexIter {
            inner: validated_encoded_record_iter(sorted, program.clone(), index)?,
            program,
        }),
    })
}

/// Counts key groups while consuming the sorted build stream. Online builds
/// defer rejection until captured writes have been replayed: a concurrent
/// delete may repair a duplicate or NULL present in the physical scan.
#[derive(Default)]
struct IndexBuildValidation {
    null_key_groups: u64,
    duplicate_key_groups: u64,
    previous: Option<IndexKey>,
    repeated: bool,
}

impl IndexBuildValidation {
    fn observe(&mut self, key: &IndexKey) {
        let null = key.0.iter().any(|part| matches!(part, KeyPart::Null));
        if self.previous.as_ref() == Some(key) {
            if !null && !self.repeated {
                self.duplicate_key_groups += 1;
            }
            self.repeated = true;
        } else {
            if null {
                self.null_key_groups += 1;
            }
            self.previous = Some(key.clone());
            self.repeated = false;
        }
    }
}

/// Keep enough tasks for load balancing even when the heap is smaller than
/// the old fixed 4096-page (64 MiB) task. Bound task size to retain sequential
/// I/O, and never create more scan workers than useful page ranges.
fn encoded_scan_task_pages(page_count: u64, degree: usize) -> u64 {
    page_count
        .div_ceil((degree.max(1) as u64).saturating_mul(4))
        .clamp(32, 4096)
}

/// Transcode the fixed order representation into the existing tagged page
/// representation, without constructing or cloning any KeyParts.
fn encode_fixed_leaf_key(
    bytes: &[u8],
    ops: &[FixedKeyOp],
    out: &mut Vec<u8>,
) -> Result<(), QueryError> {
    out.clear();
    let count = u8::try_from(ops.len()).map_err(|_| {
        error(
            crate::error::catalog::ER_TOO_BIG_ROWSIZE,
            "index key has too many parts",
        )
    })?;
    out.push(count);
    if bytes.len() != ops.iter().map(|op| op.width()).sum::<usize>() {
        return Err(error(
            crate::error::catalog::ER_GET_ERRNO,
            "encoded index order key has invalid width",
        ));
    }
    let mut offset = 0;
    for &op in ops {
        let part = &bytes[offset..offset + op.width()];
        offset += op.width();
        if part[0] == 0 {
            out.push(0);
            continue;
        }
        let data = &part[1..];
        match op {
            FixedKeyOp::Signed(width) => {
                out.push(1);
                out.extend_from_slice(&decode_fixed_signed(part, width).to_le_bytes());
            }
            FixedKeyOp::Unsigned(width) => {
                let mut full = [0; 8];
                full[8 - usize::from(width)..].copy_from_slice(data);
                append_compact_unsigned_key_part(u64::from_be_bytes(full), out);
            }
            FixedKeyOp::Float32 => {
                out.push(6);
                out.extend(data.iter().rev());
            }
            FixedKeyOp::Float64 => {
                out.push(7);
                out.extend(data.iter().rev());
            }
            FixedKeyOp::DecimalI128 { scale } => {
                out.push(8);
                let value = u128::from_be_bytes(data[..16].try_into().unwrap()) ^ (1_u128 << 127);
                out.extend_from_slice(&value.to_le_bytes());
                out.push(scale);
            }
            FixedKeyOp::DecimalWide { scale } => {
                let mut signed: [u8; 28] = data[..28].try_into().unwrap();
                signed[0] ^= 0x80;
                signed.reverse();
                let mut len = signed.len();
                while len > 1
                    && ((signed[len - 1] == 0 && signed[len - 2] & 0x80 == 0)
                        || (signed[len - 1] == 0xff && signed[len - 2] & 0x80 != 0))
                {
                    len -= 1;
                }
                out.extend_from_slice(&[14, len as u8]);
                out.extend_from_slice(&signed[..len]);
                out.push(scale);
            }
            FixedKeyOp::Date => {
                out.push(9);
                let value = u32::from_be_bytes(data.try_into().unwrap()) ^ (1_u32 << 31);
                out.extend_from_slice(&value.to_le_bytes());
            }
            FixedKeyOp::Time | FixedKeyOp::DateTime => {
                out.push(if matches!(op, FixedKeyOp::Time) {
                    10
                } else {
                    11
                });
                let value = u64::from_be_bytes(data.try_into().unwrap()) ^ (1_u64 << 63);
                out.extend_from_slice(&value.to_le_bytes());
            }
            FixedKeyOp::Year => {
                out.push(12);
                out.push(data[0]);
            }
        }
    }
    Ok(())
}

/// Borrow records directly from resident arenas. Spilled records retain the
/// existing checked merger and its memory accounting.
fn visit_sorted_encoded_records<F>(
    sorted: EncodedSortedRecords,
    program: Arc<CompiledIndexKeyProgram>,
    mut visit: F,
) -> Result<(), QueryError>
where
    F: FnMut(&[u8], Option<&[u8]>, RowId, bool) -> Result<(), QueryError>,
{
    match sorted {
        EncodedSortedRecords::Fixed {
            key_width,
            stride,
            bytes,
            order,
        } => {
            let ops = program.fixed_ops.as_deref().unwrap();
            for (position, ordinal) in order.into_iter().enumerate() {
                if position % 4096 == 0 {
                    crate::engine::cancel::check_cancelled()?;
                }
                let record = &bytes[ordinal as usize * stride..][..stride];
                let key = &record[..key_width];
                let row_id = RowId {
                    page_id: u32::from_be_bytes(
                        record[key_width..key_width + 4].try_into().unwrap(),
                    ),
                    slot_id: u16::from_be_bytes(record[key_width + 4..].try_into().unwrap()),
                };
                visit(key, None, row_id, fixed_order_key_has_null(key, ops))?;
            }
        }
        EncodedSortedRecords::Fixed128 {
            key_width, records, ..
        } => {
            let ops = program.fixed_ops.as_deref().unwrap();
            for (position, record) in records.into_iter().enumerate() {
                if position % 4096 == 0 {
                    crate::engine::cancel::check_cancelled()?;
                }
                let bytes = record.to_be_bytes();
                let key = &bytes[..key_width];
                visit(
                    key,
                    None,
                    decode_fixed128_row_id(&bytes, key_width),
                    fixed_order_key_has_null(key, ops),
                )?;
            }
        }
        EncodedSortedRecords::Spilled {
            tmp,
            runs,
            fixed128: Some((key_width, _)),
            read_buffer_bytes,
            tail,
        } => {
            let ops = program.fixed_ops.as_deref().unwrap();
            for (position, record) in
                EncodedFixed128RunMerger::open_with_tail(tmp, runs, read_buffer_bytes, tail)?
                    .enumerate()
            {
                if position % 4096 == 0 {
                    crate::engine::cancel::check_cancelled()?;
                }
                let bytes = record?.to_be_bytes();
                let key = &bytes[..key_width];
                visit(
                    key,
                    None,
                    decode_fixed128_row_id(&bytes, key_width),
                    fixed_order_key_has_null(key, ops),
                )?;
            }
        }
        EncodedSortedRecords::Variable { arena, records } => {
            for (position, record) in records.into_iter().enumerate() {
                if position % 4096 == 0 {
                    crate::engine::cancel::check_cancelled()?;
                }
                let key = &arena[record.order_start as usize..][..record.order_len as usize];
                let payload =
                    &arena[record.payload_start as usize..][..record.payload_len as usize];
                visit(
                    key,
                    (!payload.is_empty()).then_some(payload),
                    record.row_id,
                    record.has_null,
                )?;
            }
        }
        sorted => {
            for (position, record) in sorted.into_record_iter(program)?.enumerate() {
                if position % 4096 == 0 {
                    crate::engine::cancel::check_cancelled()?;
                }
                let record = record?;
                visit(
                    &record.order_key,
                    record.materialized_key.as_deref(),
                    record.row_id,
                    record.has_null,
                )?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
fn create_rebuilt_from_encoded_composite(
    db: &Database,
    path: PathBuf,
    index: &IndexSchema,
    program: Arc<CompiledIndexKeyProgram>,
    sorted: EncodedSortedRecords,
    validation: &mut Option<IndexBuildValidation>,
) -> Result<IndexFile, QueryError> {
    create_rebuilt_from_encoded_composite_with_degree(
        db, path, index, program, sorted, validation, 1,
    )
}

fn create_rebuilt_from_encoded_composite_with_degree(
    db: &Database,
    path: PathBuf,
    index: &IndexSchema,
    program: Arc<CompiledIndexKeyProgram>,
    sorted: EncodedSortedRecords,
    validation: &mut Option<IndexBuildValidation>,
    degree: usize,
) -> Result<IndexFile, QueryError> {
    IndexFile::create_rebuilt_from_encoded_keys(
        path,
        |append| visit_encoded_leaf_keys(index, program, sorted, validation, append),
        db.log.clone(),
        db.config.durability,
        db.buffer_pool.clone(),
        degree,
    )
}

fn visit_encoded_leaf_keys(
    index: &IndexSchema,
    program: Arc<CompiledIndexKeyProgram>,
    sorted: EncodedSortedRecords,
    validation: &mut Option<IndexBuildValidation>,
    append: &mut dyn FnMut(&[u8], RowId) -> Result<(), QueryError>,
) -> Result<(), QueryError> {
    let mut page_key = Vec::new();
    let mut previous = Vec::new();
    let mut have_previous = false;
    let mut repeated = false;
    let check_groups = index.unique || index.primary || validation.is_some();
    let simple_keys = program.decode_schema.iter().all(|target| {
        matches!(target, ParamTarget::UInt | ParamTarget::Bytes)
    });
    visit_sorted_encoded_records(
        sorted,
        program.clone(),
        |order, payload, row_id, has_null| {
            if check_groups {
                let equal = have_previous && previous == order;
                if index.primary && has_null {
                    return Err(error(
                        crate::error::catalog::ER_INVALID_USE_OF_NULL,
                        "invalid use of NULL value for primary key",
                    ));
                }
                if index.unique && !has_null && equal {
                    let key = if let Some(payload) = payload {
                        decode_index_key_from(payload, &mut 0)?
                    } else if program.fixed_ops.is_some() {
                        decode_compiled_fixed_order_key(order, &program)?
                    } else {
                        decode_leaf_order_key(order, &program.decode_schema)?
                    };
                    return Err(duplicate_entry_error_for_index(
                        &program.diagnostic_name,
                        &key,
                    ));
                }
                if let Some(counts) = validation.as_mut() {
                    if equal {
                        if !has_null && !repeated {
                            counts.duplicate_key_groups += 1;
                        }
                    } else if has_null {
                        counts.null_key_groups += 1;
                    }
                }
                repeated = equal;
                if !equal {
                    previous.clear();
                    previous.extend_from_slice(order);
                    have_previous = true;
                }
            }
            if let Some(payload) = payload {
                compact_materialized_key::<true>(payload, &mut page_key)?;
            } else if let Some(ops) = program.fixed_ops.as_deref() {
                encode_fixed_leaf_key(order, ops, &mut page_key)?;
            } else if simple_keys {
                encode_unsigned_binary_leaf_key(order, &program.decode_schema, &mut page_key)?;
            } else {
                // Payload elision is legal when every actual part is
                // reconstructible from its order key (including NULL
                // in a declared string column and numeric expressions).
                let key = decode_leaf_order_key(order, &program.decode_schema)?;
                let len = 1 + key.0.iter().map(encoded_key_part_len).sum::<usize>();
                page_key.resize(len, 0);
                encode_index_key_into_leaf_page(&key, &mut page_key, &mut 0)?;
            }
            append(&page_key, row_id)
        },
    )
}

/// Transcode a materialized sorter key into tagged page parts. The interned
/// writer keeps the four-byte count in its dictionary for separator decoding.
fn compact_materialized_key<const LEAF: bool>(
    payload: &[u8],
    out: &mut Vec<u8>,
) -> Result<(), QueryError> {
    let mut cursor = 0;
    let count = read_u32_checked(payload, &mut cursor)?;
    let short_count = u8::try_from(count).map_err(|_| {
        error(crate::error::catalog::ER_TOO_BIG_ROWSIZE, "index key has too many parts")
    })?;
    out.clear();
    if LEAF {
        out.push(short_count);
    } else {
        out.extend_from_slice(&count.to_le_bytes());
    }
    for _ in 0..count {
        let start = cursor;
        let tag = read_u8_checked(payload, &mut cursor)?;
        match tag {
            2 => append_compact_unsigned_key_part(read_u64_checked(payload, &mut cursor)?, out),
            4 => append_compact_binary_key_part(read_index_bytes_ref(payload, &mut cursor)?, out)?,
            _ => {
                skip_generic_index_key_part(payload, &mut cursor, tag)?;
                out.extend_from_slice(&payload[start..cursor]);
            }
        }
    }
    if cursor != payload.len() {
        return Err(error(crate::error::catalog::ER_GET_ERRNO, "invalid materialized index key length"));
    }
    Ok(())
}

fn decode_leaf_order_key(order: &[u8], schema: &[ParamTarget]) -> Result<IndexKey, QueryError> {
    decode_key_memcmp(order, schema).map_err(|message| {
        error(
            crate::error::catalog::ER_GET_ERRNO,
            format!("invalid encoded index order key: {message}"),
        )
    })
}

fn encode_unsigned_binary_leaf_key(
    mut order: &[u8],
    schema: &[ParamTarget],
    out: &mut Vec<u8>,
) -> Result<(), QueryError> {
    let invalid = || error(crate::error::catalog::ER_GET_ERRNO, "invalid unsigned/binary index order key");
    out.clear();
    out.push(u8::try_from(schema.len()).map_err(|_| {
        error(crate::error::catalog::ER_TOO_BIG_ROWSIZE, "index key has too many parts")
    })?);
    for target in schema {
        let (&marker, tail) = order.split_first().ok_or_else(invalid)?;
        order = tail;
        match marker {
            NULL_MARKER => out.push(0),
            NON_NULL_MARKER if matches!(target, ParamTarget::UInt) => {
                let (value, tail) = order.split_first_chunk::<8>().ok_or_else(invalid)?;
                append_compact_unsigned_key_part(u64::from_be_bytes(*value), out);
                order = tail;
            }
            NON_NULL_MARKER => {
                let zero = memchr::memchr(0, order).ok_or_else(invalid)?;
                if order.get(zero + 1) == Some(&1) && zero <= u8::MAX as usize {
                    out.extend_from_slice(&[INDEX_KEY_BYTES8, zero as u8]);
                    out.extend_from_slice(&order[..zero]);
                    order = &order[zero + 2..];
                    continue;
                }
                out.push(4);
                let length_offset = out.len();
                out.extend_from_slice(&[0; 4]);
                let start = out.len();
                loop {
                    let zero = memchr::memchr(0, order).ok_or_else(invalid)?;
                    out.extend_from_slice(&order[..zero]);
                    let escape = *order.get(zero + 1).ok_or_else(invalid)?;
                    order = &order[zero + 2..];
                    match escape {
                        1 => break,
                        255 => out.push(0),
                        _ => return Err(invalid()),
                    }
                }
                let len = u32::try_from(out.len() - start).map_err(|_| invalid())?;
                if let Ok(short) = u8::try_from(len) {
                    out[length_offset - 1] = INDEX_KEY_BYTES8;
                    out[length_offset] = short;
                    out.copy_within(start.., length_offset + 1);
                    out.truncate(out.len() - 3);
                } else {
                    out[length_offset..start].copy_from_slice(&len.to_le_bytes());
                }
            }
            _ => return Err(invalid()),
        }
    }
    if !order.is_empty() {
        return Err(invalid());
    }
    Ok(())
}

fn create_rebuilt_from_encoded_sorted(
    db: &Database,
    path: PathBuf,
    index: &IndexSchema,
    program: Arc<CompiledIndexKeyProgram>,
    sorted: EncodedSortedRecords,
    validation: &mut Option<IndexBuildValidation>,
) -> Result<IndexFile, QueryError> {
    create_rebuilt_from_encoded_sorted_with_degree(db, path, index, program, sorted, validation, 1)
}

fn create_rebuilt_from_encoded_sorted_with_degree(
    db: &Database,
    path: PathBuf,
    index: &IndexSchema,
    program: Arc<CompiledIndexKeyProgram>,
    sorted: EncodedSortedRecords,
    validation: &mut Option<IndexBuildValidation>,
    degree: usize,
) -> Result<IndexFile, QueryError> {
    // Three or more parts cannot use any existing compact leaf layout.
    // Keep narrow and interned layouts on their existing dense writers.
    if db.config.durability != DurabilityMode::Memory
        && (index.is_fulltext()
            || program.index.columns.len() + program.index.included_columns.len() >= 3)
        && !matches!(&sorted, EncodedSortedRecords::Interned { .. })
    {
        return create_rebuilt_from_encoded_composite_with_degree(
            db, path, index, program, sorted, validation, degree,
        );
    }
    if program.physical_lane != EncodedPhysicalLane::Generic
        || matches!(&sorted, EncodedSortedRecords::Interned { .. })
    {
        *validation = None;
    }
    let sorted = match sorted {
        EncodedSortedRecords::Interned { mut keys, records } => {
            for key in &mut keys {
                let canonical = if let Some(payload) = key.materialized_key.take() {
                    payload
                } else {
                    let record = EncodedIndexRecord {
                        order_key: smallvec::SmallVec::from_slice(&key.order_key),
                        materialized_key: None,
                        row_id: RowId {
                            page_id: 0,
                            slot_id: 0,
                        },
                        has_null: key.has_null,
                    };
                    let materialized = program.materialize_key(&record)?;
                    let mut payload = Vec::new();
                    encode_index_key_into(&materialized, &mut payload)?;
                    payload
                };
                let mut payload = Vec::new();
                compact_materialized_key::<false>(&canonical, &mut payload)?;
                key.materialized_key = Some(payload);
            }
            return IndexFile::create_rebuilt_from_sorted_interned_with_durability(
                path,
                keys,
                records,
                index,
                &program.diagnostic_name,
                db.log.clone(),
                db.config.durability,
                db.buffer_pool.clone(),
                degree,
            );
        }
        sorted => sorted,
    };
    match program.physical_lane {
        EncodedPhysicalLane::SingleInt => {
            if matches!(
                &sorted,
                EncodedSortedRecords::Fixed128 { .. }
                    | EncodedSortedRecords::Spilled {
                        fixed128: Some(_),
                        ..
                    }
            ) {
                let prefetch = fixed_merge_prefetch(&sorted);
                let [FixedKeyOp::Signed(count)] = program.fixed_ops.as_deref().unwrap() else {
                    unreachable!()
                };
                let count = *count;
                let source = validated_fixed128_from_sorted(sorted, program.clone(), index)?;
                let key_width = source.key_width;
                let stream = source.map(move |record| {
                    let record = record?;
                    Ok((
                        decode_fixed_signed(&record[..key_width], count),
                        decode_fixed128_row_id(&record, key_width),
                    ))
                });
                return build_with_prefetched_fixed_entries(stream, prefetch, |stream| {
                    IndexFile::create_rebuilt_from_sorted_single_int_stream_with_durability(
                        path,
                        stream,
                        db.log.clone(),
                        db.config.durability,
                        db.buffer_pool.clone(),
                    )
                });
            }
            let source = validated_encoded_record_iter(sorted, program.clone(), index)?;
            let stream = source.map(move |record| {
                let record = record?;
                let [FixedKeyOp::Signed(bytes)] = program.fixed_ops.as_deref().unwrap() else {
                    unreachable!()
                };
                Ok((
                    decode_fixed_signed(&record.order_key, *bytes),
                    record.row_id,
                ))
            });
            IndexFile::create_rebuilt_from_sorted_single_int_stream_with_durability(
                path,
                stream,
                db.log.clone(),
                db.config.durability,
                db.buffer_pool.clone(),
            )
        }
        EncodedPhysicalLane::PairInt => {
            if matches!(
                &sorted,
                EncodedSortedRecords::Fixed128 { .. }
                    | EncodedSortedRecords::Spilled {
                        fixed128: Some(_),
                        ..
                    }
            ) {
                let prefetch = fixed_merge_prefetch(&sorted);
                let [FixedKeyOp::Signed(left_bytes), FixedKeyOp::Signed(right_bytes)] =
                    program.fixed_ops.as_deref().unwrap()
                else {
                    unreachable!()
                };
                let left_bytes = *left_bytes;
                let right_bytes = *right_bytes;
                let left_width = 1 + usize::from(left_bytes);
                let source = validated_fixed128_from_sorted(sorted, program.clone(), index)?;
                let key_width = source.key_width;
                let stream = source.map(move |record| {
                    let record = record?;
                    Ok((
                        (
                            decode_fixed_signed(&record[..left_width], left_bytes),
                            decode_fixed_signed(&record[left_width..key_width], right_bytes),
                        ),
                        decode_fixed128_row_id(&record, key_width),
                    ))
                });
                return build_with_prefetched_fixed_entries(stream, prefetch, |stream| {
                    IndexFile::create_rebuilt_from_sorted_pair_int_stream_with_durability(
                        path,
                        stream,
                        db.log.clone(),
                        db.config.durability,
                        db.buffer_pool.clone(),
                    )
                });
            }
            let prefetch = fixed_merge_prefetch(&sorted);
            if let EncodedSortedRecords::Fixed {
                key_width,
                stride,
                bytes,
                order,
            } = sorted
            {
                let stream = ValidatedFixedPairIntIter::new(ValidatedFixedRecordCursor::new(
                    bytes, order, key_width, stride, program, index,
                ));
                return build_with_prefetched_fixed_entries(stream, prefetch, |stream| {
                    IndexFile::create_rebuilt_from_sorted_pair_int_stream_with_durability(
                        path,
                        stream,
                        db.log.clone(),
                        db.config.durability,
                        db.buffer_pool.clone(),
                    )
                });
            }
            let stream = spilled_pair_int_entries(sorted, &program, index)?;
            build_with_prefetched_fixed_entries(stream, prefetch, |stream| {
                IndexFile::create_rebuilt_from_sorted_pair_int_stream_with_durability(
                    path,
                    stream,
                    db.log.clone(),
                    db.config.durability,
                    db.buffer_pool.clone(),
                )
            })
        }
        EncodedPhysicalLane::Date => {
            if matches!(
                &sorted,
                EncodedSortedRecords::Fixed128 { .. }
                    | EncodedSortedRecords::Spilled {
                        fixed128: Some(_),
                        ..
                    }
            ) {
                let prefetch = fixed_merge_prefetch(&sorted);
                let source = validated_fixed128_from_sorted(sorted, program, index)?;
                let key_width = source.key_width;
                let stream = source.map(move |record| {
                    let record = record?;
                    let encoded = u32::from_be_bytes(record[1..5].try_into().unwrap());
                    Ok((
                        (encoded ^ (1_u32 << 31)) as i32,
                        decode_fixed128_row_id(&record, key_width),
                    ))
                });
                return build_with_prefetched_fixed_entries(stream, prefetch, |stream| {
                    IndexFile::create_rebuilt_from_sorted_date_stream_with_durability(
                        path,
                        stream,
                        db.log.clone(),
                        db.config.durability,
                        db.buffer_pool.clone(),
                    )
                });
            }
            let source = validated_encoded_record_iter(sorted, program, index)?;
            let stream = source.map(|record| {
                let record = record?;
                let encoded = u32::from_be_bytes(record.order_key[1..5].try_into().unwrap());
                Ok(((encoded ^ (1_u32 << 31)) as i32, record.row_id))
            });
            IndexFile::create_rebuilt_from_sorted_date_stream_with_durability(
                path,
                stream,
                db.log.clone(),
                db.config.durability,
                db.buffer_pool.clone(),
            )
        }
        EncodedPhysicalLane::Generic => {
            let stream = validated_encoded_index_iter(sorted, program, index)?;
            if let Some(validation) = validation.as_mut() {
                let stream = stream.map(|entry| {
                    let entry = entry?;
                    validation.observe(&entry.key);
                    Ok(entry)
                });
                return IndexFile::create_rebuilt_from_sorted_stream_with_durability(
                    path,
                    stream,
                    db.log.clone(),
                    db.config.durability,
                    db.buffer_pool.clone(),
                );
            }
            IndexFile::create_rebuilt_from_sorted_stream_with_durability(
                path,
                stream,
                db.log.clone(),
                db.config.durability,
                db.buffer_pool.clone(),
            )
        }
    }
}

/// Spilled merges and large resident runs decode on a producer thread so the
/// run merge overlaps leaf encoding and page writes.
fn fixed_merge_prefetch(sorted: &EncodedSortedRecords) -> bool {
    match sorted {
        EncodedSortedRecords::Spilled { .. } => true,
        EncodedSortedRecords::Fixed128 { records, .. } => records.len() >= 256 * 1024,
        EncodedSortedRecords::Fixed { order, .. } => order.len() >= 256 * 1024,
        _ => false,
    }
}

fn bulk_load_prelogged_encoded_sorted(
    file: &IndexFile,
    txn_id: u64,
    last_lsn: Option<u64>,
    index: &IndexSchema,
    program: Arc<CompiledIndexKeyProgram>,
    sorted: EncodedSortedRecords,
) -> Result<(), QueryError> {
    match program.physical_lane {
        EncodedPhysicalLane::SingleInt => {
            if matches!(
                &sorted,
                EncodedSortedRecords::Fixed128 { .. }
                    | EncodedSortedRecords::Spilled {
                        fixed128: Some(_),
                        ..
                    }
            ) {
                let [FixedKeyOp::Signed(count)] = program.fixed_ops.as_deref().unwrap() else {
                    unreachable!()
                };
                let count = *count;
                let prefetch = fixed_merge_prefetch(&sorted);
                let source = validated_fixed128_from_sorted(sorted, program.clone(), index)?;
                let key_width = source.key_width;
                let stream = source.map(move |record| {
                    let record = record?;
                    Ok((
                        decode_fixed_signed(&record[..key_width], count),
                        decode_fixed128_row_id(&record, key_width),
                    ))
                });
                return build_with_prefetched_fixed_entries(stream, prefetch, |stream| {
                    file.bulk_load_prelogged_sorted_single_int_stream(txn_id, last_lsn, stream)
                });
            }
            let source = validated_encoded_record_iter(sorted, program.clone(), index)?;
            let stream = source.map(move |record| {
                let record = record?;
                let [FixedKeyOp::Signed(bytes)] = program.fixed_ops.as_deref().unwrap() else {
                    unreachable!()
                };
                Ok((
                    decode_fixed_signed(&record.order_key, *bytes),
                    record.row_id,
                ))
            });
            file.bulk_load_prelogged_sorted_single_int_stream(txn_id, last_lsn, stream)
        }
        EncodedPhysicalLane::PairInt => {
            if matches!(
                &sorted,
                EncodedSortedRecords::Fixed128 { .. }
                    | EncodedSortedRecords::Spilled {
                        fixed128: Some(_),
                        ..
                    }
            ) {
                let [FixedKeyOp::Signed(left), FixedKeyOp::Signed(right)] =
                    program.fixed_ops.as_deref().unwrap()
                else {
                    unreachable!()
                };
                let left = *left;
                let right = *right;
                let left_width = 1 + usize::from(left);
                let prefetch = fixed_merge_prefetch(&sorted);
                let source = validated_fixed128_from_sorted(sorted, program.clone(), index)?;
                let key_width = source.key_width;
                let stream = source.map(move |record| {
                    let record = record?;
                    Ok((
                        (
                            decode_fixed_signed(&record[..left_width], left),
                            decode_fixed_signed(&record[left_width..key_width], right),
                        ),
                        decode_fixed128_row_id(&record, key_width),
                    ))
                });
                return build_with_prefetched_fixed_entries(stream, prefetch, |stream| {
                    file.bulk_load_prelogged_sorted_pair_int_stream(txn_id, last_lsn, stream)
                });
            }
            let prefetch = fixed_merge_prefetch(&sorted);
            if let EncodedSortedRecords::Fixed {
                key_width,
                stride,
                bytes,
                order,
            } = sorted
            {
                let stream = ValidatedFixedPairIntIter::new(ValidatedFixedRecordCursor::new(
                    bytes, order, key_width, stride, program, index,
                ));
                return build_with_prefetched_fixed_entries(stream, prefetch, |stream| {
                    file.bulk_load_prelogged_sorted_pair_int_stream(txn_id, last_lsn, stream)
                });
            }
            let stream = spilled_pair_int_entries(sorted, &program, index)?;
            build_with_prefetched_fixed_entries(stream, prefetch, |stream| {
                file.bulk_load_prelogged_sorted_pair_int_stream(txn_id, last_lsn, stream)
            })
        }
        EncodedPhysicalLane::Date => {
            if matches!(
                &sorted,
                EncodedSortedRecords::Fixed128 { .. }
                    | EncodedSortedRecords::Spilled {
                        fixed128: Some(_),
                        ..
                    }
            ) {
                let prefetch = fixed_merge_prefetch(&sorted);
                let source = validated_fixed128_from_sorted(sorted, program, index)?;
                let key_width = source.key_width;
                let stream = source.map(move |record| {
                    let record = record?;
                    let value = u32::from_be_bytes(record[1..5].try_into().unwrap());
                    Ok((
                        (value ^ (1_u32 << 31)) as i32,
                        decode_fixed128_row_id(&record, key_width),
                    ))
                });
                return build_with_prefetched_fixed_entries(stream, prefetch, |stream| {
                    file.bulk_load_prelogged_sorted_date_stream(txn_id, last_lsn, stream)
                });
            }
            let source = validated_encoded_record_iter(sorted, program, index)?;
            let stream = source.map(|record| {
                let record = record?;
                let value = u32::from_be_bytes(record.order_key[1..5].try_into().unwrap());
                Ok(((value ^ (1_u32 << 31)) as i32, record.row_id))
            });
            file.bulk_load_prelogged_sorted_date_stream(txn_id, last_lsn, stream)
        }
        EncodedPhysicalLane::Generic => {
            if file.durability != DurabilityMode::Memory
                && program.decode_schema.len() >= 3
                && !matches!(&sorted, EncodedSortedRecords::Interned { .. })
            {
                return file.bulk_load_prelogged_encoded_keys(txn_id, last_lsn, |append| {
                    visit_encoded_leaf_keys(index, program, sorted, &mut None, append)
                });
            }
            let stream = validated_encoded_index_iter(sorted, program, index)?;
            file.bulk_load_prelogged_sorted_stream(txn_id, last_lsn, stream)
        }
    }
}

fn decode_fixed128_row_id(record: &[u8; 16], key_width: usize) -> RowId {
    RowId {
        page_id: u32::from_be_bytes(record[key_width..key_width + 4].try_into().unwrap()),
        slot_id: u16::from_be_bytes(record[key_width + 4..key_width + 6].try_into().unwrap()),
    }
}

fn decode_fixed_signed(bytes: &[u8], count: u8) -> i64 {
    debug_assert_eq!(bytes[0], 1);
    let payload = &bytes[1..];
    // Native loads avoid a variable-sized copy and 128-bit arithmetic for
    // every physical integer key. Cover odd widths as well as SQL lanes.
    match count {
        1 => i64::from(payload[0]) - (1_i64 << 7),
        2 => i64::from(u16::from_be_bytes(payload.try_into().unwrap())) - (1_i64 << 15),
        3 => i64::from(u32::from_be_bytes([0, payload[0], payload[1], payload[2]])) - (1_i64 << 23),
        4 => i64::from(u32::from_be_bytes(payload.try_into().unwrap())) - (1_i64 << 31),
        5 => {
            u64::from_be_bytes([
                0, 0, 0, payload[0], payload[1], payload[2], payload[3], payload[4],
            ]) as i64
                - (1_i64 << 39)
        }
        6 => {
            u64::from_be_bytes([
                0, 0, payload[0], payload[1], payload[2], payload[3], payload[4], payload[5],
            ]) as i64
                - (1_i64 << 47)
        }
        7 => {
            u64::from_be_bytes([
                0, payload[0], payload[1], payload[2], payload[3], payload[4], payload[5],
                payload[6],
            ]) as i64
                - (1_i64 << 55)
        }
        8 => i64::from_be_bytes(payload.try_into().unwrap()) ^ i64::MIN,
        _ => {
            let mut full = [0u8; 16];
            full[16 - usize::from(count)..].copy_from_slice(payload);
            let biased = u128::from_be_bytes(full) as i128;
            let bits = u32::from(count) * 8;
            (biased - (1_i128 << (bits - 1))) as i64
        }
    }
}

struct EncodedFixedMemoryIter {
    program: Arc<CompiledIndexKeyProgram>,
    key_width: usize,
    stride: usize,
    bytes: Vec<u8>,
    order: std::vec::IntoIter<u32>,
}

struct EncodedVariableMemoryIter {
    arena: Vec<u8>,
    records: std::vec::IntoIter<EncodedVarDescriptor>,
}

const MAX_ENCODED_MERGE_FAN_IN: usize = 16;

/// The caller retains its StorageScratch reservation until the sorted stream
/// is consumed. Spilled sorters have dropped their arenas before opening any
/// readers, so reuse at most half that envelope for all input buffers. The
/// remainder covers the writer and merge/leaf staging without new admission.
fn encoded_merge_read_buffer_bytes(sorter_budget: usize) -> usize {
    (sorter_budget / 2 / MAX_ENCODED_MERGE_FAN_IN).clamp(1, 4 * 1024 * 1024)
}

struct EncodedRunReader {
    reader: std::io::BufReader<IndexSpillReadFile>,
    fixed_key_width: usize,
    file_bytes: u64,
}

const ENCODED_RUN_MAGIC: [u8; 8] = *b"MYERUN01";

struct EncodedRunWriter {
    writer: std::io::BufWriter<IndexSpillWriteFile>,
    fixed_key_width: usize,
}

impl EncodedRunWriter {
    fn create(path: &Path, fixed_key_width: usize) -> Result<Self, QueryError> {
        Self::create_buffered(path, fixed_key_width, 1024 * 1024)
    }

    fn create_buffered(
        path: &Path,
        fixed_key_width: usize,
        buffer_bytes: usize,
    ) -> Result<Self, QueryError> {
        let width = u32::try_from(fixed_key_width).map_err(encoded_arena_too_large)?;
        let file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(path)
            .map_err(io_err)?;
        let mut writer = std::io::BufWriter::with_capacity(buffer_bytes, IndexSpillWriteFile(file));
        writer.write_all(&ENCODED_RUN_MAGIC).map_err(io_err)?;
        writer.write_all(&width.to_le_bytes()).map_err(io_err)?;
        Ok(Self {
            writer,
            fixed_key_width,
        })
    }

    fn append(
        &mut self,
        key: &[u8],
        payload: Option<&[u8]>,
        row_id: RowId,
        has_null: bool,
    ) -> Result<(), QueryError> {
        if self.fixed_key_width == 0 {
            return write_encoded_run_record(&mut self.writer, key, payload, row_id, has_null);
        }
        if key.len() != self.fixed_key_width || payload.is_some() {
            return Err(io_err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "fixed index run record has invalid width or payload",
            )));
        }
        self.writer.write_all(key).map_err(io_err)?;
        self.writer
            .write_all(&row_id.page_id.to_be_bytes())
            .map_err(io_err)?;
        self.writer
            .write_all(&row_id.slot_id.to_be_bytes())
            .map_err(io_err)?;
        self.writer.write_all(&[u8::from(has_null)]).map_err(io_err)
    }

    fn finish(mut self) -> Result<(), QueryError> {
        self.writer.flush().map_err(io_err)
    }
}

struct EncodedRunMerger {
    _tmp: IndexSortTmpDir,
    readers: Vec<EncodedRunReader>,
    tournament: RunHeadTournament<EncodedIndexRecord>,
    previous: Option<EncodedIndexRecord>,
}

struct EncodedFixed128RunReader {
    reader: std::io::BufReader<IndexSpillReadFile>,
    width: usize,
}

const FIXED_RUN_MAGIC: [u8; 7] = *b"MYIRUN1";

struct EncodedFixed128RunWriter {
    writer: std::io::BufWriter<IndexSpillWriteFile>,
    width: usize,
}

impl EncodedFixed128RunWriter {
    fn create(path: &Path, width: usize) -> Result<Self, QueryError> {
        Self::create_buffered(path, width, 1024 * 1024)
    }

    fn create_buffered(path: &Path, width: usize, buffer_bytes: usize) -> Result<Self, QueryError> {
        if !(1..=16).contains(&width) {
            return Err(io_err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "invalid fixed run width",
            )));
        }
        let file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(path)
            .map_err(io_err)?;
        let mut writer = std::io::BufWriter::with_capacity(buffer_bytes, IndexSpillWriteFile(file));
        writer.write_all(&FIXED_RUN_MAGIC).map_err(io_err)?;
        writer.write_all(&[width as u8]).map_err(io_err)?;
        Ok(Self { writer, width })
    }

    fn append(&mut self, record: u128) -> Result<(), QueryError> {
        self.writer
            .write_all(&record.to_be_bytes()[..self.width])
            .map_err(io_err)
    }

    fn append_batch(&mut self, records: &[u128]) -> Result<(), QueryError> {
        // A bounded stack block avoids one buffered Write call per record.
        let mut block = [0u8; 16 * 1024];
        for chunk in records.chunks(block.len() / self.width) {
            for (record, target) in chunk.iter().zip(block.chunks_exact_mut(self.width)) {
                target.copy_from_slice(&record.to_be_bytes()[..self.width]);
            }
            self.writer
                .write_all(&block[..chunk.len() * self.width])
                .map_err(io_err)?;
        }
        Ok(())
    }

    fn finish(mut self) -> Result<(), QueryError> {
        self.writer.flush().map_err(io_err)
    }
}

struct EncodedFixed128RunMerger {
    _tmp: IndexSortTmpDir,
    readers: Vec<EncodedFixed128RunReader>,
    tournament: RunHeadTournament<u128>,
    previous: Option<u128>,
    tail: std::vec::IntoIter<u128>,
}

impl EncodedSortedRecords {
    fn into_record_iter(
        self,
        program: Arc<CompiledIndexKeyProgram>,
    ) -> Result<EncodedSortedRecordIter, QueryError> {
        Ok(match self {
            Self::Fixed128 {
                key_width,
                stride,
                records,
            } => EncodedSortedRecordIter::Fixed128(EncodedFixed128MemoryIter {
                program,
                key_width,
                stride,
                records: records.into_iter(),
            }),
            Self::Fixed {
                key_width,
                stride,
                bytes,
                order,
            } => EncodedSortedRecordIter::Fixed(EncodedFixedMemoryIter {
                program,
                key_width,
                stride,
                bytes,
                order: order.into_iter(),
            }),
            Self::Variable { arena, records } => {
                EncodedSortedRecordIter::Variable(EncodedVariableMemoryIter {
                    arena,
                    records: records.into_iter(),
                })
            }
            Self::Interned { keys, records } => {
                EncodedSortedRecordIter::Interned(EncodedInternedMemoryIter {
                    keys: Arc::from(keys),
                    records: records.into_iter(),
                })
            }
            Self::Spilled {
                tmp,
                runs,
                fixed128: Some((key_width, _)),
                read_buffer_bytes,
                tail,
            } => EncodedSortedRecordIter::Fixed128Spilled(EncodedFixed128RunIter {
                merger: EncodedFixed128RunMerger::open_with_tail(
                    tmp,
                    runs,
                    read_buffer_bytes,
                    tail,
                )?,
                program,
                key_width,
            }),
            Self::Spilled {
                tmp,
                runs,
                fixed128: None,
                read_buffer_bytes,
                ..
            } => EncodedSortedRecordIter::Spilled(EncodedRunMerger::open(
                tmp,
                runs,
                read_buffer_bytes,
            )?),
        })
    }
}

impl Iterator for EncodedSortedRecordIter {
    type Item = Result<EncodedIndexRecord, QueryError>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Fixed128(iter) => iter.next().map(Ok),
            Self::Fixed(iter) => iter.next().map(Ok),
            Self::Variable(iter) => iter.next().map(Ok),
            Self::Interned(iter) => iter.next().map(Ok),
            Self::Spilled(iter) => iter.next(),
            Self::Fixed128Spilled(iter) => iter.next(),
        }
    }
}

impl Iterator for EncodedFixed128RunIter {
    type Item = Result<EncodedIndexRecord, QueryError>;

    fn next(&mut self) -> Option<Self::Item> {
        let encoded = match self.merger.next()? {
            Ok(encoded) => encoded,
            Err(err) => return Some(Err(err)),
        };
        let bytes = encoded.to_be_bytes();
        let order_key = smallvec::SmallVec::from_slice(&bytes[..self.key_width]);
        Some(Ok(EncodedIndexRecord {
            has_null: self
                .program
                .fixed_ops
                .as_ref()
                .is_some_and(|ops| fixed_order_key_has_null(&order_key, ops)),
            order_key,
            materialized_key: None,
            row_id: decode_fixed128_row_id(&bytes, self.key_width),
        }))
    }
}

impl Iterator for EncodedFixed128MemoryIter {
    type Item = EncodedIndexRecord;

    fn next(&mut self) -> Option<Self::Item> {
        let bytes = self.records.next()?.to_be_bytes();
        let record = &bytes[..self.stride];
        let order_key = smallvec::SmallVec::from_slice(&record[..self.key_width]);
        Some(EncodedIndexRecord {
            has_null: self
                .program
                .fixed_ops
                .as_ref()
                .is_some_and(|ops| fixed_order_key_has_null(&order_key, ops)),
            order_key,
            materialized_key: None,
            row_id: RowId {
                page_id: u32::from_be_bytes(
                    record[self.key_width..self.key_width + 4]
                        .try_into()
                        .unwrap(),
                ),
                slot_id: u16::from_be_bytes(record[self.key_width + 4..].try_into().unwrap()),
            },
        })
    }
}

impl Iterator for EncodedFixedMemoryIter {
    type Item = EncodedIndexRecord;

    fn next(&mut self) -> Option<Self::Item> {
        let start = self.order.next()? as usize * self.stride;
        let record = self.bytes.get(start..start + self.stride)?;
        let order_key = smallvec::SmallVec::from_slice(&record[..self.key_width]);
        Some(EncodedIndexRecord {
            has_null: self
                .program
                .fixed_ops
                .as_ref()
                .is_some_and(|ops| fixed_order_key_has_null(&order_key, ops)),
            order_key,
            materialized_key: None,
            row_id: RowId {
                page_id: u32::from_be_bytes(
                    record[self.key_width..self.key_width + 4]
                        .try_into()
                        .unwrap(),
                ),
                slot_id: u16::from_be_bytes(record[self.key_width + 4..].try_into().unwrap()),
            },
        })
    }
}

impl Iterator for EncodedVariableMemoryIter {
    type Item = EncodedIndexRecord;

    fn next(&mut self) -> Option<Self::Item> {
        let record = self.records.next()?;
        let payload = descriptor_materialized_key(&self.arena, &record);
        Some(EncodedIndexRecord {
            order_key: smallvec::SmallVec::from_slice(descriptor_order_key(&self.arena, &record)),
            materialized_key: (!payload.is_empty()).then(|| payload.to_vec()),
            row_id: record.row_id,
            has_null: record.has_null,
        })
    }
}

impl Iterator for EncodedInternedMemoryIter {
    type Item = EncodedIndexRecord;

    fn next(&mut self) -> Option<Self::Item> {
        let record = self.records.next()?;
        let key = self.keys.get(interned_record_key_id(record) as usize)?;
        Some(EncodedIndexRecord {
            order_key: smallvec::SmallVec::from_slice(&key.order_key),
            materialized_key: key.materialized_key.clone(),
            row_id: interned_record_row_id(record),
            has_null: key.has_null,
        })
    }
}

impl EncodedRunReader {
    fn open(path: &Path, read_buffer_bytes: usize) -> Result<Self, QueryError> {
        if let Ok(meta) = fs::metadata(path) {
            record_spill_bytes_read(meta.len());
        }
        Self::open_unaccounted(path, read_buffer_bytes)
    }

    fn open_unaccounted(path: &Path, read_buffer_bytes: usize) -> Result<Self, QueryError> {
        let mut reader = open_index_sort_run(path, read_buffer_bytes)?;
        let mut header = [0u8; 12];
        reader.read_exact(&mut header).map_err(io_err)?;
        if header[..8] != ENCODED_RUN_MAGIC {
            return Err(io_err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "invalid encoded index run header",
            )));
        }
        let fixed_key_width = u32::from_le_bytes(header[8..].try_into().unwrap()) as usize;
        let file_bytes = reader.get_ref().0.metadata().map_err(io_err)?.len();
        Ok(Self {
            reader,
            fixed_key_width,
            file_bytes,
        })
    }

    fn next_record(&mut self) -> Result<Option<EncodedIndexRecord>, QueryError> {
        if self.fixed_key_width != 0 {
            let mut first = [0u8; 1];
            if self.reader.read(&mut first).map_err(io_err)? == 0 {
                return Ok(None);
            }
            // Bound allocation by the actual file extent before trusting width.
            if self.fixed_key_width as u64 > self.file_bytes {
                return Err(io_err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "invalid fixed index run extent",
                )));
            }
            let mut order_key = smallvec::smallvec![0u8; self.fixed_key_width];
            order_key[0] = first[0];
            self.reader
                .read_exact(&mut order_key[1..])
                .map_err(io_err)?;
            let mut suffix = [0u8; 7];
            self.reader.read_exact(&mut suffix).map_err(io_err)?;
            if suffix[6] > 1 {
                return Err(io_err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "invalid fixed index run null marker",
                )));
            }
            return Ok(Some(EncodedIndexRecord {
                order_key,
                materialized_key: None,
                row_id: RowId {
                    page_id: u32::from_be_bytes(suffix[..4].try_into().unwrap()),
                    slot_id: u16::from_be_bytes(suffix[4..6].try_into().unwrap()),
                },
                has_null: suffix[6] != 0,
            }));
        }
        let mut header = [0u8; 15];
        if self.reader.read(&mut header[..1]).map_err(io_err)? == 0 {
            return Ok(None);
        }
        self.reader.read_exact(&mut header[1..]).map_err(io_err)?;
        let order_len = u32::from_le_bytes(header[..4].try_into().unwrap()) as usize;
        let payload_len = u32::from_le_bytes(header[4..8].try_into().unwrap()) as usize;
        if (order_len as u64).saturating_add(payload_len as u64) > self.file_bytes {
            return Err(io_err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "encoded index run record exceeds file extent",
            )));
        }
        let row_id = RowId {
            page_id: u32::from_le_bytes(header[8..12].try_into().unwrap()),
            slot_id: u16::from_le_bytes(header[12..14].try_into().unwrap()),
        };
        let mut order_key = smallvec::smallvec![0u8; order_len];
        self.reader.read_exact(&mut order_key).map_err(io_err)?;
        let materialized_key = if payload_len == 0 {
            None
        } else {
            let mut payload = vec![0u8; payload_len];
            self.reader.read_exact(&mut payload).map_err(io_err)?;
            Some(payload)
        };
        Ok(Some(EncodedIndexRecord {
            order_key,
            materialized_key,
            row_id,
            has_null: header[14] != 0,
        }))
    }
}

/// Decode a fixed run directly into the physical leaf builder's entry. The
/// two signed fields are non-nullable in this lane, so numeric tuple order
/// agrees with the encoded key and RowId order used for run consolidation.
type PairIntRecord = ((i64, i64), RowId);

impl EncodedRunReader {
    fn next_pair_int(&mut self, left: u8, right: u8) -> Result<Option<PairIntRecord>, QueryError> {
        use std::io::BufRead;
        let split = usize::from(left) + 1;
        let width = split + usize::from(right) + 1;
        let stride = width + 7;
        let decode = |bytes: &[u8]| {
            if bytes[0] != 1 || bytes[split] != 1 || bytes[width + 6] != 0 {
                return Err(io_err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "invalid non-null integer pair in index run",
                )));
            }
            Ok(Some((
                (
                    decode_fixed_signed(&bytes[..split], left),
                    decode_fixed_signed(&bytes[split..width], right),
                ),
                RowId {
                    page_id: u32::from_be_bytes(bytes[width..width + 4].try_into().unwrap()),
                    slot_id: u16::from_be_bytes(bytes[width + 4..width + 6].try_into().unwrap()),
                },
            )))
        };
        let available = self.reader.fill_buf().map_err(io_err)?;
        if available.is_empty() {
            Ok(None)
        } else if available.len() >= stride {
            let record = decode(&available[..stride])?;
            self.reader.consume(stride);
            Ok(record)
        } else {
            let mut bytes = [0; 2 * (1 + 8) + 7];
            self.reader
                .read_exact(&mut bytes[..stride])
                .map_err(io_err)?;
            decode(&bytes[..stride])
        }
    }
}

fn spilled_pair_int_entries(
    sorted: EncodedSortedRecords,
    program: &CompiledIndexKeyProgram,
    index: &IndexSchema,
) -> Result<impl Iterator<Item = Result<PairIntRecord, QueryError>> + Send, QueryError> {
    let EncodedSortedRecords::Spilled {
        tmp,
        runs,
        fixed128: None,
        read_buffer_bytes,
        ..
    } = sorted
    else {
        unreachable!("only wide fixed runs reach the pair merge")
    };
    let [FixedKeyOp::Signed(left), FixedKeyOp::Signed(right)] =
        program.fixed_ops.as_deref().unwrap()
    else {
        unreachable!()
    };
    let (left, right) = (*left, *right);
    let runs = consolidate_sort_runs::<EncodedIndexRunCodec>(
        &tmp.path,
        runs,
        index_merge_fan_in().min(MAX_ENCODED_MERGE_FAN_IN),
        read_buffer_bytes,
    )?;
    let mut readers = Vec::with_capacity(runs.len());
    let mut heads = Vec::with_capacity(runs.len());
    for path in runs {
        let mut reader = EncodedRunReader::open(&path, read_buffer_bytes)?;
        if reader.fixed_key_width != usize::from(left) + usize::from(right) + 2 {
            return Err(io_err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "integer pair index run width differs from schema",
            )));
        }
        heads.push(reader.next_pair_int(left, right)?);
        readers.push(reader);
    }
    let mut tournament = RunHeadTournament::new(heads);
    let mut previous = None;
    let unique = index.unique;
    let name = program.diagnostic_name.clone();
    Ok(std::iter::from_fn(move || {
        let _keep_runs = &tmp;
        loop {
            let winner = tournament.winner()?;
            let next = match readers[winner].next_pair_int(left, right) {
                Ok(next) => next,
                Err(err) => return Some(Err(err)),
            };
            let entry = tournament.replace(winner, next).expect("winner has a head");
            if previous == Some(entry) {
                continue;
            }
            let ((a, b), row_id) = entry;
            if unique && previous.is_some_and(|(key, _)| key == (a, b)) {
                return Some(Err(duplicate_entry_error_for_index(
                    &name,
                    &pair_int_index_entry(a, b, row_id).key,
                )));
            }
            previous = Some(entry);
            return Some(Ok(entry));
        }
    }))
}

struct EncodedIndexRunCodec;

impl IndexSortRunCodec for EncodedIndexRunCodec {
    type Entry = EncodedIndexRecord;
    type Reader = EncodedRunReader;
    type Writer = EncodedRunWriter;

    fn open_reader(path: &Path, read_buffer_bytes: usize) -> Result<Self::Reader, QueryError> {
        EncodedRunReader::open_unaccounted(path, read_buffer_bytes)
    }

    fn next_entry(reader: &mut Self::Reader) -> Result<Option<Self::Entry>, QueryError> {
        reader.next_record()
    }

    fn create_writer(path: &Path) -> Result<Self::Writer, QueryError> {
        EncodedRunWriter::create(path, 0)
    }

    fn create_merge_writer(path: &Path, sources: &[PathBuf]) -> Result<Self::Writer, QueryError> {
        let mut width = None;
        for source in sources {
            let current = EncodedRunReader::open_unaccounted(source, 12)?.fixed_key_width;
            width = Some(match width {
                None => current,
                Some(previous) if previous == current => current,
                _ => 0,
            });
        }
        EncodedRunWriter::create_buffered(path, width.unwrap_or(0), 64 * 1024)
    }

    fn append(writer: &mut Self::Writer, entry: &Self::Entry) -> Result<(), QueryError> {
        writer.append(
            &entry.order_key,
            entry.materialized_key.as_deref(),
            entry.row_id,
            entry.has_null,
        )
    }

    fn finish(writer: Self::Writer) -> Result<(), QueryError> {
        writer.finish()
    }
}

impl EncodedRunMerger {
    fn open(
        tmp: IndexSortTmpDir,
        runs: Vec<PathBuf>,
        read_buffer_bytes: usize,
    ) -> Result<Self, QueryError> {
        // Sort arenas have been dropped before this phase. Bound both open
        // files and read buffers independently of relation size/run count.
        let runs = consolidate_sort_runs::<EncodedIndexRunCodec>(
            &tmp.path,
            runs,
            index_merge_fan_in().min(MAX_ENCODED_MERGE_FAN_IN),
            read_buffer_bytes,
        )?;
        let mut readers = Vec::with_capacity(runs.len());
        let mut heads = Vec::with_capacity(runs.len());
        for path in runs {
            let mut reader = EncodedRunReader::open(&path, read_buffer_bytes)?;
            let Some(record) = reader.next_record()? else {
                continue;
            };
            readers.push(reader);
            heads.push(Some(record));
        }
        Ok(Self {
            _tmp: tmp,
            readers,
            tournament: RunHeadTournament::new(heads),
            previous: None,
        })
    }
}

impl Iterator for EncodedRunMerger {
    type Item = Result<EncodedIndexRecord, QueryError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let run = self.tournament.winner()?;
            let next = match self.readers[run].next_record() {
                Ok(next) => next,
                Err(err) => return Some(Err(err)),
            };
            let record = self
                .tournament
                .replace(run, next)
                .expect("encoded run winner has live head");
            if self.previous.as_ref() == Some(&record) {
                continue;
            }
            self.previous = Some(record.clone());
            return Some(Ok(record));
        }
    }
}

impl EncodedFixed128RunReader {
    fn open(path: &Path, read_buffer_bytes: usize) -> Result<Self, QueryError> {
        if let Ok(meta) = fs::metadata(path) {
            record_spill_bytes_read(meta.len());
        }
        Self::open_unaccounted(path, read_buffer_bytes)
    }

    fn open_unaccounted(path: &Path, read_buffer_bytes: usize) -> Result<Self, QueryError> {
        let mut reader = open_index_sort_run(path, read_buffer_bytes)?;
        let mut header = [0u8; 8];
        reader.read_exact(&mut header).map_err(io_err)?;
        if header[..7] != FIXED_RUN_MAGIC || !(1..=16).contains(&header[7]) {
            return Err(io_err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "invalid fixed index run header",
            )));
        }
        Ok(Self {
            reader,
            width: usize::from(header[7]),
        })
    }

    fn next_record(&mut self) -> Result<Option<u128>, QueryError> {
        let mut bytes = [0u8; 16];
        let available = std::io::BufRead::fill_buf(&mut self.reader).map_err(io_err)?;
        if available.is_empty() {
            return Ok(None);
        }
        if available.len() >= self.width {
            bytes[..self.width].copy_from_slice(&available[..self.width]);
            std::io::BufRead::consume(&mut self.reader, self.width);
        } else {
            self.reader
                .read_exact(&mut bytes[..self.width])
                .map_err(io_err)?;
        }
        Ok(Some(u128::from_be_bytes(bytes)))
    }
}

struct EncodedFixed128RunCodec;

impl IndexSortRunCodec for EncodedFixed128RunCodec {
    type Entry = u128;
    type Reader = EncodedFixed128RunReader;
    type Writer = EncodedFixed128RunWriter;

    fn open_reader(path: &Path, read_buffer_bytes: usize) -> Result<Self::Reader, QueryError> {
        EncodedFixed128RunReader::open_unaccounted(path, read_buffer_bytes)
    }

    fn next_entry(reader: &mut Self::Reader) -> Result<Option<Self::Entry>, QueryError> {
        reader.next_record()
    }

    fn create_writer(path: &Path) -> Result<Self::Writer, QueryError> {
        EncodedFixed128RunWriter::create(path, 16)
    }

    fn create_merge_writer(path: &Path, sources: &[PathBuf]) -> Result<Self::Writer, QueryError> {
        let mut width = 1;
        for source in sources {
            width = width.max(EncodedFixed128RunReader::open_unaccounted(source, 8)?.width);
        }
        EncodedFixed128RunWriter::create_buffered(path, width, 64 * 1024)
    }

    fn append(writer: &mut Self::Writer, entry: &Self::Entry) -> Result<(), QueryError> {
        writer.append(*entry)
    }

    fn finish(writer: Self::Writer) -> Result<(), QueryError> {
        writer.finish()
    }
}

impl EncodedFixed128RunMerger {
    #[cfg(test)]
    fn open(
        tmp: IndexSortTmpDir,
        runs: Vec<PathBuf>,
        read_buffer_bytes: usize,
    ) -> Result<Self, QueryError> {
        Self::open_with_tail(tmp, runs, read_buffer_bytes, Vec::new())
    }

    fn open_with_tail(
        tmp: IndexSortTmpDir,
        runs: Vec<PathBuf>,
        read_buffer_bytes: usize,
        tail: Vec<u128>,
    ) -> Result<Self, QueryError> {
        let runs = consolidate_sort_runs::<EncodedFixed128RunCodec>(
            &tmp.path,
            runs,
            index_merge_fan_in().min(MAX_ENCODED_MERGE_FAN_IN),
            read_buffer_bytes,
        )?;
        let mut readers = Vec::with_capacity(runs.len());
        let mut heads = Vec::with_capacity(runs.len());
        for path in runs {
            let mut reader = EncodedFixed128RunReader::open(&path, read_buffer_bytes)?;
            if let Some(record) = reader.next_record()? {
                readers.push(reader);
                heads.push(Some(record));
            }
        }
        let mut tail = tail.into_iter();
        if let Some(head) = tail.next() {
            heads.push(Some(head));
        }
        Ok(Self {
            _tmp: tmp,
            readers,
            tournament: RunHeadTournament::new(heads),
            previous: None,
            tail,
        })
    }
}

impl Iterator for EncodedFixed128RunMerger {
    type Item = Result<u128, QueryError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let run = self.tournament.winner()?;
            let next = match if run == self.readers.len() {
                Ok(self.tail.next())
            } else {
                self.readers[run].next_record()
            } {
                Ok(next) => next,
                Err(err) => return Some(Err(err)),
            };
            let record = self
                .tournament
                .replace(run, next)
                .expect("fixed encoded run winner has live head");
            if self.previous == Some(record) {
                continue;
            }
            self.previous = Some(record);
            return Some(Ok(record));
        }
    }
}

impl EncodedIndexSorter {
    fn with_external_merge_reserve(mut self) -> Self {
        if let EncodedSortStorage::Fixed128 { records, .. } = &mut self.storage {
            // Keep the tail allocation alive through consolidation/final merge.
            // All readers and the consolidation writer fit in this reservation.
            let read_bytes = (self.run_bytes / 32 / MAX_ENCODED_MERGE_FAN_IN).min(4 * 1024 * 1024);
            let reserve = read_bytes * MAX_ENCODED_MERGE_FAN_IN + 1024 * 1024;
            if read_bytes >= 64 * 1024 && reserve < self.run_bytes / 4 {
                debug_assert!(records.is_empty());
                *records = Vec::new();
                *records = Vec::with_capacity((self.run_bytes - reserve) / 16);
                self.tail_read_buffer = read_bytes;
            }
        }
        self
    }
    fn new(program: Arc<CompiledIndexKeyProgram>, run_bytes: usize) -> Self {
        let run_bytes = run_bytes.max(1024 * 1024);
        let storage = if let Some(record_width) = program.fixed_record_width() {
            let key_width = record_width - 6;
            if record_width <= 16 {
                // Rank-partition the u128 records in place before sorting
                // disjoint slices. No second record-sized merge vector is
                // needed, so the whole governed envelope stores input rows.
                EncodedSortStorage::Fixed128 {
                    key_width,
                    stride: record_width,
                    records: Vec::with_capacity(run_bytes / std::mem::size_of::<u128>()),
                }
            } else {
                // Wide fixed records sort immutable arena ordinals with the
                // in-place MSD path below. Capacity consists of one record
                // arena plus one u32 ordinal per row; no second arena-sized
                // radix scratch is allocated.
                let capacity = run_bytes / (record_width + std::mem::size_of::<u32>());
                EncodedSortStorage::Fixed {
                    key_width,
                    stride: record_width,
                    bytes: Vec::with_capacity(capacity * record_width),
                    order: Vec::with_capacity(capacity),
                }
            }
        } else {
            // The variable radix sort permutes descriptors in place.
            EncodedSortStorage::Variable {
                arena: Vec::with_capacity(encoded_var_arena_capacity(run_bytes)),
                records: Vec::with_capacity(
                    (run_bytes / 3 / std::mem::size_of::<EncodedVarDescriptor>()).max(1),
                ),
                dictionary_sampled: false,
            }
        };
        Self {
            program,
            storage,
            run_bytes,
            tmp: None,
            runs: Vec::new(),
            sort_degree: index_sort_parallel_degree(),
            tail_read_buffer: 0,
        }
    }

    fn with_sort_degree(mut self, degree: usize) -> Self {
        self.sort_degree = degree.max(1);
        self
    }

    fn intern_pending_key(
        keys: &mut Vec<EncodedInternedKey>,
        lookup: &mut EncodedInternedLookup,
        pending: EncodedPendingIndexRecord,
    ) -> Result<u32, QueryError> {
        Self::intern_key(
            keys,
            lookup,
            &pending.order_key,
            pending.materialized_key.as_deref(),
            pending.has_null,
        )
    }

    fn intern_key(
        keys: &mut Vec<EncodedInternedKey>,
        lookup: &mut EncodedInternedLookup,
        order: &[u8],
        payload: Option<&[u8]>,
        has_null: bool,
    ) -> Result<u32, QueryError> {
        let mut hasher = lookup.hasher().build_hasher();
        order.hash(&mut hasher);
        payload.hash(&mut hasher);
        has_null.hash(&mut hasher);
        let hash = hasher.finish();
        match lookup.raw_entry_mut().from_hash(hash, |key| {
            key.order_key.as_slice() == order
                && key.materialized_key.as_deref() == payload
                && key.has_null == has_null
        }) {
            hashbrown::hash_map::RawEntryMut::Occupied(entry) => Ok(*entry.get()),
            hashbrown::hash_map::RawEntryMut::Vacant(entry) => {
                let key_id = u32::try_from(keys.len()).map_err(|_| {
                    error(
                        crate::error::catalog::ER_OUT_OF_RESOURCES,
                        "encoded index dictionary exceeds u32 key ids",
                    )
                })?;
                let key = EncodedInternedKey {
                    order_key: order.to_vec(),
                    materialized_key: payload.map(<[u8]>::to_vec),
                    has_null,
                };
                entry.insert_hashed_nocheck(hash, key.clone(), key_id);
                keys.push(key);
                Ok(key_id)
            }
        }
    }

    /// Promote a sampled low-cardinality variable sorter into dictionary-id
    /// records. High-cardinality samples keep the existing arena/descriptor
    /// oracle unchanged.
    fn maybe_promote_variable_dictionary(&mut self) -> Result<(), QueryError> {
        self.maybe_promote_variable_dictionary_after(VARIABLE_DICTIONARY_SAMPLE_ROWS)
    }

    fn maybe_promote_variable_dictionary_after(
        &mut self,
        sample_rows: usize,
    ) -> Result<(), QueryError> {
        let should_sample = matches!(
            &self.storage,
            EncodedSortStorage::Variable {
                records,
                dictionary_sampled: false,
                ..
            } if records.len() >= sample_rows
        );
        if !should_sample {
            return Ok(());
        }

        let placeholder = EncodedSortStorage::Variable {
            arena: Vec::new(),
            records: Vec::new(),
            dictionary_sampled: true,
        };
        let EncodedSortStorage::Variable {
            arena,
            records,
            dictionary_sampled: _,
        } = std::mem::replace(&mut self.storage, placeholder)
        else {
            unreachable!("dictionary promotion shape changed")
        };

        let dictionary_budget = (self.run_bytes / 8).max(64 * 1024);
        let record_capacity =
            self.run_bytes.saturating_sub(dictionary_budget) / (2 * std::mem::size_of::<u128>());
        if record_capacity < records.len() {
            self.storage = EncodedSortStorage::Variable {
                arena,
                records,
                dictionary_sampled: true,
            };
            return Ok(());
        }

        let initial_keys = records
            .len()
            .min(VARIABLE_DICTIONARY_SAMPLE_DISTINCT_MAX)
            .min(dictionary_budget / 1024)
            .max(1);
        let mut keys = Vec::with_capacity(initial_keys);
        let mut lookup =
            hashbrown::HashMap::with_capacity_and_hasher(initial_keys, ahash::RandomState::new());
        let mut packed = Vec::with_capacity(record_capacity.max(records.len()));
        let mut dictionary_bytes = 0usize;
        for descriptor in &records {
            let payload = descriptor_materialized_key(&arena, descriptor);
            let prior = keys.len();
            let key_id = Self::intern_key(
                &mut keys,
                &mut lookup,
                descriptor_order_key(&arena, descriptor),
                (!payload.is_empty()).then_some(payload),
                descriptor.has_null,
            )?;
            if keys.len() != prior {
                dictionary_bytes += interned_key_capacity_bytes(&keys[key_id as usize]);
            }
            if keys.len() > VARIABLE_DICTIONARY_SAMPLE_DISTINCT_MAX
                || dictionary_bytes > dictionary_budget
            {
                self.storage = EncodedSortStorage::Variable {
                    arena,
                    records,
                    dictionary_sampled: true,
                };
                return Ok(());
            }
            packed.push(pack_interned_record(key_id, key_id, descriptor.row_id));
        }
        self.storage = EncodedSortStorage::Interned {
            dictionary_bytes,
            keys,
            lookup,
            records: packed,
            dictionary_budget,
        };
        INDEX_BUILD_DICTIONARY_BUILDS.fetch_add(1, Ordering::Relaxed);
        INDEX_BUILD_DICTIONARY_ROWS.fetch_add(records.len() as u64, Ordering::Relaxed);
        Ok(())
    }

    /// Append fixed records produced by a worker-local projected heap decoder.
    /// Each record is already `[order_key | RowId]`, so this path performs no
    /// `Value`, `IndexKey`, pending-record, or per-row heap allocation.
    fn push_fixed_batch(&mut self, data_dir: &Path, batch: &[u8]) -> Result<(), QueryError> {
        let stride = match &self.storage {
            EncodedSortStorage::Fixed128 { stride, .. }
            | EncodedSortStorage::Fixed { stride, .. } => *stride,
            EncodedSortStorage::Variable { .. } | EncodedSortStorage::Interned { .. } => {
                return Err(error(
                    crate::error::catalog::ER_GET_ERRNO,
                    "fixed encoded batch was sent to a variable sorter",
                ));
            }
        };
        if batch.len() % stride != 0 {
            return Err(error(
                crate::error::catalog::ER_GET_ERRNO,
                "fixed encoded batch has an invalid stride",
            ));
        }
        let mut remaining = batch;
        while !remaining.is_empty() {
            if self.len() != 0 && self.next_record_exceeds_capacity(stride, 0) {
                self.flush_run(data_dir)?;
            }
            self.ensure_next_record_fits_capacity(stride, 0)?;
            // Admit a whole prefix against the already-reserved capacity.
            // Crossing the boundary still spills before any Vec can grow.
            let count = match &self.storage {
                EncodedSortStorage::Fixed128 { records, .. } => records.capacity() - records.len(),
                EncodedSortStorage::Fixed { bytes, order, .. } => {
                    ((bytes.capacity() - bytes.len()) / stride).min(order.capacity() - order.len())
                }
                _ => unreachable!(),
            }
            .min(remaining.len() / stride);
            let (prefix, tail) = remaining.split_at(count * stride);
            match &mut self.storage {
                EncodedSortStorage::Fixed128 { records, .. } => {
                    append_fixed128_records(records, prefix, stride);
                }
                EncodedSortStorage::Fixed { bytes, order, .. } => {
                    let first = bytes.len() / stride;
                    bytes.extend_from_slice(prefix);
                    order.extend((first..first + count).map(|ordinal| ordinal as u32));
                }
                _ => unreachable!(),
            }
            remaining = tail;
        }
        Ok(())
    }

    fn push_fixed_keys_with_row_ids(
        &mut self,
        data_dir: &Path,
        keys: &[u8],
        key_width: usize,
        row_ids: &[RowId],
    ) -> Result<(), QueryError> {
        if keys.len() != row_ids.len().saturating_mul(key_width) {
            return Err(error(
                crate::error::catalog::ER_GET_ERRNO,
                "fixed encoded LOAD key batch does not match inserted rows",
            ));
        }
        let stride = key_width + 6;
        let mut position = 0;
        while position < row_ids.len() {
            if self.len() != 0 && self.next_record_exceeds_capacity(stride, 0) {
                self.flush_run(data_dir)?;
            }
            self.ensure_next_record_fits_capacity(stride, 0)?;
            // A whole prefix fits the existing reservation. Select the
            // storage layout and check capacity once for that prefix.
            let remaining = &row_ids[position..];
            let count = match &mut self.storage {
                EncodedSortStorage::Fixed128 {
                    key_width: expected,
                    records,
                    ..
                } if *expected == key_width => {
                    let count = remaining.len().min(records.capacity() - records.len());
                    for (key, row_id) in keys[position * key_width..]
                        .chunks_exact(key_width)
                        .zip(&remaining[..count])
                    {
                        let mut encoded = [0u8; 16];
                        encoded[..key_width].copy_from_slice(key);
                        encoded[key_width..key_width + 4]
                            .copy_from_slice(&row_id.page_id.to_be_bytes());
                        encoded[key_width + 4..stride]
                            .copy_from_slice(&row_id.slot_id.to_be_bytes());
                        records.push(u128::from_be_bytes(encoded));
                    }
                    count
                }
                EncodedSortStorage::Fixed {
                    key_width: expected,
                    bytes,
                    order,
                    ..
                } if *expected == key_width => {
                    let first = bytes.len() / stride;
                    let count = remaining
                        .len()
                        .min((bytes.capacity() - bytes.len()) / stride)
                        .min(order.capacity() - order.len());
                    for (key, row_id) in keys[position * key_width..]
                        .chunks_exact(key_width)
                        .zip(&remaining[..count])
                    {
                        bytes.extend_from_slice(key);
                        bytes.extend_from_slice(&row_id.page_id.to_be_bytes());
                        bytes.extend_from_slice(&row_id.slot_id.to_be_bytes());
                    }
                    order.extend((first..first + count).map(|ordinal| ordinal as u32));
                    count
                }
                _ => {
                    return Err(error(
                        crate::error::catalog::ER_GET_ERRNO,
                        "fixed encoded LOAD key does not match sorter schema",
                    ))
                }
            };
            position += count;
        }
        Ok(())
    }

    fn push_row(
        &mut self,
        data_dir: &Path,
        table: &TableSchema,
        values: &[Value],
        row_id: RowId,
    ) -> Result<(), QueryError> {
        if self.program.fixed_ops.is_some() && self.program.direct_parts.is_some() {
            let mut record = Vec::with_capacity(
                self.program
                    .fixed_record_width()
                    .expect("fixed program exposes record width"),
            );
            self.program.encode_fixed_values_into(values, &mut record)?;
            record.extend_from_slice(&row_id.page_id.to_be_bytes());
            record.extend_from_slice(&row_id.slot_id.to_be_bytes());
            return self.push_fixed_batch(data_dir, &record);
        }
        for pending in self.program.encode_row(table, values)? {
            self.push(data_dir, pending, row_id)?;
        }
        Ok(())
    }

    fn push(
        &mut self,
        data_dir: &Path,
        pending: EncodedPendingIndexRecord,
        row_id: RowId,
    ) -> Result<(), QueryError> {
        self.push_key(
            data_dir, &pending.order_key, pending.materialized_key.as_deref(), pending.has_null, row_id,
        )
    }

    fn push_key(
        &mut self,
        data_dir: &Path,
        key: &[u8],
        payload: Option<&[u8]>,
        has_null: bool,
        row_id: RowId,
    ) -> Result<(), QueryError> {
        let order_bytes = key.len();
        let payload_bytes = payload.map_or(0, <[u8]>::len);
        if self.len() != 0 && self.next_record_exceeds_capacity(order_bytes, payload_bytes) {
            self.flush_run(data_dir)?;
        }
        self.ensure_next_record_fits_capacity(order_bytes, payload_bytes)?;
        match &mut self.storage {
            EncodedSortStorage::Fixed128 {
                key_width,
                stride,
                records,
            } => {
                if payload.is_some() || key.len() != *key_width {
                    return Err(error(
                        crate::error::catalog::ER_GET_ERRNO,
                        "fixed128 encoded sorter received variable record",
                    ));
                }
                let mut encoded = [0u8; 16];
                encoded[..*key_width].copy_from_slice(key);
                encoded[*key_width..*key_width + 4].copy_from_slice(&row_id.page_id.to_be_bytes());
                encoded[*key_width + 4..*stride].copy_from_slice(&row_id.slot_id.to_be_bytes());
                records.push(u128::from_be_bytes(encoded));
            }
            EncodedSortStorage::Fixed {
                key_width,
                stride,
                bytes,
                order,
            } => {
                if payload.is_some() || key.len() != *key_width {
                    return Err(error(
                        crate::error::catalog::ER_GET_ERRNO,
                        "fixed encoded sorter received variable record",
                    ));
                }
                bytes.extend_from_slice(key);
                bytes.extend_from_slice(&row_id.page_id.to_be_bytes());
                bytes.extend_from_slice(&row_id.slot_id.to_be_bytes());
                order.push((bytes.len() / *stride - 1) as u32);
                debug_assert_eq!(bytes.len() % *stride, 0);
            }
            EncodedSortStorage::Variable { arena, records, .. } => {
                let order_start = u32::try_from(arena.len()).map_err(encoded_arena_too_large)?;
                let order_len =
                    u32::try_from(key.len()).map_err(encoded_arena_too_large)?;
                arena.extend_from_slice(key);
                let payload_start = u32::try_from(arena.len()).map_err(encoded_arena_too_large)?;
                let payload_len =
                    u32::try_from(payload.map_or(0, <[u8]>::len))
                        .map_err(encoded_arena_too_large)?;
                if let Some(payload) = payload {
                    arena.extend_from_slice(payload);
                }
                records.push(EncodedVarDescriptor {
                    order_start,
                    order_len,
                    payload_start,
                    payload_len,
                    row_id,
                    has_null,
                });
            }
            EncodedSortStorage::Interned {
                keys,
                lookup,
                records,
                dictionary_bytes,
                ..
            } => {
                let previous_len = keys.len();
                let key_id = Self::intern_key(keys, lookup, key, payload, has_null)?;
                if keys.len() != previous_len {
                    *dictionary_bytes += interned_key_capacity_bytes(&keys[key_id as usize]);
                }
                records.push(pack_interned_record(key_id, key_id, row_id));
            }
        }
        self.maybe_promote_variable_dictionary()?;
        Ok(())
    }

    fn len(&self) -> usize {
        match &self.storage {
            EncodedSortStorage::Fixed128 { records, .. } => records.len(),
            EncodedSortStorage::Fixed { order, .. } => order.len(),
            EncodedSortStorage::Variable { records, .. } => records.len(),
            EncodedSortStorage::Interned { records, .. } => records.len(),
        }
    }

    /// Return whether appending one record would make any owned Vec grow.
    ///
    /// The constructor divides `run_bytes` across the resident source arena,
    /// the ordinal/descriptor array and the equally-sized sorting scratch.
    /// Testing only `len * stride` here used to let Vec's geometric growth
    /// escape that division: a wide fixed-key run could retain roughly the
    /// complete budget as source bytes and then allocate another complete
    /// budget for radix scratch. Spill at the pre-reserved capacity boundary
    /// so the reservation continues to describe the peak allocation by
    /// capacity, not merely the currently initialized length.
    fn next_record_exceeds_capacity(&self, order_bytes: usize, payload_bytes: usize) -> bool {
        match &self.storage {
            EncodedSortStorage::Fixed128 { records, .. } => records.len() == records.capacity(),
            EncodedSortStorage::Fixed {
                bytes,
                stride,
                order,
                ..
            } => {
                bytes.len().saturating_add(*stride) > bytes.capacity()
                    || order.len() == order.capacity()
            }
            EncodedSortStorage::Variable { arena, records, .. } => {
                !encoded_var_record_fits(arena.len(), order_bytes, payload_bytes, arena.capacity())
                    || records.len() == records.capacity()
            }
            EncodedSortStorage::Interned {
                records,
                dictionary_budget,
                dictionary_bytes,
                ..
            } => {
                records.len() == records.capacity()
                    || dictionary_bytes
                        .saturating_add(order_bytes)
                        .saturating_add(payload_bytes)
                        > *dictionary_budget
            }
        }
    }

    fn ensure_next_record_fits_capacity(
        &self,
        order_bytes: usize,
        payload_bytes: usize,
    ) -> Result<(), QueryError> {
        if !self.next_record_exceeds_capacity(order_bytes, payload_bytes) {
            return Ok(());
        }
        Err(error(
            crate::error::catalog::ER_OUTOFMEMORY,
            format!(
                "encoded index record exceeds the bounded sort run capacity ({} bytes)",
                self.run_bytes
            ),
        ))
    }

    fn capacity_bytes(&self) -> usize {
        match &self.storage {
            EncodedSortStorage::Fixed128 { records, .. } => records
                .capacity()
                .saturating_mul(std::mem::size_of::<u128>()),
            EncodedSortStorage::Fixed { bytes, order, .. } => bytes
                .capacity()
                .saturating_add(order.capacity().saturating_mul(std::mem::size_of::<u32>())),
            EncodedSortStorage::Variable { arena, records, .. } => arena.capacity().saturating_add(
                records
                    .capacity()
                    .saturating_mul(std::mem::size_of::<EncodedVarDescriptor>()),
            ),
            EncodedSortStorage::Interned {
                records,
                dictionary_budget,
                ..
            } => records
                .capacity()
                .saturating_mul(2 * std::mem::size_of::<u128>())
                .saturating_add(*dictionary_budget),
        }
    }

    fn sort_current(&mut self) {
        let _timer = IndexBuildSortTimer::start();
        match &mut self.storage {
            EncodedSortStorage::Fixed128 { records, .. } => {
                if !records.windows(2).any(|pair| pair[0] > pair[1]) {
                    records.dedup();
                } else {
                    parallel_sort_fixed128_in_place(records, self.sort_degree);
                }
            }
            EncodedSortStorage::Fixed {
                stride,
                bytes,
                order,
                ..
            } => {
                // Keep the compact arena immutable and sort its already-owned
                // ordinals in place. The full-record comparison preserves the
                // old stable-key/monotone-RowId total order.
                parallel_msd_sort_fixed_ordinals(bytes, *stride, order, self.sort_degree);
            }
            EncodedSortStorage::Variable { arena, records, .. } => {
                radix_sort_variable_descriptors(arena, records, self.sort_degree);
                records.dedup_by(|left, right| {
                    left.row_id == right.row_id
                        && descriptor_order_key(arena, left) == descriptor_order_key(arena, right)
                });
            }
            EncodedSortStorage::Interned { keys, records, .. } => {
                let mut key_ids = (0..keys.len() as u32).collect::<Vec<_>>();
                key_ids.sort_unstable_by(|left, right| {
                    keys[*left as usize]
                        .order_key
                        .cmp(&keys[*right as usize].order_key)
                });
                let mut rank_by_id = vec![0u32; keys.len()];
                let mut rank = 0u32;
                let mut previous: Option<u32> = None;
                for key_id in key_ids {
                    if previous.is_some_and(|prior| {
                        keys[prior as usize].order_key != keys[key_id as usize].order_key
                    }) {
                        rank = rank.saturating_add(1);
                    }
                    rank_by_id[key_id as usize] = rank;
                    previous = Some(key_id);
                }
                for record in records.iter_mut() {
                    let key_id = interned_record_key_id(*record);
                    *record = pack_interned_record(
                        rank_by_id[key_id as usize],
                        key_id,
                        interned_record_row_id(*record),
                    );
                }
                crate::util::par_sort::parallel_sort_unstable_dedup_by(
                    records,
                    self.sort_degree,
                    |left, right| (left >> 48).cmp(&(right >> 48)),
                );
            }
        }
    }

    fn flush_run(&mut self, data_dir: &Path) -> Result<(), QueryError> {
        if self.len() == 0 {
            return Ok(());
        }
        self.sort_current();
        if self.tmp.is_none() {
            self.tmp = Some(IndexSortTmpDir::create(data_dir)?);
        }
        let path = self
            .tmp
            .as_ref()
            .expect("encoded sorter owns temp dir")
            .path
            .join(format!("encoded-run-{}", self.runs.len()));
        if let EncodedSortStorage::Fixed128 {
            records, stride, ..
        } = &self.storage
        {
            let mut writer = EncodedFixed128RunWriter::create(&path, *stride)?;
            writer.append_batch(records)?;
            writer.finish()?;
        } else {
            let width = match &self.storage {
                EncodedSortStorage::Fixed { key_width, .. } => *key_width,
                _ => 0,
            };
            let mut writer = EncodedRunWriter::create(&path, width)?;
            match &self.storage {
                EncodedSortStorage::Fixed128 { .. } => unreachable!(),
                EncodedSortStorage::Fixed {
                    key_width,
                    stride,
                    bytes,
                    order,
                    ..
                } => {
                    for ordinal in order {
                        let start = *ordinal as usize * *stride;
                        let record = &bytes[start..start + *stride];
                        // The arena already has the fixed run's big-endian
                        // key and RowId. Only its trailing NULL flag is absent.
                        let has_null = fixed_order_key_has_null(
                            &record[..*key_width],
                            self.program.fixed_ops.as_deref().unwrap(),
                        );
                        writer
                            .writer
                            .write_all(record)
                            .and_then(|_| writer.writer.write_all(&[u8::from(has_null)]))
                            .map_err(io_err)?;
                    }
                }
                EncodedSortStorage::Variable { arena, records, .. } => {
                    for descriptor in records {
                        let payload = descriptor_materialized_key(arena, descriptor);
                        writer.append(
                            descriptor_order_key(arena, descriptor),
                            (!payload.is_empty()).then_some(payload),
                            descriptor.row_id,
                            descriptor.has_null,
                        )?;
                    }
                }
                EncodedSortStorage::Interned { keys, records, .. } => {
                    for record in records {
                        let key = &keys[interned_record_key_id(*record) as usize];
                        writer.append(
                            &key.order_key,
                            key.materialized_key.as_deref(),
                            interned_record_row_id(*record),
                            key.has_null,
                        )?;
                    }
                }
            }
            writer.finish()?;
        }
        if let Ok(meta) = fs::metadata(&path) {
            record_spill_bytes_written(meta.len());
        }
        self.runs.push(path);
        INDEX_BUILD_ENCODED_RUNS.fetch_add(1, Ordering::Relaxed);
        self.clear_current();
        Ok(())
    }

    fn clear_current(&mut self) {
        match &mut self.storage {
            EncodedSortStorage::Fixed128 { records, .. } => records.clear(),
            EncodedSortStorage::Fixed { bytes, order, .. } => {
                bytes.clear();
                order.clear();
            }
            EncodedSortStorage::Variable { arena, records, .. } => {
                arena.clear();
                records.clear();
            }
            EncodedSortStorage::Interned {
                keys,
                lookup,
                records,
                dictionary_bytes,
                ..
            } => {
                keys.clear();
                lookup.clear();
                records.clear();
                *dictionary_bytes = 0;
            }
        }
    }

    fn finish(mut self, data_dir: &Path) -> Result<EncodedSortedRecords, QueryError> {
        if self.runs.is_empty() {
            self.sort_current();
            return Ok(match self.storage {
                EncodedSortStorage::Fixed128 {
                    key_width,
                    stride,
                    records,
                } => EncodedSortedRecords::Fixed128 {
                    key_width,
                    stride,
                    records,
                },
                EncodedSortStorage::Fixed {
                    key_width,
                    stride,
                    bytes,
                    order,
                    ..
                } => EncodedSortedRecords::Fixed {
                    key_width,
                    stride,
                    bytes,
                    order,
                },
                EncodedSortStorage::Variable { arena, records, .. } => {
                    EncodedSortedRecords::Variable { arena, records }
                }
                EncodedSortStorage::Interned { keys, records, .. } => {
                    EncodedSortedRecords::Interned { keys, records }
                }
            });
        }
        let mut tail = Vec::new();
        if self.tail_read_buffer != 0 {
            self.sort_current();
            if let EncodedSortStorage::Fixed128 { records, .. } = &mut self.storage {
                tail = std::mem::take(records);
            }
        } else {
            self.flush_run(data_dir)?;
        }
        let fixed128 = match &self.storage {
            EncodedSortStorage::Fixed128 {
                key_width, stride, ..
            } => Some((*key_width, *stride)),
            _ => None,
        };
        Ok(EncodedSortedRecords::Spilled {
            tmp: self.tmp.take().expect("encoded runs own temp dir"),
            runs: self.runs,
            fixed128,
            tail,
            read_buffer_bytes: if self.tail_read_buffer != 0 {
                self.tail_read_buffer
            } else {
                encoded_merge_read_buffer_bytes(self.run_bytes)
            },
        })
    }
}

fn encoded_arena_too_large(_: std::num::TryFromIntError) -> QueryError {
    error(
        crate::error::catalog::ER_OUT_OF_RESOURCES,
        "encoded index sort arena exceeds 4 GiB",
    )
}

fn descriptor_order_key<'a>(arena: &'a [u8], record: &EncodedVarDescriptor) -> &'a [u8] {
    &arena[record.order_start as usize..(record.order_start + record.order_len) as usize]
}

fn descriptor_materialized_key<'a>(arena: &'a [u8], record: &EncodedVarDescriptor) -> &'a [u8] {
    &arena[record.payload_start as usize..(record.payload_start + record.payload_len) as usize]
}

/// Fixed-size copies let the compiler encode each compact record without a
/// variable-length memcpy call. The caller has admitted the entire batch.
fn append_fixed128_records(records: &mut Vec<u128>, batch: &[u8], stride: usize) {
    fn append<const WIDTH: usize>(records: &mut Vec<u128>, batch: &[u8]) {
        records.extend(batch.chunks_exact(WIDTH).map(|record| {
            let mut encoded = [0u8; 16];
            encoded[..WIDTH].copy_from_slice(record);
            u128::from_be_bytes(encoded)
        }));
    }
    match stride {
        1 => append::<1>(records, batch),
        2 => append::<2>(records, batch),
        3 => append::<3>(records, batch),
        4 => append::<4>(records, batch),
        5 => append::<5>(records, batch),
        6 => append::<6>(records, batch),
        7 => append::<7>(records, batch),
        8 => append::<8>(records, batch),
        9 => append::<9>(records, batch),
        10 => append::<10>(records, batch),
        11 => append::<11>(records, batch),
        12 => append::<12>(records, batch),
        13 => append::<13>(records, batch),
        14 => append::<14>(records, batch),
        15 => append::<15>(records, batch),
        16 => append::<16>(records, batch),
        _ => unreachable!("compact records fit in u128"),
    }
}

const FIXED_MSD_COMPARISON_CUTOFF: usize = 128;

#[derive(Clone, Copy)]
struct FixedOrdinalSortTask {
    lo: usize,
    hi: usize,
    position: usize,
}

fn fixed_ordinal_cmp(bytes: &[u8], stride: usize, left: u32, right: u32) -> std::cmp::Ordering {
    let left = left as usize * stride;
    let right = right as usize * stride;
    bytes[left..left + stride].cmp(&bytes[right..right + stride])
}

/// Parallel out-of-place MSD partition sort for compact fixed records.
///
/// Records share every bit above their most significant varying bit, so the
/// next `PARTITION_BITS` varying bits (gathered past constant bits) form an
/// order-preserving bucket number. One parallel histogram pass and one
/// parallel scatter into a governed scratch Vec place every bucket, then
/// buckets sort independently. The sorted scratch (allocated at the source
/// capacity, so sorter admission is unchanged) replaces `records` and no
/// copy-back pass is needed. Returns false, leaving `records` untouched, when
/// the input is too small or the scratch cannot be admitted.
fn parallel_partition_sort_fixed128(records: &mut Vec<u128>, degree: usize) -> bool {
    const MIN_ROWS: usize = 1024 * 1024;
    const PARTITION_BITS: u32 = 11;
    let rows = records.len();
    if degree <= 1 || rows < MIN_ROWS {
        return false;
    }
    let Some(_scratch_charge) =
        crate::engine::executor::mem_budget::ControlledMemoryCharge::try_new_optional(
            crate::engine::executor::mem_budget::ControlledMemoryCategory::StorageScratch,
            records
                .capacity()
                .saturating_mul(std::mem::size_of::<u128>()),
        )
    else {
        return false;
    };
    let workers = degree.min(rows / (MIN_ROWS / 8)).max(2);
    let chunk_rows = rows.div_ceil(workers);
    let first = records[0];
    let varying = crate::util::thread_spawn::scope(|scope| {
        records
            .chunks(chunk_rows)
            .map(|chunk| {
                scope.spawn(move || {
                    chunk
                        .iter()
                        .fold(0u128, |bits, record| bits | (record ^ first))
                })
            })
            .collect::<Vec<_>>()
            .into_iter()
            .fold(0u128, |bits, handle| {
                bits | handle.join().expect("fixed partition mask worker panicked")
            })
    });
    if varying == 0 {
        records.truncate(1);
        return true;
    }
    // Most significant varying bit positions, highest first.
    let mut positions = Vec::with_capacity(PARTITION_BITS as usize);
    let mut remaining = varying;
    while remaining != 0 && positions.len() < PARTITION_BITS as usize {
        let position = 127 - remaining.leading_zeros();
        positions.push(position);
        remaining &= !(1u128 << position);
    }
    let positions = positions.as_slice();
    let shift = *positions.last().expect("varying records have bucket bits");
    let contiguous = positions[0] - shift + 1 == positions.len() as u32;
    let mask = (1usize << positions.len()) - 1;
    let bucket_of = move |record: u128| {
        // Numeric order keys commonly expose one contiguous varying range.
        // Extract it once rather than shifting a u128 for every bucket bit.
        // Sparse schemas retain the exact bit-gathering order below.
        if contiguous {
            return (record >> shift) as usize & mask;
        }
        positions.iter().fold(0usize, |bucket, position| {
            (bucket << 1) | ((record >> position) & 1) as usize
        })
    };
    let buckets = 1usize << positions.len();
    let histograms = crate::util::thread_spawn::scope(|scope| {
        records
            .chunks(chunk_rows)
            .map(|chunk| {
                scope.spawn(move || {
                    let mut counts = vec![0usize; buckets];
                    for record in chunk {
                        counts[bucket_of(*record)] += 1;
                    }
                    counts
                })
            })
            .collect::<Vec<_>>()
            .into_iter()
            .map(|handle| {
                handle
                    .join()
                    .expect("fixed partition histogram worker panicked")
            })
            .collect::<Vec<_>>()
    });
    // Bucket-major, then chunk-major, destination offsets.
    let mut starts = vec![vec![0usize; buckets]; histograms.len()];
    let mut bounds = Vec::with_capacity(buckets + 1);
    let mut offset = 0usize;
    for bucket in 0..buckets {
        bounds.push(offset);
        for (chunk, counts) in histograms.iter().enumerate() {
            starts[chunk][bucket] = offset;
            offset += counts[bucket];
        }
    }
    bounds.push(offset);
    debug_assert_eq!(offset, rows);
    let mut scratch = Vec::<u128>::with_capacity(records.capacity());
    struct ScatterTarget(*mut u128);
    // SAFETY: every worker writes only the disjoint destination slots
    // reserved for its chunk by the prefix sums above.
    unsafe impl Sync for ScatterTarget {}
    let target = ScatterTarget(scratch.as_mut_ptr());
    crate::util::thread_spawn::scope(|scope| {
        for (chunk, mut cursor) in records.chunks(chunk_rows).zip(starts) {
            let target = &target;
            scope.spawn(move || {
                for record in chunk {
                    let slot = &mut cursor[bucket_of(*record)];
                    // SAFETY: `slot` stays inside this chunk's reserved range
                    // of `0..rows`, within the scratch capacity.
                    unsafe { target.0.add(*slot).write(*record) };
                    *slot += 1;
                }
            });
        }
    });
    // SAFETY: the scatter initialized each of the `rows` slots exactly once.
    unsafe { scratch.set_len(rows) };
    let mut slices = Vec::new();
    let mut rest = scratch.as_mut_slice();
    for range in bounds.windows(2) {
        let (bucket, tail) = rest.split_at_mut(range[1] - range[0]);
        if bucket.len() > 1 {
            slices.push(bucket);
        }
        rest = tail;
    }
    // Pop the largest buckets first so a skewed bucket cannot start last.
    slices.sort_unstable_by_key(|bucket| bucket.len());
    let sorters = degree.min(slices.len()).max(1);
    let queue = Mutex::new(slices);
    crate::util::thread_spawn::scope(|scope| {
        for _ in 0..sorters {
            scope.spawn(|| loop {
                let Some(bucket) = queue.lock().unwrap_or_else(|e| e.into_inner()).pop() else {
                    return;
                };
                if !try_sort_compact_fixed128(bucket) {
                    bucket.sort_unstable();
                }
            });
        }
    });
    *records = scratch;
    records.dedup();
    true
}

/// Split a fixed-width run into ordered rank ranges without a second arena.
/// `select_nth_unstable` guarantees every left value is <= every right value;
/// each disjoint range can then be sorted on its own worker and deduplicated
/// once across all boundaries.
fn parallel_sort_fixed128_in_place(records: &mut Vec<u128>, degree: usize) {
    const MIN_PARALLEL_ROWS: usize = 256 * 1024;
    if degree > 1 && parallel_partition_sort_fixed128(records, degree) {
        return;
    }
    if degree <= 1 || records.len() < MIN_PARALLEL_ROWS {
        if !try_sort_compact_fixed128(records) {
            records.sort_unstable();
        }
        records.dedup();
        return;
    }

    fn partition<'a>(data: &'a mut [u128], parts: usize, output: &mut Vec<&'a mut [u128]>) {
        if parts <= 1 {
            output.push(data);
            return;
        }
        let left_parts = parts / 2;
        let midpoint = data.len() * left_parts / parts;
        data.select_nth_unstable(midpoint);
        let (left, right) = data.split_at_mut(midpoint);
        partition(left, left_parts, output);
        partition(right, parts - left_parts, output);
    }

    let workers = degree.min(records.len() / (MIN_PARALLEL_ROWS / 2)).max(2);
    crate::util::thread_spawn::scope(|scope| {
        let mut partitions = Vec::with_capacity(workers);
        partition(records, workers, &mut partitions);
        for partition in partitions {
            scope.spawn(move || partition.sort_unstable());
        }
    });
    records.dedup();
}

/// Discard only bits that are identical in every record. Extracting the
/// remaining bits preserves the unsigned total order, including RowId ties.
/// Packing and restoring reuse the input allocation, so run admission and
/// spill boundaries are unchanged.
fn try_sort_compact_fixed128(records: &mut [u128]) -> bool {
    if records.len() >= 4096 {
        // The comparison sorter handles long monotone runs especially well;
        // avoid paying two conversion passes for those inputs.
        let inversions = records
            .windows(2)
            .take(1024)
            .filter(|pair| pair[0] > pair[1])
            .count();
        if !(64..=960).contains(&inversions) {
            return false;
        }
        #[cfg(target_arch = "x86_64")]
        if std::is_x86_feature_detected!("bmi2") {
            // SAFETY: BMI2 was checked at runtime. The helper stays inside the
            // initialized allocation and restores every u128 before returning.
            return unsafe { sort_compact_fixed128_bmi2(records) };
        }
        return sort_compact_fixed128_portable(records);
    }
    let _ = records;
    false
}

/// Gather a few contiguous varying-bit ranges instead of requiring BMI2.
/// The key encoding and RowId remain one unsigned total-order identity.
/// Highly fragmented masks or more than 64 varying bits use the u128 sorter.
fn sort_compact_fixed128_portable(records: &mut [u128]) -> bool {
    let Some(&first) = records.first() else {
        return true;
    };
    let bit_limit = if records.len() < 16 * 1024 {
        32
    } else if records.len() < 64 * 1024 {
        48
    } else {
        64
    };
    let mut varying = 0u128;
    for &record in records.iter() {
        varying |= record ^ first;
        if varying.count_ones() > bit_limit {
            return false;
        }
    }
    if varying == 0 {
        return true;
    }
    let mut ranges = [(0u32, 0u32, 0u64); 6];
    let mut count = 0;
    let mut remaining = varying;
    let mut target = 0;
    while remaining != 0 {
        if count == ranges.len() {
            return false;
        }
        let source = remaining.trailing_zeros();
        let bits = (remaining >> source).trailing_ones();
        let mask = if bits == 64 {
            u64::MAX
        } else {
            (1u64 << bits) - 1
        };
        ranges[count] = (source, target, mask);
        remaining &= !(u128::from(mask) << source);
        target += bits;
        count += 1;
    }
    let ranges = &ranges[..count];
    let fixed = first & !varying;
    let pointer = records.as_mut_ptr();
    let length = records.len();
    // SAFETY: each forward write occupies 8*i after reading 16*i. Reverse
    // expansion reads 8*i before writing 16*i, so neither direction destroys
    // unread input. Both integer types accept all bits and u128 aligns u64.
    unsafe {
        for i in 0..length {
            let record = *pointer.add(i);
            let mut compact = 0;
            for &(source, target, mask) in ranges {
                compact |= ((record >> source) as u64 & mask) << target;
            }
            *pointer.cast::<u64>().add(i) = compact;
        }
        sort_packed_fixed64(
            std::slice::from_raw_parts_mut(pointer.cast::<u64>(), length * 2),
            varying.count_ones(),
        );
        for i in (0..length).rev() {
            let compact = *pointer.cast::<u64>().add(i);
            let mut record = fixed;
            for &(source, target, mask) in ranges {
                record |= u128::from((compact >> target) & mask) << source;
            }
            *pointer.add(i) = record;
        }
    }
    true
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "bmi2")]
unsafe fn sort_compact_fixed128_bmi2(records: &mut [u128]) -> bool {
    use std::arch::x86_64::{_pdep_u64, _pext_u64};
    let Some(&first) = records.first() else {
        return true;
    };
    let bit_limit = if records.len() < 16 * 1024 {
        32
    } else if records.len() < 64 * 1024 {
        48
    } else {
        64
    };
    let mut varying = 0u128;
    for &record in records.iter() {
        varying |= record ^ first;
        if varying.count_ones() > bit_limit {
            return false;
        }
    }
    let low_mask = varying as u64;
    let high_mask = (varying >> 64) as u64;
    let low_bits = low_mask.count_ones();
    let fixed = first & !varying;
    let length = records.len();
    let pointer = records.as_mut_ptr();
    // SAFETY: forward packing writes at 8*i only after reading at 16*i.
    // Therefore it never overwrites a future source record. u128 alignment
    // is sufficient for u64, and all bit patterns of both types are valid.
    unsafe {
        for index in 0..length {
            let record = *pointer.add(index);
            let low = _pext_u64(record as u64, low_mask);
            let compact = if low_bits == 64 {
                low
            } else {
                low | (_pext_u64((record >> 64) as u64, high_mask) << low_bits)
            };
            *pointer.cast::<u64>().add(index) = compact;
        }
        sort_packed_fixed64(
            std::slice::from_raw_parts_mut(pointer.cast::<u64>(), length * 2),
            varying.count_ones(),
        );
        // Reverse expansion cannot overwrite a compact value not yet read.
        for index in (0..length).rev() {
            let compact = *pointer.cast::<u64>().add(index);
            let high = if low_bits == 64 {
                0
            } else {
                _pdep_u64(compact >> low_bits, high_mask)
            };
            *pointer.add(index) =
                fixed | u128::from(_pdep_u64(compact, low_mask)) | (u128::from(high) << 64);
        }
    }
    true
}

/// Packing u128 records leaves the second half of their allocation available.
/// Reuse it for byte-wise radix passes instead of allocating sort scratch or
/// comparing every pair of compact keys. Only varying bytes need a pass, and
/// the complete packed identity retains both the key and its RowId ordering.
fn sort_packed_fixed64(storage: &mut [u64], varying_bits: u32) {
    let length = storage.len() / 2;
    let (values, scratch) = storage.split_at_mut(length);
    if length < 4096 {
        values.sort_unstable();
        return;
    }
    // The packing mask already established this dense low-bit range. Reuse
    // it instead of rescanning the entire packed arena before sorting.
    let passes = varying_bits.div_ceil(8);
    // Extra radix passes pay off while both halves fit a modest cache
    // working set. High-entropy keys outside that range keep comparison
    // sorting rather than repeatedly scattering through a large arena.
    let pass_limit = if (16 * 1024..64 * 1024).contains(&length) {
        6
    } else {
        4
    };
    if passes > pass_limit {
        values.sort_unstable();
        return;
    }
    let mut in_scratch = false;
    for shift in (0..varying_bits).step_by(8) {
        let (source, target) = if in_scratch {
            (&scratch[..], &mut values[..])
        } else {
            (&values[..], &mut scratch[..])
        };
        let mut counts = [0usize; 256];
        for value in source {
            counts[((value >> shift) & 255) as usize] += 1;
        }
        let mut offset = 0;
        for count in &mut counts {
            let size = *count;
            *count = offset;
            offset += size;
        }
        for &value in source {
            let slot = &mut counts[((value >> shift) & 255) as usize];
            target[*slot] = value;
            *slot += 1;
        }
        in_scratch = !in_scratch;
    }
    if in_scratch {
        values.copy_from_slice(scratch);
    }
}

/// In-place MSD radix over compact ordinals into an immutable fixed-record
/// arena. The coordinator first creates disjoint radix buckets; workers then
/// claim those ranges through an atomic queue, so at most `degree` threads are
/// active and no arena-sized output scratch is needed.
fn parallel_msd_sort_fixed_ordinals(bytes: &[u8], stride: usize, order: &mut [u32], degree: usize) {
    if order.len() < 2 {
        return;
    }
    // Ordered imports and ordered DDL scans already carry the full key/RowId
    // order. Avoid radix partitioning those runs, just as the compact u128
    // sorter does. Compare the complete record so duplicate keys still sort
    // by physical identity and unique validation remains unchanged.
    if order.windows(2).all(|pair| {
        fixed_ordinal_cmp(bytes, stride, pair[0], pair[1]) != std::cmp::Ordering::Greater
    }) {
        return;
    }
    let target_tasks = degree.max(1).saturating_mul(8);
    let mut tasks = vec![FixedOrdinalSortTask {
        lo: 0,
        hi: order.len(),
        position: 0,
    }];
    while tasks.len() < target_tasks {
        let Some((slot, task)) = tasks
            .iter()
            .copied()
            .enumerate()
            .filter(|(_, task)| task.hi - task.lo > FIXED_MSD_COMPARISON_CUTOFF)
            .max_by_key(|(_, task)| task.hi - task.lo)
        else {
            break;
        };
        tasks.swap_remove(slot);
        partition_fixed_ordinal_task(bytes, stride, order, task, &mut tasks);
    }
    if tasks.is_empty() {
        return;
    }

    let workers = degree.max(1).min(tasks.len());
    let next = AtomicUsize::new(0);
    let tasks = &tasks;
    let order_addr = order.as_mut_ptr() as usize;
    crate::util::thread_spawn::scope(|scope| {
        for _ in 0..workers {
            let next = &next;
            scope.spawn(move || loop {
                let slot = next.fetch_add(1, Ordering::Relaxed);
                let Some(task) = tasks.get(slot).copied() else {
                    break;
                };
                // SAFETY: radix partitioning produced pairwise-disjoint task
                // ranges, and the atomic queue hands each task to exactly one
                // worker. `order` remains alive and fixed-capacity for the
                // whole scoped join; `bytes` is immutable.
                let range = unsafe {
                    std::slice::from_raw_parts_mut(
                        (order_addr as *mut u32).add(task.lo),
                        task.hi - task.lo,
                    )
                };
                msd_sort_fixed_ordinal_range(bytes, stride, range, task.position);
            });
        }
    });
}

fn partition_fixed_ordinal_task(
    bytes: &[u8],
    stride: usize,
    order: &mut [u32],
    mut task: FixedOrdinalSortTask,
    output: &mut Vec<FixedOrdinalSortTask>,
) {
    let slice = &mut order[task.lo..task.hi];
    task.position = first_varying_fixed_byte(bytes, stride, slice, task.position);
    if task.position == stride {
        return;
    }
    let counts = partition_fixed_ordinal_slice(bytes, stride, slice, task.position);
    let mut cursor = task.lo;
    for count in counts {
        if count > 1 {
            output.push(FixedOrdinalSortTask {
                lo: cursor,
                hi: cursor + count,
                position: task.position + 1,
            });
        }
        cursor += count;
    }
}

fn first_varying_fixed_byte(bytes: &[u8], stride: usize, order: &[u32], mut pos: usize) -> usize {
    let (&first, rest) = order.split_first().expect("nonempty radix partition");
    let first = first as usize * stride;
    while stride - pos >= 8 {
        let word = |offset| u64::from_be_bytes(bytes[offset..offset + 8].try_into().unwrap());
        let expected = word(first + pos);
        let mut changed = 0;
        for &ordinal in rest {
            changed |= expected ^ word(ordinal as usize * stride + pos);
            if changed >> 56 != 0 {
                return pos;
            }
        }
        if changed != 0 {
            return pos + changed.leading_zeros() as usize / 8;
        }
        pos += 8;
    }
    while pos < stride {
        let expected = bytes[first + pos];
        if rest.iter().any(|&ordinal| bytes[ordinal as usize * stride + pos] != expected) {
            break;
        }
        pos += 1;
    }
    pos
}

fn partition_fixed_ordinal_slice(
    bytes: &[u8],
    stride: usize,
    order: &mut [u32],
    position: usize,
) -> [usize; 256] {
    let bucket = |ordinal: u32| usize::from(bytes[ordinal as usize * stride + position]);
    let mut counts = [0usize; 256];
    for ordinal in order.iter().copied() {
        counts[bucket(ordinal)] += 1;
    }
    let mut starts = [0usize; 256];
    let mut cursor = 0usize;
    for (slot, count) in counts.iter().copied().enumerate() {
        starts[slot] = cursor;
        cursor += count;
    }
    let mut next = starts;
    for expected in 0..256 {
        let end = starts[expected] + counts[expected];
        while next[expected] < end {
            let actual = bucket(order[next[expected]]);
            if actual == expected {
                next[expected] += 1;
            } else {
                order.swap(next[expected], next[actual]);
                next[actual] += 1;
            }
        }
    }
    counts
}

fn msd_sort_fixed_ordinal_range(bytes: &[u8], stride: usize, order: &mut [u32], position: usize) {
    let mut pending = vec![(0usize, order.len(), position)];
    while let Some((lo, hi, position)) = pending.pop() {
        if hi - lo <= FIXED_MSD_COMPARISON_CUTOFF {
            order[lo..hi]
                .sort_unstable_by(|left, right| fixed_ordinal_cmp(bytes, stride, *left, *right));
            continue;
        }
        let position = first_varying_fixed_byte(bytes, stride, &order[lo..hi], position);
        if position == stride {
            continue;
        }
        let counts = partition_fixed_ordinal_slice(bytes, stride, &mut order[lo..hi], position);
        let mut cursor = lo;
        for count in counts {
            if count > 1 {
                pending.push((cursor, cursor + count, position + 1));
            }
            cursor += count;
        }
    }
}

/// Lexicographic MSD radix over arbitrary encoded order-key bytes. Bucket 0
/// is the end-of-key sentinel and byte values occupy buckets 1..=256, making
/// a shorter equal-prefix key sort before its extension exactly like slice
/// comparison. Small partitions use the comparator oracle; equal complete
/// keys only sort their RowIds.
fn radix_sort_variable_descriptors(
    arena: &[u8],
    records: &mut [EncodedVarDescriptor],
    degree: usize,
) {
    let compare = |left: &EncodedVarDescriptor, right: &EncodedVarDescriptor| {
        descriptor_order_key(arena, left)
            .cmp(descriptor_order_key(arena, right))
            .then_with(|| left.row_id.cmp(&right.row_id))
    };
    if records.windows(2).all(|pair| !compare(&pair[0], &pair[1]).is_gt()) {
        return;
    }
    if degree <= 1 || records.len() < 128 * 1024 {
        sort_variable_range(arena, records, 0);
        return;
    }

    let mut tasks = vec![(records, 0)];
    while tasks.len() < degree * 4 {
        let Some(slot) = tasks.iter().enumerate()
            .filter(|(_, (records, _))| records.len() >= 64 * 1024)
            .max_by_key(|(_, (records, _))| records.len())
            .map(|(slot, _)| slot) else { break };
        let (records, position) = tasks.swap_remove(slot);
        split_variable_range(arena, records, position, |bucket, position| {
            tasks.push((bucket, position));
        });
    }
    tasks.sort_unstable_by_key(|(records, _)| records.len());
    let workers = degree.min(tasks.len());
    let tasks = parking_lot::Mutex::new(tasks);
    crate::util::thread_spawn::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(|| loop {
                let task = tasks.lock().pop();
                let Some((records, position)) = task else { break };
                sort_variable_range(arena, records, position);
            });
        }
    });
}

fn sort_variable_range(arena: &[u8], records: &mut [EncodedVarDescriptor], position: usize) {
    const COMPARISON_CUTOFF: usize = 96;
    let mut pending = vec![(records, position)];
    while let Some((records, position)) = pending.pop() {
        if records.len() <= COMPARISON_CUTOFF {
            records.sort_unstable_by(|left, right| {
                descriptor_order_key(arena, left).cmp(descriptor_order_key(arena, right))
                    .then_with(|| left.row_id.cmp(&right.row_id))
            });
        } else {
            split_variable_range(arena, records, position, |bucket, position| {
                pending.push((bucket, position));
            });
        }
    }
}

fn split_variable_range<'a>(
    arena: &[u8],
    records: &'a mut [EncodedVarDescriptor],
    position: usize,
    mut child: impl FnMut(&'a mut [EncodedVarDescriptor], usize),
) {
    let first = &descriptor_order_key(arena, &records[0])[position..];
    let mut shared = first.len();
    for record in &records[1..] {
        let other = &descriptor_order_key(arena, record)[position..];
        shared = common_order_prefix(first, other, shared);
        if shared == 0 {
            break;
        }
    }
    let position = position + shared;
    let bucket = |record: &EncodedVarDescriptor| {
        descriptor_order_key(arena, record)
            .get(position)
            .map_or(0usize, |byte| usize::from(*byte) + 1)
    };
    let mut counts = [0usize; 257];
    for record in records.iter() {
        counts[bucket(record)] += 1;
    }
    if counts[0] == records.len() {
        records.sort_unstable_by_key(|record| record.row_id);
        return;
    }
    let mut starts = [0usize; 257];
    let mut cursor = 0;
    for (slot, count) in counts.iter().copied().enumerate() {
        starts[slot] = cursor;
        cursor += count;
    }
    let mut next = starts;
    for expected in 0..257 {
        let end = starts[expected] + counts[expected];
        while next[expected] < end {
            let actual = bucket(&records[next[expected]]);
            if actual == expected {
                next[expected] += 1;
            } else {
                records.swap(next[expected], next[actual]);
                next[actual] += 1;
            }
        }
    }
    let (terminal, mut rest) = records.split_at_mut(counts[0]);
    terminal.sort_unstable_by_key(|record| record.row_id);
    for count in counts.into_iter().skip(1) {
        let (bucket, tail) = rest.split_at_mut(count);
        if count > 1 {
            child(bucket, position + 1);
        }
        rest = tail;
    }
}

#[inline]
fn common_order_prefix(first: &[u8], other: &[u8], limit: usize) -> usize {
    let end = limit.min(other.len());
    let mut offset = 0;
    while end - offset >= 8 {
        let left = u64::from_be_bytes(first[offset..offset + 8].try_into().unwrap());
        let right = u64::from_be_bytes(other[offset..offset + 8].try_into().unwrap());
        let diff = left ^ right;
        if diff != 0 {
            return offset + diff.leading_zeros() as usize / 8;
        }
        offset += 8;
    }
    while offset < end && first[offset] == other[offset] {
        offset += 1;
    }
    offset
}

fn fixed_order_key_has_null(bytes: &[u8], ops: &[FixedKeyOp]) -> bool {
    let mut offset = 0usize;
    for op in ops {
        if bytes[offset] == 0 {
            return true;
        }
        offset += op.width();
    }
    false
}

fn write_encoded_run_record<W: Write>(
    writer: &mut W,
    order_key: &[u8],
    materialized_key: Option<&[u8]>,
    row_id: RowId,
    has_null: bool,
) -> Result<(), QueryError> {
    writer
        .write_all(&(order_key.len() as u32).to_le_bytes())
        .and_then(|_| {
            writer.write_all(&(materialized_key.map_or(0, <[u8]>::len) as u32).to_le_bytes())
        })
        .and_then(|_| writer.write_all(&row_id.page_id.to_le_bytes()))
        .and_then(|_| writer.write_all(&row_id.slot_id.to_le_bytes()))
        .and_then(|_| writer.write_all(&[u8::from(has_null)]))
        .and_then(|_| writer.write_all(order_key))
        .and_then(|_| writer.write_all(materialized_key.unwrap_or_default()))
        .map_err(io_err)
}

fn encoded_btree_build_eligible(index: &IndexSchema) -> bool {
    index.index_type.eq_ignore_ascii_case("BTREE")
        && !index.is_fulltext()
        && !index.is_spatial()
        && !index.is_vector()
}

const MIN_ENCODED_INDEX_SORTER_BYTES: usize = 4 * 1024 * 1024;

struct OfflineIndexScratchAdmission {
    gate: Mutex<()>,
    available: Condvar,
    progress_headroom: AtomicUsize,
}

fn offline_index_scratch_admission() -> &'static OfflineIndexScratchAdmission {
    static ADMISSION: OnceLock<OfflineIndexScratchAdmission> = OnceLock::new();
    ADMISSION.get_or_init(|| OfflineIndexScratchAdmission {
        gate: Mutex::new(()),
        available: Condvar::new(),
        progress_headroom: AtomicUsize::new(0),
    })
}

fn lock_offline_index_scratch_admission() -> Result<MutexGuard<'static, ()>, QueryError> {
    offline_index_scratch_admission().gate.lock().map_err(|_| {
        error(
            crate::error::catalog::ER_GET_ERRNO,
            "offline index scratch admission lock poisoned",
        )
    })
}

fn wait_for_offline_index_scratch(guard: MutexGuard<'static, ()>) -> Result<(), QueryError> {
    let (guard, _) = offline_index_scratch_admission()
        .available
        .wait_timeout(guard, Duration::from_secs(1))
        .map_err(|_| {
            error(
                crate::error::catalog::ER_GET_ERRNO,
                "offline index scratch admission lock poisoned while waiting",
            )
        })?;
    drop(guard);
    Ok(())
}

/// Global operational room left outside sorter envelopes for parser/protocol
/// buffers, direct heap/index batches and WAL encoding.  Five percent scales
/// down on small targets; 8..64 MiB bounds keep both the direct-build minimum
/// and high-connection bulk-prepare workloads usable.
fn index_build_ancillary_headroom_for_limit(operational_limit: usize) -> usize {
    (operational_limit / 20)
        .clamp(8 * 1024 * 1024, 64 * 1024 * 1024)
        .min(operational_limit / 4)
}

/// Each admitted build needs its own progress window in addition to the
/// process-wide parser/protocol allowance. A shared 64 MiB window is too small
/// when many large sorters retain their runs while constructing private trees.
/// This is admission policy, not a live-byte charge: writers still charge their
/// actual buffers, and later sorters must not consume these windows.
fn index_build_progress_headroom(requested: usize, operational_limit: usize) -> usize {
    (requested / 20)
        .max(8 * 1024 * 1024)
        .min(operational_limit / 4)
}

fn clamp_index_build_scratch_to_headroom(
    requested: usize,
    minimum: usize,
    progress_headroom: usize,
) -> Option<usize> {
    let operational_limit = crate::engine::executor::mem_budget::operational_memory_limit_bytes();
    let controlled = crate::engine::executor::mem_budget::controlled_memory_snapshot().0;
    let headroom = index_build_ancillary_headroom_for_limit(operational_limit)
        .saturating_add(progress_headroom);
    let available = operational_limit
        .saturating_sub(controlled)
        .saturating_sub(headroom);
    // Logical ownership can be below the ceiling while allocator/runtime
    // residency already consumes the progress window. Honor both ceilings.
    let physical_deficit = crate::engine::memory_reclaimer::process_headroom_reclaim_bytes(
        available.saturating_add(headroom),
        operational_limit,
    );
    let granted = requested.min(available.saturating_sub(physical_deficit));
    (granted >= minimum).then_some(granted)
}

/// Capacity state shared by every offline index build in one database.
///
/// A stack of independent `old_capacity` values is not sufficient here:
/// builds on different tables finish in arbitrary order.  If an older build
/// restored its large capacity while a newer build still owned a smaller
/// floor, foreground INSERTs could refill the pool and consume the newer
/// build's governed sorter headroom.  Keep a multiset of active floors and
/// restore the configured capacity only after the final lease leaves.
#[derive(Debug, Default)]
struct OfflineIndexBuildBufferLeaseState {
    restore_capacity_pages: Option<u64>,
    active_limits: BTreeMap<u64, u64>,
    next_lease_id: u64,
}

impl OfflineIndexBuildBufferLeaseState {
    fn add(&mut self, current_capacity_pages: u64, limit_pages: u64) -> (u64, u64) {
        if self.active_limits.is_empty() {
            self.restore_capacity_pages = Some(current_capacity_pages.max(1));
        }
        self.next_lease_id = self.next_lease_id.wrapping_add(1).max(1);
        let lease_id = self.next_lease_id;
        self.active_limits.insert(lease_id, limit_pages.max(1));
        (lease_id, self.effective_capacity_pages())
    }

    fn remove(&mut self, lease_id: u64) -> Option<u64> {
        self.active_limits.remove(&lease_id)?;
        if self.active_limits.is_empty() {
            self.restore_capacity_pages.take()
        } else {
            Some(self.effective_capacity_pages())
        }
    }

    fn effective_capacity_pages(&self) -> u64 {
        self.active_limits
            .values()
            .copied()
            .min()
            .or(self.restore_capacity_pages)
            .unwrap_or(1)
            .max(1)
    }

    fn effective_for_configured_capacity(&self, configured_pages: u64) -> u64 {
        self.active_limits
            .values()
            .copied()
            .min()
            .map_or(configured_pages.max(1), |floor| {
                floor.min(configured_pages.max(1))
            })
    }
}

/// Apply a runtime buffer-pool resize without invalidating active index-build
/// headroom. The configured value becomes the eventual restore target while
/// the smallest temporary floor remains effective until its owner exits.
fn set_configured_buffer_pool_capacity(
    db: &Database,
    configured_pages: u64,
    timeout: Duration,
) -> Result<(), QueryError> {
    let mut state = db.offline_index_buffer_leases.lock().map_err(|_| {
        error(
            crate::error::catalog::ER_GET_ERRNO,
            "offline index build buffer lease lock poisoned",
        )
    })?;
    let effective_pages = state.effective_for_configured_capacity(configured_pages);
    db.buffer_pool.set_capacity(effective_pages, timeout)?;
    if !state.active_limits.is_empty() {
        state.restore_capacity_pages = Some(configured_pages.max(1));
    }
    Ok(())
}

/// Temporary buffer-pool ceiling used while a large offline index owns its
/// scratch reservation. Evicted raw pages are normally retained in the
/// recycled-page pool, which is desirable for steady-state OLTP but does not
/// return anonymous memory to a cgroup. Lowering the shared capacity makes
/// those recycled leases drop; restoring the configured ceiling is
/// allocation-free.
struct OfflineIndexBuildBufferLease<'a> {
    db: &'a Database,
    lease_id: u64,
    progress_headroom: usize,
}

impl Drop for OfflineIndexBuildBufferLease<'_> {
    fn drop(&mut self) {
        offline_index_scratch_admission()
            .progress_headroom
            .fetch_sub(self.progress_headroom, Ordering::AcqRel);
        offline_index_scratch_admission().available.notify_all();
        let Ok(mut state) = self.db.offline_index_buffer_leases.lock() else {
            log_message("offline index build: buffer lease state poisoned while releasing");
            return;
        };
        let Some(capacity_pages) = state.remove(self.lease_id) else {
            return;
        };
        if let Err(err) = self
            .db
            .buffer_pool
            .set_capacity(capacity_pages, Duration::from_secs(30))
        {
            log_message(&format!(
                "offline index build: failed to restore shared buffer-pool capacity: {err:?}"
            ));
        }
    }
}

#[inline]
fn governed_index_build_reclaim_bytes(controlled_bytes: usize, requested_scratch: usize) -> usize {
    let operational_limit = crate::engine::executor::mem_budget::operational_memory_limit_bytes();
    governed_index_build_reclaim_bytes_for_values(
        controlled_bytes,
        requested_scratch
            .saturating_add(index_build_ancillary_headroom_for_limit(operational_limit)),
        operational_limit,
    )
}

#[inline]
fn governed_index_build_reclaim_bytes_for_values(
    controlled_bytes: usize,
    requested_scratch: usize,
    operational_limit: usize,
) -> usize {
    controlled_bytes
        .saturating_add(requested_scratch)
        .saturating_sub(operational_limit)
}

fn reclaim_index_build_headroom<'a>(
    db: &'a Database,
    requested_scratch: usize,
) -> Result<OfflineIndexBuildBufferLease<'a>, QueryError> {
    // Serialise only the short reclaim/admission transition. Index scans and
    // sorts remain concurrent, but a finishing peer cannot restore capacity
    // between this build's flush and lease registration.
    let mut state = db.offline_index_buffer_leases.lock().map_err(|_| {
        error(
            crate::error::catalog::ER_GET_ERRNO,
            "offline index build buffer lease lock poisoned",
        )
    })?;
    let controlled = crate::engine::executor::mem_budget::controlled_memory_snapshot().0;
    let resident_reclaim_bytes =
        crate::engine::memory_reclaimer::bulk_allocation_pressure_reclaim_bytes(
            requested_scratch,
            85,
        );
    // RSS can still be below its 85% pressure watermark while the controlled
    // governor is already at its stricter 80% operational ceiling.  Reclaim
    // whichever deficit is larger so the forthcoming spillable sorter can be
    // admitted instead of failing at its minimum run size.
    let reclaim_bytes = resident_reclaim_bytes.max(governed_index_build_reclaim_bytes(
        controlled,
        requested_scratch,
    ));

    if reclaim_bytes != 0 {
        db.flush_data_cache()?;
    }
    let (_, _, categories, _) = crate::engine::executor::mem_budget::controlled_memory_snapshot();
    let raw_bytes = categories[0];
    let old_capacity_pages = db.buffer_pool.capacity_pages();
    let min_buffer_bytes = (16 * 1024 * 1024)
        .min(crate::engine::executor::mem_budget::memory_target_bytes() / 4)
        .max(PAGE_SIZE);
    let desired_pages = if reclaim_bytes == 0 {
        old_capacity_pages
    } else {
        let desired_bytes = raw_bytes
            .saturating_sub(reclaim_bytes)
            .max(min_buffer_bytes);
        (desired_bytes / PAGE_SIZE).max(1) as u64
    };
    // Register even when this request does not lower the current floor.  It
    // may have observed a cap owned by another active build and must keep that
    // cap alive if the peer finishes first.
    let (lease_id, effective_pages) = state.add(old_capacity_pages, desired_pages);
    if let Err(err) = db
        .buffer_pool
        .set_capacity(effective_pages, Duration::from_secs(30))
    {
        let _ = state.remove(lease_id);
        return Err(err);
    }
    drop(state);
    if reclaim_bytes != 0 {
        let _ = crate::engine::memory_reclaimer::release_allocator_cached_memory();
    }
    Ok(OfflineIndexBuildBufferLease {
        db,
        lease_id,
        progress_headroom: 0,
    })
}

fn reserve_offline_index_build_scratch<'a>(
    db: &'a Database,
    requested: usize,
    minimum: usize,
) -> Result<
    (
        OfflineIndexBuildBufferLease<'a>,
        crate::engine::executor::mem_budget::ControlledMemoryCharge,
        usize,
    ),
    QueryError,
> {
    use crate::engine::executor::mem_budget::{ControlledMemoryCategory, ControlledMemoryCharge};

    loop {
        crate::engine::cancel::check_cancelled()?;
        let admission_guard = lock_offline_index_scratch_admission()?;
        let operational_limit =
            crate::engine::executor::mem_budget::operational_memory_limit_bytes();
        let own_headroom = index_build_progress_headroom(requested, operational_limit);
        let peer_headroom = offline_index_scratch_admission()
            .progress_headroom
            .load(Ordering::Acquire);
        let progress_headroom = peer_headroom.saturating_add(own_headroom);
        let (controlled, _, categories, _) =
            crate::engine::executor::mem_budget::controlled_memory_snapshot();
        let min_buffer_bytes = (16 * 1024 * 1024)
            .min(crate::engine::executor::mem_budget::memory_target_bytes() / 4)
            .max(PAGE_SIZE);
        if peer_headroom != 0
            && categories[0] <= min_buffer_bytes
            && controlled
                .saturating_add(minimum)
                .saturating_add(progress_headroom)
                .saturating_add(index_build_ancillary_headroom_for_limit(operational_limit))
                > operational_limit
        {
            wait_for_offline_index_scratch(admission_guard)?;
            continue;
        }
        let mut buffer_lease =
            reclaim_index_build_headroom(db, requested.saturating_add(progress_headroom))?;
        let mut granted =
            clamp_index_build_scratch_to_headroom(requested, minimum, progress_headroom);
        let charge = loop {
            let Some(bytes) = granted else { break None };
            if let Some(charge) = ControlledMemoryCharge::try_new_optional(
                ControlledMemoryCategory::StorageScratch,
                bytes,
            ) {
                break Some(charge);
            }
            if bytes <= minimum {
                break None;
            }
            granted = Some((bytes / 2).max(minimum));
        };
        if let Some(charge) = charge {
            buffer_lease.progress_headroom = own_headroom;
            offline_index_scratch_admission()
                .progress_headroom
                .fetch_add(own_headroom, Ordering::AcqRel);
            drop(admission_guard);
            return Ok((buffer_lease, charge, granted.unwrap()));
        }

        // Spillable offline builds queue behind peers when even their minimum
        // run cannot be admitted. Returning 1037 here merely because earlier
        // builders obtained their envelopes would make concurrency determine
        // DDL correctness. Release our capacity dependency and retry when a
        // peer returns its sorter charge.
        drop(buffer_lease);
        if offline_index_scratch_admission()
            .progress_headroom
            .load(Ordering::Acquire)
            == 0
        {
            // Mandatory admission may reclaim more than the optional probe.
            // Do not assume it must fail: a peer or the reclaimer can release
            // memory between the two attempts. Keep the gate until this
            // decision so a new sorter cannot consume the reclaimed window.
            let charge =
                ControlledMemoryCharge::try_new(ControlledMemoryCategory::StorageScratch, minimum)?;
            drop(charge);
            if clamp_index_build_scratch_to_headroom(requested, minimum, own_headroom).is_some() {
                continue;
            }
            return Err(error(
                crate::error::catalog::ER_OUTOFMEMORY,
                format!(
                    "insufficient memory for index build progress: minimum scratch={minimum}, progress headroom={own_headroom}"
                ),
            ));
        }
        wait_for_offline_index_scratch(admission_guard)?;
    }
}

fn poisoned_sorter_error() -> QueryError {
    error(
        crate::error::catalog::ER_UNKNOWN_ERROR,
        "encoded index sorter mutex poisoned",
    )
}

/// A spillable sorter has one owner. Scan workers transfer bounded encoded
/// chunks, never hold a sorter lock across sorting or filesystem I/O.
struct BackgroundFixedSorter {
    sender: Option<std::sync::mpsc::SyncSender<Vec<u8>>>,
    handle: Option<std::thread::JoinHandle<Result<EncodedIndexSorter, QueryError>>>,
    recycled: Arc<Mutex<Vec<Vec<u8>>>>,
    cancelled: Arc<AtomicBool>,
    failure: Arc<Mutex<Option<QueryError>>>,
}

impl BackgroundFixedSorter {
    fn new(mut sorter: EncodedIndexSorter, data_dir: PathBuf) -> Result<Self, QueryError> {
        let (sender, receiver) = std::sync::mpsc::sync_channel::<Vec<u8>>(1);
        let recycled = Arc::new(Mutex::new(Vec::new()));
        let cancelled = Arc::new(AtomicBool::new(false));
        let failure = Arc::new(Mutex::new(None));
        let pool = Arc::clone(&recycled);
        let cancel = Arc::clone(&cancelled);
        let errors = Arc::clone(&failure);
        let cancel_snapshot = crate::engine::cancel::CancellationSnapshot::capture();
        sorter.sort_degree = 1;
        let handle = crate::util::thread_spawn::Builder::new()
            .name("wodenbase-index-run".into())
            .stack_size(4 * 1024 * 1024)
            .spawn(move || {
                let _worker = enter_index_build_worker();
                let _cancel_scope = cancel_snapshot.enter();
                for mut chunk in receiver {
                    if cancel.load(Ordering::Acquire) {
                        break;
                    }
                    if let Err(err) = crate::engine::cancel::check_cancelled()
                        .and_then(|()| sorter.push_fixed_batch(&data_dir, &chunk))
                    {
                        *errors.lock().unwrap_or_else(|e| e.into_inner()) = Some(err.clone());
                        return Err(err);
                    }
                    chunk.clear();
                    pool.lock().unwrap_or_else(|e| e.into_inner()).push(chunk);
                }
                Ok(sorter)
            })
            .map_err(io_err)?;
        Ok(Self {
            sender: Some(sender),
            handle: Some(handle),
            recycled,
            cancelled,
            failure,
        })
    }

    fn error(&self) -> QueryError {
        self.failure
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .unwrap_or_else(|| {
                error(
                    crate::error::catalog::ER_UNKNOWN_ERROR,
                    "index run worker stopped",
                )
            })
    }

    fn push(&self, chunk: &mut Vec<u8>, wait: bool) -> Result<bool, QueryError> {
        let capacity = chunk.capacity();
        let pending = std::mem::take(chunk);
        let sender = self.sender.as_ref().expect("live run worker");
        if wait {
            sender.send(pending).map_err(|_| self.error())?;
        } else {
            match sender.try_send(pending) {
                Ok(()) => {}
                Err(std::sync::mpsc::TrySendError::Full(pending)) => {
                    *chunk = pending;
                    return Ok(false);
                }
                Err(std::sync::mpsc::TrySendError::Disconnected(_)) => return Err(self.error()),
            }
        }
        *chunk = self
            .recycled
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pop()
            .unwrap_or_else(|| Vec::with_capacity(capacity));
        Ok(true)
    }

    fn finish(mut self) -> Result<EncodedIndexSorter, QueryError> {
        drop(self.sender.take());
        self.handle
            .take()
            .unwrap()
            .join()
            .map_err(|_| self.error())?
    }
}

impl Drop for BackgroundFixedSorter {
    fn drop(&mut self) {
        self.cancelled.store(true, Ordering::Release);
        drop(self.sender.take());
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

enum FixedScanSorter {
    Direct(Mutex<EncodedIndexSorter>),
    Background(BackgroundFixedSorter),
}

impl FixedScanSorter {
    fn finish(self) -> Result<EncodedIndexSorter, QueryError> {
        match self {
            Self::Direct(sorter) => sorter.into_inner().map_err(|_| poisoned_sorter_error()),
            Self::Background(sorter) => sorter.finish(),
        }
    }
}

fn flush_fixed_scan_chunks(
    sorters: &[FixedScanSorter],
    chunks: &mut [Vec<u8>],
    start: usize,
    data_dir: &Path,
) -> Result<(), QueryError> {
    let mut remaining = chunks.iter().filter(|c| !c.is_empty()).count();
    let mut wait = false;
    while remaining != 0 {
        crate::engine::cancel::check_cancelled()?;
        let mut progress = false;
        for step in 0..sorters.len() {
            let i = (start + step) % sorters.len();
            if chunks[i].is_empty() {
                continue;
            }
            let started = Instant::now();
            let pushed = match &sorters[i] {
                FixedScanSorter::Background(sorter) => {
                    let pushed = sorter.push(&mut chunks[i], wait)?;
                    if wait {
                        INDEX_BUILD_QUEUE_WAIT_US
                            .fetch_add(started.elapsed().as_micros() as u64, Ordering::Relaxed);
                    }
                    pushed
                }
                FixedScanSorter::Direct(sorter) => {
                    let mut guard = if wait {
                        sorter.lock().map_err(|_| poisoned_sorter_error())?
                    } else {
                        match sorter.try_lock() {
                            Ok(guard) => guard,
                            Err(std::sync::TryLockError::WouldBlock) => continue,
                            Err(std::sync::TryLockError::Poisoned(_)) => {
                                return Err(poisoned_sorter_error())
                            }
                        }
                    };
                    if wait {
                        INDEX_BUILD_QUEUE_WAIT_US
                            .fetch_add(started.elapsed().as_micros() as u64, Ordering::Relaxed);
                    }
                    guard.push_fixed_batch(data_dir, &chunks[i])?;
                    chunks[i].clear();
                    true
                }
            };
            if pushed {
                remaining -= 1;
                progress = true;
                wait = false;
            }
        }
        wait = !progress;
    }
    Ok(())
}

/// Move one scan worker's per-sorter chunks into the shared sorters. Every
/// sorter has its own lock. A worker starts at its own offset and skips busy
/// sorters, blocking only when all pending sorters are held, so concurrent
/// flushes (including first-touch faults of sorter capacity) spread across
/// locks instead of convoying behind one table-wide lock.
fn flush_chunks_to_sorters<C>(
    sorters: &[Mutex<EncodedIndexSorter>],
    chunks: &mut [C],
    start: usize,
    is_empty: impl Fn(&C) -> bool,
    mut push: impl FnMut(&mut EncodedIndexSorter, &mut C) -> Result<(), QueryError>,
) -> Result<(), QueryError> {
    debug_assert_eq!(sorters.len(), chunks.len());
    let count = sorters.len();
    let mut remaining = chunks.iter().filter(|chunk| !is_empty(chunk)).count();
    let mut wait = false;
    while remaining != 0 {
        let mut flushed = false;
        for step in 0..count {
            let index = (start + step) % count;
            if is_empty(&chunks[index]) {
                continue;
            }
            let mut sorter = if wait {
                sorters[index].lock().map_err(|_| poisoned_sorter_error())?
            } else {
                match sorters[index].try_lock() {
                    Ok(sorter) => sorter,
                    Err(std::sync::TryLockError::WouldBlock) => continue,
                    Err(std::sync::TryLockError::Poisoned(_)) => {
                        return Err(poisoned_sorter_error())
                    }
                }
            };
            push(&mut sorter, &mut chunks[index])?;
            remaining -= 1;
            flushed = true;
            wait = false;
        }
        wait = !flushed;
    }
    Ok(())
}

fn into_inner_sorters(
    sorters: Vec<Mutex<EncodedIndexSorter>>,
) -> Result<Vec<EncodedIndexSorter>, QueryError> {
    sorters
        .into_iter()
        .map(|sorter| sorter.into_inner().map_err(|_| poisoned_sorter_error()))
        .collect()
}

/// Budget weights for `proportional_encoded_index_budgets`: each sorter's
/// estimated resident capacity above the per-sorter minimum, so a full grant
/// gives every sorter exactly its estimate. Without estimates, split evenly.
fn encoded_sorter_budget_weights(estimates: Option<&[usize]>, sorters: usize) -> Vec<usize> {
    match estimates {
        Some(estimates) => estimates
            .iter()
            .map(|bytes| bytes.saturating_sub(MIN_ENCODED_INDEX_SORTER_BYTES).max(1))
            .collect(),
        None => vec![1; sorters],
    }
}

fn proportional_encoded_index_budgets(weights: &[usize], aggregate_budget: usize) -> Vec<usize> {
    if weights.is_empty() {
        return Vec::new();
    }
    let minimum_total = weights.len().saturating_mul(MIN_ENCODED_INDEX_SORTER_BYTES);
    let distributable = aggregate_budget.saturating_sub(minimum_total);
    let total_weight = weights
        .iter()
        .map(|weight| *weight as u128)
        .sum::<u128>()
        .max(1);
    let mut assigned = 0usize;
    let mut budgets = Vec::with_capacity(weights.len());
    for (position, weight) in weights.iter().enumerate() {
        let extra = if position + 1 == weights.len() {
            distributable.saturating_sub(assigned)
        } else {
            // Byte estimates can exceed sqrt(usize::MAX). Saturating the
            // product silently transfers most of the budget to the last
            // index instead of preserving the relative weights.
            ((distributable as u128) * (*weight as u128) / total_weight) as usize
        };
        assigned = assigned.saturating_add(extra);
        budgets.push(MIN_ENCODED_INDEX_SORTER_BYTES.saturating_add(extra));
    }
    budgets
}

/// Keep complete runs resident when a proportional split would spill every
/// nearly fitting index. Each donor retains at least half its proportional
/// share, so reducing I/O for one index cannot starve the remaining sorts.
fn resident_encoded_index_budgets(
    estimates: Option<&[usize]>,
    count: usize,
    total: usize,
) -> Vec<usize> {
    let weights = encoded_sorter_budget_weights(estimates, count);
    let mut budgets = proportional_encoded_index_budgets(&weights, total);
    let Some(estimates) = estimates else {
        return budgets;
    };
    let floors = budgets
        .iter()
        .map(|bytes| (bytes / 2).max(MIN_ENCODED_INDEX_SORTER_BYTES))
        .collect::<Vec<_>>();
    let mut candidates = (0..count).collect::<Vec<_>>();
    candidates.sort_by_key(|&i| estimates[i].saturating_sub(budgets[i]));
    for i in candidates {
        let needed = estimates[i].saturating_sub(budgets[i]);
        if needed == 0 {
            continue;
        }
        let available = (0..count)
            .filter(|&j| j != i && budgets[j] < estimates[j])
            .map(|j| budgets[j].saturating_sub(floors[j]))
            .sum::<usize>();
        if available < needed {
            continue;
        }
        let mut remaining = needed;
        for j in (0..count).rev() {
            if j == i || budgets[j] >= estimates[j] {
                continue;
            }
            let take = remaining.min(budgets[j].saturating_sub(floors[j]));
            budgets[j] -= take;
            remaining -= take;
            if remaining == 0 {
                break;
            }
        }
        budgets[i] += needed;
    }
    budgets
}

/// Exact governed capacity required by the encoded sorter's resident source
/// and sorting scratch for `rows` fixed-width records.
///
/// Fixed128 records are rank-partitioned and sorted in place. Wide fixed
/// records use an immutable arena plus in-place MSD-sorted u32 ordinals.
fn encoded_fixed_capacity_bytes_for_rows(
    program: &CompiledIndexKeyProgram,
    rows: usize,
) -> Option<usize> {
    let width = program.fixed_record_width()?;
    if width <= std::mem::size_of::<u128>() {
        rows.checked_mul(std::mem::size_of::<u128>())
    } else {
        rows.checked_mul(width.checked_add(std::mem::size_of::<u32>())?)
    }
}

impl Database {
    /// Unified offline builder for every B-tree key shape. The caller owns the
    /// table X lock and publishes catalog state only after all files finish.
    fn rebuild_indexes_offline_encoded_batch(
        &self,
        table: &TableSchema,
        index_names: &[String],
        options: IndexBuildOptions,
    ) -> Result<(), QueryError> {
        self.rebuild_indexes_encoded_batch(table, index_names, options, false, &[])
            .map(|_| ())
    }

    fn rebuild_indexes_encoded_batch(
        &self,
        table: &TableSchema,
        index_names: &[String],
        options: IndexBuildOptions,
        online: bool,
        validation_indexes: &[String],
    ) -> Result<HashMap<String, IndexBuildValidation>, QueryError> {
        let generation_lsn = if physical_wal_apply_active() {
            btree_logical_wal::current().unwrap_or(0)
        } else {
            self.log.lock().last_lsn()
        };
        let mut indexes = Vec::with_capacity(index_names.len());
        let mut programs = Vec::with_capacity(index_names.len());
        for name in index_names {
            let index = table
                .indexes
                .iter()
                .find(|index| index.name.eq_ignore_ascii_case(name))
                .ok_or_else(|| {
                    error(
                        crate::error::catalog::ER_GET_ERRNO,
                        format!("encoded ADD INDEX missing index '{name}'"),
                    )
                })?;
            if !encoded_btree_build_eligible(index) {
                return Err(error(
                    crate::error::catalog::ER_NOT_SUPPORTED_YET,
                    format!("encoded B-tree builder cannot build '{}'", index.name),
                ));
            }
            indexes.push(index.clone());
            programs.push(CompiledIndexKeyProgram::compile(table, index)?);
        }
        if indexes.is_empty() {
            return Ok(HashMap::new());
        }

        let needs_full_row = programs
            .iter()
            .any(|program| program.direct_parts.is_none());
        let needed_columns = if needs_full_row {
            (0..table.columns.len()).collect::<Vec<_>>()
        } else {
            let mut columns = BTreeSet::new();
            for program in &programs {
                columns.extend(
                    program
                        .source_columns()
                        .expect("direct program exposes source columns"),
                );
            }
            columns.into_iter().collect::<Vec<_>>()
        };
        let offsets = needed_columns
            .iter()
            .enumerate()
            .map(|(offset, column)| (*column, offset))
            .collect::<HashMap<_, _>>();
        let programs = programs
            .into_iter()
            .map(|program| {
                if program.direct_parts.is_none() {
                    Arc::new(program)
                } else {
                    Arc::new(
                        program
                            .with_projection(&offsets)
                            .expect("projected columns contain compiled key inputs"),
                    )
                }
            })
            .collect::<Vec<_>>();

        for index in &indexes {
            if !online {
                self.remove_index_cache_entry(table.id, &index.name)?;
            }
            let path = self.index_path_for_table_schema(table, table.id, &index.name);
            self.buffer_pool
                .discard_file(&Arc::new(BufferPool::index_file_key(path)))?;
        }

        let fixed_parallel = programs.iter().all(|program| {
            program.direct_parts.is_some()
                && program.fixed_ops.as_ref().is_some_and(|ops| {
                    ops.iter()
                        .all(|op| !matches!(op, FixedKeyOp::DecimalWide { .. }))
                })
        });
        let projected_parallel = programs
            .iter()
            .all(|program| program.direct_parts.is_some());
        let page_count = self.with_heap_read(table.id, |heap| Ok(heap.page_count_relaxed()))?;
        let mut process_progress =
            crate::engine::cancel::enter_work("index_build", "rows_encoded", None);
        let cancellation = crate::engine::cancel::CancellationSnapshot::capture();
        const ENCODED_SCAN_CHUNK_ROWS: usize = 4096;
        const ENCODED_SCAN_BATCH_BYTES: usize = 4 * 1024 * 1024;
        let scan_degree = if projected_parallel {
            options
                .effective_degree
                .max(1)
                .min(page_count.max(1) as usize)
        } else {
            1
        };
        let task_pages = encoded_scan_task_pages(page_count, scan_degree);
        let scan_degree = scan_degree.min(page_count.div_ceil(task_pages).max(1) as usize);
        let chunk_bytes = programs
            .iter()
            .filter_map(|program| program.fixed_record_width())
            .sum::<usize>()
            .saturating_mul(ENCODED_SCAN_CHUNK_ROWS)
            .saturating_mul(scan_degree);
        let parallel_scratch = scan_degree
            .saturating_mul(4 * 1024 * 1024)
            .saturating_add(chunk_bytes)
            .saturating_add(
                (!fixed_parallel as usize)
                    .saturating_mul(scan_degree.saturating_mul(8 * 1024 * 1024)),
            );
        let row_count = self.index_build_row_count_hint(table);
        // Admit the whole scan phase before assigning spillable run capacity.
        // Worker staging must never grow into the direct-read progress reserve.
        let sorter_minimum = indexes.len().saturating_mul(4 * 1024 * 1024);
        let prepaid_scan = fixed_parallel && scan_degree > 1;
        let scan_minimum = if prepaid_scan {
            scan_degree * 1024 * 1024
        } else {
            0
        };
        let minimum = sorter_minimum + parallel_scratch + scan_minimum;
        let program_estimates = programs
            .iter()
            .map(|program| {
                let rows = row_count
                    .saturating_add(row_count / 100)
                    .saturating_add(4096);
                let bytes = encoded_fixed_capacity_bytes_for_rows(program, rows).or_else(|| {
                    // A promoted variable dictionary keeps one u128 source record
                    // plus an equally-sized parallel-sort scratch record. Reserve
                    // an additional one-eighth envelope for dictionary keys and
                    // hash buckets so the row-count hint can keep a low-cardinality
                    // build resident instead of producing two expanded spill runs.
                    rows.checked_mul(2 * std::mem::size_of::<u128>())?
                        .checked_mul(8)?
                        .checked_div(7)
                })?;
                Some(bytes.max(MIN_ENCODED_INDEX_SORTER_BYTES))
            })
            .collect::<Option<Vec<_>>>();
        let estimated = program_estimates.as_ref().and_then(|estimates| {
            estimates
                .iter()
                .try_fold(0usize, |total, bytes| total.checked_add(*bytes))
        });
        let soft = crate::engine::executor::mem_budget::query_mem_limit_bytes().max(minimum);
        let requested_aggregate = estimated
            .unwrap_or(soft)
            .max(sorter_minimum)
            .saturating_add(parallel_scratch)
            .saturating_add(if prepaid_scan {
                scan_degree * ENCODED_SCAN_BATCH_BYTES
            } else {
                0
            });
        let (_buffer_lease, mut charge, aggregate) =
            reserve_offline_index_build_scratch(self, requested_aggregate, minimum)?;
        INDEX_BUILD_SCRATCH_GRANTED_PEAK.fetch_max(aggregate as u64, Ordering::Relaxed);
        let scan_bytes_per_worker = if prepaid_scan {
            // Multiple disjoint 4 MiB reads already keep the direct-scan I/O
            // queue full. A larger prepaid batch mostly displaces sort runs
            // under a small memory target, multiplying the final merge work.
            ((aggregate - sorter_minimum - parallel_scratch) / scan_degree)
                .min(ENCODED_SCAN_BATCH_BYTES)
                / PAGE_SIZE
                * PAGE_SIZE
        } else {
            0
        };
        let scan_bytes = scan_bytes_per_worker * scan_degree;
        let mut scan_charges = (0..if prepaid_scan { scan_degree } else { 0 })
            .map(|_| charge.split(scan_bytes_per_worker))
            .collect::<Vec<_>>();
        let sorter_budget = aggregate - parallel_scratch - scan_bytes;
        // Weight each sorter by the capacity it actually allocates per row
        // (Fixed128 records occupy 16 bytes regardless of key width, and
        // variable sorters need a dictionary envelope). Weighting by encoded
        // key width instead under-provisioned narrow keys: a fully granted
        // multi-index build still spilled one near-complete run per narrow
        // index, sorted under the shared scan lock. Weights exclude the
        // per-sorter minimum, so a full grant gives every sorter exactly
        // its estimate.
        let budgets = resident_encoded_index_budgets(
            program_estimates.as_deref(),
            programs.len(),
            sorter_budget,
        );
        // Sorting runs one index at a time at the full degree (see the
        // sort/write pipeline below), so every sorter gets the whole degree.
        let sorter_degree = options.effective_degree;
        let mut sorters = programs
            .iter()
            .cloned()
            .zip(budgets.iter().copied())
            .enumerate()
            .map(|(i, (program, budget))| {
                let sorter =
                    EncodedIndexSorter::new(program, budget).with_sort_degree(sorter_degree);
                if program_estimates
                    .as_ref()
                    .is_some_and(|estimates| estimates[i] > budget)
                {
                    sorter.with_external_merge_reserve()
                } else {
                    sorter
                }
            })
            .collect::<Vec<_>>();
        debug_assert!(
            sorters
                .iter()
                .map(EncodedIndexSorter::capacity_bytes)
                .sum::<usize>()
                <= aggregate
        );

        let mut background = vec![false; sorters.len()];
        if fixed_parallel && scan_degree >= 4 {
            if let Some(estimates) = &program_estimates {
                let mut slots = scan_degree - 2;
                for (i, budget) in budgets.iter().enumerate() {
                    if slots > 0 && *budget < estimates[i] {
                        background[i] = true;
                        slots -= 1;
                    }
                }
            }
        }
        let background_count = background.iter().filter(|enabled| **enabled).count();
        let scan_degree = if background_count == 0 {
            scan_degree
        } else {
            scan_degree - background_count.max(2)
        };
        // The released scan slots fund one stack per run worker and up to two
        // extra chunks per pipelined index (queued and currently consumed).
        INDEX_BUILD_PIPELINE_WORKERS_PEAK.fetch_max(background_count as u64, Ordering::Relaxed);
        let scan_started = Instant::now();
        let mut visible_rows = 0u64;
        if scan_degree > 1 && fixed_parallel {
            let projections = programs
                .iter()
                .map(|program| {
                    program
                        .direct_parts
                        .as_ref()
                        .expect("parallel program has direct parts")
                        .iter()
                        .zip(
                            program
                                .fixed_ops
                                .as_ref()
                                .expect("parallel program has fixed opcodes"),
                        )
                        .map(|(part, op)| (part.value_offset, *op))
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>();
            let strides = programs
                .iter()
                .map(|program| {
                    program
                        .fixed_record_width()
                        .expect("parallel program has fixed width")
                })
                .collect::<Vec<_>>();
            let shared_sorters = sorters
                .into_iter()
                .zip(&background)
                .map(|(mut sorter, background)| {
                    sorter.sort_degree = 1;
                    if *background {
                        BackgroundFixedSorter::new(sorter, self.data_dir().to_path_buf())
                            .map(FixedScanSorter::Background)
                    } else {
                        Ok(FixedScanSorter::Direct(Mutex::new(sorter)))
                    }
                })
                .collect::<Result<Vec<_>, QueryError>>()?;
            let next_page = AtomicU64::new(0);
            visible_rows = self.with_heap_read(table.id, |heap| {
                crate::util::thread_spawn::scope(|scope| -> Result<u64, QueryError> {
                    let mut handles = Vec::with_capacity(scan_degree);
                    for worker in 0..scan_degree {
                        let shared_sorters = &shared_sorters;
                        let next_page = &next_page;
                        let projections = &projections;
                        let strides = &strides;
                        let needed_columns = &needed_columns;
                        let mut scan_charge = scan_charges.pop().expect("prepaid scan worker lease");
                        let mut meter = process_progress.as_ref().map(|progress| progress.worker_meter());
                        let cancellation = cancellation.clone();
                        handles.push(
                            crate::util::thread_spawn::Builder::new()
                                .name(format!("wodenbase-encoded-index-scan-{worker}"))
                                .stack_size(4 * 1024 * 1024)
                                .spawn_scoped(scope, move || -> Result<u64, QueryError> {
                                    let _context = cancellation.enter();
                                    let _worker_guard = enter_index_build_worker();
                                    let mut projected = vec![
                                        OfflineProjectedScalar::Missing;
                                        needed_columns.len()
                                    ];
                                    let mut value_fallback = Vec::with_capacity(needed_columns.len());
                                    let mut chunks = strides
                                        .iter()
                                        .map(|stride| {
                                            Vec::with_capacity(
                                                stride.saturating_mul(ENCODED_SCAN_CHUNK_ROWS),
                                            )
                                        })
                                        .collect::<Vec<_>>();
                                    let mut chunk_rows = 0usize;
                                    let mut visible = 0u64;
                                    let flush = |chunks: &mut [Vec<u8>]| {
                                        flush_fixed_scan_chunks(shared_sorters, chunks, worker, self.data_dir())
                                    };
                                    loop {
                                        let start_page =
                                            next_page.fetch_add(task_pages, Ordering::Relaxed);
                                        if start_page >= page_count {
                                            break;
                                        }
                                        let end_page = start_page
                                            .saturating_add(task_pages)
                                            .min(page_count);
                                        heap.scan_mvcc_payloads_range_with_charge_until(
                                            needed_columns,
                                            start_page,
                                            end_page,
                                            &mut scan_charge,
                                            online,
                                            |row| {
                                                if row.header.is_deleted() {
                                                    return Ok(false);
                                                }
                                                projected.fill(OfflineProjectedScalar::Missing);
                                                let mut fast = {
                                                    let mut sink = OfflineFixedDecodeSink {
                                                        values: &mut projected,
                                                    };
                                                    decode_row_into_sink_fast(
                                                        &row.payload[row.body_offset..],
                                                        row.codec,
                                                        row.layout_id,
                                                        row.plan,
                                                        &mut sink,
                                                        row.has_external,
                                                    )?
                                                };
                                                fast &= !projected.iter().any(|value| {
                                                    matches!(
                                                        value,
                                                        OfflineProjectedScalar::Unsupported
                                                            | OfflineProjectedScalar::Missing
                                                    )
                                                });
                                                if !fast {
                                                    value_fallback.clear();
                                                    if !HeapFile::decode_direct_payload_projection_into(
                                                        &row,
                                                        &mut value_fallback,
                                                    )? {
                                                        return Ok(false);
                                                    }
                                                    for (slot, value) in projected
                                                        .iter_mut()
                                                        .zip(value_fallback.iter())
                                                    {
                                                        *slot = projected_scalar_from_value(value)?;
                                                    }
                                                }
                                                for ((projection, stride), chunk) in projections
                                                    .iter()
                                                    .zip(strides)
                                                    .zip(chunks.iter_mut())
                                                {
                                                    let start = chunk.len();
                                                    for (offset, op) in projection {
                                                        encode_projected_fixed_value(
                                                            projected[*offset],
                                                            *op,
                                                            chunk,
                                                        )?;
                                                    }
                                                    chunk.extend_from_slice(
                                                        &row.row_id.page_id.to_be_bytes(),
                                                    );
                                                    chunk.extend_from_slice(
                                                        &row.row_id.slot_id.to_be_bytes(),
                                                    );
                                                    debug_assert_eq!(chunk.len() - start, *stride);
                                                }
                                                visible = visible.saturating_add(1);
                                                if visible % 4096 == 0 {
                                                    if online { self.report_index_build_progress(table.id, 4096); }
                                                    if let Some(meter) = meter.as_mut() { meter.advance(4096); }
                                                }
                                                chunk_rows += 1;
                                                if chunk_rows >= ENCODED_SCAN_CHUNK_ROWS {
                                                    flush(&mut chunks)?;
                                                    chunk_rows = 0;
                                                }
                                                Ok(false)
                                            },
                                        )?;
                                    }
                                    if chunk_rows != 0 {
                                        flush(&mut chunks)?;
                                    }
                                    if online { self.report_index_build_progress(table.id, visible % 4096); }
                                    if let Some(meter) = meter.as_mut() { meter.advance(visible % 4096); }
                                    Ok(visible)
                                })
                                .map_err(|err| {
                                    error(
                                        crate::error::catalog::ER_GET_ERRNO,
                                        format!("failed to spawn encoded scan worker: {err}"),
                                    )
                                })?,
                        );
                    }
                    let mut visible = 0u64;
                    for handle in handles {
                        visible = visible.saturating_add(handle.join().map_err(|_| {
                            error(
                                crate::error::catalog::ER_UNKNOWN_ERROR,
                                "encoded index scan worker panicked",
                            )
                        })??);
                    }
                    Ok(visible)
                })
            })?;
            sorters = shared_sorters
                .into_iter()
                .map(FixedScanSorter::finish)
                .collect::<Result<Vec<_>, _>>()?;
            drop(scan_charges);
            charge.shrink(parallel_scratch);
        } else if scan_degree > 1 {
            // Variable direct-column programs still benefit from disjoint
            // page-range decode/collation work. Workers build bounded encoded
            // chunks without the sorter lock; the short flush section only
            // interns/copies already-encoded keys into the governed sorter.
            let shared_sorters = sorters.into_iter().map(Mutex::new).collect::<Vec<_>>();
            let next_page = AtomicU64::new(0);
            visible_rows = self.with_heap_read(table.id, |heap| {
                crate::util::thread_spawn::scope(|scope| -> Result<u64, QueryError> {
                    let mut handles = Vec::with_capacity(scan_degree);
                    for worker in 0..scan_degree {
                        let shared_sorters = &shared_sorters;
                        let next_page = &next_page;
                        let programs = &programs;
                        let needed_columns = &needed_columns;
                        let mut meter = process_progress.as_ref().map(|progress| progress.worker_meter());
                        let cancellation = cancellation.clone();
                        handles.push(
                            crate::util::thread_spawn::Builder::new()
                                .name(format!("wodenbase-encoded-variable-scan-{worker}"))
                                .stack_size(4 * 1024 * 1024)
                                .spawn_scoped(scope, move || -> Result<u64, QueryError> {
                                    let _context = cancellation.enter();
                                    let _worker_guard = enter_index_build_worker();
                                    let mut chunks = programs
                                        .iter()
                                        .map(|_| {
                                            Vec::<(Vec<EncodedPendingIndexRecord>, RowId)>::with_capacity(
                                                ENCODED_SCAN_CHUNK_ROWS,
                                            )
                                        })
                                        .collect::<Vec<_>>();
                                    let mut chunk_rows = 0usize;
                                    let mut visible = 0u64;
                                    let flush = |chunks: &mut [Vec<(Vec<EncodedPendingIndexRecord>, RowId)>]| {
                                        flush_chunks_to_sorters(
                                            shared_sorters,
                                            chunks,
                                            worker,
                                            Vec::is_empty,
                                            |sorter, chunk| {
                                                for (records, row_id) in chunk.drain(..) {
                                                    for pending in records {
                                                        sorter.push(self.data_dir(), pending, row_id)?;
                                                    }
                                                }
                                                Ok(())
                                            },
                                        )
                                    };
                                    loop {
                                        let start_page =
                                            next_page.fetch_add(task_pages, Ordering::Relaxed);
                                        if start_page >= page_count {
                                            break;
                                        }
                                        let end_page = start_page
                                            .saturating_add(task_pages)
                                            .min(page_count);
                                        let visit = |row: ProjectedMvccStoredRow<'_>| {
                                                if row.header.is_deleted() {
                                                    return Ok(false);
                                                }
                                                for (program, chunk) in
                                                    programs.iter().zip(chunks.iter_mut())
                                                {
                                                    chunk.push((
                                                        program.encode_row(table, row.values)?,
                                                        row.row_id,
                                                    ));
                                                }
                                                visible = visible.saturating_add(1);
                                                if visible % 4096 == 0 {
                                                    if online { self.report_index_build_progress(table.id, 4096); }
                                                    if let Some(meter) = meter.as_mut() { meter.advance(4096); }
                                                }
                                                chunk_rows += 1;
                                                if chunk_rows >= ENCODED_SCAN_CHUNK_ROWS {
                                                    flush(&mut chunks)?;
                                                    chunk_rows = 0;
                                                }
                                                Ok(false)
                                            };
                                        if online {
                                            heap.scan_mvcc_columns_range_until(needed_columns, start_page, end_page, visit)?;
                                        } else {
                                            heap.scan_mvcc_columns_direct_range_impl(needed_columns, start_page, end_page, visit)?;
                                        }
                                    }
                                    if chunk_rows != 0 {
                                        flush(&mut chunks)?;
                                    }
                                    if online { self.report_index_build_progress(table.id, visible % 4096); }
                                    if let Some(meter) = meter.as_mut() { meter.advance(visible % 4096); }
                                    Ok(visible)
                                })
                                .map_err(|err| {
                                    error(
                                        crate::error::catalog::ER_GET_ERRNO,
                                        format!("failed to spawn encoded variable scan worker: {err}"),
                                    )
                                })?,
                        );
                    }
                    let mut visible = 0u64;
                    for handle in handles {
                        visible = visible.saturating_add(handle.join().map_err(|_| {
                            error(
                                crate::error::catalog::ER_UNKNOWN_ERROR,
                                "encoded variable scan worker panicked",
                            )
                        })??);
                    }
                    Ok(visible)
                })
            })?;
            sorters = into_inner_sorters(shared_sorters)?;
            charge.shrink(parallel_scratch);
        } else {
            self.with_heap_read(table.id, |heap| {
                let visit = |row: ProjectedMvccStoredRow<'_>| {
                    if row.header.is_deleted() {
                        return Ok(false);
                    }
                    visible_rows = visible_rows.saturating_add(1);
                    if visible_rows % 4096 == 0 {
                        if online {
                            self.report_index_build_progress(table.id, 4096);
                        }
                        if let Some(progress) = process_progress.as_mut() {
                            progress.advance(4096);
                        }
                    }
                    for sorter in &mut sorters {
                        sorter.push_row(self.data_dir(), table, &row.values, row.row_id)?;
                    }
                    Ok(false)
                };
                if online {
                    heap.scan_mvcc_columns_until(&needed_columns, visit)
                } else {
                    heap.scan_mvcc_columns_direct_until(&needed_columns, visit)
                }
            })?;
            if online {
                self.report_index_build_progress(table.id, visible_rows % 4096);
            }
            if let Some(progress) = process_progress.as_mut() {
                progress.advance(visible_rows % 4096);
            }
        }
        for sorter in &mut sorters {
            sorter.sort_degree = sorter_degree;
        }
        INDEX_BUILD_SCAN_US.fetch_add(
            scan_started.elapsed().as_micros().min(u128::from(u64::MAX)) as u64,
            Ordering::Relaxed,
        );
        INDEX_BUILD_ROWS.fetch_add(visible_rows, Ordering::Relaxed);
        INDEX_BUILD_HEAP_SCANS.fetch_add(1, Ordering::Relaxed);

        drop(process_progress);
        let output_progress = crate::engine::cancel::enter_work(
            "index_build_output",
            "indexes_written",
            Some(sorters.len() as u64),
        );
        let validations = Mutex::new(HashMap::new());
        let write_one = |index: IndexSchema,
                         program: Arc<CompiledIndexKeyProgram>,
                         sorted: EncodedSortedRecords|
         -> Result<(), QueryError> {
            let stream_started = Instant::now();
            let path = self.index_path_for_table_schema(table, table.id, &index.name);
            let _generation = btree_logical_wal::LsnScope::new(Some(generation_lsn));
            let mut validation = validation_indexes
                .contains(&index.name)
                .then(IndexBuildValidation::default);
            let file = create_rebuilt_from_encoded_sorted(
                self,
                path,
                &index,
                program,
                sorted,
                &mut validation,
            )?;
            if let Some(mut validation) = validation {
                // Retain only counts, not an uncharged variable-width key.
                validation.previous = None;
                validations
                    .lock()
                    .unwrap()
                    .insert(index.name.clone(), validation);
            }
            file.flush()?;
            INDEX_BUILD_STREAM_US.fetch_add(
                stream_started.elapsed().as_micros() as u64,
                Ordering::Relaxed,
            );
            if !online {
                self.remove_index_cache_entry(table.id, &index.name)?;
            }
            Ok(())
        };
        // Sort indexes one at a time at the full degree and hand each sorted
        // index to a writer pool. Bulk B-tree writes are I/O-bound while
        // sorting is CPU-bound; sorting every index concurrently first left
        // the device idle until the slowest sort finished.
        let work = indexes
            .into_iter()
            .zip(programs)
            .zip(sorters)
            .zip(budgets)
            .map(|(((index, program), sorter), bytes)| {
                (index, program, sorter, charge.split(bytes))
            })
            .collect::<Vec<_>>();
        // Each writer owns its sorter's reservation through the final read.
        // Completed indexes return headroom immediately, allowing remaining
        // sorts to admit optional parallel scratch without double accounting.
        drop(charge);
        let outer_degree = options.effective_degree.min(work.len()).max(1);
        let (sender, receiver) = std::sync::mpsc::channel();
        let receiver = Mutex::new(receiver);
        let cancelled = AtomicBool::new(false);
        crate::util::thread_spawn::scope(|scope| -> Result<(), QueryError> {
            let mut handles = Vec::with_capacity(outer_degree);
            for _ in 0..outer_degree {
                let mut progress = output_progress.as_ref().map(|work| work.worker_meter());
                let receiver = &receiver;
                let cancelled = &cancelled;
                let write_one = &write_one;
                handles.push(scope.spawn(move || -> Result<(), QueryError> {
                    loop {
                        if cancelled.load(Ordering::Acquire) {
                            return Ok(());
                        }
                        let item = receiver
                            .lock()
                            .map_err(|_| {
                                error(
                                    crate::error::catalog::ER_UNKNOWN_ERROR,
                                    "encoded index-build queue mutex poisoned",
                                )
                            })?
                            .recv();
                        let Ok((index, program, sorted, _sort_charge)) = item else {
                            return Ok(());
                        };
                        if let Err(err) = write_one(index, program, sorted) {
                            cancelled.store(true, Ordering::Release);
                            return Err(err);
                        }
                        if let Some(progress) = progress.as_mut() {
                            progress.advance(1);
                        }
                    }
                }));
            }
            let sorted = (|| -> Result<(), QueryError> {
                for (index, program, sorter, sort_charge) in work {
                    if cancelled.load(Ordering::Acquire) {
                        break;
                    }
                    let sorted = sorter.finish(self.data_dir())?;
                    if sender.send((index, program, sorted, sort_charge)).is_err() {
                        break;
                    }
                }
                Ok(())
            })();
            if sorted.is_err() {
                cancelled.store(true, Ordering::Release);
            }
            drop(sender);
            let mut first_error = sorted.err();
            for handle in handles {
                let written = handle.join().map_err(|_| {
                    error(
                        crate::error::catalog::ER_UNKNOWN_ERROR,
                        "encoded index-build worker panicked",
                    )
                })?;
                if let Err(err) = written {
                    first_error.get_or_insert(err);
                }
            }
            first_error.map_or(Ok(()), Err)
        })?;
        // Online callers already account for this build. Do not report a
        // second serial build merely because only one index was requested.
        if !online {
            let effective = scan_degree.max(outer_degree).max(sorter_degree);
            INDEX_BUILD_REQUESTED_WORKERS
                .fetch_add(options.requested_degree as u64, Ordering::Relaxed);
            INDEX_BUILD_EFFECTIVE_WORKERS.fetch_add(effective as u64, Ordering::Relaxed);
            if effective > 1 {
                INDEX_BUILD_PARALLEL_BUILDS.fetch_add(1, Ordering::Relaxed);
            } else {
                INDEX_BUILD_SERIAL_BUILDS.fetch_add(1, Ordering::Relaxed);
            }
        }
        Ok(validations.into_inner().unwrap())
    }
}

impl CompiledIndexKeyProgram {
    pub(crate) fn compile(table: &TableSchema, index: &IndexSchema) -> Result<Self, QueryError> {
        let mut direct_parts = Vec::with_capacity(
            index
                .columns
                .len()
                .saturating_add(index.included_columns.len()),
        );
        let mut direct = index.predicate.is_none()
            && !index.is_fulltext()
            && !index.is_spatial()
            && !index.is_vector()
            && !index.has_multi_valued_parts();
        if direct {
            for key_pos in 0..index.columns.len() {
                match index.key_part(key_pos) {
                    Some(IndexKeyPart::Column(name)) => direct_parts.push(CompiledIndexKeyPart {
                        source_column_idx: table.column_index(name)?,
                        value_offset: table.column_index(name)?,
                        key_pos,
                    }),
                    Some(IndexKeyPart::Expression(_)) | None => {
                        direct = false;
                        break;
                    }
                }
            }
        }
        if direct {
            for name in &index.included_columns {
                direct_parts.push(CompiledIndexKeyPart {
                    source_column_idx: table.column_index(name)?,
                    value_offset: table.column_index(name)?,
                    key_pos: direct_parts.len(),
                });
            }
        }
        let direct_parts = direct.then_some(direct_parts);
        let decode_schema = index
            .effective_columns()
            .iter()
            .enumerate()
            .map(|(pos, name)| {
                // Expression slots carry SQL text, not column names. Decode
                // the same canonical key type emitted by index_keys, including
                // CAST signedness and multi-valued expression element types.
                if let Some(expr) = index.key_expression(pos) {
                    return Ok(crate::storage::schema::index_expression_param_target(expr));
                }
                let column = &table.columns[table.column_index(name)?];
                Ok(ParamTarget::for_column_with_collation(
                    &column.data_type,
                    column.unsigned,
                    column.collation.as_deref(),
                ))
            })
            .collect::<Result<Vec<_>, QueryError>>()?;
        let fixed_ops = direct_parts.as_ref().and_then(|parts| {
            parts
                .iter()
                .map(|part| fixed_key_op_for_column(&table.columns[part.source_column_idx]))
                .collect::<Option<Vec<_>>>()
        });
        let fixed_signed_widths = fixed_ops.as_ref().and_then(|ops| {
            ops.iter()
                .map(|op| match op {
                    FixedKeyOp::Signed(width) => Some(*width),
                    _ => None,
                })
                .collect::<Option<smallvec::SmallVec<[u8; 4]>>>()
        });
        let physical_lane = direct_parts
            .as_ref()
            .filter(|parts| {
                parts
                    .iter()
                    .all(|part| !table.columns[part.source_column_idx].nullable)
            })
            .and_then(|_| fixed_ops.as_deref())
            .map_or(EncodedPhysicalLane::Generic, |ops| match ops {
                [FixedKeyOp::Signed(_)] => EncodedPhysicalLane::SingleInt,
                [FixedKeyOp::Signed(_), FixedKeyOp::Signed(_)] => EncodedPhysicalLane::PairInt,
                [FixedKeyOp::Date] => EncodedPhysicalLane::Date,
                _ => EncodedPhysicalLane::Generic,
            });
        Ok(Self {
            index: index.clone(),
            diagnostic_name: index_diagnostic_name(table, index),
            direct_parts,
            decode_schema,
            fixed_ops,
            fixed_signed_widths,
            physical_lane,
        })
    }

    fn with_projection(&self, offsets: &HashMap<usize, usize>) -> Option<Self> {
        let mut projected = self.clone();
        let parts = projected.direct_parts.as_mut()?;
        for part in parts {
            part.value_offset = *offsets.get(&part.source_column_idx)?;
        }
        Some(projected)
    }

    fn source_columns(&self) -> Option<impl Iterator<Item = usize> + '_> {
        self.direct_parts
            .as_ref()
            .map(|parts| parts.iter().map(|part| part.source_column_idx))
    }

    pub(crate) fn encode_row(
        &self,
        table: &TableSchema,
        values: &[Value],
    ) -> Result<Vec<EncodedPendingIndexRecord>, QueryError> {
        if let (Some(parts), Some(ops)) = (&self.direct_parts, &self.fixed_ops) {
            let mut order_key = smallvec::SmallVec::<[u8; 32]>::with_capacity(
                ops.iter().map(|op| op.width()).sum(),
            );
            let mut has_null = false;
            for (part, op) in parts.iter().zip(ops) {
                let value = &values[part.value_offset];
                has_null |= matches!(value, Value::Null);
                encode_fixed_value(value, *op, &mut order_key)?;
            }
            return Ok(vec![EncodedPendingIndexRecord {
                order_key,
                materialized_key: None,
                has_null,
            }]);
        }
        let keys = if let Some(parts) = &self.direct_parts {
            vec![self.direct_key(parts, table, values)]
        } else {
            // Expression, prefix-expression and MVI remain on the semantic
            // oracle, but their produced keys immediately enter the same
            // encoded record pipeline as direct columns.
            table.index_keys(&self.index, values)?
        };
        keys.iter().map(|key| self.encode_key(key)).collect()
    }

    /// Encode one B-tree key after the caller has proved index membership.
    pub(crate) fn encode_known_member(
        &self,
        table: &TableSchema,
        values: &[Value],
    ) -> Result<EncodedPendingIndexRecord, QueryError> {
        debug_assert!(!self.index.has_multi_valued_parts());
        let key = match &self.direct_parts {
            Some(parts) => self.direct_key(parts, table, values),
            None => table.index_key(&self.index, values)?,
        };
        self.encode_key(&key)
    }

    pub(crate) fn supports_direct_member_order(&self) -> bool {
        self.direct_parts.is_some()
            && self.fixed_ops.is_none()
            && self.index.column_prefix_lengths.iter().all(Option::is_none)
            && self.decode_schema.iter().all(|target| matches!(target, ParamTarget::UInt | ParamTarget::Bytes))
    }

    pub(crate) fn append_unsigned_order(suffix: &[u64], out: &mut Vec<u8>) {
        for field in suffix {
            out.push(NON_NULL_MARKER);
            out.extend_from_slice(&field.to_be_bytes());
        }
    }

    pub(crate) fn append_known_member_order(
        &self, values: &[Value], out: &mut Vec<u8>,
    ) -> Result<bool, QueryError> {
        let parts = self.direct_parts.as_ref().expect("direct member key program");
        let mut has_null = false;
        for (part, target) in parts.iter().zip(&self.decode_schema) {
            match (&values[part.value_offset], target) {
                (Value::Null, _) => {
                    out.push(NULL_MARKER);
                    has_null = true;
                }
                (Value::UInt(value), ParamTarget::UInt) => {
                    out.push(NON_NULL_MARKER);
                    out.extend_from_slice(&value.to_be_bytes());
                }
                (Value::Bytes(value), ParamTarget::Bytes) => {
                    out.push(NON_NULL_MARKER);
                    encode_varlen_into(value, out);
                }
                _ => return Err(error(crate::error::catalog::ER_GET_ERRNO, "invalid direct index member value")),
            }
        }
        Ok(has_null)
    }

    /// Precompute key column positions without changing the partial index's
    /// ordered-key representation. Use with prevalidated membership only.
    pub(crate) fn compile_member_encoder(
        table: &TableSchema,
        index: &IndexSchema,
    ) -> Result<Self, QueryError> {
        let mut encoder = Self::compile(table, index)?;
        if index.predicate.is_some() {
            let mut key_only = index.clone();
            key_only.predicate = None;
            encoder.direct_parts = Self::compile(table, &key_only)?.direct_parts;
        }
        Ok(encoder)
    }

    fn direct_key(
        &self,
        parts: &[CompiledIndexKeyPart],
        table: &TableSchema,
        values: &[Value],
    ) -> IndexKey {
        let mut key = smallvec::SmallVec::<[KeyPart; 4]>::with_capacity(parts.len());
        for part in parts {
            let column = &table.columns[part.source_column_idx];
            let encoded = KeyPart::from_column_value_with_collation(
                &values[part.value_offset],
                &column.data_type,
                column.collation.as_deref(),
            );
            key.push(self.index.apply_prefix_to_key_part(part.key_pos, encoded));
        }
        IndexKey::from(key)
    }

    pub(crate) fn encode_fixed_values_into(
        &self,
        values: &[Value],
        out: &mut Vec<u8>,
    ) -> Result<(), QueryError> {
        let parts = self
            .direct_parts
            .as_ref()
            .expect("fixed program has direct parts");
        let ops = self.fixed_ops.as_ref().expect("fixed program has opcodes");
        for (part, op) in parts.iter().zip(ops) {
            encode_fixed_value_vec(&values[part.value_offset], *op, out)?;
        }
        Ok(())
    }

    pub(crate) fn fixed_key_width(&self) -> Option<usize> {
        self.fixed_record_width().map(|width| width - 6)
    }

    fn encode_key(&self, key: &IndexKey) -> Result<EncodedPendingIndexRecord, QueryError> {
        if key.0.len() != self.decode_schema.len() {
            return Err(error(
                crate::error::catalog::ER_GET_ERRNO,
                "compiled index key arity does not match emitted key",
            ));
        }
        let order_key: smallvec::SmallVec<[u8; 32]> = if let Some(ops) = &self.fixed_ops {
            encode_fixed_order_key(key, ops)?
        } else {
            smallvec::SmallVec::from_vec(encode_key_memcmp(key))
        };
        let reversible = !key
            .0
            .iter()
            .any(|part| matches!(part, KeyPart::CollatedString { .. }));
        let materialized_key = if reversible {
            None
        } else {
            let mut payload = Vec::new();
            encode_index_key_into(key, &mut payload)?;
            Some(payload)
        };
        Ok(EncodedPendingIndexRecord {
            order_key,
            materialized_key,
            has_null: key.0.iter().any(|part| matches!(part, KeyPart::Null)),
        })
    }

    fn attach_row_id(
        &self,
        record: EncodedPendingIndexRecord,
        row_id: RowId,
    ) -> EncodedIndexRecord {
        EncodedIndexRecord {
            order_key: record.order_key,
            materialized_key: record.materialized_key,
            row_id,
            has_null: record.has_null,
        }
    }

    fn materialize_key(&self, record: &EncodedIndexRecord) -> Result<IndexKey, QueryError> {
        if let Some(payload) = &record.materialized_key {
            let mut offset = 0usize;
            let key = decode_index_key_from(payload, &mut offset)?;
            if offset != payload.len() {
                return Err(error(
                    crate::error::catalog::ER_GET_ERRNO,
                    "encoded index materialization payload has trailing bytes",
                ));
            }
            return Ok(key);
        }
        if self.fixed_ops.is_some() {
            return decode_compiled_fixed_order_key(&record.order_key, self);
        }
        decode_key_memcmp(&record.order_key, &self.decode_schema).map_err(|message| {
            error(
                crate::error::catalog::ER_GET_ERRNO,
                format!("invalid encoded index order key: {message}"),
            )
        })
    }

    fn into_index_entry(&self, record: EncodedIndexRecord) -> Result<IndexEntry, QueryError> {
        let key = self.materialize_key(&record)?;
        Ok(IndexEntry {
            key,
            row_id: record.row_id,
        })
    }

    pub(crate) fn fixed_record_width(&self) -> Option<usize> {
        self.fixed_ops.as_ref().map(|ops| {
            ops.iter()
                .map(|op| op.width())
                .sum::<usize>()
                .saturating_add(6)
        })
    }
}

fn encoded_duplicate_entry_error(
    name: &str,
    bytes: &[u8],
    program: &CompiledIndexKeyProgram,
) -> QueryError {
    match decode_compiled_fixed_order_key(bytes, program) {
        Ok(key) => duplicate_entry_error_for_index(name, &key),
        Err(err) => err,
    }
}

fn decode_compiled_fixed_order_key(
    bytes: &[u8],
    program: &CompiledIndexKeyProgram,
) -> Result<IndexKey, QueryError> {
    if let Some(widths) = &program.fixed_signed_widths {
        let expected = widths
            .iter()
            .map(|width| 1 + usize::from(*width))
            .sum::<usize>();
        if bytes.len() != expected {
            return Err(error(
                crate::error::catalog::ER_GET_ERRNO,
                "fixed signed index order key has invalid width",
            ));
        }
        let mut parts = smallvec::SmallVec::<[KeyPart; 4]>::with_capacity(widths.len());
        let mut offset = 0usize;
        for width in widths {
            if bytes[offset] == 0 {
                parts.push(KeyPart::Null);
            } else {
                parts.push(KeyPart::Int(decode_fixed_signed(
                    &bytes[offset..offset + 1 + usize::from(*width)],
                    *width,
                )));
            }
            offset += 1 + usize::from(*width);
        }
        return Ok(IndexKey::from(parts));
    }
    decode_fixed_order_key(bytes, program.fixed_ops.as_deref().expect("fixed opcodes"))
}

fn encode_fixed_value(
    value: &Value,
    op: FixedKeyOp,
    out: &mut smallvec::SmallVec<[u8; 32]>,
) -> Result<(), QueryError> {
    if matches!(value, Value::Null) {
        out.resize(out.len() + op.width(), 0);
        return Ok(());
    }
    out.push(1);
    match (op, value) {
        (FixedKeyOp::Signed(bytes), Value::Int(value)) => {
            let bits = u32::from(bytes) * 8;
            let biased = if bits == 64 {
                (*value as u64) ^ (1_u64 << 63)
            } else {
                value.wrapping_add(1_i64 << (bits - 1)) as u64
            };
            let encoded = biased.to_be_bytes();
            out.extend_from_slice(&encoded[8 - usize::from(bytes)..]);
        }
        (FixedKeyOp::Unsigned(bytes), Value::UInt(value)) => {
            let encoded = value.to_be_bytes();
            out.extend_from_slice(&encoded[8 - usize::from(bytes)..]);
        }
        (FixedKeyOp::Float32, Value::Float(value)) => {
            out.extend_from_slice(&f32_to_order_u32(*value).to_be_bytes())
        }
        (FixedKeyOp::Float64, Value::Double(value)) => {
            out.extend_from_slice(&f64_to_order_u64(*value).to_be_bytes())
        }
        (FixedKeyOp::DecimalI128 { scale }, Value::DecimalCompact(value, value_scale)) => {
            if *value_scale != scale {
                return Err(error(
                    crate::error::catalog::ER_GET_ERRNO,
                    "compiled decimal index scale mismatch",
                ));
            }
            out.extend_from_slice(&((i128::from(*value) as u128) ^ (1_u128 << 127)).to_be_bytes());
            out.push(scale);
        }
        (FixedKeyOp::DecimalI128 { scale }, Value::Decimal128(value, value_scale)) => {
            if *value_scale != scale {
                return Err(error(
                    crate::error::catalog::ER_GET_ERRNO,
                    "compiled decimal index scale mismatch",
                ));
            }
            out.extend_from_slice(&((*value as u128) ^ (1_u128 << 127)).to_be_bytes());
            out.push(scale);
        }
        (FixedKeyOp::DecimalI128 { scale }, Value::Decimal(text)) => {
            let (value, actual_scale) = crate::util::decimal::parse_exact_decimal_str(text)
                .ok_or_else(|| {
                    error(
                        crate::error::catalog::ER_GET_ERRNO,
                        "invalid stored decimal key",
                    )
                })?;
            let value = crate::util::decimal::rescale_round_i128(value, actual_scale, scale)
                .ok_or_else(|| {
                    error(
                        crate::error::catalog::ER_GET_ERRNO,
                        "stored decimal key exceeds encoded width",
                    )
                })?;
            out.extend_from_slice(&((value as u128) ^ (1_u128 << 127)).to_be_bytes());
            out.push(scale);
        }
        (FixedKeyOp::DecimalWide { scale }, Value::DecimalWide(value)) => {
            if value.scale != scale {
                return Err(error(
                    crate::error::catalog::ER_GET_ERRNO,
                    "compiled wide-decimal index scale mismatch",
                ));
            }
            let signed = value.magnitude.to_signed_bytes_be();
            let fill = if value.magnitude.sign() == num_bigint::Sign::Minus {
                0xff
            } else {
                0
            };
            let mut fixed = [fill; 28];
            fixed[28 - signed.len()..].copy_from_slice(&signed);
            fixed[0] ^= 0x80;
            out.extend_from_slice(&fixed);
            out.push(scale);
        }
        (FixedKeyOp::Date, Value::Date(value)) => {
            out.extend_from_slice(&((*value as u32) ^ (1_u32 << 31)).to_be_bytes())
        }
        (FixedKeyOp::Time, Value::Time(value)) => {
            out.extend_from_slice(&((*value as u64) ^ (1_u64 << 63)).to_be_bytes())
        }
        (FixedKeyOp::DateTime, Value::DateTime(value) | Value::Timestamp(value)) => {
            out.extend_from_slice(&((*value as u64) ^ (1_u64 << 63)).to_be_bytes())
        }
        (FixedKeyOp::Year, Value::Year(value)) => out.push(*value),
        _ => {
            return Err(error(
                crate::error::catalog::ER_GET_ERRNO,
                "encoded index value does not match compiled column type",
            ));
        }
    }
    Ok(())
}

fn encode_fixed_value_vec(
    value: &Value,
    op: FixedKeyOp,
    out: &mut Vec<u8>,
) -> Result<(), QueryError> {
    let mut encoded = smallvec::SmallVec::<[u8; 32]>::new();
    encode_fixed_value(value, op, &mut encoded)?;
    out.extend_from_slice(&encoded);
    Ok(())
}

fn encode_projected_fixed_value(
    value: OfflineProjectedScalar,
    op: FixedKeyOp,
    out: &mut Vec<u8>,
) -> Result<(), QueryError> {
    if matches!(value, OfflineProjectedScalar::Null) {
        out.resize(out.len() + op.width(), 0);
        return Ok(());
    }
    out.push(1);
    match (op, value) {
        (FixedKeyOp::Signed(bytes), OfflineProjectedScalar::Signed(value)) => {
            let bits = u32::from(bytes) * 8;
            let biased = if bits == 64 {
                (value as u64) ^ (1_u64 << 63)
            } else {
                value.wrapping_add(1_i64 << (bits - 1)) as u64
            };
            let encoded = biased.to_be_bytes();
            out.extend_from_slice(&encoded[8 - usize::from(bytes)..]);
        }
        (FixedKeyOp::Unsigned(bytes), OfflineProjectedScalar::Unsigned(value)) => {
            let encoded = value.to_be_bytes();
            out.extend_from_slice(&encoded[8 - usize::from(bytes)..]);
        }
        (FixedKeyOp::Float32, OfflineProjectedScalar::Float32(value)) => {
            out.extend_from_slice(&f32_to_order_u32(value).to_be_bytes());
        }
        (FixedKeyOp::Float64, OfflineProjectedScalar::Float64(value)) => {
            out.extend_from_slice(&f64_to_order_u64(value).to_be_bytes());
        }
        (FixedKeyOp::DecimalI128 { scale }, OfflineProjectedScalar::Decimal(value, actual))
            if scale == actual =>
        {
            out.extend_from_slice(&((value as u128) ^ (1_u128 << 127)).to_be_bytes());
            out.push(scale);
        }
        (FixedKeyOp::Date, OfflineProjectedScalar::Date(value)) => {
            out.extend_from_slice(&((value as u32) ^ (1_u32 << 31)).to_be_bytes());
        }
        (FixedKeyOp::Time, OfflineProjectedScalar::Time(value)) => {
            out.extend_from_slice(&((value as u64) ^ (1_u64 << 63)).to_be_bytes());
        }
        (FixedKeyOp::DateTime, OfflineProjectedScalar::DateTime(value)) => {
            out.extend_from_slice(&((value as u64) ^ (1_u64 << 63)).to_be_bytes());
        }
        (FixedKeyOp::Year, OfflineProjectedScalar::Year(value)) => out.push(value),
        _ => {
            return Err(error(
                crate::error::catalog::ER_GET_ERRNO,
                "projected heap scalar does not match compiled index opcode",
            ));
        }
    }
    Ok(())
}

fn projected_scalar_from_value(value: &Value) -> Result<OfflineProjectedScalar, QueryError> {
    Ok(match value {
        Value::Null => OfflineProjectedScalar::Null,
        Value::Int(value) => OfflineProjectedScalar::Signed(*value),
        Value::UInt(value) => OfflineProjectedScalar::Unsigned(*value),
        Value::Float(value) => OfflineProjectedScalar::Float32(*value),
        Value::Double(value) => OfflineProjectedScalar::Float64(*value),
        Value::DecimalCompact(value, scale) => {
            OfflineProjectedScalar::Decimal(i128::from(*value), *scale)
        }
        Value::Decimal128(value, scale) => OfflineProjectedScalar::Decimal(*value, *scale),
        Value::Decimal(text) => {
            let (value, scale) =
                crate::util::decimal::parse_exact_decimal_str(text).ok_or_else(|| {
                    error(
                        crate::error::catalog::ER_GET_ERRNO,
                        "invalid stored decimal key",
                    )
                })?;
            OfflineProjectedScalar::Decimal(value, scale)
        }
        Value::Date(value) => OfflineProjectedScalar::Date(*value),
        Value::Time(value) => OfflineProjectedScalar::Time(*value),
        Value::DateTime(value) | Value::Timestamp(value) => {
            OfflineProjectedScalar::DateTime(*value)
        }
        Value::Year(value) => OfflineProjectedScalar::Year(*value),
        _ => {
            return Err(error(
                crate::error::catalog::ER_GET_ERRNO,
                "projected heap value is not supported by the encoded index program",
            ));
        }
    })
}

fn fixed_key_op_for_column(column: &ColumnSchema) -> Option<FixedKeyOp> {
    use DataTypeKind::*;
    Some(match column.data_type {
        TinyInt | Bool => {
            if column.unsigned {
                FixedKeyOp::Unsigned(1)
            } else {
                FixedKeyOp::Signed(1)
            }
        }
        SmallInt => {
            if column.unsigned {
                FixedKeyOp::Unsigned(2)
            } else {
                FixedKeyOp::Signed(2)
            }
        }
        MediumInt => {
            if column.unsigned {
                FixedKeyOp::Unsigned(3)
            } else {
                FixedKeyOp::Signed(3)
            }
        }
        Int => {
            if column.unsigned {
                FixedKeyOp::Unsigned(4)
            } else {
                FixedKeyOp::Signed(4)
            }
        }
        BigInt => {
            if column.unsigned {
                FixedKeyOp::Unsigned(8)
            } else {
                FixedKeyOp::Signed(8)
            }
        }
        Bit { len } => FixedKeyOp::Unsigned(len.unwrap_or(1).div_ceil(8).clamp(1, 8) as u8),
        Float { .. } => FixedKeyOp::Float32,
        Double { .. } => FixedKeyOp::Float64,
        Decimal { precision, scale } if precision.unwrap_or(10) <= 38 => FixedKeyOp::DecimalI128 {
            scale: scale.unwrap_or(0),
        },
        Decimal { scale, .. } => FixedKeyOp::DecimalWide {
            scale: scale.unwrap_or(0),
        },
        Date => FixedKeyOp::Date,
        Time { .. } => FixedKeyOp::Time,
        DateTime { .. } | Timestamp { .. } => FixedKeyOp::DateTime,
        Year => FixedKeyOp::Year,
        Binary { .. }
        | VarBinary { .. }
        | Blob { .. }
        | Char { .. }
        | VarChar { .. }
        | Text { .. }
        | Json
        | Geometry { .. }
        | Vector { .. }
        | Enum { .. }
        | Set { .. } => return None,
    })
}

fn encode_fixed_order_key(
    key: &IndexKey,
    ops: &[FixedKeyOp],
) -> Result<smallvec::SmallVec<[u8; 32]>, QueryError> {
    let mut out = smallvec::SmallVec::with_capacity(ops.iter().map(|op| op.width()).sum());
    for (part, &op) in key.0.iter().zip(ops) {
        if matches!(part, KeyPart::Null) {
            out.resize(out.len() + op.width(), 0);
            continue;
        }
        out.push(1);
        match (op, part) {
            (FixedKeyOp::Signed(bytes), KeyPart::Int(value)) => {
                let bits = u32::from(bytes) * 8;
                let biased = i128::from(*value) + (1_i128 << (bits - 1));
                let encoded = (biased as u128).to_be_bytes();
                out.extend_from_slice(&encoded[16 - usize::from(bytes)..]);
            }
            (FixedKeyOp::Unsigned(bytes), KeyPart::UInt(value)) => {
                let encoded = value.to_be_bytes();
                out.extend_from_slice(&encoded[8 - usize::from(bytes)..]);
            }
            (FixedKeyOp::Float32, KeyPart::Float32(value)) => {
                out.extend_from_slice(&value.to_be_bytes())
            }
            (FixedKeyOp::Float64, KeyPart::Float64(value)) => {
                out.extend_from_slice(&value.to_be_bytes())
            }
            (FixedKeyOp::DecimalI128 { .. }, KeyPart::Decimal { value, scale }) => {
                out.extend_from_slice(&((*value as u128) ^ (1_u128 << 127)).to_be_bytes());
                out.push(*scale);
            }
            (FixedKeyOp::DecimalWide { .. }, KeyPart::DecimalWide { value, scale }) => {
                let signed = value.to_signed_bytes_be();
                let fill = if value.sign() == num_bigint::Sign::Minus {
                    0xff
                } else {
                    0
                };
                let mut fixed = [fill; 28];
                fixed[28 - signed.len()..].copy_from_slice(&signed);
                fixed[0] ^= 0x80;
                out.extend_from_slice(&fixed);
                out.push(*scale);
            }
            (FixedKeyOp::Date, KeyPart::Date(value)) => {
                out.extend_from_slice(&((*value as u32) ^ (1_u32 << 31)).to_be_bytes())
            }
            (FixedKeyOp::Time, KeyPart::Time(value))
            | (FixedKeyOp::DateTime, KeyPart::DateTime(value)) => {
                out.extend_from_slice(&((*value as u64) ^ (1_u64 << 63)).to_be_bytes())
            }
            (FixedKeyOp::Year, KeyPart::Year(value)) => out.push(*value),
            _ => {
                return Err(error(
                    crate::error::catalog::ER_GET_ERRNO,
                    "encoded index key value does not match compiled schema",
                ));
            }
        }
    }
    Ok(out)
}

fn decode_fixed_order_key(bytes: &[u8], ops: &[FixedKeyOp]) -> Result<IndexKey, QueryError> {
    let expected = ops.iter().map(|op| op.width()).sum::<usize>();
    if bytes.len() != expected {
        return Err(error(
            crate::error::catalog::ER_GET_ERRNO,
            "encoded index order key has invalid width",
        ));
    }
    let mut parts = smallvec::SmallVec::<[KeyPart; 4]>::with_capacity(ops.len());
    let mut offset = 0usize;
    for &op in ops {
        let width = op.width();
        let encoded = &bytes[offset + 1..offset + width];
        if bytes[offset] == 0 {
            parts.push(KeyPart::Null);
            offset += width;
            continue;
        }
        let part = match op {
            FixedKeyOp::Signed(count) => {
                let mut full = [0u8; 16];
                full[16 - usize::from(count)..].copy_from_slice(encoded);
                let biased = u128::from_be_bytes(full) as i128;
                let bits = u32::from(count) * 8;
                KeyPart::Int((biased - (1_i128 << (bits - 1))) as i64)
            }
            FixedKeyOp::Unsigned(count) => {
                let mut full = [0u8; 8];
                full[8 - usize::from(count)..].copy_from_slice(encoded);
                KeyPart::UInt(u64::from_be_bytes(full))
            }
            FixedKeyOp::Float32 => {
                KeyPart::Float32(u32::from_be_bytes(encoded.try_into().unwrap()))
            }
            FixedKeyOp::Float64 => {
                KeyPart::Float64(u64::from_be_bytes(encoded.try_into().unwrap()))
            }
            FixedKeyOp::DecimalI128 { scale } => {
                let value = (u128::from_be_bytes(encoded[..16].try_into().unwrap())
                    ^ (1_u128 << 127)) as i128;
                KeyPart::Decimal { value, scale }
            }
            FixedKeyOp::DecimalWide { scale } => {
                let mut signed: [u8; 28] = encoded[..28].try_into().unwrap();
                signed[0] ^= 0x80;
                KeyPart::DecimalWide {
                    value: num_bigint::BigInt::from_signed_bytes_be(&signed),
                    scale,
                }
            }
            FixedKeyOp::Date => KeyPart::Date(
                (u32::from_be_bytes(encoded.try_into().unwrap()) ^ (1_u32 << 31)) as i32,
            ),
            FixedKeyOp::Time => KeyPart::Time(
                (u64::from_be_bytes(encoded.try_into().unwrap()) ^ (1_u64 << 63)) as i64,
            ),
            FixedKeyOp::DateTime => KeyPart::DateTime(
                (u64::from_be_bytes(encoded.try_into().unwrap()) ^ (1_u64 << 63)) as i64,
            ),
            FixedKeyOp::Year => KeyPart::Year(encoded[0]),
        };
        parts.push(part);
        offset += width;
    }
    Ok(IndexKey::from(parts))
}

#[cfg(test)]
mod encoded_index_program_tests {
    #[test]
    fn encoded_variable_sorter_spills_before_exhausting_arena_offsets() {
        let ceiling = MAX_ENCODED_VAR_ARENA_BYTES;
        assert_eq!(encoded_var_arena_capacity(12 * 1024 * 1024), 8 * 1024 * 1024);
        assert_eq!(encoded_var_arena_capacity(usize::MAX), ceiling);
        assert!(encoded_var_record_fits(ceiling - 67, 40, 27, usize::MAX));
        assert!(!encoded_var_record_fits(ceiling - 67, 40, 28, usize::MAX));
        assert!(!encoded_var_record_fits(ceiling, 1, 0, usize::MAX));
        assert!(!encoded_var_record_fits(12, 4, 1, 16));
    }

    #[test]
    fn unsigned_binary_leaf_transcoding_matches_key_codec() {
        let schema = [ParamTarget::UInt, ParamTarget::Bytes, ParamTarget::UInt];
        for (value, binary) in [
            (0, Vec::new()),
            (255, vec![1; 255]),
            (256, vec![1; 256]),
            (65_535, vec![0; 255]),
            (65_536, vec![0; 256]),
            (u64::MAX, vec![0, 1, 255, 0, 7]),
        ] {
            let key = IndexKey::from(vec![
                KeyPart::UInt(value),
                KeyPart::Bytes(binary),
                KeyPart::Null,
            ]);
            let order = encode_key_memcmp(&key);
            let mut leaf = Vec::new();
            encode_unsigned_binary_leaf_key(&order, &schema, &mut leaf).unwrap();
            let mut expected = [0; 512];
            let mut end = 0;
            encode_index_key_into_leaf_page(&key, &mut expected, &mut end).unwrap();
            assert_eq!(leaf, expected[..end]);
            assert!(
                encode_unsigned_binary_leaf_key(&order[..order.len() - 2], &schema, &mut leaf)
                    .is_err()
            );
        }
    }

    #[test]
    fn signed_order_decode_covers_every_width_and_sign_boundary() {
        for width in 1..=8u8 {
            let bits = u32::from(width) * 8;
            let low = if width == 8 {
                i64::MIN
            } else {
                -(1_i64 << (bits - 1))
            };
            let high = if width == 8 {
                i64::MAX
            } else {
                (1_i64 << (bits - 1)) - 1
            };
            let check = |value| {
                let key = IndexKey::from(vec![KeyPart::Int(value)]);
                let encoded = encode_fixed_order_key(&key, &[FixedKeyOp::Signed(width)]).unwrap();
                assert_eq!(decode_fixed_signed(&encoded, width), value, "width={width}");
            };
            for value in [low, low + 1, -1, 0, 1, high - 1, high] {
                check(value);
            }
            if width <= 2 {
                for value in low..=high {
                    check(value);
                }
            } else {
                let mut random = 0x5829_e4d1_c3a7_b60fu64;
                let shift = 64 - bits;
                for _ in 0..4096 {
                    random ^= random << 13;
                    random ^= random >> 7;
                    random ^= random << 17;
                    check(((random << shift) as i64) >> shift);
                }
            }
        }
    }

    #[test]
    fn parallel_variable_radix_orders_shared_prefixes_and_row_ids() {
        let mut arena = Vec::new();
        let mut records = Vec::new();
        for ordinal in (0..140_000u32).rev() {
            let start = arena.len();
            let suffix = (ordinal % 513).to_be_bytes();
            arena.extend_from_slice(b"common prefix");
            arena.extend_from_slice(&suffix[..if ordinal % 11 == 0 { 3 } else { 4 }]);
            records.push(EncodedVarDescriptor {
                order_start: start as u32,
                order_len: (arena.len() - start) as u32,
                payload_start: 0,
                payload_len: 0,
                row_id: RowId {
                    page_id: ordinal % 4831,
                    slot_id: 3,
                },
                has_null: false,
            });
        }
        let mut expected = records.clone();
        let compare = |a: &EncodedVarDescriptor, b: &EncodedVarDescriptor| {
            descriptor_order_key(&arena, a)
                .cmp(descriptor_order_key(&arena, b))
                .then_with(|| a.row_id.cmp(&b.row_id))
        };
        expected.sort_unstable_by(compare);
        radix_sort_variable_descriptors(&arena, &mut records, 4);
        assert!(records.iter().zip(&expected).all(|(a, b)| compare(a, b).is_eq()));
    }

    #[test]
    fn encoded_leaf_transcode_matches_canonical_codec_for_all_fixed_types() {
        let mut cases = Vec::new();
        for width in 1..=8 {
            let bits = width as u32 * 8;
            let lo = if width == 8 {
                i64::MIN
            } else {
                -(1i64 << (bits - 1))
            };
            let hi = if width == 8 {
                i64::MAX
            } else {
                (1i64 << (bits - 1)) - 1
            };
            for value in [lo, -1, 0, 1, hi] {
                cases.push((FixedKeyOp::Signed(width), KeyPart::Int(value)));
            }
            let hi = if width == 8 {
                u64::MAX
            } else {
                (1u64 << bits) - 1
            };
            for value in [0, 1, hi] {
                cases.push((FixedKeyOp::Unsigned(width), KeyPart::UInt(value)));
            }
        }
        for value in [0, 1, u32::MAX, 0x80000000] {
            cases.push((FixedKeyOp::Float32, KeyPart::Float32(value)));
        }
        for value in [0, 1, u64::MAX, 0x8000000000000000] {
            cases.push((FixedKeyOp::Float64, KeyPart::Float64(value)));
        }
        for value in [i128::MIN, -1, 0, i128::MAX] {
            cases.push((
                FixedKeyOp::DecimalI128 { scale: 8 },
                KeyPart::Decimal { value, scale: 8 },
            ));
        }
        for value in [-65537, -256, -129, -128, -1, 0, 127, 128, 255, 256] {
            cases.push((
                FixedKeyOp::DecimalWide { scale: 12 },
                KeyPart::DecimalWide {
                    value: value.into(),
                    scale: 12,
                },
            ));
        }
        for sign in [-1, 1] {
            cases.push((
                FixedKeyOp::DecimalWide { scale: 12 },
                KeyPart::DecimalWide {
                    value: (num_bigint::BigInt::from(sign) << 215) + 3,
                    scale: 12,
                },
            ));
        }
        for value in [i32::MIN, -1, 0, i32::MAX] {
            cases.push((FixedKeyOp::Date, KeyPart::Date(value)));
        }
        for value in [i64::MIN, -1, 0, i64::MAX] {
            cases.push((FixedKeyOp::Time, KeyPart::Time(value)));
            cases.push((FixedKeyOp::DateTime, KeyPart::DateTime(value)));
        }
        for value in [0, 1, 255] {
            cases.push((FixedKeyOp::Year, KeyPart::Year(value)));
        }
        for (op, part) in cases {
            for first in [part, KeyPart::Null] {
                let ops = [op, FixedKeyOp::Signed(8), FixedKeyOp::Unsigned(8)];
                let key = IndexKey::from(vec![first, KeyPart::Int(-11), KeyPart::UInt(u64::MAX)]);
                let order = encode_fixed_order_key(&key, &ops).unwrap();
                let mut actual = Vec::new();
                encode_fixed_leaf_key(&order, &ops, &mut actual).unwrap();
                let mut expected = vec![0; PAGE_SIZE];
                let mut offset = 0;
                encode_index_key_into_leaf_page(&key, &mut expected, &mut offset).unwrap();
                assert_eq!(actual, expected[..offset], "opcode {op:?}");
            }
        }
    }

    #[test]
    fn encoded_leaf_pages_are_byte_identical_to_legacy_codec() {
        let mut builder = EncodedLeafPageBuilder::new();
        for next in [Some(99), None] {
            let entries = (0..80)
                .map(|i| IndexEntry {
                    key: IndexKey::from(vec![
                        KeyPart::Int(i - 40),
                        KeyPart::String(format!("key-{i}")),
                        KeyPart::Null,
                    ]),
                    row_id: RowId {
                        page_id: 100_000 + i as u32,
                        slot_id: i as u16,
                    },
                })
                .collect::<Vec<_>>();
            for entry in &entries {
                let mut bytes = vec![0; PAGE_SIZE];
                let mut offset = 0;
                encode_index_key_into_leaf_page(&entry.key, &mut bytes, &mut offset).unwrap();
                builder.push(&bytes[..offset], entry.row_id).unwrap();
            }
            builder.first.take();
            let actual = builder.finish(next, 987654).unwrap();
            let mut expected =
                encode_index_tree_page(&IndexPage::Leaf(IndexLeafPage::new(entries, next)))
                    .unwrap();
            set_page_lsn_if_formatted(&mut expected, 987654);
            assert_eq!(actual, expected);
            decode_index_tree_page(&actual).unwrap();
        }
    }

    #[test]
    fn encoded_composite_build_resident_and_spilled_counts_and_reopen() {
        for budget in [64 * 1024, 8 * 1024 * 1024] {
            let dir = tempfile::tempdir().unwrap();
            let db = Database::open_with_durability(dir.path(), DurabilityMode::Strict).unwrap();
            let (program, _) = record_for(
                vec![ParamTarget::Int; 3],
                IndexKey::from(vec![KeyPart::Int(0); 3]),
                RowId {
                    page_id: 0,
                    slot_id: 0,
                },
            );
            let program = Arc::new(program);
            let mut sorter = EncodedIndexSorter::new(program.clone(), budget);
            let mut expected = Vec::new();
            for i in (0..40_000u32).rev() {
                let group = i / 4;
                let key = IndexKey::from(vec![
                    if group % 7 == 0 {
                        KeyPart::Null
                    } else {
                        KeyPart::Int(group as i64 % 31)
                    },
                    KeyPart::Int(group as i64 % 17),
                    KeyPart::Int(group as i64),
                ]);
                let row_id = RowId {
                    page_id: i + 1,
                    slot_id: (i % 200) as u16,
                };
                sorter
                    .push(dir.path(), program.encode_key(&key).unwrap(), row_id)
                    .unwrap();
                expected.push((key, row_id));
            }
            expected.sort();
            let sorted = sorter.finish(dir.path()).unwrap();
            assert_eq!(
                matches!(&sorted, EncodedSortedRecords::Spilled { .. }),
                budget == 64 * 1024
            );
            let path = dir.path().join("encoded-composite.idx");
            let mut validation = Some(IndexBuildValidation::default());
            let file = create_rebuilt_from_encoded_composite(
                &db,
                path.clone(),
                &dummy_index(),
                program,
                sorted,
                &mut validation,
            )
            .unwrap();
            let validation = validation.unwrap();
            assert_eq!(validation.null_key_groups, 1429);
            assert_eq!(validation.duplicate_key_groups, 8571);
            assert_eq!(
                file.range_entries_chunk(None, None, None, 50_000).unwrap(),
                expected
            );
            drop(file);
            db.buffer_pool
                .discard_file(&Arc::new(BufferPool::index_file_key(path.clone())))
                .unwrap();
            let reopened = IndexFile::open_with_durability(
                path,
                db.log.clone(),
                DurabilityMode::Strict,
                db.buffer_pool.clone(),
            )
            .unwrap();
            assert_eq!(
                reopened
                    .range_entries_chunk(None, None, None, 50_000)
                    .unwrap(),
                expected
            );
        }
    }
    #[test]
    fn scan_tasks_distribute_small_heaps_and_bound_large_reads() {
        assert_eq!(super::encoded_scan_task_pages(0, 16), 32);
        assert_eq!(super::encoded_scan_task_pages(4096, 16), 64);
        assert_eq!(super::encoded_scan_task_pages(1_000_000, 16), 4096);
        assert_eq!(super::encoded_scan_task_pages(128, 1), 32);
    }

    use super::*;

    #[test]
    fn resident_sorter_budgets_reduce_spills_without_starving_large_indexes() {
        let unit = MIN_ENCODED_INDEX_SORTER_BYTES;
        for estimates in [vec![100 * unit; 7], vec![10 * unit, 100 * unit, 250 * unit]] {
            for numerator in [1, 4, 7, 9, 10, 12] {
                let total = estimates.iter().sum::<usize>() * numerator / 10;
                let proportional = proportional_encoded_index_budgets(
                    &encoded_sorter_budget_weights(Some(&estimates), estimates.len()),
                    total,
                );
                let packed =
                    resident_encoded_index_budgets(Some(&estimates), estimates.len(), total);
                assert_eq!(packed.iter().sum::<usize>(), total);
                for (budget, original) in packed.iter().zip(&proportional) {
                    assert!(*budget >= (original / 2).max(unit));
                }
                let count_fit = |budgets: &[usize]| {
                    budgets
                        .iter()
                        .zip(&estimates)
                        .filter(|(b, e)| b >= e)
                        .count()
                };
                assert!(count_fit(&packed) >= count_fit(&proportional));
            }
        }
        let estimates = [100 * unit; 7];
        let packed = resident_encoded_index_budgets(Some(&estimates), 7, 630 * unit);
        assert!(packed.iter().filter(|&&b| b >= 100 * unit).count() >= 5);
        assert_eq!(
            resident_encoded_index_budgets(None, 3, 12 * unit),
            vec![4 * unit; 3]
        );
        assert!(resident_encoded_index_budgets(Some(&[]), 0, 0).is_empty());
    }

    #[test]
    #[cfg(target_pointer_width = "64")]
    fn encoded_sorter_large_budgets_preserve_weights_and_total() {
        let minimum = MIN_ENCODED_INDEX_SORTER_BYTES;
        // Large relations used to saturate the multiplication and give the
        // remainder to the last index, despite identical resident costs.
        for rows in [60_000_000usize, 600_000_000, 6_000_000_000] {
            let estimates = vec![rows * 16; 7];
            let weights = encoded_sorter_budget_weights(Some(&estimates), 7);
            let aggregate = 7 * 1024 * 1024 * 1024;
            let budgets = proportional_encoded_index_budgets(&weights, aggregate);
            assert_eq!(budgets.iter().sum::<usize>(), aggregate);
            assert!(budgets.iter().max().unwrap() - budgets.iter().min().unwrap() <= 6);
        }
        // The sum of weights can overflow usize independently of the product.
        let weights = [usize::MAX, usize::MAX, usize::MAX];
        assert_eq!(
            proportional_encoded_index_budgets(&weights, 3 * minimum + 3_000_000),
            vec![minimum + 1_000_000; 3]
        );
        // Scaling or permuting weights must not change proportional shares.
        let aggregate = 3 * minimum + 7 * 1024 * 1024 * 1024;
        for weights in [[1, 2, 4], [4, 1, 2], [2, 4, 1]] {
            let scaled = weights.map(|weight| weight * 1_000_000_000);
            let budgets = proportional_encoded_index_budgets(&scaled, aggregate);
            assert_eq!(
                budgets,
                proportional_encoded_index_budgets(&weights, aggregate)
            );
            for (budget, weight) in budgets.iter().zip(weights) {
                assert_eq!(*budget, minimum + weight * 1024 * 1024 * 1024);
            }
        }
    }

    #[test]
    fn encoded_merge_buffers_reuse_bounded_sorter_envelope() {
        for budget in [
            1024 * 1024,
            4 * 1024 * 1024,
            64 * 1024 * 1024,
            1024 * 1024 * 1024,
        ] {
            let capacity = encoded_merge_read_buffer_bytes(budget);
            assert!(capacity <= 4 * 1024 * 1024);
            assert!(capacity * MAX_ENCODED_MERGE_FAN_IN <= budget / 2);
        }
        assert_eq!(encoded_merge_read_buffer_bytes(1024 * 1024), 32 * 1024);
        assert_eq!(
            encoded_merge_read_buffer_bytes(1024 * 1024 * 1024),
            4 * 1024 * 1024
        );
    }

    #[test]
    fn encoded_run_readers_preserve_records_across_refills() {
        let root = tempfile::tempdir().unwrap();
        for capacity in [7, 64 * 1024, 1024 * 1024, 4 * 1024 * 1024] {
            let fixed_path = root.path().join("fixed");
            let count = capacity / 16 + 3;
            let expected = (0..count as u128).map(|n| n * 19).collect::<Vec<_>>();
            let mut bytes = FIXED_RUN_MAGIC.to_vec();
            bytes.push(16);
            bytes.extend(expected.iter().flat_map(|n| n.to_be_bytes()));
            fs::write(&fixed_path, &bytes).unwrap();
            let mut reader = EncodedFixed128RunReader::open(&fixed_path, capacity).unwrap();
            assert_eq!(reader.reader.capacity(), capacity);
            for expected in expected {
                assert_eq!(reader.next_record().unwrap(), Some(expected));
            }
            assert_eq!(reader.next_record().unwrap(), None);
            drop(reader);
            fs::write(&fixed_path, &bytes[..bytes.len() - 1]).unwrap();
            let mut reader = EncodedFixed128RunReader::open(&fixed_path, capacity).unwrap();
            for _ in 1..count {
                assert!(reader.next_record().unwrap().is_some());
            }
            assert!(reader.next_record().is_err());

            let variable_path = root.path().join("variable");
            let key = vec![0x31; capacity + 3];
            let payload = vec![0x72; capacity + 5];
            let row_id = RowId {
                page_id: 123,
                slot_id: 45,
            };
            let mut bytes = ENCODED_RUN_MAGIC.to_vec();
            bytes.extend(0u32.to_le_bytes());
            write_encoded_run_record(&mut bytes, &key, Some(&payload), row_id, true).unwrap();
            fs::write(&variable_path, &bytes).unwrap();
            let mut reader = EncodedRunReader::open(&variable_path, capacity).unwrap();
            let record = reader.next_record().unwrap().unwrap();
            assert_eq!(record.order_key.as_slice(), key);
            assert_eq!(record.materialized_key.as_deref(), Some(payload.as_slice()));
            assert_eq!(record.row_id, row_id);
            assert!(record.has_null);
            assert!(reader.next_record().unwrap().is_none());
            drop(reader);
            fs::write(&variable_path, &bytes[..bytes.len() - 1]).unwrap();
            assert!(EncodedRunReader::open(&variable_path, capacity)
                .unwrap()
                .next_record()
                .is_err());
        }
    }

    #[test]
    fn encoded_merge_bounds_readers_and_rejects_truncated_headers() {
        let root = tempfile::tempdir().unwrap();
        let tmp = IndexSortTmpDir::create(root.path()).unwrap();
        let tmp_path = tmp.path.clone();
        let mut runs = Vec::new();
        // More than one merge pass, overlapping keys and duplicate records.
        for run in 0..257 {
            let path = tmp.path.join(format!("input-{run}"));
            let mut writer = EncodedIndexRunCodec::create_writer(&path).unwrap();
            for value in [0u8, 1, 2] {
                EncodedIndexRunCodec::append(
                    &mut writer,
                    &EncodedIndexRecord {
                        order_key: smallvec::smallvec![value],
                        materialized_key: Some(vec![value, 42]),
                        row_id: RowId {
                            page_id: value as u32,
                            slot_id: 0,
                        },
                        has_null: value == 0,
                    },
                )
                .unwrap();
            }
            EncodedIndexRunCodec::finish(writer).unwrap();
            runs.push(path);
        }
        let mut merger = EncodedRunMerger::open(tmp, runs, 64 * 1024).unwrap();
        assert!(merger.readers.len() <= 16);
        let records = merger.by_ref().collect::<Result<Vec<_>, _>>().unwrap();
        assert_eq!(records.len(), 3);
        for (value, record) in records.iter().enumerate() {
            assert_eq!(record.order_key.as_slice(), [value as u8]);
            assert_eq!(record.materialized_key, Some(vec![value as u8, 42]));
            assert_eq!(record.has_null, value == 0);
        }
        drop(merger);
        assert!(!tmp_path.exists());

        for length in 1..15 {
            let path = root.path().join(format!("truncated-{length}"));
            let mut bytes = ENCODED_RUN_MAGIC.to_vec();
            bytes.extend(0u32.to_le_bytes());
            bytes.extend(vec![0; length]);
            fs::write(&path, bytes).unwrap();
            let mut reader = EncodedRunReader::open(&path, 64 * 1024).unwrap();
            assert!(reader.next_record().is_err());
        }
        let path = root.path().join("empty");
        EncodedRunWriter::create(&path, 0)
            .unwrap()
            .finish()
            .unwrap();
        assert!(EncodedRunReader::open(&path, 64 * 1024)
            .unwrap()
            .next_record()
            .unwrap()
            .is_none());
    }

    #[test]
    fn fixed128_runs_merge_without_expanding_records_and_detect_truncation() {
        let root = tempfile::tempdir().unwrap();
        let tmp = IndexSortTmpDir::create(root.path()).unwrap();
        let mut runs = Vec::new();
        for run in 0..17 {
            let path = tmp.path.join(format!("fixed-{run}"));
            let mut writer = EncodedFixed128RunCodec::create_writer(&path).unwrap();
            for key in [0u128, 1, 2] {
                EncodedFixed128RunCodec::append(&mut writer, &key).unwrap();
            }
            EncodedFixed128RunCodec::finish(writer).unwrap();
            assert_eq!(fs::metadata(&path).unwrap().len(), 8 + 3 * 16);
            runs.push(path);
        }
        let merged = EncodedFixed128RunMerger::open(tmp, runs, 64 * 1024)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(merged, vec![0, 1, 2]);

        for length in 1..16 {
            let path = root.path().join(format!("fixed-truncated-{length}"));
            let mut bytes = FIXED_RUN_MAGIC.to_vec();
            bytes.push(16);
            bytes.extend(vec![0; length]);
            fs::write(&path, bytes).unwrap();
            assert!(EncodedFixed128RunReader::open(&path, 64 * 1024)
                .unwrap()
                .next_record()
                .is_err());
        }
    }

    #[test]
    fn packed_fixed64_radix_preserves_every_byte_and_scratch_boundary() {
        for length in [0, 1, 4095, 4096, 8193, 65_537] {
            for mask in [0, 0xff, 0xff00_ff00_0000_00ff, u64::MAX] {
                let mut seed = 0x1234_5678_9abc_def0u64;
                let mut values = (0..length)
                    .map(|_| {
                        seed ^= seed << 13;
                        seed ^= seed >> 7;
                        seed ^= seed << 17;
                        seed & mask
                    })
                    .collect::<Vec<_>>();
                let mut expected = values.clone();
                expected.sort_unstable();
                values.resize(length * 2, u64::MAX);
                let varying_bits = 64 - mask.leading_zeros();
                sort_packed_fixed64(&mut values, varying_bits);
                assert_eq!(
                    &values[..length],
                    expected,
                    "length={length}, mask={mask:x}"
                );
            }
        }
    }

    #[test]
    fn fixed128_in_place_parallel_sort_preserves_total_order_and_dedup() {
        let source = (0..600_000u128)
            .flat_map(|value| {
                let record = ((value * 8191) % 131_071) << 48 | (value / 3);
                [record, record]
            })
            .collect::<Vec<_>>();
        let mut expected = source.clone();
        expected.sort_unstable();
        expected.dedup();
        for degree in [1, 2, 3, 16] {
            let mut records = source.clone();
            parallel_sort_fixed128_in_place(&mut records, degree);
            assert_eq!(records, expected, "degree={degree}");
        }
    }

    #[test]
    fn fixed128_partition_sort_handles_sparse_skewed_and_constant_inputs() {
        let rows = 1_200_000u128;
        let inputs: Vec<(&str, Vec<u128>)> = vec![
            // Varying bits separated by a long constant run: the bucket bits
            // must be gathered past the constant gap.
            (
                "sparse",
                (0..rows)
                    .map(|v| ((v % 3) << 120) | (0xABCD << 64) | ((v * 7919) % rows))
                    .collect(),
            ),
            // One key value holds almost every record.
            (
                "skewed",
                (0..rows)
                    .map(|v| {
                        let key = if v % 100 == 0 { v % 17 } else { 5 };
                        (key << 80) | ((rows - v) << 8)
                    })
                    .collect(),
            ),
            // Fewer varying bits than partition bits, with duplicates.
            (
                "narrow",
                (0..rows).map(|v| ((v * 13) % 64) << 100).collect(),
            ),
            ("constant", vec![42u128 << 70; rows as usize]),
        ];
        for (name, source) in inputs {
            let mut expected = source.clone();
            expected.sort_unstable();
            expected.dedup();
            for degree in [2, 7, 16] {
                let mut records = source.clone();
                assert!(
                    parallel_partition_sort_fixed128(&mut records, degree),
                    "{name} degree={degree} should use the partition sort"
                );
                assert_eq!(records, expected, "{name} degree={degree}");
            }
        }
        let mut small = vec![3u128, 1, 2];
        assert!(!parallel_partition_sort_fixed128(&mut small, 16));
        assert_eq!(small, [3, 1, 2]);
    }

    #[test]
    fn encoded_sorter_budgets_cover_each_estimate_regardless_of_key_width() {
        // Every Fixed128 sorter stores 16-byte records whatever the encoded
        // key width; a variable sorter needs its dictionary envelope. A full
        // grant must cover every estimate so no sorter spills a near-complete
        // run while its siblings keep unused capacity.
        let rows = 60_000_000usize;
        let estimates = [
            rows * 16,
            rows * 16,
            rows * 2 * 16 * 8 / 7,
            MIN_ENCODED_INDEX_SORTER_BYTES,
            rows * 16,
        ];
        let weights = encoded_sorter_budget_weights(Some(&estimates), estimates.len());
        let budgets = proportional_encoded_index_budgets(&weights, estimates.iter().sum());
        // Shares are floor-rounded, so each may fall short by under one byte
        // per sorter; real estimates carry row-count slack beyond that.
        for (budget, estimate) in budgets.iter().zip(estimates) {
            assert!(
                budget + estimates.len() >= estimate,
                "budget {budget} < estimate {estimate}"
            );
        }
        assert_eq!(encoded_sorter_budget_weights(None, 3), [1, 1, 1]);
    }

    #[test]
    fn resident_pair_cursor_matches_generic_validation_across_prefetch_batches() {
        let (program, _) = record_for(
            vec![ParamTarget::Int, ParamTarget::Int],
            IndexKey::from(vec![KeyPart::Int(0), KeyPart::Int(0)]),
            RowId {
                page_id: 1,
                slot_id: 0,
            },
        );
        let program = Arc::new(program);
        let key_width = program.fixed_key_width().unwrap();
        let stride = key_width + 6;
        assert!(stride > 16);
        let mut bytes = Vec::new();
        let mut order = Vec::new();
        for (position, value) in (0..10_001i64).chain(std::iter::once(10_000)).enumerate() {
            let key = IndexKey::from(vec![KeyPart::Int(value), KeyPart::Int(-13 * value)]);
            bytes.extend_from_slice(&program.encode_key(&key).unwrap().order_key);
            bytes.extend_from_slice(&(position as u32 + 1).to_be_bytes());
            bytes.extend_from_slice(&0u16.to_be_bytes());
            order.push(position as u32);
        }
        for unique in [false, true] {
            let mut index = program.index.clone();
            index.unique = unique;
            let sorted = EncodedSortedRecords::Fixed {
                key_width,
                stride,
                bytes: bytes.clone(),
                order: order.clone(),
            };
            let mut oracle =
                validated_encoded_record_iter(sorted, program.clone(), &index).unwrap();
            let stream = ValidatedFixedPairIntIter::new(ValidatedFixedRecordCursor::new(
                bytes.clone(),
                order.clone(),
                key_width,
                stride,
                program.clone(),
                &index,
            ));
            build_with_prefetched_fixed_entries(stream, true, |mut stream| {
                loop {
                    match (stream.next(), oracle.next()) {
                        (None, None) => break,
                        (Some(Ok(((left, right), row_id))), Some(Ok(record))) => {
                            assert_eq!(row_id, record.row_id);
                            assert_eq!(
                                program.materialize_key(&record).unwrap(),
                                IndexKey::from(vec![KeyPart::Int(left), KeyPart::Int(right)])
                            );
                        }
                        (Some(Err(actual)), Some(Err(expected))) => {
                            assert!(unique);
                            assert!(actual.is(crate::error::catalog::ER_DUP_ENTRY));
                            assert_eq!(actual.message(), expected.message());
                            break;
                        }
                        _ => panic!("resident pair cursor diverged from the generic stream"),
                    }
                }
                Ok(())
            })
            .unwrap();
        }
        let mut index = program.index.clone();
        index.primary = true;
        index.unique = true;
        let null_key = program
            .encode_key(&IndexKey::from(vec![KeyPart::Null, KeyPart::Int(0)]))
            .unwrap();
        let mut bytes = null_key.order_key.to_vec();
        bytes.extend_from_slice(&1u32.to_be_bytes());
        bytes.extend_from_slice(&0u16.to_be_bytes());
        let mut stream = ValidatedFixedPairIntIter::new(ValidatedFixedRecordCursor::new(
            bytes,
            vec![0],
            key_width,
            stride,
            program,
            &index,
        ));
        assert!(stream
            .next()
            .unwrap()
            .unwrap_err()
            .is(crate::error::catalog::ER_INVALID_USE_OF_NULL));
    }

    #[test]
    fn fixed_entry_prefetch_preserves_values_before_error_and_early_consumer_exit() {
        let source = (0..8209u64).map(Ok).chain(std::iter::once(Err(error(
            crate::error::catalog::ER_DUP_ENTRY,
            "terminal error",
        ))));
        build_with_prefetched_fixed_entries(source, true, |mut stream| {
            assert!(matches!(&stream, PrefetchedFixedEntries::Buffered { .. }));
            for expected in 0..8209u64 {
                assert_eq!(stream.next().unwrap().unwrap(), expected);
            }
            let err = stream.next().unwrap().unwrap_err();
            assert!(err.is(crate::error::catalog::ER_DUP_ENTRY));
            assert!(stream.next().is_none());
            Ok(())
        })
        .unwrap();

        let stopped: Result<(), QueryError> =
            build_with_prefetched_fixed_entries((0..100_000u64).map(Ok), true, |mut stream| {
                assert_eq!(stream.next().unwrap().unwrap(), 0);
                Err(error(
                    crate::error::catalog::ER_QUERY_INTERRUPTED,
                    "consumer stopped",
                ))
            });
        assert!(stopped
            .unwrap_err()
            .is(crate::error::catalog::ER_QUERY_INTERRUPTED));
    }

    #[test]
    #[cfg(target_arch = "x86_64")]
    fn compact_fixed128_sort_restores_sparse_bits_and_all_width_boundaries() {
        if !std::is_x86_feature_detected!("bmi2") {
            return;
        }
        for mask in [
            0,
            u128::from(u64::MAX),
            u128::from(u64::MAX) << 64,
            (u128::from(u32::MAX) << 80) | (0x00ff_ffffu128 << 24),
            u128::MAX,
        ] {
            let fixed = 0xa55a_9812_3311_2345_8765_4321_abcdef01u128 & !mask;
            let mut seed = 71u128;
            let mut records = (0..70_003)
                .map(|_| {
                    seed = seed.wrapping_mul(0xda942042e4dd58b5).wrapping_add(1);
                    (seed & mask) | fixed
                })
                .collect::<Vec<_>>();
            let original = records.clone();
            let mut expected = records.clone();
            expected.sort_unstable();
            let capacity = records.capacity();
            // SAFETY: the runtime feature check above covers every invocation.
            let packed = unsafe { sort_compact_fixed128_bmi2(&mut records) };
            if packed {
                assert_eq!(records, expected, "mask={mask:x}");
            } else {
                assert_eq!(records, original, "ineligible input must remain untouched");
            }
            assert_eq!(packed, mask.count_ones() <= 64);
            assert_eq!(records.capacity(), capacity);
        }
    }

    #[test]
    fn fixed_batch_admission_matches_scalar_across_spill_boundaries() {
        let root = tempfile::tempdir().unwrap();
        for arity in [1, 3] {
            let (program, _) = record_for(
                vec![ParamTarget::Int; arity],
                IndexKey::from(vec![KeyPart::Int(0); arity]),
                RowId {
                    page_id: 0,
                    slot_id: 0,
                },
            );
            let program = Arc::new(program);
            let mut scalar = EncodedIndexSorter::new(program.clone(), 1024 * 1024);
            let mut batched = EncodedIndexSorter::new(program.clone(), 1024 * 1024);
            let capacity = batched.capacity_bytes();
            let mut bytes = Vec::new();
            for value in (0..75_000u32).rev() {
                let key = IndexKey::from(
                    (0..arity)
                        .map(|column| {
                            if value % 17 == 0 {
                                KeyPart::Null
                            } else {
                                KeyPart::Int((value as i64 * 31 + column as i64) % 1009 - 500)
                            }
                        })
                        .collect::<Vec<_>>(),
                );
                let pending = program.encode_key(&key).unwrap();
                let row_id = RowId {
                    page_id: value / 2 + 1,
                    slot_id: (value % 13) as u16,
                };
                bytes.extend_from_slice(&pending.order_key);
                bytes.extend_from_slice(&row_id.page_id.to_be_bytes());
                bytes.extend_from_slice(&row_id.slot_id.to_be_bytes());
                scalar.push(root.path(), pending, row_id).unwrap();
                if value % 4097 == 0 {
                    batched.push_fixed_batch(root.path(), &bytes).unwrap();
                    assert_eq!(batched.capacity_bytes(), capacity);
                    bytes.clear();
                }
            }
            assert!(!batched.runs.is_empty());
            let expected = scalar
                .finish(root.path())
                .unwrap()
                .into_record_iter(program.clone())
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            let actual = batched
                .finish(root.path())
                .unwrap()
                .into_record_iter(program)
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            assert_eq!(actual, expected, "arity={arity}");
        }
    }

    #[test]
    fn fixed128_sorter_spill_preserves_numeric_order_and_row_ids() {
        let root = tempfile::tempdir().unwrap();
        let (program, _) = record_for(
            vec![ParamTarget::Int],
            IndexKey::from(vec![KeyPart::Int(0)]),
            RowId {
                page_id: 0,
                slot_id: 0,
            },
        );
        let program = Arc::new(program);
        let mut sorter = EncodedIndexSorter::new(program.clone(), 1024 * 1024);
        for value in (0..100_000u32).rev() {
            sorter
                .push(
                    root.path(),
                    program
                        .encode_key(&IndexKey::from(vec![KeyPart::Int((value % 1000) as i64)]))
                        .unwrap(),
                    RowId {
                        page_id: value + 1,
                        slot_id: 0,
                    },
                )
                .unwrap();
        }
        let sorted = sorter.finish(root.path()).unwrap();
        let EncodedSortedRecords::Spilled { runs, fixed128, .. } = &sorted else {
            panic!("fixed sorter should spill with a 1 MiB envelope");
        };
        assert_eq!(*fixed128, Some((9, 15)));
        assert!(runs.len() > 1);
        assert!(runs
            .iter()
            .all(|path| (fs::metadata(path).unwrap().len() - 8) % 15 == 0));
        let source = validated_fixed128_from_sorted(sorted, program, &dummy_index()).unwrap();
        let mut previous = None;
        let mut count = 0;
        for record in source {
            let record = record.unwrap();
            let value = decode_fixed_signed(&record[..9], 8);
            let row_id = decode_fixed128_row_id(&record, 9);
            if let Some((last_value, last_row_id)) = previous {
                assert!((last_value, last_row_id) <= (value, row_id));
            }
            previous = Some((value, row_id));
            count += 1;
        }
        assert_eq!(count, 100_000);
    }

    #[test]
    fn interned_index_build_duplicate_uses_diagnostic_name() {
        let root = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
        let db = Database::open_with_durability(root.path(), DurabilityMode::Relaxed).unwrap();
        let (mut program, record) = record_for(
            vec![ParamTarget::String],
            IndexKey::from(vec![KeyPart::String("a ".into())]),
            RowId {
                page_id: 1,
                slot_id: 0,
            },
        );
        program.diagnostic_name = "diag.uq".into();
        let sorted = EncodedSortedRecords::Interned {
            keys: vec![EncodedInternedKey {
                order_key: record.order_key.into_vec(),
                materialized_key: record.materialized_key,
                has_null: record.has_null,
            }],
            records: vec![
                pack_interned_record(
                    0,
                    0,
                    RowId {
                        page_id: 1,
                        slot_id: 0,
                    },
                ),
                pack_interned_record(
                    0,
                    0,
                    RowId {
                        page_id: 1,
                        slot_id: 1,
                    },
                ),
            ],
        };
        let mut index = dummy_index();
        index.unique = true;
        let err = create_rebuilt_from_encoded_sorted(
            &db,
            root.path().join("diag.idx"),
            &index,
            Arc::new(program),
            sorted,
            &mut None,
        )
        .err()
        .expect("interned build must reject duplicate keys");
        assert_eq!(err.message(), "Duplicate entry 'a ' for key 'diag.uq'");
    }

    #[test]
    fn fixed128_spilled_unique_allows_nulls_and_rejects_cross_run_duplicate() {
        let root = tempfile::tempdir().unwrap();
        let tmp = IndexSortTmpDir::create(root.path()).unwrap();
        let (mut program, _) = record_for(
            vec![ParamTarget::Int],
            IndexKey::from(vec![KeyPart::Int(0)]),
            RowId {
                page_id: 0,
                slot_id: 0,
            },
        );
        program.diagnostic_name = "spill.uq".into();
        let encode = |key: KeyPart, page_id: u32| {
            let order = program
                .encode_key(&IndexKey::from(vec![key]))
                .unwrap()
                .order_key;
            let mut record = [0u8; 16];
            record[..9].copy_from_slice(&order);
            record[9..13].copy_from_slice(&page_id.to_be_bytes());
            u128::from_be_bytes(record)
        };
        let mut runs = Vec::new();
        for run in 0..2u32 {
            let path = tmp.path.join(format!("unique-{run}"));
            let mut writer = EncodedFixed128RunCodec::create_writer(&path).unwrap();
            for record in [
                encode(KeyPart::Null, run + 1),
                encode(KeyPart::Int(7), run + 3),
            ] {
                EncodedFixed128RunCodec::append(&mut writer, &record).unwrap();
            }
            EncodedFixed128RunCodec::finish(writer).unwrap();
            runs.push(path);
        }
        let mut index = dummy_index();
        index.unique = true;
        let sorted = EncodedSortedRecords::Spilled {
            tmp,
            runs,
            fixed128: Some((9, 15)),
            tail: Vec::new(),
            read_buffer_bytes: 64 * 1024,
        };
        let mut source = validated_fixed128_from_sorted(sorted, Arc::new(program), &index).unwrap();
        assert!(source.next().unwrap().is_ok());
        assert!(source.next().unwrap().is_ok());
        assert!(source.next().unwrap().is_ok());
        let err = source.next().unwrap().unwrap_err();
        assert_eq!(err.message(), "Duplicate entry '7' for key 'spill.uq'");
    }

    #[test]
    fn overlapping_buffer_leases_restore_only_after_the_last_owner() {
        let mut state = OfflineIndexBuildBufferLeaseState::default();
        let (older, effective) = state.add(76_800, 40_000);
        assert_eq!(effective, 40_000);
        let (newer, effective) = state.add(40_000, 1_024);
        assert_eq!(effective, 1_024);
        assert_eq!(state.effective_for_configured_capacity(90_000), 1_024);
        assert_eq!(state.effective_for_configured_capacity(512), 512);

        // CREATE INDEX statements on different tables can complete in this
        // order. Releasing the older owner must not restore its 76,800-page
        // capacity underneath the newer owner.
        assert_eq!(state.remove(older), Some(1_024));
        assert_eq!(state.remove(newer), Some(76_800));
        assert!(state.active_limits.is_empty());
        assert_eq!(state.restore_capacity_pages, None);
    }

    #[test]
    fn governed_headroom_is_reclaimed_below_the_rss_watermark() {
        const OPERATIONAL_LIMIT: usize = 1_677_721_600;
        const OBSERVED_USED: usize = 1_668_257_471;
        const MIN_SORTER: usize = 16 * 1024 * 1024;
        assert_eq!(
            governed_index_build_reclaim_bytes_for_values(
                OBSERVED_USED,
                MIN_SORTER,
                OPERATIONAL_LIMIT,
            ),
            7_313_087
        );
        assert_eq!(
            governed_index_build_reclaim_bytes_for_values(
                OPERATIONAL_LIMIT - MIN_SORTER,
                MIN_SORTER,
                OPERATIONAL_LIMIT,
            ),
            0
        );
        assert_eq!(
            index_build_ancillary_headroom_for_limit(OPERATIONAL_LIMIT),
            64 * 1024 * 1024
        );
        assert_eq!(
            index_build_ancillary_headroom_for_limit(100 * 1024 * 1024),
            8 * 1024 * 1024
        );
        assert_eq!(
            index_build_ancillary_headroom_for_limit(16 * 1024 * 1024),
            4 * 1024 * 1024
        );
    }

    #[test]
    fn concurrent_index_envelopes_leave_each_builder_room_to_finish() {
        use crate::engine::executor::mem_budget::{
            with_test_effective_memory_limit, ControlledMemoryCategory, ControlledMemoryCharge,
        };

        let root = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
        let db = Database::open_with_durability(root.path(), DurabilityMode::Strict).unwrap();
        with_test_effective_memory_limit(16 * 1024 * 1024 * 1024, || {
            let mut builds = Vec::new();
            for _ in 0..8 {
                builds.push(
                    reserve_offline_index_build_scratch(&db, 128 * 1024 * 1024, 4 * 1024 * 1024)
                        .unwrap(),
                );
            }
            // The last sorter consumes the remaining run capacity. These are
            // reservations, so reproducing admission does not need huge heaps.
            builds.push(
                reserve_offline_index_build_scratch(&db, 16 * 1024 * 1024 * 1024, 4 * 1024 * 1024)
                    .unwrap(),
            );
            let mut writers = Vec::new();
            for _ in &builds {
                // Mandatory page images and bounded merge/protocol staging
                // coexist with every sorter's reservation during publication.
                writers.push(
                    ControlledMemoryCharge::try_new(
                        ControlledMemoryCategory::StorageScratch,
                        8 * 1024 * 1024,
                    )
                    .expect("an admitted index build must retain progress headroom"),
                );
            }
        });
    }

    #[test]
    fn index_admission_waits_for_progress_headroom_across_databases() {
        use crate::engine::executor::mem_budget::with_test_effective_memory_limit;

        let root = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
        let first =
            Database::open_with_durability(&root.path().join("first"), DurabilityMode::Strict)
                .unwrap();
        let second =
            Database::open_with_durability(&root.path().join("second"), DurabilityMode::Strict)
                .unwrap();
        let first_capacity = first.buffer_pool.capacity_pages();
        let second_capacity = second.buffer_pool.capacity_pages();
        with_test_effective_memory_limit(16 * 1024 * 1024 * 1024, || {
            let build = reserve_offline_index_build_scratch(
                &first,
                16 * 1024 * 1024 * 1024,
                4 * 1024 * 1024,
            )
            .unwrap();
            std::thread::scope(|scope| {
                let (started_tx, started_rx) = std::sync::mpsc::channel();
                let (done_tx, done_rx) = std::sync::mpsc::channel();
                let second = &second;
                scope.spawn(move || {
                    started_tx.send(()).unwrap();
                    let result = reserve_offline_index_build_scratch(
                        &second,
                        4 * 1024 * 1024,
                        4 * 1024 * 1024,
                    );
                    let result = result.map(|(lease, charge, bytes)| {
                        drop(charge);
                        drop(lease);
                        bytes
                    });
                    done_tx.send(result).unwrap();
                });
                started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                let early = done_rx.recv_timeout(Duration::from_millis(100));
                // Release the blocker before asserting, so a failed test can
                // still join its worker rather than leaving admission parked.
                let (lease, charge, _) = build;
                drop(charge);
                drop(lease);
                assert!(matches!(
                    early,
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout)
                ));
                assert_eq!(
                    done_rx
                        .recv_timeout(Duration::from_secs(5))
                        .unwrap()
                        .unwrap(),
                    4 * 1024 * 1024,
                );
            });
            assert_eq!(
                offline_index_scratch_admission()
                    .progress_headroom
                    .load(Ordering::Acquire),
                0,
            );
        });
        assert_eq!(first.buffer_pool.capacity_pages(), first_capacity);
        assert_eq!(second.buffer_pool.capacity_pages(), second_capacity);
    }

    #[test]
    fn compact_runs_all_widths_merge_with_resident_tail_and_cleanup() {
        let root = tempfile::tempdir().unwrap();
        for width in 1..=16 {
            let tmp = IndexSortTmpDir::create(root.path()).unwrap();
            let tmp_path = tmp.path.clone();
            let shift = (16 - width) * 8;
            let mut paths = Vec::new();
            for run in 0..257 {
                let path = tmp.path.join(format!("run-{run}"));
                let mut writer = EncodedFixed128RunWriter::create(&path, width).unwrap();
                writer
                    .append_batch(&[1u128 << shift, 3u128 << shift])
                    .unwrap();
                writer.finish().unwrap();
                assert_eq!(fs::metadata(&path).unwrap().len(), (8 + 2 * width) as u64);
                paths.push(path);
            }
            let tail = vec![0, 1u128 << shift, 2u128 << shift, 4u128 << shift];
            let merged = EncodedFixed128RunMerger::open_with_tail(tmp, paths, 7, tail)
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            assert_eq!(merged, (0..5u128).map(|n| n << shift).collect::<Vec<_>>());
            assert!(!tmp_path.exists());
        }
        for bytes in [
            vec![],
            b"MYIRUN1\0".to_vec(),
            b"MYIRUN1\x11".to_vec(),
            b"INVALID\x08".to_vec(),
        ] {
            let path = root.path().join("invalid-header");
            fs::write(&path, bytes).unwrap();
            assert!(EncodedFixed128RunReader::open(&path, 7).is_err());
        }
    }

    #[test]
    fn portable_compaction_preserves_full_record_order_and_allocation() {
        for mask in [
            0,
            u128::from(u64::MAX),
            u128::from(u64::MAX) << 64,
            (0xfffu128 << 100) | (0xfffffu128 << 40) | (0xffu128 << 8),
            0x5555555555555555u128,
            u128::MAX,
        ] {
            let fixed = 0xa55a98123311234587654321abcdef01u128 & !mask;
            let mut seed = 71u128;
            let mut records = (0..70_003)
                .map(|_| {
                    seed = seed.wrapping_mul(0xda942042e4dd58b5).wrapping_add(1);
                    fixed | (seed & mask)
                })
                .collect::<Vec<_>>();
            let original = records.clone();
            let mut expected = original.clone();
            expected.sort_unstable();
            let pointer = records.as_ptr();
            if sort_compact_fixed128_portable(&mut records) {
                assert_eq!(records, expected);
            } else {
                assert_eq!(records, original);
            }
            assert_eq!(records.as_ptr(), pointer);
        }
    }

    #[test]
    fn bounded_sorter_multi_pass_and_resident_tail_preserve_every_row() {
        let root = tempfile::tempdir().unwrap();
        let (program, _) = record_for(
            vec![ParamTarget::Int],
            IndexKey::from(vec![KeyPart::Int(0)]),
            RowId {
                page_id: 0,
                slot_id: 0,
            },
        );
        let prefix = program
            .encode_key(&IndexKey::from(vec![KeyPart::Int(0)]))
            .unwrap()
            .order_key;
        let program = Arc::new(program);
        let rows = 2_100_000u32;
        for budget in [1024 * 1024, 32 * 1024 * 1024] {
            let mut sorter = EncodedIndexSorter::new(program.clone(), budget)
                .with_sort_degree(1)
                .with_external_merge_reserve();
            let mut chunk = Vec::new();
            for page_id in (0..rows).rev() {
                chunk.extend_from_slice(&prefix);
                chunk.extend_from_slice(&page_id.to_be_bytes());
                chunk.extend_from_slice(&0u16.to_be_bytes());
                if chunk.len() >= 4096 * 15 || page_id == 0 {
                    sorter.push_fixed_batch(root.path(), &chunk).unwrap();
                    chunk.clear();
                }
            }
            let sorted = sorter.finish(root.path()).unwrap();
            let EncodedSortedRecords::Spilled { runs, tail, .. } = &sorted else {
                panic!("external sort expected");
            };
            if budget == 1024 * 1024 {
                assert!(runs.len() > 16);
                assert!(tail.is_empty());
            } else {
                assert!(!tail.is_empty());
            }
            let mut count = 0;
            for record in
                validated_fixed128_from_sorted(sorted, program.clone(), &dummy_index()).unwrap()
            {
                let record = record.unwrap();
                assert_eq!(decode_fixed128_row_id(&record, 9).page_id, count);
                count += 1;
            }
            assert_eq!(count, rows);
        }
    }

    #[test]
    fn background_sorter_matches_direct_spills_and_propagates_failure() {
        let root = tempfile::tempdir().unwrap();
        for arity in [1, 3] {
            let (program, _) = record_for(
                vec![ParamTarget::Int; arity],
                IndexKey::from(vec![KeyPart::Int(0); arity]),
                RowId {
                    page_id: 0,
                    slot_id: 0,
                },
            );
            let program = Arc::new(program);
            let mut direct =
                EncodedIndexSorter::new(program.clone(), 1024 * 1024).with_sort_degree(1);
            let background = BackgroundFixedSorter::new(
                EncodedIndexSorter::new(program.clone(), 1024 * 1024),
                root.path().to_path_buf(),
            )
            .unwrap();
            let mut batch = Vec::new();
            for page in 0..100_000u32 {
                let pending = program
                    .encode_key(&IndexKey::from(vec![
                        KeyPart::Int(i64::from(page % 97) - 48);
                        arity
                    ]))
                    .unwrap();
                batch.extend_from_slice(&pending.order_key);
                batch.extend_from_slice(&page.to_be_bytes());
                batch.extend_from_slice(&0u16.to_be_bytes());
                if page % 4096 == 4095 || page == 99_999 {
                    direct.push_fixed_batch(root.path(), &batch).unwrap();
                    background.push(&mut batch, true).unwrap();
                }
            }
            let expected = direct
                .finish(root.path())
                .unwrap()
                .into_record_iter(program.clone())
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            let actual = background
                .finish()
                .unwrap()
                .finish(root.path())
                .unwrap()
                .into_record_iter(program.clone())
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            assert_eq!(actual, expected);

            let broken = BackgroundFixedSorter::new(
                EncodedIndexSorter::new(program, 1024 * 1024),
                root.path().to_path_buf(),
            )
            .unwrap();
            broken.push(&mut vec![0], true).unwrap();
            assert!(broken.finish().is_err());
        }
    }

    #[test]
    fn background_sorter_cancellation_io_failure_and_drop_release_runs() {
        let root = tempfile::tempdir().unwrap();
        let (program, _) = record_for(
            vec![ParamTarget::Int],
            IndexKey::from(vec![KeyPart::Int(0)]),
            RowId {
                page_id: 0,
                slot_id: 0,
            },
        );
        let key = program
            .encode_key(&IndexKey::from(vec![KeyPart::Int(0)]))
            .unwrap();
        let program = Arc::new(program);
        let batch = || {
            let mut bytes = Vec::new();
            for page in 0..70_000u32 {
                bytes.extend_from_slice(&key.order_key);
                bytes.extend_from_slice(&page.to_be_bytes());
                bytes.extend_from_slice(&0u16.to_be_bytes());
            }
            bytes
        };
        let token = crate::engine::cancel::QueryCancelToken::noop();
        {
            let _scope = crate::engine::cancel::enter(token.clone());
            let background = BackgroundFixedSorter::new(
                EncodedIndexSorter::new(program.clone(), 1024 * 1024),
                root.path().to_path_buf(),
            )
            .unwrap();
            token.cancel_local();
            background.push(&mut batch(), true).unwrap();
            assert!(background.finish().is_err());
        }

        // A real filesystem failure must disconnect producers even when a
        // second bounded send is waiting for the worker's spill to complete.
        let blocked_path = root.path().join("not-a-directory");
        fs::write(&blocked_path, b"file").unwrap();
        let broken = BackgroundFixedSorter::new(
            EncodedIndexSorter::new(program.clone(), 1024 * 1024),
            blocked_path,
        )
        .unwrap();
        for _ in 0..4 {
            if broken.push(&mut batch(), true).is_err() {
                break;
            }
        }
        assert!(broken.finish().is_err());

        let background = BackgroundFixedSorter::new(
            EncodedIndexSorter::new(program, 1024 * 1024),
            root.path().to_path_buf(),
        )
        .unwrap();
        background.push(&mut batch(), true).unwrap();
        let sorter = background.finish().unwrap();
        let temporary = sorter.tmp.as_ref().unwrap().path.clone();
        assert!(temporary.exists());
        drop(sorter);
        assert!(!temporary.exists());
    }

    #[test]
    fn tail_merge_reservation_is_inside_sorter_budget() {
        let (program, _) = record_for(
            vec![ParamTarget::Int],
            IndexKey::from(vec![KeyPart::Int(0)]),
            RowId {
                page_id: 0,
                slot_id: 0,
            },
        );
        for budget in [1024 * 1024, 32 * 1024 * 1024, 128 * 1024 * 1024] {
            let sorter = EncodedIndexSorter::new(Arc::new(program.clone()), budget)
                .with_external_merge_reserve();
            if sorter.tail_read_buffer != 0 {
                assert!(
                    sorter.capacity_bytes()
                        + sorter.tail_read_buffer * MAX_ENCODED_MERGE_FAN_IN
                        + 1024 * 1024
                        <= budget
                );
            } else {
                assert!(sorter.capacity_bytes() <= budget);
            }
        }
    }

    fn dummy_index() -> IndexSchema {
        IndexSchema {
            global: None,
            predicate: None,
            readable_from_scn: 0,
            index_id: 0,
            name: "encoded_test".into(),
            columns: Vec::new(),
            column_prefix_lengths: Vec::new(),
            column_directions: Vec::new(),
            key_expressions: Vec::new(),
            unique: false,
            primary: false,
            included_columns: Vec::new(),
            state: IndexState::Public,
            index_type: "BTREE".into(),
            visible: true,
            comment: String::new(),
            vector: None,
            fulltext: None,
        }
    }

    fn record_for(
        schema: Vec<ParamTarget>,
        key: IndexKey,
        row_id: RowId,
    ) -> (CompiledIndexKeyProgram, EncodedIndexRecord) {
        let fixed_ops = schema
            .iter()
            .map(|target| match target {
                ParamTarget::Int => Some(FixedKeyOp::Signed(8)),
                ParamTarget::UInt => Some(FixedKeyOp::Unsigned(8)),
                ParamTarget::Float32 => Some(FixedKeyOp::Float32),
                ParamTarget::Float64 => Some(FixedKeyOp::Float64),
                ParamTarget::Decimal { precision, scale } if *precision <= 38 => {
                    Some(FixedKeyOp::DecimalI128 { scale: *scale })
                }
                ParamTarget::Decimal { scale, .. } => {
                    Some(FixedKeyOp::DecimalWide { scale: *scale })
                }
                ParamTarget::Date => Some(FixedKeyOp::Date),
                ParamTarget::Time => Some(FixedKeyOp::Time),
                ParamTarget::DateTime | ParamTarget::Timestamp => Some(FixedKeyOp::DateTime),
                ParamTarget::Year => Some(FixedKeyOp::Year),
                _ => None,
            })
            .collect::<Option<Vec<_>>>();
        let program = CompiledIndexKeyProgram {
            index: dummy_index(),
            diagnostic_name: "encoded_test".into(),
            direct_parts: None,
            decode_schema: schema,
            fixed_signed_widths: fixed_ops.as_ref().and_then(|ops| {
                ops.iter()
                    .map(|op| match op {
                        FixedKeyOp::Signed(width) => Some(*width),
                        _ => None,
                    })
                    .collect()
            }),
            fixed_ops,
            physical_lane: EncodedPhysicalLane::Generic,
        };
        let pending = program.encode_key(&key).unwrap();
        let record = program.attach_row_id(pending, row_id);
        (program, record)
    }

    #[test]
    fn fixed_null_padding_preserves_index_key_order_for_arbitrary_arity() {
        let schema = vec![ParamTarget::Int, ParamTarget::UInt, ParamTarget::Date];
        let keys = vec![
            IndexKey::from(vec![KeyPart::Null, KeyPart::UInt(7), KeyPart::Date(1)]),
            IndexKey::from(vec![
                KeyPart::Int(i64::MIN),
                KeyPart::Null,
                KeyPart::Date(-1),
            ]),
            IndexKey::from(vec![KeyPart::Int(-1), KeyPart::UInt(0), KeyPart::Null]),
            IndexKey::from(vec![
                KeyPart::Int(0),
                KeyPart::UInt(u64::MAX),
                KeyPart::Date(0),
            ]),
            IndexKey::from(vec![
                KeyPart::Int(i64::MAX),
                KeyPart::UInt(u64::MAX),
                KeyPart::Date(i32::MAX),
            ]),
        ];
        for left in &keys {
            for right in &keys {
                let (_, left_record) = record_for(
                    schema.clone(),
                    left.clone(),
                    RowId {
                        page_id: 1,
                        slot_id: 0,
                    },
                );
                let (program, right_record) = record_for(
                    schema.clone(),
                    right.clone(),
                    RowId {
                        page_id: 2,
                        slot_id: 0,
                    },
                );
                assert_eq!(
                    left.cmp(right),
                    left_record.order_key.cmp(&right_record.order_key)
                );
                assert_eq!(program.materialize_key(&right_record).unwrap(), *right);
            }
        }
    }

    #[test]
    fn variable_and_collated_keys_round_trip_without_losing_original_text() {
        let collation_id = crate::charset::collation_id("utf8mb4_0900_ai_ci");
        let schema = vec![
            ParamTarget::String,
            ParamTarget::CollatedString { collation_id },
            ParamTarget::Bytes,
            ParamTarget::Decimal {
                precision: 65,
                scale: 4,
            },
        ];
        let key = IndexKey::from(vec![
            KeyPart::String("a\0z".into()),
            KeyPart::CollatedString {
                collation_id,
                value: "Äbc".into(),
            },
            KeyPart::Bytes(vec![0, 1, 255]),
            KeyPart::DecimalWide {
                value: num_bigint::BigInt::parse_bytes(
                    b"123456789012345678901234567890123456789",
                    10,
                )
                .unwrap(),
                scale: 4,
            },
        ]);
        let (program, record) = record_for(
            schema,
            key.clone(),
            RowId {
                page_id: 9,
                slot_id: 3,
            },
        );
        assert!(record.materialized_key.is_some());
        assert_eq!(program.materialize_key(&record).unwrap(), key);
        assert_eq!(program.into_index_entry(record).unwrap().row_id.page_id, 9);
    }

    #[test]
    fn unified_fixed_sorter_orders_arbitrary_integer_arity_without_type_variants() {
        let schema = vec![ParamTarget::Int, ParamTarget::Int, ParamTarget::UInt];
        let (program, _) = record_for(
            schema,
            IndexKey::from(vec![KeyPart::Int(0), KeyPart::Int(0), KeyPart::UInt(0)]),
            RowId {
                page_id: 0,
                slot_id: 0,
            },
        );
        let program = Arc::new(program);
        let root = tempfile::tempdir().unwrap();
        let mut sorter = EncodedIndexSorter::new(program.clone(), 1024 * 1024);
        // Cross the original Vec capacities. Before the capacity-bound spill
        // fix the source byte/ordinal Vecs grew geometrically here and the
        // radix scratch made the actual peak exceed the 1 MiB reservation.
        for value in (0..40_000i64).rev() {
            let key = IndexKey::from(vec![
                KeyPart::Int(value % 97 - 48),
                KeyPart::Int(value),
                KeyPart::UInt(value as u64),
            ]);
            sorter
                .push(
                    root.path(),
                    program.encode_key(&key).unwrap(),
                    RowId {
                        page_id: value as u32,
                        slot_id: 0,
                    },
                )
                .unwrap();
        }
        assert!(sorter.capacity_bytes() <= 1024 * 1024);
        let mut previous = None;
        let mut count = 0;
        for record in sorter
            .finish(root.path())
            .unwrap()
            .into_record_iter(program.clone())
            .unwrap()
        {
            let record = record.unwrap();
            let key = program.materialize_key(&record).unwrap();
            if let Some(previous) = &previous {
                assert!(previous <= &key);
            }
            previous = Some(key);
            count += 1;
        }
        assert_eq!(count, 40_000);
    }

    #[test]
    fn wide_pair_spill_checks_markers_and_truncation_across_refills() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("pairs");
        let mut key = vec![1];
        key.extend_from_slice(&0u64.to_be_bytes());
        key.push(1);
        key.extend_from_slice(&u32::MAX.to_be_bytes());
        let id = RowId::new(u32::MAX, u16::MAX);
        let mut writer = EncodedRunWriter::create(&path, key.len()).unwrap();
        writer.append(&key, None, id, false).unwrap();
        writer.finish().unwrap();
        let valid = fs::read(&path).unwrap();
        for capacity in [1, 8, 17, 256] {
            fs::write(&path, &valid).unwrap();
            let mut reader = EncodedRunReader::open(&path, capacity).unwrap();
            assert_eq!(
                reader.next_pair_int(8, 4).unwrap(),
                Some(((i64::MIN, i64::from(i32::MAX)), id))
            );
            assert_eq!(reader.next_pair_int(8, 4).unwrap(), None);
            for bad in [12, 21, valid.len() - 1, valid.len()] {
                let mut bytes = valid.clone();
                if bad == valid.len() {
                    bytes.pop();
                } else {
                    bytes[bad] = 9;
                }
                fs::write(&path, bytes).unwrap();
                assert!(EncodedRunReader::open(&path, capacity)
                    .unwrap()
                    .next_pair_int(8, 4)
                    .is_err());
            }
        }
    }

    #[test]
    fn wide_pair_spill_merges_interleaved_runs_and_checks_cross_run_duplicates() {
        let root = tempfile::tempdir().unwrap();
        let (program, _) = record_for(
            vec![ParamTarget::Int; 2],
            IndexKey::from(vec![KeyPart::Int(0); 2]),
            RowId::new(0, 0),
        );
        let program = Arc::new(program);
        for unique in [false, true] {
            let mut sorter = EncodedIndexSorter::new(program.clone(), 1024 * 1024);
            let mut expected = Vec::new();
            for run in 0..3 {
                for (key, id) in [
                    ((i64::MIN + run, -1), run as u32),
                    ((5, 2), 7),
                    ((5, 2), 12 + run as u32),
                    ((i64::MAX, -run), 8),
                ] {
                    let row = RowId::new(id, 1);
                    let encoded = program
                        .encode_key(&IndexKey::from(vec![
                            KeyPart::Int(key.0),
                            KeyPart::Int(key.1),
                        ]))
                        .unwrap();
                    sorter.push(root.path(), encoded, row).unwrap();
                    expected.push((key, row));
                }
                sorter.flush_run(root.path()).unwrap();
            }
            let mut index = dummy_index();
            index.unique = unique;
            let sorted = sorter.finish(root.path()).unwrap();
            let actual = spilled_pair_int_entries(sorted, &program, &index)
                .unwrap()
                .collect::<Result<Vec<_>, _>>();
            if unique {
                assert!(actual.unwrap_err().message().contains("Duplicate entry"));
            } else {
                expected.sort();
                expected.dedup();
                assert_eq!(actual.unwrap(), expected);
            }
        }
    }

    #[test]
    fn wide_fixed_ordered_runs_preserve_row_id_ties_and_unique_validation() {
        let (program, _) = record_for(
            vec![ParamTarget::Int, ParamTarget::Int],
            IndexKey::from(vec![KeyPart::Int(0), KeyPart::Int(0)]),
            RowId::new(0, 0),
        );
        let program = Arc::new(program);
        for reverse_ties in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let mut sorter =
                EncodedIndexSorter::new(program.clone(), 1024 * 1024).with_sort_degree(4);
            for value in 0..2048 {
                for tie in 0..2 {
                    sorter
                        .push(
                            root.path(),
                            program
                                .encode_key(&IndexKey::from(vec![
                                    KeyPart::Int(value),
                                    KeyPart::Int(-value),
                                ]))
                                .unwrap(),
                            RowId::new(value as u32 + 1, if reverse_ties { 1 - tie } else { tie }),
                        )
                        .unwrap();
                }
            }
            let sorted = sorter.finish(root.path()).unwrap();
            let mut index = dummy_index();
            index.unique = true;
            let mut records =
                validated_encoded_index_iter(sorted, program.clone(), &index).unwrap();
            assert_eq!(records.next().unwrap().unwrap().row_id.slot_id, 0);
            assert!(
                records.next().unwrap().is_err(),
                "ordered runs still reject duplicate unique keys"
            );
        }
    }

    #[test]
    fn wide_fixed_sorter_parallel_indirect_path_preserves_total_record_order() {
        let schema = vec![ParamTarget::Int, ParamTarget::Date, ParamTarget::Timestamp];
        let (program, _) = record_for(
            schema,
            IndexKey::from(vec![
                KeyPart::Int(0),
                KeyPart::Date(0),
                KeyPart::DateTime(0),
            ]),
            RowId {
                page_id: 0,
                slot_id: 0,
            },
        );
        let program = Arc::new(program);
        let root = tempfile::tempdir().unwrap();
        let rows = 256 * 1024 + 257;
        let mut sorter =
            EncodedIndexSorter::new(program.clone(), 10 * 1024 * 1024).with_sort_degree(4);
        for value in (0..rows as i64).rev() {
            let key = IndexKey::from(vec![
                KeyPart::Int(value % 10_007),
                KeyPart::Date((value % 20_000) as i32),
                KeyPart::DateTime(value * 1_000_000),
            ]);
            sorter
                .push(
                    root.path(),
                    program.encode_key(&key).unwrap(),
                    RowId {
                        page_id: value as u32,
                        slot_id: 0,
                    },
                )
                .unwrap();
        }
        let EncodedSortedRecords::Fixed {
            key_width,
            stride,
            bytes,
            order,
        } = sorter.finish(root.path()).unwrap()
        else {
            panic!("expected resident wide fixed records");
        };
        assert_eq!(order.len(), rows);
        let mut previous: Option<&[u8]> = None;
        for ordinal in order {
            let start = ordinal as usize * stride;
            let record = &bytes[start..start + stride];
            if let Some(previous) = previous {
                assert!(previous <= record);
            }
            previous = Some(record);
        }
        assert_eq!(key_width + 6, stride);
    }

    #[test]
    fn unified_variable_sorter_spills_merges_and_preserves_collated_payload() {
        let collation_id = crate::charset::collation_id("utf8mb4_0900_ai_ci");
        let schema = vec![ParamTarget::CollatedString { collation_id }];
        let (program, _) = record_for(
            schema,
            IndexKey::from(vec![KeyPart::CollatedString {
                collation_id,
                value: "seed".into(),
            }]),
            RowId {
                page_id: 0,
                slot_id: 0,
            },
        );
        let program = Arc::new(program);
        let root = tempfile::tempdir().unwrap();
        let mut sorter = EncodedIndexSorter::new(program.clone(), 1024 * 1024);
        for value in (0..12_000u32).rev() {
            let original = format!("Value-{value:08}-{}", "x".repeat(64));
            let key = IndexKey::from(vec![KeyPart::CollatedString {
                collation_id,
                value: original,
            }]);
            sorter
                .push(
                    root.path(),
                    program.encode_key(&key).unwrap(),
                    RowId {
                        page_id: value,
                        slot_id: 0,
                    },
                )
                .unwrap();
        }
        let sorted = sorter.finish(root.path()).unwrap();
        assert!(matches!(sorted, EncodedSortedRecords::Spilled { .. }));
        let mut previous = None;
        let mut count = 0;
        for record in sorted.into_record_iter(program.clone()).unwrap() {
            let record = record.unwrap();
            assert!(record.materialized_key.is_some());
            let key = program.materialize_key(&record).unwrap();
            if let Some(previous) = &previous {
                assert!(previous <= &key);
            }
            previous = Some(key);
            count += 1;
        }
        assert_eq!(count, 12_000);
    }

    #[test]
    fn low_cardinality_variable_sorter_interns_and_preserves_original_payloads() {
        let collation_id = crate::charset::collation_id("utf8mb4_0900_ai_ci");
        let schema = vec![ParamTarget::CollatedString { collation_id }];
        let (program, _) = record_for(
            schema,
            IndexKey::from(vec![KeyPart::CollatedString {
                collation_id,
                value: "seed".into(),
            }]),
            RowId {
                page_id: 0,
                slot_id: 0,
            },
        );
        let program = Arc::new(program);
        let root = tempfile::tempdir().unwrap();
        let mut sorter =
            EncodedIndexSorter::new(program.clone(), 16 * 1024 * 1024).with_sort_degree(4);
        let originals = ["Alpha", "ALPHA", "beta", "BETA"];
        for value in (0..70_000u32).rev() {
            let original = originals[value as usize % originals.len()];
            let key = IndexKey::from(vec![KeyPart::CollatedString {
                collation_id,
                value: original.into(),
            }]);
            sorter
                .push(
                    root.path(),
                    program.encode_key(&key).unwrap(),
                    RowId {
                        page_id: value,
                        slot_id: 0,
                    },
                )
                .unwrap();
        }
        let sorted = sorter.finish(root.path()).unwrap();
        assert!(matches!(&sorted, EncodedSortedRecords::Interned { keys, .. } if keys.len() == 4));
        if let EncodedSortedRecords::Interned { keys, records } = &sorted {
            let image = encode_interned_leaf_page(keys, &records[..100], None).unwrap();
            let IndexPage::Leaf(page) = decode_index_tree_page(&image).unwrap() else {
                panic!("expected interned leaf page");
            };
            assert_eq!(page.entries.len(), 100);
            for entry in page.entries {
                let KeyPart::CollatedString { value, .. } = &entry.key.0[0] else {
                    panic!("expected collated string page key");
                };
                assert_eq!(
                    value,
                    originals[entry.row_id.page_id as usize % originals.len()]
                );
            }
        }
        let mut previous = None;
        let mut count = 0usize;
        for record in sorted.into_record_iter(program.clone()).unwrap() {
            let record = record.unwrap();
            let row_id = record.row_id;
            let key = program.materialize_key(&record).unwrap();
            let KeyPart::CollatedString { value, .. } = &key.0[0] else {
                panic!("expected collated string");
            };
            assert_eq!(value, originals[row_id.page_id as usize % originals.len()]);
            if let Some(previous) = &previous {
                assert!(previous <= &key);
            }
            previous = Some(key);
            count += 1;
        }
        assert_eq!(count, 70_000);
    }
}
