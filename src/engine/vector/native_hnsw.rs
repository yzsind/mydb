//! HNSW over native payloads, sharing decisions across memory and paged storage.
use super::{
    codec,
    distance::{typed_ordering_distance, Metric, PreparedNativeDistance},
    hnsw_core::{self, Scored},
    VectorSearchRequest, VectorSearchResult,
};
use crate::engine::executor::mem_budget::{ControlledMemoryCategory, ControlledMemoryCharge};
use crate::{
    storage::{RowId, VectorIndexFile},
    types::QueryError,
    vector::{VectorDataType, VectorValue},
};
use parking_lot::{Mutex, RwLock};
use std::{
    cmp::Reverse,
    collections::{BinaryHeap, HashMap, HashSet},
    hash::{BuildHasher, Hash, Hasher},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};

#[derive(Debug)]
struct Node {
    complete: bool,
    exception: bool,
    row: RowId,
    group: usize,
    level: usize,
    deleted: bool,
    vid: u64,
    value: Option<VectorValue>,
    links: Vec<Vec<usize>>,
}
/// Immutable dense ordinals, packed without changing edge order or identity.
#[derive(Debug)]
struct NativeEdges {
    bytes: Vec<u8>,
    wide: Vec<u32>,
    bits: usize,
    len: usize,
    capacity: usize,
    nodes: usize,
}
impl NativeEdges {
    fn width(nodes: usize) -> usize {
        if nodes <= 1 << 16 {
            16
        } else if nodes <= 1 << 20 {
            20
        } else if nodes <= 1 << 24 {
            24
        } else {
            32
        }
    }
    fn bytes_for(capacity: usize, nodes: usize) -> Option<usize> {
        if Self::width(nodes) == 20 {
            capacity.checked_add(1)?.checked_div(2)?.checked_mul(5)
        } else {
            capacity.checked_mul(Self::width(nodes) / 8)
        }
    }
    fn new(capacity: usize, nodes: usize, compact: bool) -> Result<Self, QueryError> {
        if !compact {
            let mut wide = Vec::new();
            wide.try_reserve_exact(capacity).map_err(|_| {
                crate::storage::error(
                    crate::error::catalog::ER_OUTOFMEMORY,
                    "native adjacency allocation failed",
                )
            })?;
            return Ok(Self {
                bytes: Vec::new(),
                wide,
                bits: 32,
                len: 0,
                capacity,
                nodes,
            });
        }
        let length = Self::bytes_for(capacity, nodes).ok_or_else(super::persistence::corrupt)?;
        let mut bytes = Vec::new();
        bytes.try_reserve_exact(length).map_err(|_| {
            crate::storage::error(
                crate::error::catalog::ER_OUTOFMEMORY,
                "native compact adjacency allocation failed",
            )
        })?;
        Ok(Self {
            bytes,
            wide: Vec::new(),
            bits: Self::width(nodes),
            len: 0,
            capacity,
            nodes,
        })
    }
    fn push(&mut self, value: usize) -> Result<(), QueryError> {
        if self.len >= self.capacity || value >= self.nodes || value > u32::MAX as usize {
            return Err(super::persistence::corrupt());
        }
        if self.bits == 32 && self.bytes.capacity() == 0 {
            self.wide.push(value as u32);
            self.len += 1;
            return Ok(());
        }
        let needed = if self.bits == 20 {
            (self.len / 2 + 1) * 5
        } else {
            (self.len + 1) * (self.bits / 8)
        };
        if self.bytes.len() < needed {
            self.bytes.resize(needed, 0);
        }
        if self.bits == 20 {
            let pair = self.len / 2 * 5;
            let offset = pair + (self.len % 2) * 2;
            self.bytes[offset..offset + 2].copy_from_slice(&(value as u16).to_le_bytes());
            let shift = (self.len % 2) * 4;
            self.bytes[pair + 4] =
                (self.bytes[pair + 4] & !(15 << shift)) | (((value >> 16) as u8) << shift);
        } else {
            let width = self.bits / 8;
            self.bytes[self.len * width..(self.len + 1) * width]
                .copy_from_slice(&(value as u32).to_le_bytes()[..width]);
        }
        self.len += 1;
        Ok(())
    }
    fn allocated_bytes(&self) -> usize {
        self.bytes.capacity() + self.wide.capacity() * 4
    }
    fn wide_slice(&self, begin: usize, end: usize) -> Option<&[u32]> {
        (!self.wide.is_empty() || self.capacity == 0).then(|| &self.wide[begin..end])
    }
    #[inline]
    fn get(&self, index: usize) -> usize {
        debug_assert!(index < self.len);
        if !self.wide.is_empty() {
            return self.wide[index] as usize;
        }
        if self.bits == 20 {
            let pair = index / 2 * 5;
            let offset = pair + (index % 2) * 2;
            usize::from(u16::from_le_bytes([
                self.bytes[offset],
                self.bytes[offset + 1],
            ])) | (usize::from((self.bytes[pair + 4] >> ((index % 2) * 4)) & 15) << 16)
        } else {
            let offset = index * (self.bits / 8);
            let mut value = [0u8; 4];
            value[..self.bits / 8].copy_from_slice(&self.bytes[offset..offset + self.bits / 8]);
            u32::from_le_bytes(value) as usize
        }
    }
}

#[derive(Debug)]
enum NativePayloads {
    Resident(Vec<u8>),
    Mapped {
        bytes: super::spill_rows::MappedSpillBytes,
    },
}

// Place the nine-byte quantized header before an aligned code vector. Every
// private row advances by a multiple of 16; persistent records remain packed.
const NATIVE_PAYLOAD_PREFIX: usize = 16 - 9;

fn native_payload_bytes(width: usize, rows: usize) -> usize {
    if width == 0 {
        0
    } else {
        rows.saturating_mul(width.next_multiple_of(16))
            .saturating_add(NATIVE_PAYLOAD_PREFIX)
    }
}

fn native_prefetch_step() -> usize {
    #[cfg(target_os = "macos")]
    {
        static STEP: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
        *STEP.get_or_init(|| {
            let mut value = 0u64;
            let mut size = std::mem::size_of_val(&value);
            // SAFETY: sysctl receives writable buffers of the declared sizes;
            // the static name is NUL-terminated and no value is being set.
            let ok = unsafe {
                libc::sysctlbyname(
                    c"hw.cachelinesize".as_ptr(),
                    (&mut value as *mut u64).cast(),
                    &mut size,
                    std::ptr::null_mut(),
                    0,
                ) == 0
            };
            if ok && value.is_power_of_two() && (64..=256).contains(&value) {
                value as usize
            } else {
                64
            }
        })
    }
    #[cfg(not(target_os = "macos"))]
    {
        64
    }
}
impl std::ops::Deref for NativePayloads {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        match self {
            Self::Resident(bytes) => bytes,
            Self::Mapped { bytes, .. } => bytes,
        }
    }
}

#[derive(Debug)]
struct NativeUpper {
    bits: Vec<u64>,
    ranks: Vec<usize>,
    starts: Vec<usize>,
    offsets: Vec<usize>,
    edges: NativeEdges,
}
impl NativeUpper {
    fn allocation(
        nodes: usize,
        upper_nodes: usize,
        layers: usize,
        m: usize,
        compact: bool,
    ) -> Option<usize> {
        let edge_capacity = layers.checked_mul(m)?;
        let edges = if compact {
            NativeEdges::bytes_for(edge_capacity, nodes)?
        } else {
            edge_capacity.checked_mul(4)?
        };
        nodes
            .div_ceil(64)
            .checked_mul(8 + std::mem::size_of::<usize>())?
            .checked_add(upper_nodes.checked_mul(std::mem::size_of::<usize>())?)?
            .checked_add(
                layers
                    .checked_add(1)?
                    .checked_mul(std::mem::size_of::<usize>())?,
            )?
            .checked_add(edges)
    }
    fn allocated_bytes(&self) -> usize {
        self.bits.capacity() * 8
            + (self.ranks.capacity() + self.starts.capacity() + self.offsets.capacity())
                * std::mem::size_of::<usize>()
            + self.edges.allocated_bytes()
    }
    fn range(&self, id: usize, level: usize) -> std::ops::Range<usize> {
        let word = self.bits[id / 64];
        let mask = 1u64 << (id % 64);
        debug_assert!(word & mask != 0 && level != 0);
        let ordinal = self.ranks[id / 64] + (word & (mask - 1)).count_ones() as usize;
        let row = self.starts[ordinal] + level - 1;
        self.offsets[row]..self.offsets[row + 1]
    }
    fn neighbors(&self, id: usize, level: usize) -> Vec<usize> {
        let range = self.range(id, level);
        if let Some(wide) = self.edges.wide_slice(range.start, range.end) {
            wide.iter().map(|&id| id as usize).collect()
        } else {
            range.map(|edge| self.edges.get(edge)).collect()
        }
    }
}

#[derive(Debug)]
struct NativeCsr {
    offsets: Vec<usize>,
    edges: NativeEdges,
    upper: NativeUpper,
    payloads: Option<NativePayloads>,
    payload_stride: usize,
    payload_width: usize,
    _charge: ControlledMemoryCharge,
}

struct NativeOrdinalMap {
    slots: usize,
    values: Vec<u32>,
    _charge: ControlledMemoryCharge,
}
impl NativeOrdinalMap {
    fn index(slots: usize, vid: u64) -> Option<usize> {
        if vid & 0xffff_0000 != 0 {
            return None;
        }
        let slot = usize::from(vid as u16);
        (slot < slots).then_some(())?;
        usize::try_from(vid >> 32)
            .ok()?
            .checked_mul(slots)?
            .checked_add(slot)
    }
    fn try_new(file: &VectorIndexFile, nodes: &[Node]) -> Result<Option<Self>, QueryError> {
        let Some((slots, capacity)) = file
            .with_navigation_mapping(|view| view.navigation_slot_geometry())
            .flatten()
        else {
            return Ok(None);
        };
        // Sparse historical files retain the existing hash lookup rather
        // than allocate a directory proportional to their high-water mark.
        if capacity > nodes.len().saturating_mul(4) {
            return Ok(None);
        }
        let Some(bytes) = capacity.checked_mul(4) else {
            return Ok(None);
        };
        let Some(charge) = ControlledMemoryCharge::try_new_optional(
            ControlledMemoryCategory::StorageScratch,
            bytes,
        ) else {
            return Ok(None);
        };
        let mut values = Vec::new();
        if values.try_reserve_exact(capacity).is_err() {
            return Ok(None);
        }
        values.resize(capacity, u32::MAX);
        for (id, node) in nodes.iter().enumerate() {
            if id % 256 == 0 {
                crate::engine::cancel::check_cancelled()?;
            }
            let index = Self::index(slots, node.vid).ok_or_else(super::persistence::corrupt)?;
            let entry = values
                .get_mut(index)
                .ok_or_else(super::persistence::corrupt)?;
            if *entry != u32::MAX {
                return Err(super::persistence::corrupt());
            }
            *entry = u32::try_from(id).map_err(|_| super::persistence::corrupt())?;
        }
        Ok(Some(Self {
            slots,
            values,
            _charge: charge,
        }))
    }
    fn get(&self, vid: u64) -> Option<usize> {
        let value = *self.values.get(Self::index(self.slots, vid)?)?;
        (value != u32::MAX).then_some(value as usize)
    }
}
impl NativeCsr {
    fn neighbors(&self, id: usize) -> impl ExactSizeIterator<Item = usize> + '_ {
        (self.offsets[id]..self.offsets[id + 1]).map(|edge| self.edges.get(edge))
    }
    fn degree(&self, id: usize) -> usize {
        self.offsets[id + 1] - self.offsets[id]
    }
}
const NATIVE_MEMO_MAX_CANDIDATES: usize = 1024;
const NATIVE_MEMO_GATES: usize = 64;

struct NativeSearchScratch {
    visited: Vec<u64>,
    todo: BinaryHeap<Reverse<Scored<usize>>>,
    best: BinaryHeap<Scored<usize>>,
    unseen: Vec<usize>,
    charge: ControlledMemoryCharge,
}

struct ExactProbe {
    distance: PreparedNativeDistance,
    _charge: ControlledMemoryCharge,
    _capacity_charge: Option<ControlledMemoryCharge>,
}

fn score_native_candidate<V: crate::vector::VectorInput + ?Sized>(
    query: &VectorValue,
    candidate: &V,
    metric: Metric,
    prepared: Option<&PreparedNativeDistance>,
) -> Result<f64, QueryError> {
    match prepared {
        Some(prepared) => prepared.score(candidate),
        None => typed_ordering_distance(query, candidate, metric),
    }
}

thread_local! {
    static NATIVE_SEARCH_SCRATCH: std::cell::RefCell<Option<NativeSearchScratch>> = const { std::cell::RefCell::new(None) };
}

impl NativeSearchScratch {
    fn new(nodes: usize, ef: usize) -> Result<Self, QueryError> {
        let words = nodes.div_ceil(64);
        let bytes = words
            .saturating_mul(8)
            .saturating_add(ef.saturating_mul(3 * std::mem::size_of::<Scored<usize>>()))
            .saturating_add(64 * std::mem::size_of::<usize>());
        let charge = ControlledMemoryCharge::try_new_recoverable(
            ControlledMemoryCategory::StorageScratch,
            bytes,
        )?;
        Ok(Self {
            visited: vec![0; words],
            todo: BinaryHeap::with_capacity(ef.saturating_mul(2)),
            best: BinaryHeap::with_capacity(ef),
            unseen: Vec::with_capacity(64),
            charge,
        })
    }

    #[inline]
    fn visit(&mut self, id: usize) -> Result<bool, QueryError> {
        let word = self
            .visited
            .get_mut(id / 64)
            .ok_or_else(super::persistence::corrupt)?;
        let mask = 1u64 << (id % 64);
        let fresh = *word & mask == 0;
        *word |= mask;
        Ok(fresh)
    }

    fn prepare_neighbors(&mut self, count: usize) -> Result<(), QueryError> {
        self.unseen.clear();
        let old = self.unseen.capacity();
        if count > old {
            self.charge
                .try_grow_recoverable((count - old).saturating_mul(std::mem::size_of::<usize>()))?;
            self.unseen
                .try_reserve_exact(count)
                .map_err(|_| codec::vector_err("native HNSW neighbor scratch allocation failed"))?;
            self.charge.try_grow_recoverable(
                self.unseen
                    .capacity()
                    .saturating_sub(count)
                    .saturating_mul(std::mem::size_of::<usize>()),
            )?;
        }
        Ok(())
    }

    #[inline]
    fn consider(
        &mut self,
        score: Scored<usize>,
        ef: usize,
        ties: bool,
        dot: bool,
    ) -> Result<(), QueryError> {
        if self.best.len() < ef || self.best.peek().is_some_and(|worst| score < *worst) {
            self.push(score, ef, true)?;
        } else if ties
            && (score.dist != 0.0 || dot)
            && self
                .best
                .peek()
                .is_some_and(|worst| score.dist == worst.dist)
        {
            self.push(score, ef, false)?;
        }
        Ok(())
    }

    #[inline]
    fn push(&mut self, score: Scored<usize>, ef: usize, admit: bool) -> Result<(), QueryError> {
        if self.todo.len() == self.todo.capacity() {
            let extra = self.todo.capacity().max(64);
            self.charge
                .try_grow_recoverable(extra.saturating_mul(std::mem::size_of::<Scored<usize>>()))?;
            self.todo
                .try_reserve_exact(extra)
                .map_err(|_| codec::vector_err("native HNSW frontier allocation failed"))?;
        }
        if admit && self.best.len() < ef && self.best.len() == self.best.capacity() {
            let extra = ef - self.best.capacity();
            self.charge
                .try_grow_recoverable(extra.saturating_mul(std::mem::size_of::<Scored<usize>>()))?;
            self.best
                .try_reserve_exact(extra)
                .map_err(|_| codec::vector_err("native HNSW results allocation failed"))?;
        }
        self.todo.push(Reverse(score));
        if !admit {
            return Ok(());
        }
        if self.best.len() == ef {
            // Replace the known worst result with one sift instead of
            // removing it and bubbling the new admission up separately.
            *self.best.peek_mut().unwrap() = score;
        } else {
            self.best.push(score);
        }
        Ok(())
    }
}

/// Reserve both full entries and one replacement. Capacity follows memory
/// headroom and vector width, independently of any query corpus or dataset.
fn native_query_memo_allocation(dimension: usize, limit: usize) -> Option<(usize, usize)> {
    super::hnsw_paged::QueryNavCache::allocation(dimension, NATIVE_MEMO_MAX_CANDIDATES, limit)
}

#[derive(Debug)]
struct NativeQueryCache {
    cache: super::hnsw_paged::QueryNavCache,
    // Serialize cache misses by set. Peers recheck after locking, so identical
    // concurrent traversals are computed once while heap/MVCC stays per query.
    gates: [Mutex<()>; NATIVE_MEMO_GATES],
    _charge: ControlledMemoryCharge,
}
/// Rows at the same native coordinate share navigation, while retaining their
/// own payload, tombstone and heap identity. Hash collisions are fully checked.
#[derive(Debug)]
struct NavigationGroup {
    representative: usize,
    members: Vec<usize>,
    next_collision: Option<usize>,
}
#[derive(Debug)]
struct State {
    cursor_epoch: u64,
    exceptions: usize,
    incremental_exceptions: usize,
    nodes: Vec<Node>,
    groups: Vec<NavigationGroup>,
    group_heads: HashMap<u64, usize>,
    rows: HashMap<RowId, usize>,
    by_vid: HashMap<u64, usize>,
    entry: Option<usize>,
    charge: ControlledMemoryCharge,
    csr: Option<NativeCsr>,
    query_cache: Option<NativeQueryCache>,
}
#[derive(Debug)]
pub(crate) struct NativeHnsw {
    datatype: VectorDataType,
    dimension: u32,
    metric: Metric,
    m: usize,
    ef_construction: usize,
    file: Option<Arc<VectorIndexFile>>,
    state: RwLock<State>,
    valid: AtomicBool,
    pending: Mutex<HashSet<u64>>,
    quantizer: Option<Arc<super::quantization::Quantizer>>,
    trained_pending: std::sync::OnceLock<Arc<super::quantization::Quantizer>>,
    pending_training_gate: Mutex<()>,
    quantization_requested: bool,
    retrain: AtomicBool,
    lineage: u64,
    generation: std::sync::atomic::AtomicU64,
    persisted_lsn: std::sync::atomic::AtomicU64,
    query_counters: super::query_stats::QueryCounters,
    #[cfg(test)]
    csr_build_failure: Mutex<Option<QueryError>>,
    #[cfg(test)]
    group_allocation_failure: AtomicBool,
}

impl NativeHnsw {
    pub(crate) fn new(
        datatype: VectorDataType,
        dimension: u32,
        metric: Metric,
        m: usize,
        ef_construction: usize,
        file: Option<Arc<VectorIndexFile>>,
    ) -> Result<Self, QueryError> {
        Ok(Self {
            datatype,
            dimension,
            metric,
            m,
            ef_construction,
            file,
            state: RwLock::new(State {
                cursor_epoch: 0,
                exceptions: 0,
                incremental_exceptions: 0,
                nodes: Vec::new(),
                groups: Vec::new(),
                group_heads: HashMap::new(),
                rows: HashMap::new(),
                by_vid: HashMap::new(),
                entry: None,
                csr: None,
                query_cache: None,
                charge: ControlledMemoryCharge::try_new_recoverable(
                    ControlledMemoryCategory::StorageScratch,
                    0,
                )?,
            }),
            valid: AtomicBool::new(true),
            pending: Mutex::new(HashSet::new()),
            quantizer: None,
            trained_pending: std::sync::OnceLock::new(),
            pending_training_gate: Mutex::new(()),
            quantization_requested: false,
            retrain: AtomicBool::new(false),
            lineage: 0,
            generation: std::sync::atomic::AtomicU64::new(0),
            persisted_lsn: std::sync::atomic::AtomicU64::new(0),
            query_counters: super::query_stats::QueryCounters::default(),
            #[cfg(test)]
            csr_build_failure: Mutex::new(None),
            #[cfg(test)]
            group_allocation_failure: AtomicBool::new(false),
        })
    }
    fn definition_bytes(&self) -> Result<Vec<u8>, QueryError> {
        self.definition_bytes_for(self.quantizer(), self.generation.load(Ordering::Acquire))
    }
    fn definition_bytes_for(
        &self,
        model: Option<&Arc<super::quantization::Quantizer>>,
        generation: u64,
    ) -> Result<Vec<u8>, QueryError> {
        let mut out = Vec::new();
        let mut writer =
            super::persistence::Writer::new(&mut out, 3).map_err(super::persistence::io_error)?;
        writer
            .u8(self.datatype as u8)
            .map_err(super::persistence::io_error)?;
        writer
            .u32(self.dimension)
            .map_err(super::persistence::io_error)?;
        writer
            .u8(self.metric.as_u8())
            .map_err(super::persistence::io_error)?;
        writer.count(self.m).map_err(super::persistence::io_error)?;
        writer
            .count(self.ef_construction)
            .map_err(super::persistence::io_error)?;
        writer
            .u8(u8::from(self.quantization_requested))
            .map_err(super::persistence::io_error)?;
        writer
            .u64(self.lineage)
            .map_err(super::persistence::io_error)?;
        writer
            .u64(generation)
            .map_err(super::persistence::io_error)?;
        let quantizer = model
            .map(|q| q.serialize(None))
            .transpose()?
            .unwrap_or_default();
        writer
            .bytes(&quantizer)
            .map_err(super::persistence::io_error)?;
        writer.finish().map_err(super::persistence::io_error)?;
        Ok(out)
    }

    fn from_definition(
        bytes: &[u8],
        file: Option<Arc<VectorIndexFile>>,
    ) -> Result<Self, QueryError> {
        let mut reader = super::persistence::Reader::new(bytes, 3)?;
        let datatype =
            VectorDataType::from_tag(reader.u8()?).ok_or_else(super::persistence::corrupt)?;
        let dimension = reader.u32()?;
        let metric = Metric::from_u8(reader.u8()?).ok_or_else(super::persistence::corrupt)?;
        let m = reader.u32()? as usize;
        let ef = reader.u32()? as usize;
        let requested = match reader.u8()? {
            0 => false,
            1 => true,
            _ => return Err(super::persistence::corrupt()),
        };
        let lineage = reader.u64()?;
        let generation = reader.u64()?;
        let model = reader.bytes()?;
        if dimension == 0 || dimension > datatype.max_dimension() || m < 2 || ef < m {
            return Err(super::persistence::corrupt());
        }
        let quantizer = if model.is_empty() {
            None
        } else {
            Some(super::quantization::Quantizer::deserialize(model)?)
        };
        reader.finish()?;
        let mut graph = Self::new(datatype, dimension, metric, m, ef, file)?;
        graph.lineage = lineage;
        graph.set_quantizer(requested, quantizer, generation);
        Ok(graph)
    }

    pub(crate) fn persisted_lsn(&self) -> u64 {
        self.persisted_lsn.load(Ordering::Acquire)
    }
    pub(crate) fn mark_persisted(&self, lsn: u64) {
        self.persisted_lsn.store(lsn, Ordering::Release);
    }

    pub(crate) fn persist_definition(&self) -> Result<(), QueryError> {
        if let Some(file) = &self.file {
            file.write_native_definition(&self.definition_bytes()?)?;
        }
        Ok(())
    }

    pub(crate) fn train_pending_model(
        &self,
        config: &crate::storage::vector_config::QuantizationConfig,
        generation: u64,
        publish: impl FnOnce(&Arc<super::quantization::Quantizer>) -> Result<(), QueryError>,
    ) -> Result<(), QueryError> {
        let _training = self.pending_training_gate.lock();
        if !self.quantization_pending() {
            return Ok(());
        }
        let minimum = match config {
            crate::storage::vector_config::QuantizationConfig::Pq { bits, .. } => 1usize << bits,
            _ => 1,
        };
        let state = self.state.read();
        if state.rows.len() < minimum {
            return Ok(());
        }
        let _scratch = ControlledMemoryCharge::try_new_recoverable(
            ControlledMemoryCategory::StorageScratch,
            self.datatype.payload_len(self.dimension).saturating_mul(3),
        )?;
        let mut trainer = super::quantization::Trainer::new(
            config.clone(),
            self.datatype,
            self.dimension,
            self.metric,
        )?;
        for (id, node) in state.nodes.iter().enumerate() {
            if !node.deleted {
                trainer.observe(&self.value(&state, id)?)?;
            }
        }
        drop(state);
        let Some(model) = trainer.finish()? else {
            return Ok(());
        };
        publish(&model)?;
        self.install_pending_model(model, generation)
    }

    pub(crate) fn install_pending_model(
        &self,
        model: Arc<super::quantization::Quantizer>,
        generation: u64,
    ) -> Result<(), QueryError> {
        let mut state = self.state.write();
        state.cursor_epoch = state.cursor_epoch.wrapping_add(1);
        if self.quantizer().is_some() {
            if self.generation.load(Ordering::Acquire) >= generation {
                return Ok(());
            }
            return Err(super::persistence::corrupt());
        }
        if !self.quantization_requested {
            return Err(super::persistence::corrupt());
        }
        state.query_cache = None;
        state.csr = None;
        let count = state.nodes.len();
        let mut converted_charge = ControlledMemoryCharge::try_new_recoverable(
            ControlledMemoryCategory::StorageScratch,
            if self.file.is_none() {
                count.saturating_mul(24)
            } else {
                0
            },
        )?;
        let mut converted = Vec::new();
        let mut old_bytes = 0usize;
        if self.file.is_none() {
            converted
                .try_reserve_exact(count)
                .map_err(|_| codec::vector_err("pending HNSW conversion allocation failed"))?;
            for node in &state.nodes {
                let old = node
                    .value
                    .as_ref()
                    .ok_or_else(super::persistence::corrupt)?;
                let value = model.store(old, None)?;
                converted_charge.try_grow_recoverable(value.len())?;
                old_bytes = old_bytes.saturating_add(old.len());
                converted.push(value);
            }
        }
        if let Some(file) = &self.file {
            file.write_quantization_model(&model.serialize(None)?, generation)?;
            file.write_native_definition(&self.definition_bytes_for(Some(&model), generation)?)?;
        } else {
            for (node, value) in state.nodes.iter_mut().zip(converted) {
                node.exception = value.payload.first() == Some(&1);
                node.value = Some(value);
            }
            state.charge.absorb(&mut converted_charge);
            state
                .charge
                .shrink(old_bytes.saturating_add(count.saturating_mul(24)));
        }
        if self.file.is_some() {
            for node in &mut state.nodes {
                node.exception = true;
            }
        }
        state.exceptions = state
            .nodes
            .iter()
            .filter(|node| node.exception && !node.deleted)
            .count();
        state.incremental_exceptions = 0;
        self.generation.store(generation, Ordering::Release);
        self.trained_pending
            .set(model)
            .map_err(|_| super::persistence::corrupt())?;
        Ok(())
    }

    pub(crate) fn matches_quantization(
        &self,
        config: &crate::storage::vector_config::QuantizationConfig,
    ) -> bool {
        self.quantization_requested == config.enabled()
            && self.quantizer().is_none_or(|model| {
                model.matches_definition(self.datatype, self.dimension, self.metric, config)
            })
    }

    pub(crate) fn matches_definition(
        &self,
        datatype: VectorDataType,
        dimension: u32,
        metric: Metric,
        m: usize,
        ef: usize,
    ) -> bool {
        self.datatype == datatype
            && self.dimension == dimension
            && self.metric == metric
            && self.m == m
            && self.ef_construction == ef
    }

    fn reserve_paged_metadata(&self, state: &mut State, rows: usize) -> Result<(), QueryError> {
        // Prepay actual container capacities rather than a fixed kilobyte per
        // row. Hash tables have a <=7/8 load factor; 32 bytes per bucket also
        // covers control bytes and alignment for these 16-byte key/value pairs.
        let buckets = rows
            .checked_mul(8)
            .and_then(|n| n.div_ceil(7).max(8).checked_next_power_of_two())
            .ok_or_else(|| codec::vector_err("native metadata capacity overflow"))?;
        let maps = if self.quantizer().is_none() {
            3usize
        } else {
            2
        };
        let bytes = rows
            .checked_mul(std::mem::size_of::<Node>() + std::mem::size_of::<NavigationGroup>() + 32)
            .and_then(|n| {
                buckets
                    .checked_mul(32 * maps)
                    .and_then(|h| n.checked_add(h))
            })
            .ok_or_else(|| codec::vector_err("native metadata reservation overflow"))?;
        state.charge.try_grow_recoverable(bytes)?;
        let allocation_error = |_| {
            crate::storage::error(
                crate::error::catalog::ER_OUTOFMEMORY,
                "native paged metadata allocation failed",
            )
        };
        state
            .nodes
            .try_reserve_exact(rows)
            .map_err(allocation_error)?;
        state
            .groups
            .try_reserve_exact(rows)
            .map_err(allocation_error)?;
        state.rows.try_reserve(rows).map_err(allocation_error)?;
        state.by_vid.try_reserve(rows).map_err(allocation_error)?;
        if self.quantizer().is_none() {
            state
                .group_heads
                .try_reserve(rows)
                .map_err(allocation_error)?;
        }
        Ok(())
    }

    fn restore_node(&self, state: &mut State, node: Node, prepaid: bool) -> Result<(), QueryError> {
        let id = state.nodes.len();
        if node.group > state.groups.len() || node.level > super::hnsw_paged::VEC_MAX_LAYER {
            return Err(super::persistence::corrupt());
        }
        if !prepaid {
            state.charge.try_grow_recoverable(
                1024 + node.value.as_ref().map_or(0, |v| v.len())
                    + node
                        .links
                        .iter()
                        .map(|links| links.len() * 8 + 24)
                        .sum::<usize>(),
            )?;
        }
        if node.group == state.groups.len() {
            let hash = if self.quantizer().is_none() && node.complete {
                let value = if let Some(value) = &node.value {
                    value.clone()
                } else {
                    self.file
                        .as_ref()
                        .ok_or_else(super::persistence::corrupt)?
                        .with_native_vector(node.vid, |value| {
                            if self.quantization_requested {
                                super::quantization::load_untrained(
                                    value.payload,
                                    self.file.as_ref().unwrap(),
                                    self.datatype,
                                    self.dimension,
                                )
                            } else {
                                Ok(VectorValue::new(
                                    self.datatype,
                                    self.dimension,
                                    value.payload.to_vec(),
                                ))
                            }
                        })?
                };
                Some(self.coordinate_hash(state, &value))
            } else {
                None
            };
            let next_collision = hash.and_then(|hash| state.group_heads.insert(hash, node.group));
            state.groups.push(NavigationGroup {
                representative: id,
                members: Vec::new(),
                next_collision,
            });
        }
        state.groups[node.group].members.push(id);
        if !node.deleted {
            state.rows.insert(node.row, id);
        }
        if node.exception && !node.deleted {
            state.exceptions += 1;
        }
        if state.by_vid.insert(node.vid, id).is_some() {
            return Err(super::persistence::corrupt());
        }
        state.nodes.push(node);
        Ok(())
    }

    pub(crate) fn load_paged(file: Arc<VectorIndexFile>) -> Result<Self, QueryError> {
        let graph = Self::from_definition(&file.read_native_definition()?, Some(file.clone()))?;
        let count =
            usize::try_from(file.node_count()).map_err(|_| super::persistence::corrupt())?;
        let _headers_charge = ControlledMemoryCharge::try_new_recoverable(
            ControlledMemoryCategory::StorageScratch,
            count.saturating_mul(32),
        )?;
        let mut headers = Vec::with_capacity(count);
        file.for_each_node(|vid, row, deleted| headers.push((vid, row, deleted)))?;
        if headers.len() != count {
            return Err(super::persistence::corrupt());
        }
        let mut state = graph.state.write();
        graph.reserve_paged_metadata(&mut state, count)?;
        for (vid, row, deleted) in headers {
            let (level, group, complete) = file.native_node_header(vid)?;
            if !complete && !deleted && file.is_finalized() && file.meta().query_ready {
                return Err(super::persistence::corrupt());
            }
            let exception = graph.quantizer().is_some()
                && file.with_native_vector(vid, |v| Ok(v.payload.first() == Some(&1)))?;
            graph.restore_node(
                &mut state,
                Node {
                    complete,
                    exception,
                    row,
                    group: usize::try_from(group).map_err(|_| super::persistence::corrupt())?,
                    level,
                    deleted: deleted || !complete,
                    vid,
                    value: None,
                    links: Vec::new(),
                },
                true,
            )?;
        }
        let meta = file.meta();
        if meta.entry_vid != u64::MAX {
            state.entry = Some(
                *state
                    .by_vid
                    .get(&meta.entry_vid)
                    .ok_or_else(super::persistence::corrupt)?,
            );
        } else if state.nodes.iter().any(|node| node.complete) {
            return Err(super::persistence::corrupt());
        }
        for group in &state.groups {
            for layer in 0..=state.nodes[group.representative].level {
                let _ = graph.links(&state, group.representative, layer)?;
            }
        }
        drop(state);
        Ok(graph)
    }

    pub(crate) fn serialize_into(
        &self,
        out: impl std::io::Write,
        covered_lsn: u64,
    ) -> std::io::Result<()> {
        if self.file.is_some() {
            return Err(std::io::Error::other(
                "paged HNSW does not use resident snapshots",
            ));
        }
        let state = self.state.read();
        let mut writer = super::persistence::Writer::new(out, 1)?;
        writer.bytes(&self.definition_bytes().map_err(std::io::Error::other)?)?;
        writer.u64(covered_lsn)?;
        writer.u64(state.entry.map_or(u64::MAX, |id| id as u64))?;
        writer.count(state.nodes.len())?;
        for node in &state.nodes {
            writer.row(node.row)?;
            writer.count(node.group)?;
            writer.count(node.level)?;
            writer.u8(u8::from(node.deleted))?;
            writer.u64(node.vid)?;
            writer.vector(
                node.value
                    .as_ref()
                    .ok_or_else(|| std::io::Error::other("missing resident HNSW payload"))?,
            )?;
            writer.count(node.links.len())?;
            for layer in &node.links {
                writer.count(layer.len())?;
                for id in layer {
                    writer.count(*id)?;
                }
            }
        }
        writer.finish()
    }

    pub(crate) fn deserialize(bytes: &[u8]) -> Result<Self, QueryError> {
        let mut reader = super::persistence::Reader::new(bytes, 1)?;
        let graph = Self::from_definition(reader.bytes()?, None)?;
        graph.persisted_lsn.store(reader.u64()?, Ordering::Release);
        let entry = reader.u64()?;
        let count = reader.count(35)?;
        let mut state = graph.state.write();
        for _ in 0..count {
            let row = reader.row()?;
            let group = reader.u32()? as usize;
            let level = reader.u32()? as usize;
            let deleted = match reader.u8()? {
                0 => false,
                1 => true,
                _ => return Err(super::persistence::corrupt()),
            };
            let vid = reader.u64()?;
            let value = reader.vector()?;
            if graph.quantizer().is_none() {
                codec::validate_internal(&value)?;
            }
            let exception = graph.quantizer().is_some() && value.payload.first() == Some(&1);
            let layers = reader.count(4)?;
            if layers > super::hnsw_paged::VEC_MAX_LAYER + 1 {
                return Err(super::persistence::corrupt());
            }
            let mut links = Vec::with_capacity(layers);
            for _ in 0..layers {
                let length = reader.count(4)?;
                let mut layer = Vec::with_capacity(length);
                for _ in 0..length {
                    let id = reader.u32()? as usize;
                    if id >= count {
                        return Err(super::persistence::corrupt());
                    }
                    layer.push(id);
                }
                links.push(layer);
            }
            graph.restore_node(
                &mut state,
                Node {
                    complete: true,
                    exception,
                    row,
                    group,
                    level,
                    deleted,
                    vid,
                    value: Some(value),
                    links,
                },
                false,
            )?;
        }
        if entry != u64::MAX {
            let entry = usize::try_from(entry).map_err(|_| super::persistence::corrupt())?;
            if entry >= count {
                return Err(super::persistence::corrupt());
            }
            state.entry = Some(entry);
        } else if count != 0 {
            return Err(super::persistence::corrupt());
        }
        reader.finish()?;
        drop(state);
        Ok(graph)
    }

    fn quantizer(&self) -> Option<&Arc<super::quantization::Quantizer>> {
        self.quantizer
            .as_ref()
            .or_else(|| self.trained_pending.get())
    }

    pub(crate) fn set_quantizer(
        &mut self,
        requested: bool,
        quantizer: Option<Arc<super::quantization::Quantizer>>,
        generation: u64,
    ) {
        self.quantization_requested = requested;
        self.generation.store(
            if quantizer.is_some() { generation } else { 0 },
            Ordering::Release,
        );
        self.quantizer = quantizer;
    }
    pub(crate) fn query_stats(&self) -> (u64, u64, u64, u64) {
        let generation = self.generation.load(Ordering::Acquire);
        let (candidates, heap, fallbacks) = self.query_counters.snapshot();
        (generation, candidates, heap, fallbacks)
    }
    pub(crate) fn record_query_stats(&self, candidates: u64, heap: u64, fallback: bool) {
        if !self.quantization_requested {
            return;
        }
        self.query_counters.record(candidates, heap, fallback);
    }
    pub(crate) fn quantization_pending(&self) -> bool {
        self.quantization_requested && self.quantizer().is_none()
    }
    pub(crate) fn quantization_stats(&self) -> (usize, usize, usize) {
        let state = self.state.read();
        (
            self.quantizer().map_or(0, |q| q.bytes()),
            self.quantizer()
                .map_or(0, |q| q.record_len() * state.nodes.len()),
            state.exceptions,
        )
    }
    /// Transcribe an admitted parallel construction graph, retaining only compressed payloads.
    pub(crate) fn import_build_topology(
        &self,
        topology: &super::hnsw::HnswIndex,
    ) -> Result<(), QueryError> {
        let q = self
            .quantizer()
            .ok_or_else(|| codec::vector_err("compressed builder requires a trained model"))?;
        let mut state = self.state.write();
        state.cursor_epoch = state.cursor_epoch.wrapping_add(1);
        let mut vector = Vec::new();
        let mut links = Vec::new();
        let _encoding_scratch = ControlledMemoryCharge::try_new_recoverable(
            ControlledMemoryCategory::StorageScratch,
            if self.file.as_ref().is_some_and(|file| {
                file.supports_direct_bulk_build() && matches!(q.name(), "sq8" | "sq4")
            }) {
                self.dimension as usize * 24 + q.record_len() * 2 + 128
            } else {
                0
            },
        )?;
        let direct_vids =
            if let Some(file) = self.file.as_ref().filter(|file| {
                file.supports_direct_bulk_build() && matches!(q.name(), "sq8" | "sq4")
            }) {
                Some(file.bulk_build_native_direct(
                    topology.build_node_count(),
                    topology.build_entry(),
                    |id| topology.build_node_top_layer(id),
                    |id, payload, links| {
                        crate::engine::cancel::check_cancelled()?;
                        let row = topology.copy_build_node_into(id, &mut vector, links);
                        let value = q.store_with_reserved_scratch(
                            &codec::from_build_f32(&vector, self.datatype)?,
                            None,
                        )?;
                        // A training-set scalar payload must fit the model. Do not
                        // publish an inline exception as a persistent blob pointer.
                        if value.payload.first() != Some(&0) {
                            return Err(codec::vector_err(
                                "scalar build input changed after training",
                            ));
                        }
                        payload.clear();
                        payload.extend_from_slice(&value.payload);
                        Ok(row)
                    },
                )?)
            } else {
                None
            };
        if direct_vids.is_some() {
            let rows = topology.build_node_count();
            state
                .charge
                .try_grow_recoverable(rows.saturating_mul(704))?;
            let allocation_error = |_| {
                crate::storage::error(
                    crate::error::catalog::ER_OUTOFMEMORY,
                    "native build metadata allocation failed",
                )
            };
            state
                .nodes
                .try_reserve_exact(rows)
                .map_err(allocation_error)?;
            state
                .groups
                .try_reserve_exact(rows)
                .map_err(allocation_error)?;
            state.rows.try_reserve(rows).map_err(allocation_error)?;
            state.by_vid.try_reserve(rows).map_err(allocation_error)?;
        }
        for id in 0..topology.build_node_count() {
            crate::engine::cancel::check_cancelled()?;
            let row = if direct_vids.is_some() {
                topology.copy_build_links_into(id, &mut links)
            } else {
                topology.copy_build_node_into(id, &mut vector, &mut links)
            };
            let value = if direct_vids.is_some() {
                VectorValue::default()
            } else {
                q.store(
                    &codec::from_build_f32(&vector, self.datatype)?,
                    self.file.as_ref(),
                )?
            };
            let level = links.len().saturating_sub(1);
            if direct_vids.is_none() {
                state.charge.try_grow_recoverable(
                    704 + if self.file.is_none() {
                        value.len() + (level + 1) * (self.m * 2 * 8 + 24)
                    } else {
                        0
                    },
                )?;
            }
            let vid = if let Some(vids) = &direct_vids {
                vids[id]
            } else if let Some(file) = &self.file {
                file.append_native_node(0, row, level, &value.payload, id as u64)?
            } else {
                id as u64
            };
            let exception = value.payload.first() == Some(&1);
            if exception {
                state.exceptions += 1;
            }
            state.nodes.push(Node {
                complete: true,
                exception,
                row,
                group: id,
                level,
                deleted: false,
                vid,
                value: if self.file.is_none() {
                    Some(value)
                } else {
                    None
                },
                links: if self.file.is_none() {
                    vec![Vec::new(); level + 1]
                } else {
                    Vec::new()
                },
            });
            state.groups.push(NavigationGroup {
                representative: id,
                members: vec![id],
                next_collision: None,
            });
            state.rows.insert(row, id);
            state.by_vid.insert(vid, id);
        }
        if direct_vids.is_none() {
            for id in 0..topology.build_node_count() {
                topology.copy_build_links_into(id, &mut links);
                for (level, neighbors) in links.iter().enumerate() {
                    self.set_links(
                        &mut state,
                        id,
                        level,
                        neighbors.iter().map(|&n| n as usize).collect(),
                    )?;
                }
            }
            if let Some(file) = &self.file {
                for node in &state.nodes {
                    file.mark_node_linked(node.vid)?;
                }
            }
        }
        if let Some((entry, level)) = topology.build_entry() {
            state.entry = Some(entry as usize);
            if let Some(file) = &self.file {
                file.set_entry(0, state.nodes[entry as usize].vid, level as u32)?;
            }
        }
        Ok(())
    }
    pub(crate) fn import_bulk_layout(
        &self,
        topology: &super::bulk_hnsw::BulkHnsw,
        vids: Vec<u64>,
    ) -> Result<(), QueryError> {
        self.import_materialized_layout(
            topology.len(),
            topology.entry(),
            |id| (topology.row(id), topology.level(id)),
            vids,
        )
    }

    pub(crate) fn import_resident_layout(
        &self,
        topology: &super::hnsw::HnswIndex,
        vids: Vec<u64>,
    ) -> Result<(), QueryError> {
        self.import_materialized_layout(
            topology.build_node_count(),
            topology.build_entry(),
            |id| (topology.build_row(id), topology.build_node_top_layer(id)),
            vids,
        )
    }

    fn import_materialized_layout(
        &self,
        rows: usize,
        entry: Option<(u32, usize)>,
        node: impl Fn(usize) -> (RowId, usize),
        vids: Vec<u64>,
    ) -> Result<(), QueryError> {
        if vids.len() != rows || self.file.is_none() {
            return Err(super::persistence::corrupt());
        }
        let mut state = self.state.write();
        state.cursor_epoch = state.cursor_epoch.wrapping_add(1);
        self.reserve_paged_metadata(&mut state, rows)?;
        for (id, vid) in vids.into_iter().enumerate() {
            let (row, level) = node(id);
            state.nodes.push(Node {
                complete: true,
                exception: false,
                row,
                group: id,
                level,
                deleted: false,
                vid,
                value: None,
                links: Vec::new(),
            });
            state.groups.push(NavigationGroup {
                representative: id,
                members: vec![id],
                next_collision: None,
            });
            state.rows.insert(row, id);
            state.by_vid.insert(vid, id);
        }
        state.entry = entry.map(|(id, _)| id as usize);
        if self.quantizer().is_none() {
            self.restore_coordinate_heads(&mut state)?;
        }
        Ok(())
    }

    fn restore_coordinate_heads(&self, state: &mut State) -> Result<(), QueryError> {
        state.group_heads.clear();
        for group in 0..state.groups.len() {
            if group % 256 == 0 {
                crate::engine::cancel::check_cancelled()?;
            }
            let value = self.value(state, state.groups[group].representative)?;
            let hash = self.coordinate_hash(state, &value);
            state.groups[group].next_collision = state.group_heads.insert(hash, group);
        }
        Ok(())
    }
    pub(crate) fn file(&self) -> Option<&Arc<VectorIndexFile>> {
        self.file.as_ref()
    }
    pub(crate) fn invalidate(&self) {
        self.valid.store(false, Ordering::Release);
    }
    pub(crate) fn lineage(&self) -> u64 {
        self.lineage
    }
    pub(crate) fn set_lineage(&mut self, lineage: u64) {
        self.lineage = lineage;
    }

    pub(crate) fn retraining_requested(&self) -> bool {
        self.retrain.load(Ordering::Acquire)
    }

    pub(crate) fn is_valid(&self) -> bool {
        self.valid.load(Ordering::Acquire)
    }
    pub(crate) fn dim(&self) -> usize {
        self.dimension as usize
    }
    pub(crate) fn node_count(&self) -> usize {
        self.state.read().nodes.len()
    }
    pub(crate) fn len(&self) -> usize {
        self.state.read().rows.len()
    }
    pub(crate) fn stale_count(&self) -> u32 {
        let state = self.state.read();
        (state.nodes.len() - state.rows.len()) as u32
    }
    pub(crate) fn backend_name(&self) -> &'static str {
        if self.file.is_some() {
            "paged_native"
        } else {
            "memory_native"
        }
    }
    pub(crate) fn begin_transaction_delta(&self, txn: u64) -> Result<(), QueryError> {
        if let Some(file) = &self.file {
            let mut pending = self.pending.lock();
            file.invalidate_build(0)?;
            pending.insert(txn);
        }
        Ok(())
    }
    pub(crate) fn finish_committed_delta(&self, txn: u64, scn: u64) -> Result<(), QueryError> {
        if let Some(file) = &self.file {
            let mut pending = self.pending.lock();
            file.advance_coverage(scn);
            if pending.remove(&txn) && pending.is_empty() && self.is_valid() {
                file.mark_delta_finalized(0)?;
            }
        }
        Ok(())
    }
    pub(crate) fn prepare_navigation(&self) -> Result<(), QueryError> {
        if let Some(file) = &self.file {
            let private_codes = self
                .state
                .read()
                .csr
                .as_ref()
                .is_some_and(|csr| matches!(csr.payloads, Some(NativePayloads::Mapped { .. })));
            if private_codes {
                if file.with_navigation_mapping(|_| ()).is_some() {
                    file.retire_navigation_source_cache();
                }
            } else {
                file.prepare_navigation_mapping()?;
            }
            // Dense adjacency avoids per-edge vid hashing even when payloads
            // are borrowed directly from the authoritative mapped image.
            self.prepare_csr()?;
        }
        self.prepare_query_cache();
        Ok(())
    }
    pub(crate) fn evict_query_navigation(&self) {
        if let Some(mut state) = self.state.try_write() {
            state.csr = None;
            state.query_cache = None;
        }
    }
    fn prepare_query_cache(&self) {
        if self.state.read().query_cache.is_some() {
            return;
        }
        let limit = std::env::var("MYDB_HNSW_QUERY_CACHE_MB")
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .map(|mb| mb.saturating_mul(1024 * 1024))
            .unwrap_or_else(|| crate::engine::executor::mem_budget::memory_target_bytes() / 4);
        let Some((entries, bytes)) = native_query_memo_allocation(self.dimension as usize, limit)
        else {
            return;
        };
        let mut state = self.state.write();
        if state.query_cache.is_some() || state.nodes.is_empty() {
            return;
        }
        if let Some(charge) =
            ControlledMemoryCharge::try_new_optional(ControlledMemoryCategory::DerivedCache, bytes)
        {
            state.query_cache = Some(NativeQueryCache {
                cache: super::hnsw_paged::QueryNavCache::with_capacity(
                    NATIVE_MEMO_MAX_CANDIDATES,
                    entries,
                ),
                gates: std::array::from_fn(|_| Mutex::new(())),
                _charge: charge,
            });
        }
    }
    fn prepare_csr(&self) -> Result<(), QueryError> {
        match self.try_prepare_csr() {
            Err(err) if err.code() == 1037 => {
                // CSR is derived acceleration. A physical-pressure race while
                // scanning pages must not invalidate a durable paged index.
                if std::env::var_os("MYDB_HNSW_BUILD_TIMING").is_some() {
                    eprintln!("[hnsw] optional query navigator declined: {err}");
                }
                Ok(())
            }
            result => result,
        }
    }

    fn try_prepare_csr(&self) -> Result<(), QueryError> {
        if self.state.read().csr.is_some() {
            return Ok(());
        }
        // A declined optional cache must leave concurrent searches running.
        // Upgrade only after its memory reservation succeeds; the upgradable
        // reader also prevents duplicate reservations and topology changes.
        let state = self.state.upgradable_read();
        if state.csr.is_some() || state.nodes.is_empty() || state.nodes.len() > u32::MAX as usize {
            return Ok(());
        }
        let upper_nodes = state.nodes.iter().filter(|node| node.level != 0).count();
        let Some(upper_layers) = state
            .nodes
            .iter()
            .try_fold(0usize, |total, node| total.checked_add(node.level))
        else {
            return Ok(());
        };
        let Some(wide_upper) =
            NativeUpper::allocation(state.nodes.len(), upper_nodes, upper_layers, self.m, false)
        else {
            return Ok(());
        };
        let Some(packed_upper) =
            NativeUpper::allocation(state.nodes.len(), upper_nodes, upper_layers, self.m, true)
        else {
            return Ok(());
        };
        let edge_capacity = state.nodes.len().saturating_mul(self.m.saturating_mul(2));
        let Some(edge_bytes) = NativeEdges::bytes_for(edge_capacity, state.nodes.len()) else {
            return Ok(());
        };
        let bytes = state
            .nodes
            .len()
            .saturating_add(1)
            .saturating_mul(std::mem::size_of::<usize>())
            .saturating_add(edge_capacity.saturating_mul(4))
            .saturating_add(wide_upper)
            .saturating_add(std::mem::size_of::<NativeCsr>());
        let compact_bytes = state
            .nodes
            .len()
            .saturating_add(1)
            .saturating_mul(std::mem::size_of::<usize>())
            .saturating_add(edge_bytes)
            .saturating_add(packed_upper)
            .saturating_add(std::mem::size_of::<NativeCsr>());
        let limit = super::hnsw_paged::PagedHnsw::query_navigation_limit_bytes();
        let width = self.quantizer().map_or(0, |quant| quant.record_len());
        let stride = width.next_multiple_of(16);
        let payload_bytes = native_payload_bytes(width, state.nodes.len());
        let combined = bytes.saturating_add(payload_bytes);
        let headroom = (crate::engine::executor::mem_budget::memory_target_bytes() / 32)
            .clamp(4 * 1024 * 1024, 32 * 1024 * 1024);
        let reserve = |bytes: usize| {
            let bytes = bytes.saturating_add(headroom);
            self.file.as_ref().map_or_else(
                || {
                    ControlledMemoryCharge::try_new_optional(
                        ControlledMemoryCategory::DerivedCache,
                        bytes,
                    )
                },
                |file| file.reserve_navigation_cache(bytes),
            )
        };
        let resident = (stride != 0 && combined <= limit)
            .then(|| reserve(combined))
            .flatten();
        if std::env::var_os("MYDB_HNSW_BUILD_TIMING").is_some() {
            eprintln!("[hnsw] query navigator: nodes={} stride={stride} bytes={combined} limit={limit} payloads={}", state.nodes.len(), resident.is_some());
        }
        let compact = resident.is_none() && stride != 0;
        let adjacency_bytes = if compact { compact_bytes } else { bytes };
        let (mut charge, reserve_payloads) = if let Some(charge) = resident {
            (charge, true)
        } else if adjacency_bytes <= limit {
            let Some(charge) = reserve(adjacency_bytes) else {
                return Ok(());
            };
            (charge, false)
        } else {
            return Ok(());
        };
        let mut state = parking_lot::RwLockUpgradableReadGuard::upgrade(state);
        let reserved = (if reserve_payloads {
            combined
        } else {
            adjacency_bytes
        })
        .saturating_add(headroom);
        #[cfg(test)]
        if let Some(err) = self.csr_build_failure.lock().take() {
            return Err(err);
        }
        let mut payloads = if reserve_payloads {
            let mut payloads = Vec::new();
            payloads.try_reserve_exact(payload_bytes).map_err(|_| {
                crate::storage::error(
                    crate::error::catalog::ER_OUTOFMEMORY,
                    "native HNSW payload cache allocation failed",
                )
            })?;
            payloads.resize(NATIVE_PAYLOAD_PREFIX, 0);
            Some(payloads)
        } else {
            None
        };
        let mut offsets = Vec::new();
        let mut edges = NativeEdges::new(edge_capacity, state.nodes.len(), compact)?;
        offsets
            .try_reserve_exact(state.nodes.len() + 1)
            .map_err(|_| {
                crate::storage::error(
                    crate::error::catalog::ER_OUTOFMEMORY,
                    "native CSR offsets allocation failed",
                )
            })?;
        let reserve_error = |_| {
            crate::storage::error(
                crate::error::catalog::ER_OUTOFMEMORY,
                "native upper adjacency allocation failed",
            )
        };
        let mut upper = NativeUpper {
            bits: Vec::new(),
            ranks: Vec::new(),
            starts: Vec::new(),
            offsets: Vec::new(),
            edges: NativeEdges::new(
                upper_layers.saturating_mul(self.m),
                state.nodes.len(),
                compact,
            )?,
        };
        upper
            .bits
            .try_reserve_exact(state.nodes.len().div_ceil(64))
            .map_err(reserve_error)?;
        upper.bits.resize(state.nodes.len().div_ceil(64), 0);
        upper
            .ranks
            .try_reserve_exact(upper.bits.len())
            .map_err(reserve_error)?;
        upper
            .starts
            .try_reserve_exact(upper_nodes)
            .map_err(reserve_error)?;
        upper
            .offsets
            .try_reserve_exact(upper_layers + 1)
            .map_err(reserve_error)?;
        upper.offsets.push(0);
        offsets.push(0);
        let ordinals = self
            .file
            .as_ref()
            .map(|file| NativeOrdinalMap::try_new(file, &state.nodes))
            .transpose()?
            .flatten();
        let mut neighbors = Vec::new();
        let mut append_edges =
            |id: usize, level: usize, edges: &mut NativeEdges| -> Result<(), QueryError> {
                let node = &state.nodes[id];
                if state.groups[node.group].representative != id || level > node.level {
                    return Ok(());
                }
                if let Some(file) = &self.file {
                    file.read_neighbors_into(node.vid, level, &mut neighbors)?;
                    for &vid in &neighbors {
                        let ordinal = match &ordinals {
                            Some(map) => map.get(vid),
                            None => state.by_vid.get(&vid).copied(),
                        }
                        .ok_or_else(|| codec::vector_err("native HNSW edge has no node"))?;
                        edges.push(ordinal)?;
                    }
                } else {
                    for &edge in &node.links[level] {
                        edges.push(edge)?;
                    }
                }
                Ok(())
            };
        for id in 0..state.nodes.len() {
            crate::engine::cancel::check_cancelled()?;
            if id % 64 == 0 {
                upper.ranks.push(upper.starts.len());
            }
            if state.nodes[id].level != 0 {
                upper.bits[id / 64] |= 1u64 << (id % 64);
                upper.starts.push(upper.offsets.len() - 1);
                for level in 1..=state.nodes[id].level {
                    append_edges(id, level, &mut upper.edges)?;
                    upper.offsets.push(upper.edges.len);
                }
            }
            append_edges(id, 0, &mut edges)?;
            offsets.push(edges.len);
            if let Some(payloads) = &mut payloads {
                let node = &state.nodes[id];
                let mut append = |bytes: &[u8]| {
                    if bytes.len() != width {
                        return Err(super::persistence::corrupt());
                    }
                    let begin = payloads.len();
                    payloads.extend_from_slice(bytes);
                    if let Some(quant) = self.quantizer() {
                        quant.cache_navigation_norm(&mut payloads[begin..]);
                    }
                    payloads.resize(begin + stride, 0);
                    Ok(())
                };
                if let Some(value) = &node.value {
                    append(&value.payload)?;
                } else {
                    self.file
                        .as_ref()
                        .ok_or_else(super::persistence::corrupt)?
                        .with_native_vector(node.vid, |value| append(value.payload))?;
                }
            }
        }
        let mut payload_cache = payloads.map(NativePayloads::Resident);
        if payload_cache.is_none() && stride != 0 && payload_bytes <= limit {
            if let Some(file) = &self.file {
                payload_cache =
                    self.map_compact_payloads(file.spill_data_dir(), &state, width, payload_bytes)?;
            }
        }
        let actual = (offsets.capacity() * std::mem::size_of::<usize>()
            + edges.allocated_bytes()
            + upper.allocated_bytes())
        .saturating_add(std::mem::size_of::<NativeCsr>())
        .saturating_add(payload_cache.as_ref().map_or(0, |payloads| match payloads {
            NativePayloads::Resident(bytes) => bytes.capacity(),
            NativePayloads::Mapped { .. } => 0,
        }));
        if actual > reserved {
            charge.try_grow_recoverable(actual - reserved)?;
        } else {
            charge.shrink(reserved - actual);
        }
        state.csr = Some(NativeCsr {
            offsets,
            edges,
            upper,
            payloads: payload_cache,
            payload_stride: stride,
            payload_width: width,
            _charge: charge,
        });
        if state
            .csr
            .as_ref()
            .is_some_and(|csr| matches!(csr.payloads, Some(NativePayloads::Mapped { .. })))
        {
            if let Some(file) = &self.file {
                file.retire_navigation_source_cache();
            }
        }
        Ok(())
    }
    /// A private immutable copy keeps code bytes while removing page headers,
    /// adjacency and padding. Cosine auxiliary words cache reciprocal norms.
    fn map_compact_payloads(
        &self,
        data_dir: &std::path::Path,
        state: &State,
        width: usize,
        expected: usize,
    ) -> Result<Option<NativePayloads>, QueryError> {
        use crate::engine::executor::{
            select::grace::SpillTmpDir, spill_quota::TrackedSpillWriter,
        };
        use std::io::Write;
        let Ok(tmp) = SpillTmpDir::create_kind(data_dir, "vector-nav") else {
            return Ok(None);
        };
        let path = tmp.path().join("native-codes");
        let Ok(mut writer) = TrackedSpillWriter::create_new(&path, tmp.charger(), 64 * 1024) else {
            return Ok(None);
        };
        let stride = width.next_multiple_of(16);
        if writer.write_all(&[0; NATIVE_PAYLOAD_PREFIX]).is_err() {
            return Ok(None);
        }
        let normalize = self.quantizer().filter(|_| self.metric == Metric::Cosine);
        let _scratch = if normalize.is_some() {
            let Some(charge) = ControlledMemoryCharge::try_new_optional(
                ControlledMemoryCategory::StorageScratch,
                width,
            ) else {
                return Ok(None);
            };
            Some(charge)
        } else {
            None
        };
        let mut normalized = Vec::new();
        if normalize.is_some() && normalized.try_reserve_exact(width).is_err() {
            return Ok(None);
        }
        for node in &state.nodes {
            crate::engine::cancel::check_cancelled()?;
            let mut write_failed = false;
            let mut append = |bytes: &[u8]| {
                if bytes.len() != width {
                    return Err(super::persistence::corrupt());
                }
                let output = if let Some(quant) = normalize {
                    normalized.clear();
                    normalized.extend_from_slice(bytes);
                    quant.cache_navigation_norm(&mut normalized);
                    normalized.as_slice()
                } else {
                    bytes
                };
                if writer.write_all(output).is_err()
                    || writer.write_all(&[0; 15][..stride - width]).is_err()
                {
                    write_failed = true;
                }
                Ok(())
            };
            if let Some(value) = &node.value {
                append(&value.payload)?;
            } else {
                self.file
                    .as_ref()
                    .ok_or_else(super::persistence::corrupt)?
                    .with_native_vector(node.vid, |value| append(value.payload))?;
            }
            if write_failed {
                return Ok(None);
            }
        }
        if !matches!(writer.finish(), Ok(length) if length == expected as u64) {
            return Ok(None);
        }
        let Ok(input) = crate::platform::file::File::open(&path) else {
            return Ok(None);
        };
        let Ok(bytes) = super::spill_rows::MappedSpillBytes::open(input, tmp) else {
            return Ok(None);
        };
        if std::env::var_os("MYDB_HNSW_BUILD_TIMING").is_some() {
            eprintln!(
                "[hnsw] compact mapped payloads: rows={} stride={stride} bytes={expected}",
                state.nodes.len()
            );
        }
        Ok(Some(NativePayloads::Mapped { bytes }))
    }

    fn navigation_score(
        &self,
        state: &State,
        id: usize,
        query: &VectorValue,
        query_code: Option<&super::quantization::QuantQuery>,
        exact: Option<&PreparedNativeDistance>,
    ) -> Result<f64, QueryError> {
        if let Some(quant) = self.quantizer() {
            let node = &state.nodes[id];
            if let Some(csr) = &state.csr {
                if let Some(payloads) = &csr.payloads {
                    let begin = NATIVE_PAYLOAD_PREFIX + id * csr.payload_stride;
                    return quant.navigation_score_payload(
                        &payloads[begin..begin + csr.payload_width],
                        self.file.as_ref(),
                        query,
                        query_code,
                    );
                }
            }
            if let Some(value) = &node.value {
                return quant.navigation_score_payload(
                    &value.payload,
                    self.file.as_ref(),
                    query,
                    query_code,
                );
            }
            return self
                .file
                .as_ref()
                .unwrap()
                .with_native_vector(node.vid, |value| {
                    quant.navigation_score_payload(
                        value.payload,
                        self.file.as_ref(),
                        query,
                        query_code,
                    )
                });
        }
        self.score(state, id, query, exact)
    }
    fn navigation_scores4(
        &self,
        state: &State,
        ids: [usize; 4],
        query: &VectorValue,
        query_code: Option<&super::quantization::QuantQuery>,
        exact: Option<&PreparedNativeDistance>,
    ) -> Result<[f64; 4], QueryError> {
        if let (Some(quant), Some(csr)) = (self.quantizer(), &state.csr) {
            if let Some(payloads) = &csr.payloads {
                let rows = ids.map(|id| {
                    let begin = NATIVE_PAYLOAD_PREFIX + id * csr.payload_stride;
                    &payloads[begin..begin + csr.payload_width]
                });
                return quant.navigation_scores4(rows, self.file.as_ref(), query, query_code);
            }
        }
        Ok([
            self.navigation_score(state, ids[0], query, query_code, exact)?,
            self.navigation_score(state, ids[1], query, query_code, exact)?,
            self.navigation_score(state, ids[2], query, query_code, exact)?,
            self.navigation_score(state, ids[3], query, query_code, exact)?,
        ])
    }

    fn prefetch_candidate(state: &State, id: usize, full: bool, step: usize) {
        if let Some(csr) = &state.csr {
            if let Some(payloads) = &csr.payloads {
                if let Some(begin) = id
                    .checked_mul(csr.payload_stride)
                    .and_then(|v| v.checked_add(NATIVE_PAYLOAD_PREFIX))
                {
                    if let Some(row) = payloads.get(begin..begin.saturating_add(csr.payload_width))
                    {
                        // First touch all neighbors, then bring a bounded
                        // four-row window into the fill buffers. Fetching only
                        // two lines leaves wide SQ rows stalled mid-score.
                        let limit = row.len().min(if full { 1024 } else { 1 });
                        // All neighbors received their first touch before the
                        // full lookahead; avoid requesting that line twice.
                        for line in row[..limit].chunks(step).skip(usize::from(full)) {
                            super::distance::prefetch_read(line.as_ptr().cast());
                        }
                        if full && row.len() <= 1024 {
                            if let Some(last) = row.last() {
                                super::distance::prefetch_read((last as *const u8).cast());
                            }
                        }
                    }
                }
            }
        }
    }

    fn score(
        &self,
        state: &State,
        id: usize,
        query: &VectorValue,
        exact: Option<&PreparedNativeDistance>,
    ) -> Result<f64, QueryError> {
        if self.quantizer().is_some() {
            return self.navigation_score(state, id, query, None, None);
        }
        let node = &state.nodes[id];
        match (&node.value, &self.file) {
            (Some(value), _) => score_native_candidate(query, value, self.metric, exact),
            (_, Some(_)) if self.quantization_requested => {
                score_native_candidate(query, &self.value(state, id)?, self.metric, exact)
            }
            (_, Some(file)) => file.with_native_vector(node.vid, |value| {
                score_native_candidate(query, &value, self.metric, exact)
            }),
            _ => Err(codec::vector_err("missing native HNSW payload")),
        }
    }

    fn prepare_exact_probe(&self, query: &VectorValue) -> Option<ExactProbe> {
        if self.quantizer().is_some()
            || !matches!(
                self.datatype,
                VectorDataType::Float16 | VectorDataType::BFloat16
            )
        {
            return None;
        }
        #[cfg(test)]
        {
            static DISABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
            if *DISABLED.get_or_init(|| {
                std::env::var_os("MYDB_TEST_DISABLE_PREPARED_NATIVE_PROBES").is_some()
            }) {
                return None;
            }
        }
        let bytes = (query.dimension as usize).checked_mul(std::mem::size_of::<f32>())?;
        let charge = ControlledMemoryCharge::try_new_optional(
            ControlledMemoryCategory::StorageScratch,
            bytes,
        )?;
        let distance = PreparedNativeDistance::try_new(query, self.datatype, self.metric)?;
        let extra = distance.allocated_bytes().saturating_sub(bytes);
        let capacity_charge = if extra == 0 {
            None
        } else {
            Some(ControlledMemoryCharge::try_new_optional(
                ControlledMemoryCategory::StorageScratch,
                extra,
            )?)
        };
        Some(ExactProbe {
            distance,
            _charge: charge,
            _capacity_charge: capacity_charge,
        })
    }
    fn node_probe(
        &self,
        state: &State,
        id: usize,
    ) -> Result<(VectorValue, Option<super::quantization::QuantQuery>), QueryError> {
        let Some(q) = self.quantizer() else {
            return Ok((self.value(state, id)?, None));
        };
        let node = &state.nodes[id];
        let prepared = if let Some(value) = &node.value {
            q.prepare_payload(&value.payload, self.file.as_ref())?
        } else {
            self.file
                .as_ref()
                .unwrap()
                .with_native_vector(node.vid, |value| {
                    q.prepare_payload(value.payload, self.file.as_ref())
                })?
        };
        Ok((VectorValue::default(), Some(prepared)))
    }
    fn value(&self, state: &State, id: usize) -> Result<VectorValue, QueryError> {
        let node = &state.nodes[id];
        if let Some(quant) = self.quantizer() {
            if let Some(value) = &node.value {
                return quant.value_payload(&value.payload, self.file.as_ref());
            }
            return self
                .file
                .as_ref()
                .unwrap()
                .with_native_vector(node.vid, |v| {
                    quant.value_payload(v.payload, self.file.as_ref())
                });
        }
        if let Some(value) = &node.value {
            return Ok(value.clone());
        }
        self.file
            .as_ref()
            .unwrap()
            .with_native_vector(node.vid, |v| {
                if self.quantization_requested {
                    return super::quantization::load_untrained(
                        v.payload,
                        self.file.as_ref().unwrap(),
                        self.datatype,
                        self.dimension,
                    );
                }
                Ok(VectorValue::new(
                    v.datatype,
                    v.dimension,
                    v.payload.to_vec(),
                ))
            })
    }
    fn links(&self, state: &State, id: usize, level: usize) -> Result<Vec<usize>, QueryError> {
        let node = &state.nodes[id];
        if state.groups[node.group].representative != id || level > node.level {
            return Ok(Vec::new());
        }
        if level == 0 {
            if let Some(csr) = &state.csr {
                return Ok(csr.neighbors(id).collect());
            }
        }

        if level != 0 {
            if let Some(csr) = &state.csr {
                return Ok(csr.upper.neighbors(id, level));
            }
        }
        if let Some(file) = &self.file {
            let mut out = Vec::new();
            file.read_neighbors_into(node.vid, level, &mut out)?;
            out.into_iter()
                .map(|vid| {
                    state
                        .by_vid
                        .get(&vid)
                        .copied()
                        .ok_or_else(|| codec::vector_err("native HNSW edge has no node"))
                })
                .collect()
        } else {
            Ok(node.links[level].clone())
        }
    }
    fn set_links(
        &self,
        state: &mut State,
        id: usize,
        level: usize,
        links: Vec<usize>,
    ) -> Result<(), QueryError> {
        if let Some(file) = &self.file {
            let links: Vec<u64> = links.into_iter().map(|id| state.nodes[id].vid).collect();
            file.set_neighbors(0, state.nodes[id].vid, level, &links)
        } else {
            state.nodes[id].links[level] = links;
            Ok(())
        }
    }
    fn greedy(
        &self,
        state: &State,
        query: &VectorValue,
        mut entry: usize,
        level: usize,
        query_code: Option<&super::quantization::QuantQuery>,
    ) -> Result<usize, QueryError> {
        let exact = self.prepare_exact_probe(query);
        let exact = exact.as_ref().map(|probe| &probe.distance);
        let mut best = self.navigation_score(state, entry, query, query_code, exact)?;
        loop {
            let mut improved = false;
            let current_entry = entry;
            let compact = state.csr.as_ref().filter(|_| level == 0);
            let owned = if compact.is_none() {
                self.links(state, entry, level)?
            } else {
                Vec::new()
            };
            for next in compact
                .into_iter()
                .flat_map(|csr| csr.neighbors(current_entry))
                .chain(owned)
            {
                let d = self.navigation_score(state, next, query, query_code, exact)?;
                if d < best {
                    best = d;
                    entry = next;
                    improved = true;
                }
            }
            if !improved {
                return Ok(entry);
            }
        }
    }
    fn layer(
        &self,
        state: &State,
        query: &VectorValue,
        entries: &[usize],
        ef: usize,
        level: usize,
        query_code: Option<&super::quantization::QuantQuery>,
    ) -> Result<Vec<Scored<usize>>, QueryError> {
        let exact = self.prepare_exact_probe(query);
        let exact = exact.as_ref().map(|probe| &probe.distance);
        self.layer_scored(
            state,
            entries,
            ef,
            level,
            self.explore_query_ties(query),
            |id| self.navigation_score(state, id, query, query_code, exact),
            |ids| self.navigation_scores4(state, ids, query, query_code, exact),
            |_| {},
        )
    }

    fn explore_query_ties(&self, query: &VectorValue) -> bool {
        matches!(self.metric, Metric::L2 | Metric::Cosine | Metric::Dot)
            && !(self.metric == Metric::Dot
                && query.dimension > 0
                && (0..query.dimension as usize).all(|index| query.element(index) == 0.0))
    }

    fn layer_scored(
        &self,
        state: &State,
        entries: &[usize],
        ef: usize,
        level: usize,
        explore_ties: bool,
        mut score_node: impl FnMut(usize) -> Result<f64, QueryError>,
        mut score_nodes4: impl FnMut([usize; 4]) -> Result<[f64; 4], QueryError>,
        prefetch_nodes: impl Fn(&[usize]),
    ) -> Result<Vec<Scored<usize>>, QueryError> {
        let ef = ef.max(1).min(state.nodes.len());
        if ef == 0 {
            return Ok(Vec::new());
        }
        let batch_navigation = self.quantizer().is_some();
        let prefetch_step = if batch_navigation {
            native_prefetch_step()
        } else {
            64
        };
        NATIVE_SEARCH_SCRATCH.with(|pool| {
            let mut cached = pool.borrow_mut();
            let mut scratch = match cached
                .take()
                .filter(|s| s.visited.len() >= state.nodes.len().div_ceil(64))
            {
                Some(mut scratch) => {
                    scratch.visited.fill(0);
                    scratch.todo.clear();
                    scratch.best.clear();
                    scratch.unseen.clear();
                    scratch
                }
                None => NativeSearchScratch::new(state.nodes.len(), ef)?,
            };
            for &id in entries {
                if scratch.visit(id)? {
                    let score = Scored {
                        dist: score_node(id)?,
                        id,
                    };
                    scratch.consider(
                        score,
                        ef,
                        explore_ties && level == 0,
                        self.metric == Metric::Dot,
                    )?;
                }
            }
            let mut steps = 0usize;
            while let Some(Reverse(current)) = scratch.todo.pop() {
                if scratch.best.len() >= ef
                    && scratch
                        .best
                        .peek()
                        .is_some_and(|worst: &Scored<usize>| current.dist > worst.dist)
                {
                    break;
                }
                let compact = state.csr.as_ref().filter(|_| level == 0);
                let owned = if compact.is_none() {
                    self.links(state, current.id, level)?
                } else {
                    Vec::new()
                };
                if let Some(csr) = compact.filter(|_| batch_navigation) {
                    // Preserve edge and heap-admission order while exposing
                    // independent neighbor probes to prefetch and SIMD.
                    scratch.prepare_neighbors(csr.degree(current.id))?;
                    if let Some(edges) = csr
                        .edges
                        .wide_slice(csr.offsets[current.id], csr.offsets[current.id + 1])
                    {
                        for &id in edges {
                            if scratch.visit(id as usize)? {
                                scratch.unseen.push(id as usize);
                            }
                        }
                    } else {
                        for id in csr.neighbors(current.id) {
                            if scratch.visit(id)? {
                                scratch.unseen.push(id);
                            }
                        }
                    }
                    for &id in &scratch.unseen {
                        Self::prefetch_candidate(state, id, false, prefetch_step);
                    }
                    for &id in scratch.unseen.iter().take(4) {
                        Self::prefetch_candidate(state, id, true, prefetch_step);
                    }
                    prefetch_nodes(&scratch.unseen[..scratch.unseen.len().min(4)]);
                    let mut position = 0;
                    while position + 4 <= scratch.unseen.len() {
                        let ahead = (position + 4).min(scratch.unseen.len());
                        prefetch_nodes(
                            &scratch.unseen[ahead..(ahead + 4).min(scratch.unseen.len())],
                        );
                        for &id in scratch.unseen.iter().skip(position + 4).take(4) {
                            Self::prefetch_candidate(state, id, true, prefetch_step);
                        }
                        let ids = [
                            scratch.unseen[position],
                            scratch.unseen[position + 1],
                            scratch.unseen[position + 2],
                            scratch.unseen[position + 3],
                        ];
                        let distances = score_nodes4(ids)?;
                        for j in 0..4 {
                            scratch.consider(
                                Scored {
                                    dist: distances[j],
                                    id: ids[j],
                                },
                                ef,
                                explore_ties,
                                self.metric == Metric::Dot,
                            )?;
                        }
                        position += 4;
                    }
                    while position < scratch.unseen.len() {
                        let id = scratch.unseen[position];
                        scratch.consider(
                            Scored {
                                dist: score_node(id)?,
                                id,
                            },
                            ef,
                            explore_ties,
                            self.metric == Metric::Dot,
                        )?;
                        position += 1;
                    }
                } else {
                    for id in compact
                        .into_iter()
                        .flat_map(|csr| csr.neighbors(current.id))
                        .chain(owned)
                    {
                        if scratch.visit(id)? {
                            scratch.consider(
                                Scored {
                                    dist: score_node(id)?,
                                    id,
                                },
                                ef,
                                explore_ties && level == 0,
                                self.metric == Metric::Dot,
                            )?;
                        }
                    }
                }
                steps += 1;
                if steps & 63 == 0 {
                    crate::engine::cancel::check_cancelled()?;
                }
            }
            let mut found: Vec<_> = scratch.best.drain().collect();
            found.sort_unstable();
            let limit = (crate::engine::executor::mem_budget::memory_target_bytes() / 16)
                .min(64 * 1024 * 1024);
            if scratch.charge.bytes() <= limit {
                *cached = Some(scratch);
            }
            Ok(found)
        })
    }

    fn all_group_scores(
        state: &State,
        mut score_node: impl FnMut(usize) -> Result<f64, QueryError>,
    ) -> Result<Vec<Scored<usize>>, QueryError> {
        let mut found = Vec::new();
        found
            .try_reserve_exact(state.groups.len())
            .map_err(|_| codec::vector_err("native HNSW exhaustive score allocation failed"))?;
        for (ordinal, group) in state.groups.iter().enumerate() {
            if ordinal & 63 == 0 {
                crate::engine::cancel::check_cancelled()?;
            }
            if group.members.iter().any(|&id| !state.nodes[id].deleted) {
                found.push(Scored {
                    id: group.representative,
                    dist: score_node(group.representative)?,
                });
            }
        }
        found.sort_unstable();
        Ok(found)
    }
    fn select(
        &self,
        state: &State,
        candidates: &[Scored<usize>],
        maximum: usize,
    ) -> Result<Vec<usize>, QueryError> {
        let mut cached: Option<(
            usize,
            VectorValue,
            Option<super::quantization::QuantQuery>,
            Option<ExactProbe>,
        )> = None;
        let selected = hnsw_core::select_diverse_ties_by(
            candidates.iter().copied(),
            maximum,
            |candidate, previous| {
                if cached
                    .as_ref()
                    .is_none_or(|(id, _, _, _)| *id != candidate.id)
                {
                    let (value, prepared) = self.node_probe(state, candidate.id)?;
                    let exact = self.prepare_exact_probe(&value);
                    cached = Some((candidate.id, value, prepared, exact));
                }
                let pair = self.navigation_score(
                    state,
                    previous.id,
                    &cached.as_ref().unwrap().1,
                    cached.as_ref().unwrap().2.as_ref(),
                    cached
                        .as_ref()
                        .unwrap()
                        .3
                        .as_ref()
                        .map(|probe| &probe.distance),
                )?;
                Ok::<_, QueryError>((
                    pair < candidate.dist,
                    self.metric != Metric::Dot && pair == 0.0,
                ))
            },
        )?;
        Ok(selected.into_iter().map(|s| s.id).collect())
    }
    fn coordinate_hash(&self, state: &State, value: &VectorValue) -> u64 {
        let mut hash = state.group_heads.hasher().build_hasher();
        match self.datatype {
            VectorDataType::Float16 | VectorDataType::BFloat16 => {
                for word in value.payload.chunks_exact(2) {
                    let bits = u16::from_le_bytes(word.try_into().unwrap());
                    (if bits & 0x7fff == 0 { 0 } else { bits }).hash(&mut hash);
                }
            }
            VectorDataType::Float32 => {
                for word in value.payload.chunks_exact(4) {
                    let bits = u32::from_le_bytes(word.try_into().unwrap());
                    (if bits & 0x7fff_ffff == 0 { 0 } else { bits }).hash(&mut hash);
                }
            }
            _ => value.payload.hash(&mut hash),
        }
        hash.finish()
    }
    fn coordinate_equal(
        &self,
        state: &State,
        representative: usize,
        value: &VectorValue,
    ) -> Result<bool, QueryError> {
        let equal = |stored: &[u8]| {
            if stored == value.payload.as_slice() {
                return true;
            }
            if stored.len() != value.payload.len() {
                return false;
            }
            match self.datatype {
                VectorDataType::Float16 | VectorDataType::BFloat16 => stored
                    .chunks_exact(2)
                    .zip(value.payload.chunks_exact(2))
                    .all(|(a, b)| {
                        let a = u16::from_le_bytes(a.try_into().unwrap());
                        let b = u16::from_le_bytes(b.try_into().unwrap());
                        a == b || (a & 0x7fff == 0 && b & 0x7fff == 0)
                    }),
                VectorDataType::Float32 => stored
                    .chunks_exact(4)
                    .zip(value.payload.chunks_exact(4))
                    .all(|(a, b)| {
                        let a = u32::from_le_bytes(a.try_into().unwrap());
                        let b = u32::from_le_bytes(b.try_into().unwrap());
                        a == b || (a & 0x7fff_ffff == 0 && b & 0x7fff_ffff == 0)
                    }),
                _ => false,
            }
        };
        if let Some(stored) = &state.nodes[representative].value {
            return Ok(equal(&stored.payload));
        }
        self.file
            .as_ref()
            .unwrap()
            .with_native_vector(state.nodes[representative].vid, |v| {
                if self.quantization_requested {
                    let original = super::quantization::load_untrained(
                        v.payload,
                        self.file.as_ref().unwrap(),
                        self.datatype,
                        self.dimension,
                    )?;
                    Ok(equal(&original.payload))
                } else {
                    Ok(equal(v.payload))
                }
            })
    }
    fn insert_member(
        &self,
        state: &mut State,
        group: usize,
        row: RowId,
        value: VectorValue,
    ) -> Result<(), QueryError> {
        state
            .charge
            .try_grow_recoverable(512 + if self.file.is_none() { value.len() } else { 0 })?;
        state
            .nodes
            .try_reserve(1)
            .map_err(|_| codec::vector_err("native HNSW member allocation failed"))?;
        state.groups[group]
            .members
            .try_reserve(1)
            .map_err(|_| codec::vector_err("native HNSW posting allocation failed"))?;
        let id = state.nodes.len();
        let vid = if let Some(file) = &self.file {
            let stored = if self.quantization_requested {
                super::quantization::store_untrained(&value, Some(file))?
            } else {
                value.clone()
            };
            file.append_native_node(0, row, 0, &stored.payload, group as u64)?
        } else {
            id as u64
        };
        state.nodes.push(Node {
            complete: true,
            exception: false,
            row,
            group,
            level: 0,
            deleted: false,
            vid,
            value: if self.file.is_none() {
                Some(value)
            } else {
                None
            },
            links: Vec::new(),
        });
        state.by_vid.insert(vid, id);
        state.groups[group].members.push(id);
        if let Some(file) = &self.file {
            file.mark_node_linked(vid)?;
        }
        state.rows.insert(row, id);
        Ok(())
    }
    pub(crate) fn insert(&self, row: RowId, value: VectorValue) -> Result<(), QueryError> {
        codec::validate_internal(&value)?;
        if self.metric == Metric::Cosine && super::distance::typed_is_zero(&value) {
            return Err(codec::vector_err("COSINE indexes reject zero vectors"));
        }
        if value.datatype != self.datatype || value.dimension != self.dimension {
            return Err(codec::vector_err("native HNSW datatype/dimension mismatch"));
        }
        let mut state = self.state.write();
        state.cursor_epoch = state.cursor_epoch.wrapping_add(1);
        state.csr = None;
        state.query_cache = None;
        if let Some(&old) = state.rows.get(&row) {
            self.delete_locked(&mut state, old)?;
        }
        let hash = self.coordinate_hash(&state, &value);
        let mut matching = if self.quantizer().is_some() {
            None
        } else {
            state.group_heads.get(&hash).copied()
        };
        while let Some(group) = matching {
            if self.coordinate_equal(&state, state.groups[group].representative, &value)? {
                return self.insert_member(&mut state, group, row, value);
            }
            matching = state.groups[group].next_collision;
        }
        let group = state.groups.len();
        let id = state.nodes.len();
        let level = hnsw_core::random_level(
            id as u64,
            1.0 / (self.m as f64).ln(),
            super::hnsw_paged::VEC_MAX_LAYER,
        );
        let bytes = 704
            + if self.file.is_some() {
                0
            } else {
                self.quantizer().map_or(value.len(), |q| q.record_len())
                    + (level + 1) * (self.m * 2 * 8 + 24)
            };
        state.charge.try_grow_recoverable(bytes)?;
        state
            .nodes
            .try_reserve(1)
            .map_err(|_| codec::vector_err("native HNSW node allocation failed"))?;
        let prepared = self.quantizer().map(|q| q.prepare(&value)).transpose()?;
        let mut entry = state.entry;
        if let Some(mut current) = entry {
            for layer in ((level + 1)..=state.nodes[current].level).rev() {
                current = self.greedy(&state, &value, current, layer, prepared.as_ref())?;
            }
            entry = Some(current);
        }
        let encoded = if let Some(quantizer) = self.quantizer() {
            Some(quantizer.store(&value, self.file.as_ref())?)
        } else if self.quantization_requested {
            Some(super::quantization::store_untrained(
                &value,
                self.file.as_ref(),
            )?)
        } else {
            None
        };
        let payload = encoded.as_ref().unwrap_or(&value);
        if self.file.is_none() && self.quantizer().is_some() {
            state.charge.try_grow_recoverable(
                payload
                    .len()
                    .saturating_sub(self.quantizer().unwrap().record_len()),
            )?;
        }
        // Reserve group ownership before persisting or publishing a node.
        #[cfg(test)]
        if self.group_allocation_failure.swap(false, Ordering::Relaxed) {
            return Err(crate::error::catalog::ER_OUTOFMEMORY
                .error("injected HNSW group allocation failure"));
        }
        state
            .groups
            .try_reserve(1)
            .map_err(|_| codec::vector_err("native HNSW group allocation failed"))?;
        let mut members = Vec::new();
        members
            .try_reserve(1)
            .map_err(|_| codec::vector_err("native HNSW posting allocation failed"))?;
        members.push(id);
        let vid = if let Some(file) = &self.file {
            file.append_native_node(0, row, level, &payload.payload, group as u64)?
        } else {
            id as u64
        };
        #[cfg(test)]
        if let Some(file) = &self.file {
            file.crash_point_for_test(5)?;
        }
        let stored = if self.file.is_some() {
            None
        } else {
            Some(payload.clone())
        };
        if self.quantizer().is_some() && payload.payload.first() == Some(&1) {
            state.exceptions += 1;
            if state.nodes.len() >= self.quantizer().unwrap().trained_rows() {
                state.incremental_exceptions += 1;
            }
        }
        state.nodes.push(Node {
            complete: true,
            exception: self.quantizer().is_some() && payload.payload.first() == Some(&1),
            row,
            group,
            level,
            deleted: false,
            vid,
            value: stored,
            links: if self.file.is_none() {
                vec![Vec::new(); level + 1]
            } else {
                Vec::new()
            },
        });
        let next_collision = state.group_heads.insert(hash, group);
        state.groups.push(NavigationGroup {
            representative: id,
            members,
            next_collision,
        });
        state.by_vid.insert(vid, id);
        if let Some(mut current) = entry {
            let top = level.min(state.nodes[current].level);
            for layer in (0..=top).rev() {
                let candidates = self.layer(
                    &state,
                    &value,
                    &[current],
                    self.ef_construction,
                    layer,
                    prepared.as_ref(),
                )?;
                let capacity = if layer == 0 { self.m * 2 } else { self.m };
                let chosen = self.select(&state, &candidates, capacity)?;
                self.set_links(&mut state, id, layer, chosen.clone())?;
                for neighbor in chosen {
                    let mut links = self.links(&state, neighbor, layer)?;
                    if !links.contains(&id) {
                        links.push(id);
                    }
                    if links.len() > capacity {
                        let (center, center_query) = self.node_probe(&state, neighbor)?;
                        let exact = self.prepare_exact_probe(&center);
                        let mut scores = links
                            .iter()
                            .map(|&id| {
                                Ok(Scored {
                                    dist: self.navigation_score(
                                        &state,
                                        id,
                                        &center,
                                        center_query.as_ref(),
                                        exact.as_ref().map(|probe| &probe.distance),
                                    )?,
                                    id,
                                })
                            })
                            .collect::<Result<Vec<_>, QueryError>>()?;
                        scores.sort_unstable();
                        links = self.select(&state, &scores, capacity)?;
                    }
                    self.set_links(&mut state, neighbor, layer, links)?;
                }
                if let Some(best) = candidates.first() {
                    current = best.id;
                }
            }
        }
        if state.entry.is_none_or(|old| level > state.nodes[old].level) {
            state.entry = Some(id);
            if let Some(file) = &self.file {
                file.set_entry(0, vid, level as u32)?;
            }
        }
        if let Some(file) = &self.file {
            file.mark_node_linked(vid)?;
        }
        state.rows.insert(row, id);
        if let Some(q) = self.quantizer() {
            let exceptions = state.incremental_exceptions;
            let limit = 64usize.max(state.rows.len().div_ceil(20));
            if (matches!(q.name(), "sq8" | "sq4") && exceptions >= limit)
                || (matches!(q.name(), "pq" | "bq")
                    && state.nodes.len() >= q.trained_rows() + 256usize.max(q.trained_rows() / 4))
            {
                self.retrain.store(true, Ordering::Release);
            }
        }
        Ok(())
    }
    fn delete_locked(&self, state: &mut State, id: usize) -> Result<(), QueryError> {
        if state.nodes[id].deleted {
            return Ok(());
        }
        state.query_cache = None;
        if let Some(file) = &self.file {
            file.set_tombstone(0, state.nodes[id].vid, true)?;
        }
        if state.nodes[id].exception {
            state.exceptions = state.exceptions.saturating_sub(1);
        }
        state.nodes[id].deleted = true;
        state.rows.remove(&state.nodes[id].row);
        Ok(())
    }
    pub(crate) fn delete(&self, row: RowId) -> Result<u32, QueryError> {
        let mut state = self.state.write();
        state.cursor_epoch = state.cursor_epoch.wrapping_add(1);
        let Some(&id) = state.rows.get(&row) else {
            return Ok(0);
        };
        self.delete_locked(&mut state, id)?;
        Ok(1)
    }
    pub(crate) fn has_row(&self, row: RowId) -> bool {
        self.state.read().rows.contains_key(&row)
    }
    pub(crate) fn advance_cursor(
        &self,
        cursor: &mut super::cursor::VectorSearchCursor,
        effort: usize,
    ) -> Result<bool, QueryError> {
        if !cursor.initialized {
            self.prepare_navigation()?;
            cursor.prepared = self
                .quantizer()
                .map(|q| q.prepare(&cursor.query))
                .transpose()?;
            if let Some(prepared) = &cursor.prepared {
                cursor
                    .hnsw
                    .charge
                    .try_grow_recoverable(prepared.allocated_bytes())?;
            }
            cursor.native_prepared =
                PreparedNativeDistance::try_new(&cursor.query, self.datatype, self.metric);
            if let Some(prepared) = &cursor.native_prepared {
                cursor
                    .hnsw
                    .charge
                    .try_grow_recoverable(prepared.allocated_bytes())?;
            }
        }
        let state = self.state.read();
        if cursor.initialized && cursor.epoch != state.cursor_epoch {
            return Ok(false);
        }
        if effort >= state.groups.len()
            && state.groups.len() > super::cursor::EXHAUSTIVE_HNSW_CURSOR_LIMIT
        {
            return Ok(false);
        }
        let score_node = |id| {
            self.navigation_score(
                &state,
                id,
                &cursor.query,
                cursor.prepared.as_ref(),
                cursor.native_prepared.as_ref(),
            )
        };
        if !cursor.initialized {
            cursor.epoch = state.cursor_epoch;
            cursor.initialized = true;
            if let Some(mut entry) = state.entry {
                for level in (1..=state.nodes[entry].level).rev() {
                    entry = self.greedy(
                        &state,
                        &cursor.query,
                        entry,
                        level,
                        cursor.prepared.as_ref(),
                    )?;
                }
                let rows = state.groups[state.nodes[entry].group]
                    .members
                    .iter()
                    .filter_map(|&id| (!state.nodes[id].deleted).then_some(state.nodes[id].row));
                cursor.hnsw.discover(
                    entry as u64,
                    score_node(entry)?,
                    rows,
                    cursor.sid,
                    cursor.selection.as_deref(),
                )?;
                cursor.work.distances += 1;
            }
        }
        if effort >= state.groups.len() {
            let end = cursor
                .scan_position
                .saturating_add(1024)
                .min(state.groups.len());
            for group in &state.groups[cursor.scan_position..end] {
                let id = group.representative;
                if cursor.hnsw.visited.contains(&(id as u64)) {
                    continue;
                }
                let rows = group
                    .members
                    .iter()
                    .filter_map(|&i| (!state.nodes[i].deleted).then_some(state.nodes[i].row));
                cursor.hnsw.discover(
                    id as u64,
                    score_node(id)?,
                    rows,
                    cursor.sid,
                    cursor.selection.as_deref(),
                )?;
                cursor.work.distances += 1;
                cursor.work.visited += 1;
                crate::engine::cancel::check_cancelled()?;
            }
            cursor.scan_position = end;
            if end < state.groups.len() {
                cursor.resume_work = true;
                return Ok(true);
            }
            cursor.hnsw.frontier.clear();
            cursor.hnsw.expanded = state.groups.len();
            return Ok(true);
        }
        let end = cursor.hnsw.expanded.saturating_add(1024).min(effort);
        while cursor.hnsw.expanded < end {
            crate::engine::cancel::check_cancelled()?;
            let Some(Reverse(candidate)) = cursor.hnsw.frontier.pop() else {
                break;
            };
            cursor.hnsw.expanded += 1;
            cursor.work.visited += 1;
            let id = candidate.id as usize;
            let neighbors: Vec<_> = if let Some(csr) = &state.csr {
                csr.neighbors(id).collect()
            } else {
                state.nodes[id].links.first().cloned().unwrap_or_default()
            };
            for neighbor in neighbors {
                let neighbor = state.groups[state.nodes[neighbor].group].representative;
                if cursor.hnsw.visited.contains(&(neighbor as u64)) {
                    continue;
                }
                let distance = score_node(neighbor)?;
                cursor.work.distances += 1;
                let rows = state.groups[state.nodes[neighbor].group]
                    .members
                    .iter()
                    .filter_map(|&i| (!state.nodes[i].deleted).then_some(state.nodes[i].row));
                cursor.hnsw.discover(
                    neighbor as u64,
                    distance,
                    rows,
                    cursor.sid,
                    cursor.selection.as_deref(),
                )?;
            }
        }
        cursor.resume_work = cursor.hnsw.expanded < effort && !cursor.hnsw.frontier.is_empty();
        Ok(true)
    }
    pub(crate) fn search(
        &self,
        query: &VectorValue,
        request: VectorSearchRequest,
    ) -> Result<VectorSearchResult, QueryError> {
        if !self.is_valid() {
            return Err(crate::storage::error(
                crate::error::catalog::ER_GET_ERRNO,
                "native HNSW requires quantizer training or rebuild",
            ));
        }
        self.prepare_navigation()?;
        let state = self.state.read();
        let Some(mut entry) = state.entry else {
            return Ok(VectorSearchResult {
                exhausted: true,
                ..Default::default()
            });
        };
        let super::VectorSearchEffort::Hnsw { ef } = request.effort else {
            return Err(codec::vector_err("invalid native HNSW search effort"));
        };
        let ef = ef
            .max(request.rerank_limit)
            .max(request.candidate_limit)
            .min(state.groups.len());
        let _scratch = ControlledMemoryCharge::try_new_recoverable(
            ControlledMemoryCategory::StorageScratch,
            ef.saturating_mul(128)
                .saturating_add(self.dimension as usize * 4 + 12)
                .saturating_add(
                    request
                        .candidate_limit
                        .min(state.rows.len())
                        .saturating_mul(std::mem::size_of::<(RowId, f64)>()),
                ),
        )?;
        // Cache graph candidates only. The executor still checks heap/MVCC
        // visibility and exact native distances on every statement. Holding
        // the state read lock pairs cache lifetime with DML invalidation.
        let limit = request.candidate_limit.min(state.rows.len());
        let cache_key = state
            .query_cache
            .as_ref()
            .filter(|cache| cache.cache.enabled())
            .map(|_| query.encode());
        if let (Some(cache), Some(key)) = (&state.query_cache, &cache_key) {
            if let Some(candidates) = cache.cache.get_bytes(key, limit, ef) {
                return Ok(VectorSearchResult {
                    candidates,
                    exact_order: self.quantizer().is_none(),
                    exhausted: ef >= state.groups.len(),
                });
            }
        }
        let _compute = if limit <= NATIVE_MEMO_MAX_CANDIDATES {
            match (&state.query_cache, &cache_key) {
                (Some(cache), Some(key)) => {
                    let slot = super::hnsw_paged::QueryNavCache::hash_bytes(key, limit, ef)
                        as usize
                        % NATIVE_MEMO_GATES;
                    Some(cache.gates[slot].lock())
                }
                _ => None,
            }
        } else {
            None
        };
        if _compute.is_some() {
            if let (Some(cache), Some(key)) = (&state.query_cache, &cache_key) {
                if let Some(candidates) = cache.cache.get_bytes(key, limit, ef) {
                    return Ok(VectorSearchResult {
                        candidates,
                        exact_order: self.quantizer().is_none(),
                        exhausted: ef >= state.groups.len(),
                    });
                }
            }
        }
        let query_code = self
            .quantizer()
            .map(|q| {
                q.prepare_navigation(
                    query,
                    state.csr.as_ref().is_some_and(|csr| csr.payloads.is_some()),
                )
            })
            .transpose()?;
        // Full exploration budgets score every navigation group directly.
        // This avoids heap/edge traversal overhead and covers components that
        // heuristic neighbor pruning may disconnect after incremental writes.
        let scan_all = ef >= state.groups.len();
        if !scan_all {
            for layer in (1..=state.nodes[entry].level).rev() {
                entry = self.greedy(&state, query, entry, layer, query_code.as_ref())?;
            }
        }
        let exact = scan_all.then(|| self.prepare_exact_probe(query)).flatten();
        // A dense level-0 adjacency lets this traversal retain one mapping
        // guard, avoiding a contended shared-lock operation for every score.
        // Upper-layer traversal stays outside this guard, so it never takes
        // a recursive mapping read while a writer is waiting.
        let mapped = if state.csr.as_ref().is_some_and(|csr| csr.payloads.is_none()) {
            if let (Some(file), Some(quant)) = (&self.file, self.quantizer()) {
                file.with_navigation_mapping(|view| {
                    view.refresh_prefetch();
                    let score_node = |id: usize| {
                        quant.navigation_score_payload(
                            view.native_payload(state.nodes[id].vid)?,
                            self.file.as_ref(),
                            query,
                            query_code.as_ref(),
                        )
                    };
                    if scan_all {
                        return Self::all_group_scores(&state, score_node);
                    }
                    self.layer_scored(
                        &state,
                        &[entry],
                        ef,
                        0,
                        self.explore_query_ties(query),
                        score_node,
                        |ids| {
                            let rows = [
                                view.native_payload(state.nodes[ids[0]].vid)?,
                                view.native_payload(state.nodes[ids[1]].vid)?,
                                view.native_payload(state.nodes[ids[2]].vid)?,
                                view.native_payload(state.nodes[ids[3]].vid)?,
                            ];
                            quant.navigation_scores4(
                                rows,
                                self.file.as_ref(),
                                query,
                                query_code.as_ref(),
                            )
                        },
                        |ids| {
                            for &id in ids {
                                view.prefetch_record(state.nodes[id].vid);
                            }
                        },
                    )
                })
            } else {
                None
            }
        } else {
            None
        };
        let pool = match mapped {
            Some(result) => result?,
            None if scan_all => Self::all_group_scores(&state, |id| {
                self.navigation_score(
                    &state,
                    id,
                    query,
                    query_code.as_ref(),
                    exact.as_ref().map(|probe| &probe.distance),
                )
            })?,
            None => self.layer(&state, query, &[entry], ef, 0, query_code.as_ref())?,
        };
        let exhausted = ef >= state.groups.len();
        let mut candidates = Vec::new();
        candidates
            .try_reserve(limit)
            .map_err(|_| codec::vector_err("native HNSW candidate allocation failed"))?;
        'groups: for score in pool {
            let group = &state.groups[state.nodes[score.id].group];
            for &member in &group.members {
                if !state.nodes[member].deleted {
                    if candidates.len() == limit {
                        break 'groups;
                    }
                    candidates.push((state.nodes[member].row, score.dist));
                }
            }
        }
        if let (Some(cache), Some(key)) = (&state.query_cache, &cache_key) {
            cache.cache.insert_bytes(key, limit, ef, &candidates);
        }
        Ok(VectorSearchResult {
            candidates,
            exact_order: self.quantizer().is_none(),
            exhausted,
        })
    }
}

#[cfg(test)]
mod duplicate_regressions {
    use super::*;

    #[test]
    fn compact_edge_ids_preserve_order_at_every_width_and_pair_boundary() {
        for nodes in [
            1usize,
            255,
            65_536,
            65_537,
            1_048_576,
            1_048_577,
            16_777_216,
            16_777_217,
            u32::MAX as usize,
        ] {
            for compact in [false, true] {
                let values: Vec<_> = [0, nodes - 1, nodes / 2]
                    .into_iter()
                    .chain((0..128usize).map(|i| (i.wrapping_mul(1_000_003) ^ (i << 16)) % nodes))
                    .collect();
                let mut edges = NativeEdges::new(values.len(), nodes, compact).unwrap();
                for (i, &value) in values.iter().enumerate() {
                    edges.push(value).unwrap();
                    for j in 0..=i {
                        assert_eq!(edges.get(j), values[j], "nodes={nodes} index={j}");
                    }
                }
                assert!(edges.push(0).is_err());
                assert!(edges.allocated_bytes() <= values.len() * 4 + 8);
            }
        }
        assert!(NativeEdges::bytes_for(usize::MAX, 1 << 20).is_none());
        let mut edges = NativeEdges::new(2, 65_537, true).unwrap();
        assert!(edges.push(65_537).is_err());
        edges.push(65_536).unwrap();
        edges.push(1).unwrap();
        assert_eq!(edges.get(0), 65_536);
        assert_eq!(edges.get(1), 1);
    }

    #[test]
    fn audit_20261207_group_allocation_failure_keeps_graph_reusable() {
        let graph = NativeHnsw::new(VectorDataType::Float32, 2, Metric::L2, 4, 16, None).unwrap();
        let row = RowId {
            page_id: 1,
            slot_id: 0,
        };
        let value = codec::parse_text("[1,2]").unwrap();
        graph
            .group_allocation_failure
            .store(true, Ordering::Relaxed);
        let err = graph.insert(row, value.clone()).unwrap_err();
        assert!(err.is(crate::error::catalog::ER_OUTOFMEMORY));
        {
            let state = graph.state.read();
            assert!(state.nodes.is_empty(), "failed allocation published a node");
            assert!(state.groups.is_empty());
            assert!(state.rows.is_empty());
            assert!(state.by_vid.is_empty());
            assert!(state.entry.is_none());
        }
        graph.insert(row, value.clone()).unwrap();
        graph.prepare_csr().unwrap();
        let request = VectorSearchRequest {
            candidate_limit: 1,
            rerank_limit: 1,
            effort: super::super::VectorSearchEffort::Hnsw { ef: 16 },
        };
        assert_eq!(graph.search(&value, request).unwrap().candidates[0].0, row);
    }

    #[test]
    fn optional_csr_pressure_releases_its_charge_and_preserves_paged_fallback() {
        let graph = NativeHnsw::new(VectorDataType::Float32, 2, Metric::L2, 4, 16, None).unwrap();
        let value = codec::parse_text("[1,2]").unwrap();
        graph
            .insert(
                RowId {
                    page_id: 1,
                    slot_id: 0,
                },
                value.clone(),
            )
            .unwrap();
        let before = crate::engine::executor::mem_budget::controlled_memory_snapshot().0;
        *graph.csr_build_failure.lock() = Some(crate::storage::error(
            crate::error::catalog::ER_OUTOFMEMORY,
            "injected CSR page-read pressure",
        ));
        graph.prepare_csr().unwrap();
        assert!(graph.state.read().csr.is_none());
        assert!(
            graph.csr_build_failure.lock().is_none(),
            "failure must occur after cache admission"
        );
        assert_eq!(
            crate::engine::executor::mem_budget::controlled_memory_snapshot().0,
            before
        );
        let request = VectorSearchRequest {
            candidate_limit: 1,
            rerank_limit: 1,
            effort: super::super::VectorSearchEffort::Hnsw { ef: 16 },
        };
        assert_eq!(
            graph.search(&value, request).unwrap().candidates[0].0,
            RowId {
                page_id: 1,
                slot_id: 0
            }
        );
        for spec in [
            crate::error::catalog::ER_QUERY_INTERRUPTED,
            crate::error::catalog::ER_GET_ERRNO,
        ] {
            *graph.csr_build_failure.lock() =
                Some(crate::storage::error(spec, "injected non-memory failure"));
            assert_eq!(graph.prepare_csr().unwrap_err().code(), spec.code());
            assert!(graph.state.read().csr.is_none());
        }
    }

    #[test]
    fn rebuilt_bulk_coordinate_heads_keep_later_duplicates_in_the_original_group() {
        let graph = NativeHnsw::new(VectorDataType::Int8, 2, Metric::L2, 4, 16, None).unwrap();
        let value = codec::from_build_f32(&[1.0, 2.0], VectorDataType::Int8).unwrap();
        graph
            .insert(
                RowId {
                    page_id: 1,
                    slot_id: 0,
                },
                value.clone(),
            )
            .unwrap();
        {
            let mut state = graph.state.write();
            state.group_heads.clear();
            graph.restore_coordinate_heads(&mut state).unwrap();
        }
        for id in 2..=33 {
            graph
                .insert(
                    RowId {
                        page_id: id,
                        slot_id: 0,
                    },
                    value.clone(),
                )
                .unwrap();
        }
        let state = graph.state.read();
        assert_eq!(state.groups.len(), 1);
        assert_eq!(state.groups[0].members.len(), 33);
    }

    #[test]
    fn pending_quantization_repeated_coordinates_remain_reachable() {
        const ROWS: usize = 1537;
        let values: Vec<_> = (0..ROWS)
            .map(|row| {
                codec::from_f32(
                    &(0..33)
                        .map(|column| ((row * 17 + column * 13) % 97) as f32 - 48.0)
                        .collect::<Vec<_>>(),
                )
            })
            .collect();
        for quantization in [
            crate::storage::vector_config::QuantizationConfig::Sq8,
            crate::storage::vector_config::QuantizationConfig::Sq4,
        ] {
            let mut graph =
                NativeHnsw::new(VectorDataType::Float32, 33, Metric::L2, 8, 64, None).unwrap();
            graph.set_quantizer(true, None, 0);
            let row_id = |row: usize| RowId {
                page_id: row as u32 + 1,
                slot_id: 0,
            };
            for (row, value) in values[..128].iter().enumerate() {
                graph.insert(row_id(row), value.clone()).unwrap();
            }
            let mut trainer = super::super::quantization::Trainer::new(
                quantization.clone(),
                VectorDataType::Float32,
                33,
                Metric::L2,
            )
            .unwrap();
            for value in &values[..128] {
                trainer.observe(value).unwrap();
            }
            graph
                .install_pending_model(trainer.finish().unwrap().unwrap(), 1)
                .unwrap();
            for (row, value) in values.iter().enumerate().skip(128) {
                graph.insert(row_id(row), value.clone()).unwrap();
            }
            let request = VectorSearchRequest {
                candidate_limit: ROWS,
                rerank_limit: ROWS,
                effort: super::super::VectorSearchEffort::Hnsw { ef: ROWS },
            };
            let result = graph.search(&values[5], request).unwrap();
            assert_eq!(result.candidates.len(), ROWS, "{quantization:?}");
            assert_eq!(
                result
                    .candidates
                    .iter()
                    .map(|x| x.0)
                    .collect::<HashSet<_>>()
                    .len(),
                ROWS
            );
            graph.delete(row_id(0)).unwrap();
            assert_eq!(
                graph.search(&values[5], request).unwrap().candidates.len(),
                ROWS - 1
            );
            graph.insert(row_id(ROWS), values[0].clone()).unwrap();
            assert_eq!(
                graph.search(&values[5], request).unwrap().candidates.len(),
                ROWS
            );
        }
    }

    #[test]
    fn declined_csr_cache_does_not_wait_for_active_search_readers() {
        struct RestoreCacheBudget(Option<std::ffi::OsString>);
        impl Drop for RestoreCacheBudget {
            fn drop(&mut self) {
                match self.0.take() {
                    Some(value) => std::env::set_var("MYDB_HNSW_QUERY_CACHE_MB", value),
                    None => std::env::remove_var("MYDB_HNSW_QUERY_CACHE_MB"),
                }
            }
        }
        let _restore = RestoreCacheBudget(std::env::var_os("MYDB_HNSW_QUERY_CACHE_MB"));
        std::env::set_var("MYDB_HNSW_QUERY_CACHE_MB", "0");
        let graph = NativeHnsw::new(VectorDataType::Float32, 2, Metric::L2, 4, 32, None).unwrap();
        graph
            .insert(
                RowId {
                    page_id: 1,
                    slot_id: 0,
                },
                codec::parse_text("[1,2]").unwrap(),
            )
            .unwrap();
        let reader = graph.state.read();
        let (sender, receiver) = std::sync::mpsc::channel();
        let completed = crate::util::thread_spawn::scope(|scope| {
            let worker = scope.spawn(|| sender.send(graph.prepare_csr()).unwrap());
            let completed = receiver.recv_timeout(std::time::Duration::from_secs(2));
            // Always release and join, including on the failing old path.
            drop(reader);
            worker.join().unwrap();
            completed
        });
        assert!(
            completed.is_ok(),
            "declining an optional cache must not drain readers"
        );
        completed.unwrap().unwrap();
        assert!(graph.state.read().csr.is_none());
    }

    #[test]
    fn resident_payload_navigation_matches_row_scoring_and_invalidates_on_insert() {
        fn assert_same(actual: &[(RowId, f64)], expected: &[(RowId, f64)], metric: Metric) {
            assert_eq!(actual.len(), expected.len());
            for (actual, expected) in actual.iter().zip(expected) {
                assert_eq!(actual.0, expected.0);
                if metric == Metric::Cosine {
                    // Cached reciprocal norms only reorder f64 normalization;
                    // candidate identities and their order must remain exact.
                    assert!((actual.1 - expected.1).abs() <= 1e-12);
                } else {
                    assert_eq!(actual.1, expected.1);
                }
            }
        }
        for metric in [Metric::L2, Metric::Cosine, Metric::Dot] {
            for config in [
                crate::storage::vector_config::QuantizationConfig::Sq4,
                crate::storage::vector_config::QuantizationConfig::Sq8,
            ] {
                let rows: Vec<_> = (0..64)
                    .map(|row| {
                        codec::parse_text(&format!(
                            "[{},1,{},-3,2,{},5]",
                            row + 1,
                            row % 7,
                            row % 13
                        ))
                        .unwrap()
                    })
                    .collect();
                let mut trainer = super::super::quantization::Trainer::new(
                    config,
                    VectorDataType::Float32,
                    7,
                    metric,
                )
                .unwrap();
                for row in &rows {
                    trainer.observe(row).unwrap();
                }
                let mut graph =
                    NativeHnsw::new(VectorDataType::Float32, 7, metric, 4, 32, None).unwrap();
                graph.set_quantizer(true, trainer.finish().unwrap(), 1);
                for (id, row) in rows.iter().enumerate() {
                    graph
                        .insert(
                            RowId {
                                page_id: id as u32,
                                slot_id: 0,
                            },
                            row.clone(),
                        )
                        .unwrap();
                }
                let request = VectorSearchRequest {
                    candidate_limit: 10,
                    rerank_limit: 32,
                    effort: super::super::VectorSearchEffort::Hnsw { ef: 32 },
                };
                let expected: Vec<_> = rows[..8]
                    .iter()
                    .map(|row| graph.search(row, request).unwrap().candidates)
                    .collect();
                graph.prepare_csr().unwrap();
                assert!(graph.state.read().csr.as_ref().unwrap().payloads.is_some());
                graph.state.write().query_cache = None;
                for (row, want) in rows[..8].iter().zip(&expected) {
                    assert_same(
                        &graph.search(row, request).unwrap().candidates,
                        want,
                        metric,
                    );
                }
                let full = VectorSearchRequest {
                    candidate_limit: rows.len(),
                    rerank_limit: rows.len(),
                    effort: super::super::VectorSearchEffort::Hnsw { ef: rows.len() },
                };
                let full_expected = graph.search(&rows[11], full).unwrap().candidates;
                let tmp = tempfile::tempdir_in("/tmp/mydb").unwrap();
                let stride = graph.quantizer().unwrap().record_len();
                let mapped = {
                    let state = graph.state.read();
                    let blocked = tmp.path().join("blocked");
                    std::fs::write(&blocked, b"not a directory").unwrap();
                    assert!(graph
                        .map_compact_payloads(&blocked, &state, stride, stride * state.nodes.len())
                        .unwrap()
                        .is_none());
                    assert!(graph
                        .map_compact_payloads(
                            tmp.path(),
                            &state,
                            stride + 1,
                            (stride + 1) * state.nodes.len()
                        )
                        .is_err());
                    graph
                        .map_compact_payloads(
                            tmp.path(),
                            &state,
                            stride,
                            native_payload_bytes(stride, state.nodes.len()),
                        )
                        .unwrap()
                        .unwrap()
                };
                assert_eq!(
                    (mapped.as_ptr() as usize + NATIVE_PAYLOAD_PREFIX + 9) % 16,
                    0
                );
                {
                    let mut state = graph.state.write();
                    let nodes = state.nodes.len();
                    let csr = state.csr.as_mut().unwrap();
                    let mut packed = NativeEdges::new(csr.edges.len, nodes, true).unwrap();
                    for i in 0..csr.edges.len {
                        packed.push(csr.edges.get(i)).unwrap();
                    }
                    let freed = csr.edges.allocated_bytes() - packed.allocated_bytes();
                    csr._charge.shrink(freed);
                    csr.edges = packed;
                    let mut packed_upper =
                        NativeEdges::new(csr.upper.edges.len, nodes, true).unwrap();
                    for i in 0..csr.upper.edges.len {
                        packed_upper.push(csr.upper.edges.get(i)).unwrap();
                    }
                    csr._charge
                        .shrink(csr.upper.edges.allocated_bytes() - packed_upper.allocated_bytes());
                    csr.upper.edges = packed_upper;
                    if let Some(NativePayloads::Resident(bytes)) = csr.payloads.take() {
                        csr._charge.shrink(bytes.capacity());
                    }
                    csr.payloads = Some(mapped);
                    state.query_cache = None;
                }
                for (row, want) in rows[..8].iter().zip(&expected) {
                    assert_same(
                        &graph.search(row, request).unwrap().candidates,
                        want,
                        metric,
                    );
                }
                assert_eq!(
                    graph.search(&rows[11], full).unwrap().candidates,
                    full_expected
                );
                let deleted = expected[0][0].0;
                graph.delete(deleted).unwrap();
                assert!(!graph
                    .search(&rows[0], request)
                    .unwrap()
                    .candidates
                    .iter()
                    .any(|(row, _)| *row == deleted));
                graph
                    .insert(
                        RowId {
                            page_id: 128,
                            slot_id: 0,
                        },
                        rows[0].clone(),
                    )
                    .unwrap();
                assert!(graph.state.read().csr.is_none());
                let temp_root = crate::storage::naming::system_tmp_dir(tmp.path());
                assert_eq!(
                    std::fs::read_dir(temp_root)
                        .unwrap()
                        .filter(|e| e.as_ref().unwrap().file_type().unwrap().is_dir())
                        .count(),
                    0
                );
                assert!(graph.search(&rows[0], request).is_ok());
            }
        }
    }

    #[test]
    fn native_search_scratch_accounts_bitmap_and_heap_growth() {
        let mut scratch = NativeSearchScratch::new(1_000_000, 1).unwrap();
        for id in [0, 63, 64, 999_999] {
            assert!(scratch.visit(id).unwrap());
            assert!(!scratch.visit(id).unwrap());
        }
        assert!(scratch.visit(1_000_000).is_err());
        for id in 0..256 {
            scratch
                .push(
                    Scored {
                        id,
                        dist: -(id as f64),
                    },
                    16,
                    true,
                )
                .unwrap();
        }
        assert_eq!(scratch.best.len(), 16);
        assert!(
            scratch.charge.bytes()
                >= scratch.visited.capacity() * 8
                    + (scratch.todo.capacity() + scratch.best.capacity())
                        * std::mem::size_of::<Scored<usize>>()
        );
        assert!(scratch.charge.bytes() < 256 * 1024);
    }

    #[test]
    fn result_heap_replacement_preserves_priority_bits_and_ties() {
        for ef in [1usize, 2, 17, 200] {
            let mut scratch = NativeSearchScratch::new(64, ef).unwrap();
            let mut reference = BinaryHeap::with_capacity(ef);
            let mut random = 0x91ab_3456_7123u64;
            for id in 0..2048 {
                random ^= random << 13;
                random ^= random >> 7;
                random ^= random << 17;
                let dist = match id % 17 {
                    0 => -0.,
                    1 => 0.,
                    2 => f64::INFINITY,
                    3 => f64::NEG_INFINITY,
                    4 => f64::from_bits(0x7ff8_0000_0000_1234),
                    _ => (random % 127) as f64 - 63.,
                };
                let score = Scored { dist, id };
                if reference.len() == ef {
                    reference.pop();
                }
                reference.push(score);
                scratch.push(score, ef, true).unwrap();
                let ordered = |heap: &BinaryHeap<Scored<usize>>| {
                    heap.clone()
                        .into_sorted_vec()
                        .into_iter()
                        .map(|s| (s.dist.to_bits(), s.id))
                        .collect::<Vec<_>>()
                };
                assert_eq!(ordered(&scratch.best), ordered(&reference));
            }
        }
    }
    #[test]
    fn native_memo_capacity_stays_within_its_memory_slice() {
        for dimension in [1, 7, 768, 16383, 65532] {
            for limit in [
                1024,
                1024 * 1024,
                256 * 1024 * 1024,
                4 * 1024 * 1024 * 1024usize,
            ] {
                if let Some((entries, bytes)) = native_query_memo_allocation(dimension, limit) {
                    assert!((8..=4096).contains(&entries));
                    assert_eq!(entries % 8, 0);
                    assert!(bytes <= (limit / 16).min(64 * 1024 * 1024));
                }
            }
        }
        assert!(native_query_memo_allocation(usize::MAX, usize::MAX).is_none());
        assert!(native_query_memo_allocation(768, 0).is_none());
    }

    #[test]
    fn native_candidate_memo_invalidates_on_insert_delete_and_separates_domains() {
        let graph = NativeHnsw::new(VectorDataType::Float32, 2, Metric::L2, 4, 64, None).unwrap();
        for id in 0..16 {
            graph
                .insert(
                    RowId {
                        page_id: id,
                        slot_id: 0,
                    },
                    codec::parse_text(&format!("[{},1]", id + 1)).unwrap(),
                )
                .unwrap();
        }
        let query = codec::parse_text("[0,1]").unwrap();
        let request = VectorSearchRequest {
            candidate_limit: 1,
            rerank_limit: 1,
            effort: super::super::VectorSearchEffort::Hnsw { ef: 16 },
        };
        let before = graph.search(&query, request).unwrap().candidates;
        graph.state.write().query_cache = None;
        let barrier = std::sync::Barrier::new(16);
        crate::util::thread_spawn::scope(|scope| {
            let peers: Vec<_> = (0..16)
                .map(|_| {
                    scope.spawn(|| {
                        barrier.wait();
                        graph.search(&query, request).unwrap().candidates
                    })
                })
                .collect();
            for peer in peers {
                assert_eq!(peer.join().unwrap(), before);
            }
        });
        {
            let state = graph.state.read();
            let cache = &state.query_cache.as_ref().unwrap().cache;
            assert_eq!(
                cache.get_bytes(&query.encode(), 1, 16),
                Some(before.clone())
            );
            let other_domain = codec::parse_typed_text("[0,1]", VectorDataType::Float16).unwrap();
            assert!(cache.get_bytes(&other_domain.encode(), 1, 16).is_none());
            assert!(cache.get_bytes(&query.encode(), 2, 16).is_none());
            assert!(cache.get_bytes(&query.encode(), 1, 8).is_none());
        }
        let added = RowId {
            page_id: 99,
            slot_id: 0,
        };
        graph.insert(added, query.clone()).unwrap();
        assert!(graph.state.read().query_cache.is_none());
        assert_eq!(
            graph.search(&query, request).unwrap().candidates[0].0,
            added
        );
        graph.delete(added).unwrap();
        assert!(graph.state.read().query_cache.is_none());
        assert_eq!(graph.search(&query, request).unwrap().candidates, before);
    }

    #[test]
    fn duplicate_rows_remain_reachable_after_representative_delete() {
        for datatype in [
            VectorDataType::Float16,
            VectorDataType::BFloat16,
            VectorDataType::Int8,
            VectorDataType::Binary,
        ] {
            let metrics: &[Metric] = if datatype == VectorDataType::Binary {
                &[Metric::Hamming, Metric::Jaccard]
            } else {
                &[Metric::L2, Metric::Cosine, Metric::Dot]
            };
            for &metric in metrics {
                let value = codec::parse_typed_text("[0,1]", datatype).unwrap();
                let graph = NativeHnsw::new(datatype, 2, metric, 4, 64, None).unwrap();
                for page_id in 0..512 {
                    graph
                        .insert(
                            RowId {
                                page_id,
                                slot_id: 0,
                            },
                            value.clone(),
                        )
                        .unwrap();
                }
                let request = VectorSearchRequest {
                    candidate_limit: 512,
                    rerank_limit: 512,
                    effort: super::super::VectorSearchEffort::Hnsw { ef: 512 },
                };
                assert_eq!(
                    graph.search(&value, request).unwrap().candidates.len(),
                    512,
                    "{datatype}"
                );
                graph
                    .delete(RowId {
                        page_id: 0,
                        slot_id: 0,
                    })
                    .unwrap();
                let signed_zero = codec::parse_typed_text("[-0,1]", datatype).unwrap();
                graph
                    .insert(
                        RowId {
                            page_id: 512,
                            slot_id: 0,
                        },
                        signed_zero,
                    )
                    .unwrap();
                let result = graph.search(&value, request).unwrap();
                assert_eq!(
                    result.candidates.len(),
                    512,
                    "{datatype} after delete/insert"
                );
                assert!(!result.candidates.iter().any(|(row, _)| row.page_id == 0));
                assert_eq!(
                    result
                        .candidates
                        .iter()
                        .map(|(row, _)| *row)
                        .collect::<HashSet<_>>()
                        .len(),
                    512
                );
                for node in &graph.state.read().nodes {
                    assert!(node.links.first().is_none_or(|links| links.len() <= 8));
                }
            }
        }
    }
}
