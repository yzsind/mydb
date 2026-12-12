const ROOT_ROUTING_MIN_READS: u8 = 8;

// A single internal-page slot churns when probes alternate between subtrees.
// Hash only the hint, never the lookup. Collisions retain the pinned descent.
const INTERNAL_ROUTING_SLOTS: usize = 8;

#[derive(Debug, Default)]
struct InternalRoutingSlot {
    page: AtomicU64,
    reads: AtomicU8,
    token: OnceLock<arc_swap::ArcSwapOption<RootRoutingCache>>,
}

/// An immutable, optional internal-node image. The Frame owns the same
/// invalidation token as the IndexFile, but neither owner retains a Frame or
/// a page pin. Clearing `image` releases bytes even if the index keeps its token.
#[derive(Debug)]
struct RootRoutingCache {
    page_id: u64,
    image: arc_swap::ArcSwapOption<RootRoutingImage>,
    references: AtomicU8,
    _memory: crate::engine::executor::mem_budget::ControlledMemoryCharge,
}

#[derive(Debug)]
struct RootRoutingImage {
    bytes: Box<[u8]>,
    integers: Option<IntegerRouting>,
    _memory: crate::engine::executor::mem_budget::ControlledMemoryCharge,
}

#[derive(Debug)]
struct IntegerSeparator {
    key: (i64, i64),
    row: RowId,
    child: u64,
}

/// Decode fixed-width integer separators once per immutable image. The raw
/// bytes remain authoritative for prefixes, mixed types and all other layouts.
#[derive(Debug)]
struct IntegerRouting {
    pair: bool,
    first_child: u64,
    separators: Box<[IntegerSeparator]>,
    _memory: crate::engine::executor::mem_budget::ControlledMemoryCharge,
}

impl IntegerRouting {
    fn try_build(page: &RawInternalRoutePage<'_>) -> Option<Self> {
        use crate::engine::executor::mem_budget::{
            ControlledMemoryCategory, ControlledMemoryCharge,
        };
        let header = &page.header;
        let pair = match header.key_layout {
            KEY_LAYOUT_COMPACT_INT2 => true,
            KEY_LAYOUT_COMPACT_INT_U16 | KEY_LAYOUT_COMPACT_INT_U32 => false,
            _ => return None,
        };
        let bytes = header
            .count
            .checked_mul(std::mem::size_of::<IntegerSeparator>())?;
        let memory = ControlledMemoryCharge::try_new_optional(
            ControlledMemoryCategory::DerivedCache,
            bytes,
        )?;
        let mut separators = Vec::new();
        separators.try_reserve_exact(header.count).ok()?;
        for slot in 0..header.count {
            page.validate_separator_offset(slot).ok()?;
            let mut cursor = header.read_slot_offset(slot);
            let key = header.decode_key_at(&mut cursor).ok()?;
            let key = match key.0.as_slice() {
                [KeyPart::Int(a)] if !pair => (*a, 0),
                [KeyPart::Int(a), KeyPart::Int(b)] if pair => (*a, *b),
                _ => return None,
            };
            page.child_cursor_at(slot, cursor).ok()?;
            let row = decode_row_id_v7_from(header.payload, &mut cursor, 0).ok()?;
            let child = read_u64_checked(header.payload, &mut cursor).ok()?;
            separators.push(IntegerSeparator { key, row, child });
        }
        Some(Self {
            pair,
            first_child: page.first_child,
            separators: separators.into_boxed_slice(),
            _memory: memory,
        })
    }

    #[inline]
    fn route(&self, key: &IndexKey, row: RowId) -> Option<RawIndexPageRoute> {
        let key = match key.0.as_slice() {
            [KeyPart::Int(a)] if !self.pair => (*a, 0),
            [KeyPart::Int(a), KeyPart::Int(b)] if self.pair => (*a, *b),
            _ => return None,
        };
        let child_idx = self
            .separators
            .partition_point(|entry| (entry.key, entry.row) <= (key, row));
        let page_id = if child_idx == 0 {
            self.first_child
        } else {
            self.separators[child_idx - 1].child
        };
        Some(RawIndexPageRoute::Child { page_id, child_idx })
    }
}

impl Frame {
    fn invalidate_root_routing(&self) {
        let mut slot = self.root_routing.lock();
        if let Some(cache) = slot.take() {
            cache.image.store(None);
        }
        self.has_root_routing.store(false, Ordering::Release);
    }

    fn write_bytes(&self) -> std::sync::LockResult<RwLockWriteGuard<'_, RawPageBytes>> {
        let bytes = self.bytes.write()?;
        // Invalidate before exposing writable bytes, including failed raw
        // mutations, physical replay and checksum/materialization boundaries.
        if self.has_root_routing.load(Ordering::Acquire) {
            self.invalidate_root_routing();
        }
        Ok(bytes)
    }

    fn refresh_root_routing_reference(&self) {
        if self.has_root_routing.load(Ordering::Relaxed) {
            let slot = self.root_routing.lock();
            if let Some(cache) = slot.as_ref() {
                let references = cache.references.swap(0, Ordering::Relaxed);
                if references != 0 {
                    self.ref_bit.store(true, Ordering::Relaxed);
                    let usage = self.usage_count.load(Ordering::Relaxed);
                    self.usage_count.fetch_max(
                        usage
                            .saturating_add(references)
                            .min(Self::MAX_NORMAL_USAGE_COUNT),
                        Ordering::Relaxed,
                    );
                }
            }
        }
    }
}

impl IndexFile {
    #[inline]
    fn internal_slot(&self, page: u64) -> &InternalRoutingSlot {
        &self.internal_routing[page as usize % INTERNAL_ROUTING_SLOTS]
    }

    /// Callers hold the tree topology guard through descent and leaf access.
    /// Internal-node snapshots are invalidated before any raw writer proceeds;
    /// leaves always retain the ordinary pin and latch path.
    fn route_cached_root(
        &self,
        page_id: u64,
        key: &IndexKey,
        row_id: RowId,
    ) -> Result<Option<RawIndexPageRoute>, QueryError> {
        self.with_routing_image(page_id, |image| {
            if let Some(route) = image
                .integers
                .as_ref()
                .and_then(|routes| routes.route(key, row_id))
            {
                return Ok(route);
            }
            route_index_page_bytes(&image.bytes, key, row_id)
        })
    }

    fn with_cached_root<T>(
        &self,
        page_id: u64,
        route: impl FnOnce(&[u8]) -> Result<T, QueryError>,
    ) -> Result<Option<T>, QueryError> {
        self.with_routing_image(page_id, |image| route(&image.bytes))
    }

    fn with_routing_image<T>(
        &self,
        page_id: u64,
        route: impl FnOnce(&RootRoutingImage) -> Result<T, QueryError>,
    ) -> Result<Option<T>, QueryError> {
        let routing = if page_id == self.root_page.load(Ordering::Acquire) {
            &self.root_routing
        } else {
            let slot = self.internal_slot(page_id);
            if slot.page.load(Ordering::Relaxed) != page_id {
                return Ok(None);
            }
            &slot.token
        };
        let Some(slot) = routing.get() else {
            return Ok(None);
        };
        let cache = slot.load();
        let Some(cache) = cache.as_ref().filter(|cache| cache.page_id == page_id) else {
            return Ok(None);
        };
        let image = cache.image.load();
        let Some(image) = image.as_ref() else {
            return Ok(None);
        };
        let references = cache.references.load(Ordering::Relaxed);
        if references < Frame::MAX_NORMAL_USAGE_COUNT {
            cache
                .references
                .fetch_max(references + 1, Ordering::Relaxed);
        }
        record_query_buffer_hit();
        self.buffer_pool.shards[self.buffer_pool.shard_index_ref(self.page_key_ref(page_id))]
            .hits
            .add(1);
        route(image).map(Some)
    }

    fn remember_root_routing<P: std::ops::Deref<Target = BufferPool>>(
        &self,
        pinned: &PinnedFrame<P>,
    ) -> Result<(), QueryError> {
        let frame = &pinned.frame;
        if !hashbrown::Equivalent::equivalent(&self.page_key_ref(frame.key.page_id), &frame.key) {
            return Ok(());
        }
        let routing = if frame.key.page_id == self.root_page.load(Ordering::Acquire) {
            let reads = self.root_routing_reads.load(Ordering::Relaxed);
            if reads < ROOT_ROUTING_MIN_READS {
                self.root_routing_reads
                    .fetch_max(reads + 1, Ordering::Relaxed);
                return Ok(());
            }
            &self.root_routing
        } else {
            let slot = self.internal_slot(frame.key.page_id);
            if slot.page.load(Ordering::Relaxed) != frame.key.page_id {
                slot.page.store(frame.key.page_id, Ordering::Relaxed);
                slot.reads.store(1, Ordering::Relaxed);
                return Ok(());
            }
            let reads = slot.reads.load(Ordering::Relaxed);
            if reads < ROOT_ROUTING_MIN_READS {
                slot.reads.fetch_max(reads + 1, Ordering::Relaxed);
                return Ok(());
            }
            &slot.token
        };
        let resident = frame.root_routing.lock().as_ref().cloned();
        if let Some(cache) = resident {
            routing
                .get_or_init(arc_swap::ArcSwapOption::empty)
                .store(Some(cache));
            return Ok(());
        }
        // Drop an obsolete token before admission. A refused cache allocation
        // must leave the authoritative, pinned read completely usable.
        if let Some(slot) = routing.get() {
            slot.store(None);
        }
        use crate::engine::executor::mem_budget::{
            ControlledMemoryCategory, ControlledMemoryCharge, StorageLatchAdmissionScope,
        };
        let _admission = StorageLatchAdmissionScope::enter();
        let metadata_bytes = std::mem::size_of::<RootRoutingCache>()
            .saturating_add(2 * std::mem::size_of::<usize>());
        let Some(metadata) = ControlledMemoryCharge::try_new_optional(
            ControlledMemoryCategory::SystemMetadata,
            metadata_bytes,
        ) else {
            return Ok(());
        };
        let Some(memory) = ControlledMemoryCharge::try_new_optional(
            ControlledMemoryCategory::DerivedCache,
            PAGE_SIZE + std::mem::size_of::<RootRoutingImage>() + 2 * std::mem::size_of::<usize>(),
        ) else {
            return Ok(());
        };
        let cache = pinned.with_index_raw_bytes(|bytes| {
            let mut slot = frame.root_routing.lock();
            if !frame.is_ready() {
                return Ok(None);
            }
            if let Some(cache) = slot.as_ref() {
                return Ok(Some(Arc::clone(cache)));
            }
            let Some(page) = parse_raw_internal_route_page(bytes)? else {
                return Ok(None);
            };
            let image = Arc::new(RootRoutingImage {
                bytes: bytes.into(),
                integers: IntegerRouting::try_build(&page),
                _memory: memory,
            });
            let cache = Arc::new(RootRoutingCache {
                page_id: frame.key.page_id,
                image: arc_swap::ArcSwapOption::new(Some(image)),
                references: AtomicU8::new(0),
                _memory: metadata,
            });
            *slot = Some(Arc::clone(&cache));
            frame.has_root_routing.store(true, Ordering::Release);
            Ok(Some(cache))
        })?;
        // A concurrent discard may clear the payload before publication. The
        // token then remains a miss, never a stale root image or retained page.
        if let Some(cache) = cache {
            routing
                .get_or_init(arc_swap::ArcSwapOption::empty)
                .store(Some(cache));
        }
        Ok(())
    }
}
