#[derive(Debug)]
pub(super) struct CatalogManager {
    row_security: crate::engine::rls::CatalogStore,
    live: RwLock<Catalog>,
    // Serialize logical writers independently of reader-visible memory.
    // A durable publication retains this reservation across I/O, but only
    // takes `admission` and `live` while validating or replacing memory.
    publication: parking_lot::ReentrantMutex<()>,
    admission: crate::util::catalog_admission::CatalogAdmission,
    pending: arc_swap::ArcSwapOption<TableSchema>,
    /// Stable object/storage id -> normalized table key.  This is the small
    /// startup-resident object-header index; child descriptors remain lazy.
    table_keys_by_id: RwLock<HashMap<u64, String>>,
    rebound_tables: parking_lot::RwLock<HashMap<u64, u64>>,
    table_headers: RwLock<HashMap<String, Arc<TableSchema>>>,
    descriptor_cache: Mutex<DescriptorCacheState>,
    dd_rows_by_object: RwLock<HashMap<(u64, u64), Vec<RowId>>>,
    epoch: AtomicU64,
    cache_limit_bytes: AtomicUsize,
    table_id_highwater: AtomicU64,
    sequence_id_highwater: AtomicU64,
    has_foreign_keys: AtomicBool,
    resident_charge: Mutex<crate::engine::executor::mem_budget::ControlledMemoryCharge>,
    id_allocator_lock: Mutex<()>,
    online_pinned_ids: parking_lot::RwLock<HashSet<u64>>,
    ddl_pinned_ids: parking_lot::RwLock<HashMap<u64, usize>>,
}

#[cfg(test)]
mod read_compatible_catalog_tests {
    use super::*;

    #[test]
    fn read_compatible_stale_descriptor_cannot_overwrite_published_definition() {
        for pinned in [false, true] {
            let mut catalog = crate::storage::catalog::empty_catalog();
            let old = Arc::new(TableSchema::system_table(9999, "stale", Vec::new()));
            let key = old.qualified_name();
            catalog.tables.insert(key.clone(), old.clone());
            let manager = CatalogManager::new(catalog).unwrap();
            if pinned {
                manager.online_pinned_ids.write().insert(old.id);
            }
            let mut published = old.as_ref().clone();
            published.bump_schema_version();
            published.comment = "published".into();
            manager
                .write()
                .unwrap()
                .tables
                .insert(key.clone(), Arc::new(published));
            // A lazy DD read started before publication, then finished late.
            manager.install_descriptor(key.clone(), old);
            assert_eq!(
                manager.read().unwrap().tables[&key].comment,
                "published",
                "late descriptor replaced published state; pinned={pinned}"
            );
        }
    }
}

#[derive(Debug, Default)]
struct DescriptorCacheState {
    bytes: usize,
    next_generation: u64,
    entries: HashMap<String, DescriptorCacheEntry>,
    order: VecDeque<(String, u64)>,
    retired: Vec<(
        std::sync::Weak<TableSchema>,
        crate::engine::executor::mem_budget::ControlledMemoryCharge,
    )>,
}

#[derive(Debug)]
struct DescriptorCacheEntry {
    bytes: usize,
    generation: u64,
    weak: std::sync::Weak<TableSchema>,
    charge: crate::engine::executor::mem_budget::ControlledMemoryCharge,
}

impl CatalogManager {
    fn new(mut catalog: Catalog) -> Result<Self, QueryError> {
        let row_security = crate::engine::rls::CatalogStore::new(catalog.tables.values())?;
        let memory_target = crate::engine::executor::mem_budget::memory_target_bytes();
        let default_pct = if memory_target <= 1024 * 1024 * 1024 {
            2
        } else {
            5
        };
        let default_limit = memory_target
            .saturating_mul(default_pct)
            .saturating_div(100)
            .min(4 * 1024 * 1024 * 1024);
        let configured = crate::util::env::var("WB_CATALOG_CACHE_MB")
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .map(|mib| mib.saturating_mul(1024 * 1024))
            .unwrap_or(default_limit);
        let table_keys_by_id = Self::table_key_index(&catalog);
        let rebound_tables = Self::rebound_table_index(&catalog);
        let table_headers: HashMap<String, Arc<TableSchema>> = catalog
            .tables
            .iter()
            .map(|(key, table)| (key.clone(), Self::object_header(table)))
            .collect();
        let table_id_highwater = catalog.next_table_id;
        let sequence_id_highwater = catalog.next_sequence_id;
        let has_foreign_keys = catalog
            .tables
            .values()
            .any(|table| !table.foreign_keys.is_empty());
        // The DD loader necessarily constructs complete descriptors to
        // validate catalog invariants. Keeping all of them in `live` after
        // startup defeats the lazy descriptor cache and doubles them with
        // `table_headers`. Publish only compact headers; `Database::table`
        // reloads a descriptor from DD and installs it into the bounded cache.
        for (key, header) in &table_headers {
            catalog.tables.insert(key.clone(), Arc::clone(header));
        }
        let resident_bytes = Self::catalog_header_bytes(&catalog);
        let resident_charge = crate::engine::executor::mem_budget::ControlledMemoryCharge::try_new(
            crate::engine::executor::mem_budget::ControlledMemoryCategory::SystemMetadata,
            resident_bytes,
        )?;
        Ok(Self {
            publication: parking_lot::ReentrantMutex::new(()),
            admission: crate::util::catalog_admission::CatalogAdmission::default(),
            pending: arc_swap::ArcSwapOption::empty(),
            row_security,
            live: RwLock::new(catalog),
            table_keys_by_id: RwLock::new(table_keys_by_id),
            rebound_tables: parking_lot::RwLock::new(rebound_tables),
            table_headers: RwLock::new(table_headers),
            descriptor_cache: Mutex::new(DescriptorCacheState::default()),
            dd_rows_by_object: RwLock::new(HashMap::new()),
            epoch: AtomicU64::new(1),
            cache_limit_bytes: AtomicUsize::new(configured),
            table_id_highwater: AtomicU64::new(table_id_highwater),
            sequence_id_highwater: AtomicU64::new(sequence_id_highwater),
            has_foreign_keys: AtomicBool::new(has_foreign_keys),
            resident_charge: Mutex::new(resident_charge),
            id_allocator_lock: Mutex::new(()),
            online_pinned_ids: parking_lot::RwLock::new(HashSet::new()),
            ddl_pinned_ids: parking_lot::RwLock::new(HashMap::new()),
        })
    }

    pub(super) fn object_header(table: &TableSchema) -> Arc<TableSchema> {
        let mut header = table.clone();
        // `Vec::clear`/`HashMap::clear` retain their backing allocations. A
        // seven-column descriptor therefore used to leave roughly the whole
        // descriptor resident in both `table_headers` and the live catalog
        // after descriptor-cache eviction. At 100k tables those supposedly
        // "small" headers alone exhausted a 1 GiB managed target. Replace the
        // containers so the lazy header owns zero child capacity.
        header.columns = Vec::new();
        header.primary_key = Vec::new();
        header.pending_primary_key = None;
        header.indexes = Vec::new();
        header.check_constraints = Vec::new();
        if !header.row_security.policies.is_empty() {
            header.row_security = Arc::new(crate::engine::rls::RowSecurity { enabled: header.row_security.enabled, version: header.row_security.version, policies: Vec::new() });
        }
        header.foreign_keys = Vec::new();
        header.fk_referenced_by = Vec::new();
        header.stats = crate::storage::TableStats {
            row_count: table.stats.row_count,
            heap_page_count: table.stats.heap_page_count,
            modified_rows_since_analyze: table.stats.modified_rows_since_analyze,
            analyzed_at_unix_ms: table.stats.analyzed_at_unix_ms,
            analyze_revision: table.stats.analyze_revision,
            last_analyze_live_baseline: table.stats.last_analyze_live_baseline,
            last_analyze_modification_baseline: table.stats.last_analyze_modification_baseline,
            partition_stats: table
                .stats
                .partition_stats
                .iter()
                .map(|(&sid, leaf)| {
                    let mut compact = crate::storage::PartitionStats::empty();
                    compact.row_count = leaf.row_count;
                    compact.heap_page_count = leaf.heap_page_count;
                    compact.modified_rows_since_analyze = leaf.modified_rows_since_analyze;
                    compact.analyzed_at_unix_ms = leaf.analyzed_at_unix_ms;
                    compact.check_ok = leaf.check_ok;
                    (sid, compact)
                })
                .collect(),
            ..crate::storage::TableStats::empty()
        };
        header.row_layouts = Vec::new();
        header.column_name_map = HashMap::default();
        header.column_id_map = HashMap::new();
        header.row_codec = Arc::new(RowCodec::empty());
        Arc::new(header)
    }

    fn descriptor_bytes(table: &TableSchema) -> usize {
        std::mem::size_of::<TableSchema>()
            .saturating_add(table.database.capacity())
            .saturating_add(table.name.capacity())
            .saturating_add(table.engine.capacity())
            .saturating_add(table.charset.capacity())
            .saturating_add(table.collation.capacity())
            .saturating_add(table.comment.capacity())
            .saturating_add(table.columns.capacity().saturating_mul(768))
            .saturating_add(table.indexes.capacity().saturating_mul(1024))
            .saturating_add(table.check_constraints.capacity().saturating_mul(512))
            .saturating_add(table.foreign_keys.capacity().saturating_mul(768))
            .saturating_add(table.row_layouts.capacity().saturating_mul(256))
            .saturating_add(table.stats.allocated_bytes())
            .saturating_add(table.row_security.allocated_bytes())
    }

    fn catalog_header_bytes(catalog: &Catalog) -> usize {
        let mut bytes = std::mem::size_of::<Catalog>();
        for (key, table) in &catalog.tables {
            bytes = bytes
                .saturating_add(key.capacity())
                .saturating_add(96)
                .saturating_add(Self::descriptor_bytes(&Self::object_header(table)));
            for _ in table.storage_ids() {
                bytes = bytes.saturating_add(48 + key.capacity());
            }
        }
        for (name, schema) in &catalog.databases {
            bytes = bytes
                .saturating_add(name.capacity())
                .saturating_add(schema.name.capacity())
                .saturating_add(schema.charset.capacity())
                .saturating_add(schema.collation.capacity())
                .saturating_add(96);
        }
        bytes
    }

    fn table_header_bytes(key: &str, table: &TableSchema) -> usize {
        let id_count = 1usize.saturating_add(table.storage_ids().len());
        key.len()
            .saturating_add(96)
            .saturating_add(Self::descriptor_bytes(&Self::object_header(table)))
            .saturating_add(id_count.saturating_mul(48 + key.len()))
    }

    fn reserve_table_header(&self, key: &str, table: &TableSchema) -> Result<(), QueryError> {
        if self
            .table_headers
            .read()
            .is_ok_and(|headers| headers.contains_key(key))
        {
            return Ok(());
        }
        let bytes = Self::table_header_bytes(key, table);
        let mut charge = self.resident_charge.lock().map_err(|_| {
            error(
                crate::error::catalog::ER_GET_ERRNO,
                "catalog resident charge lock poisoned",
            )
        })?;
        charge.try_grow(bytes)?;
        drop(charge);
        if let Ok(mut headers) = self.table_headers.write() {
            headers
                .entry(key.to_string())
                .or_insert_with(|| Self::object_header(table));
        }
        Ok(())
    }

    fn table_key_index(catalog: &Catalog) -> HashMap<u64, String> {
        let mut keys = HashMap::new();
        for (key, table) in &catalog.tables {
            keys.insert(table.id, key.clone());
            for storage_id in table.storage_ids() {
                keys.insert(storage_id, key.clone());
            }
        }
        keys
    }

    fn rebound_table_index(catalog: &Catalog) -> HashMap<u64, u64> {
        catalog.tables.values().filter(|table| table.object_id != table.id)
            .map(|table| (table.object_id, table.id)).collect()
    }

    fn rebound_table_id(&self, object_id: u64) -> Option<u64> {
        self.rebound_tables.read().get(&object_id).copied()
    }

    fn replace_live(&self, catalog: Catalog) -> Result<(), QueryError> {
        self.row_security.reset(catalog.tables.values())?;
        let _publication = self.publication.lock();
        let _admission = self.admission.write();
        let resident_bytes = Self::catalog_header_bytes(&catalog);
        {
            let mut charge = self.resident_charge.lock().map_err(|_| {
                error(
                    crate::error::catalog::ER_GET_ERRNO,
                    "catalog resident charge lock poisoned",
                )
            })?;
            let charged = charge.bytes();
            if resident_bytes > charged {
                charge.try_grow(resident_bytes - charged)?;
            } else {
                charge.shrink(charged - resident_bytes);
            }
        }
        let keys = Self::table_key_index(&catalog);
        let rebound = Self::rebound_table_index(&catalog);
        let table_id_highwater = catalog.next_table_id;
        let sequence_id_highwater = catalog.next_sequence_id;
        let has_foreign_keys = catalog
            .tables
            .values()
            .any(|table| !table.foreign_keys.is_empty());
        let headers = catalog
            .tables
            .iter()
            .map(|(key, table)| (key.clone(), Self::object_header(table)))
            .collect();
        *self
            .live
            .write()
            .map_err(|_| error(crate::error::catalog::ER_GET_ERRNO, "catalog lock poisoned"))? =
            catalog;
        *self.table_keys_by_id.write().map_err(|_| {
            error(
                crate::error::catalog::ER_GET_ERRNO,
                "catalog id index lock poisoned",
            )
        })? = keys;
        *self.rebound_tables.write() = rebound;
        *self.table_headers.write().map_err(|_| {
            error(
                crate::error::catalog::ER_GET_ERRNO,
                "catalog header lock poisoned",
            )
        })? = headers;
        *self.descriptor_cache.lock().map_err(|_| {
            error(
                crate::error::catalog::ER_GET_ERRNO,
                "catalog descriptor cache lock poisoned",
            )
        })? = DescriptorCacheState::default();
        self.table_id_highwater
            .store(table_id_highwater, Ordering::Release);
        self.sequence_id_highwater
            .store(sequence_id_highwater, Ordering::Release);
        self.has_foreign_keys
            .store(has_foreign_keys, Ordering::Release);
        Ok(())
    }

    fn table_key_by_id(&self, table_id: u64) -> Option<String> {
        self.table_keys_by_id.read().ok()?.get(&table_id).cloned()
    }

    fn dd_object_rows(&self, dd_table_id: u64, object_id: u64) -> Option<Vec<RowId>> {
        self.dd_rows_by_object
            .read()
            .ok()?
            .get(&(dd_table_id, object_id))
            .cloned()
    }

    fn publish_dd_object_rows(&self, updates: Vec<(u64, u64, Option<Vec<RowId>>)>) {
        if let Ok(mut rows) = self.dd_rows_by_object.write() {
            for (dd_table_id, object_id, row_ids) in updates {
                match row_ids {
                    Some(ids) if !ids.is_empty() => {
                        rows.insert((dd_table_id, object_id), ids);
                    }
                    _ => {
                        rows.remove(&(dd_table_id, object_id));
                    }
                }
            }
        }
    }

    fn clear_dd_object_rows(&self) -> Result<(), QueryError> {
        self.dd_rows_by_object.write().map_err(|_| {
            error(crate::error::catalog::ER_GET_ERRNO, "catalog row locator cache lock poisoned")
        })?.clear();
        Ok(())
    }

    fn register_table(&self, key: &str, table: &TableSchema) {
        if !table.foreign_keys.is_empty() {
            self.has_foreign_keys.store(true, Ordering::Release);
        }
        if let Ok(mut keys) = self.table_keys_by_id.write() {
            keys.insert(table.id, key.to_string());
            for storage_id in table.storage_ids() {
                keys.insert(storage_id, key.to_string());
            }
        }
    }

    /// Release the startup-resident header and descriptor accounting only
    /// after the DROP catalog transaction has committed.
    fn forget_dropped_table(&self, key: &str, table: &TableSchema) {
        {
            let mut rebound = self.rebound_tables.write();
            if rebound.get(&table.object_id) == Some(&table.id) {
                rebound.remove(&table.object_id);
            }
        }
        if let Ok(mut headers) = self.table_headers.write() {
            if headers.get(key).is_some_and(|header| header.id == table.id) {
                let header = headers.remove(key).expect("header checked above");
                if let Ok(mut charge) = self.resident_charge.lock() {
                    charge.shrink(Self::table_header_bytes(key, &header));
                }
            }
        }
        if let Ok(mut keys) = self.table_keys_by_id.write() {
            for id in std::iter::once(table.id).chain(table.storage_ids()) {
                if keys.get(&id).is_some_and(|mapped| mapped == key) {
                    keys.remove(&id);
                }
            }
        }
        if let Ok(mut cache) = self.descriptor_cache.lock() {
            let old_entry = cache.entries.get(key).is_some_and(|entry| {
                entry
                    .weak
                    .upgrade()
                    .is_none_or(|descriptor| descriptor.id == table.id)
            });
            if old_entry {
                if let Some(old) = cache.entries.remove(key) {
                    cache.bytes = cache.bytes.saturating_sub(old.bytes);
                    if old.weak.upgrade().is_some() {
                        cache.retired.push((old.weak, old.charge));
                    }
                }
                // The order queue contains generations, so stale entries can
                // be discarded independently of the descriptor's Arc owners.
                cache.order.retain(|(name, _)| name != key);
            }
            cache.retired.retain(|(weak, _)| weak.upgrade().is_some());
        }
    }

    fn may_have_foreign_keys(&self) -> bool {
        self.has_foreign_keys.load(Ordering::Acquire)
    }

    fn descriptor_is_pinned(&self, id: u64) -> bool {
        self.online_pinned_ids.read().contains(&id) || self.ddl_pinned_ids.read().contains_key(&id)
    }

    fn install_descriptor(&self, key: String, table: Arc<TableSchema>) {
        // Cache installation is optional. Never wait behind a durable logical
        // publication while holding cache/header latches or a reactor permit.
        let publication = self.publication.try_lock();
        if publication.is_none()
            && self.pending.load().as_ref().is_none_or(|pending| pending.id == table.id)
        {
            return;
        }
        let bytes = Self::descriptor_bytes(&table);
        let limit = self.cache_limit_bytes();
        let Ok(mut headers) = self.table_headers.write() else {
            return;
        };
        let Ok(mut cache) = self.descriptor_cache.lock() else {
            return;
        };
        // Callers must resolve lazy descriptors outside every `live` guard.
        // This blocking publication preserves cache coherence under ordinary
        // concurrent readers; attempting to use it as an in-place read->write
        // upgrade would self-deadlock because std::sync::RwLock is not
        // upgradeable.
        let Ok(mut catalog) = self.live.write() else {
            return;
        };
        // The reservation is global, but a durable statistics update owns just
        // one descriptor. The live latch serializes this check with the start
        // of a new publication and with the final descriptor swap.
        let pending = self.pending.load();
        let pending_id = pending.as_ref().map(|table| table.id);
        let current = catalog.tables.get(&key);
        if publication.is_none()
            && (pending_id.is_none() || pending_id == Some(table.id) || current.is_none())
        {
            return;
        }
        // A read-compatible DDL can publish while a cold reader decodes the
        // previous DD row outside the catalog latch. That reader may retain
        // its old immutable descriptor, but must never reinstall it over a
        // newer capture/public definition (which would lose index maintenance).
        if current.is_some_and(|current| {
            current.id != table.id || current.schema_version > table.schema_version
        }) {
            return;
        }
        self.register_table(&key, &table);
        // Eviction must preserve the committed identity/version, including a
        // TRUNCATE replacing a relation at the same name with a fresh ID.
        if headers.get(&key).is_none_or(|header| {
            header.id != table.id || header.schema_version != table.schema_version
        }) {
            headers.insert(key.clone(), Self::object_header(&table));
        }
        cache.retired.retain(|(weak, _)| weak.upgrade().is_some());
        if let Some(old) = cache.entries.remove(&key) {
            cache.bytes = cache.bytes.saturating_sub(old.bytes);
            if old.weak.upgrade().is_some() {
                cache.retired.push((old.weak, old.charge));
            }
        }
        // Active builds own a separately charged descriptor lease. Never
        // replace their capture definition with a lazy object header.
        if self.descriptor_is_pinned(table.id) {
            catalog.tables.insert(key, table);
            return;
        }
        let mut pending_victim = None;
        while cache.bytes.saturating_add(bytes) > limit {
            let Some((victim_key, generation)) = cache.order.pop_front() else {
                break;
            };
            let Some(entry) = cache.entries.get(&victim_key) else {
                continue;
            };
            if generation != entry.generation {
                continue;
            }
            if let Some(victim) = catalog.tables.get(&victim_key) {
                if pending_id == Some(victim.id) {
                    pending_victim = Some((victim_key, generation));
                    continue;
                }
                if self.descriptor_is_pinned(victim.id) {
                    continue;
                }
            }
            let victim = cache.entries.remove(&victim_key).expect("entry checked");
            cache.bytes = cache.bytes.saturating_sub(victim.bytes);
            if victim.weak.upgrade().is_some() {
                cache.retired.push((victim.weak, victim.charge));
            }
            if let Some(header) = headers.get(&victim_key).cloned() {
                catalog.tables.insert(victim_key, header);
            }
        }
        if let Some(entry) = pending_victim {
            cache.order.push_front(entry);
        }
        if bytes > limit || cache.bytes.saturating_add(bytes) > limit {
            if let Some(header) = headers.get(&key).cloned() {
                catalog.tables.insert(key, header);
            }
            return;
        }
        let Some(charge) =
            crate::engine::executor::mem_budget::ControlledMemoryCharge::try_new_optional(
                crate::engine::executor::mem_budget::ControlledMemoryCategory::SystemMetadata,
                bytes,
            )
        else {
            if let Some(header) = headers.get(&key).cloned() {
                catalog.tables.insert(key, header);
            }
            return;
        };
        cache.next_generation = cache.next_generation.wrapping_add(1).max(1);
        let generation = cache.next_generation;
        cache.entries.insert(
            key.clone(),
            DescriptorCacheEntry {
                bytes,
                generation,
                weak: Arc::downgrade(&table),
                charge,
            },
        );
        cache.order.push_back((key.clone(), generation));
        cache.bytes = cache.bytes.saturating_add(bytes);
        catalog.tables.insert(key, table);
    }

    fn publish_table_deltas(&self, object_ids: &[u64]) {
        let known_keys = self
            .table_keys_by_id
            .read()
            .map(|keys| {
                object_ids
                    .iter()
                    .map(|object_id| (*object_id, keys.get(object_id).cloned()))
                    .collect::<HashMap<_, _>>()
            })
            .unwrap_or_default();
        let changes = if let Ok(catalog) = self.live.read() {
            object_ids
                .iter()
                .map(|object_id| {
                    let known_key = known_keys.get(object_id).cloned().flatten();
                    let current = known_key
                        .as_ref()
                        .and_then(|key| catalog.tables.get(key).map(|table| (key.clone(), table)))
                        .filter(|(_, table)| table.id == *object_id)
                        .or_else(|| {
                            catalog
                                .tables
                                .iter()
                                .find(|(_, table)| table.id == *object_id)
                                .map(|(key, table)| (key.clone(), table))
                        });
                    (
                        *object_id,
                        current.map(|(key, table)| (key, Arc::clone(table))),
                    )
                })
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        // Remove the previous physical aliases before installing any new
        // owner. EXCHANGE can reuse another changed object's id, so removing
        // and inserting in one loop makes the result depend on object order.
        let old_aliases = self
            .table_headers
            .read()
            .map(|headers| {
                known_keys
                    .iter()
                    .filter_map(|(id, key)| {
                        let key = key.as_ref()?;
                        let old = headers.get(key).filter(|old| old.id == *id)?;
                        Some((
                            key.clone(),
                            old.object_id,
                            old.id,
                            std::iter::once(old.id)
                                .chain(old.storage_ids())
                                .collect::<Vec<_>>(),
                        ))
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        let descriptors = changes
            .iter()
            .filter_map(|(_, current)| current.clone())
            .collect::<Vec<_>>();
        {
            let mut rebound = self.rebound_tables.write();
            for (_, object_id, id, _) in &old_aliases {
                if rebound.get(object_id) == Some(id) {
                    rebound.remove(object_id);
                }
            }
            for (_, table) in &descriptors {
                if table.object_id != table.id {
                    rebound.insert(table.object_id, table.id);
                }
            }
        }
        if let Ok(mut keys) = self.table_keys_by_id.write() {
            for (key, _, _, aliases) in old_aliases {
                for id in aliases {
                    if keys.get(&id) == Some(&key) {
                        keys.remove(&id);
                    }
                }
            }
            for (object_id, _) in &changes {
                keys.remove(object_id);
            }
            let mut installed = std::collections::BTreeSet::new();
            for (_, current) in changes {
                if let Some((key, table)) = current {
                    if !installed.insert(key.clone()) {
                        continue;
                    }
                    keys.insert(table.id, key.clone());
                    for storage_id in table.storage_ids() {
                        keys.insert(storage_id, key.clone());
                    }
                }
            }
        }
        for (key, table) in descriptors {
            self.install_descriptor(key, table);
        }
        self.publish();
    }

    pub(super) fn try_object_name(&self, table_id: u64) -> Option<(String, String)> {
        let key = self
            .table_keys_by_id
            .try_read()
            .ok()?
            .get(&table_id)?
            .clone();
        let headers = self.table_headers.try_read().ok()?;
        let table = headers.get(&key)?;
        Some((table.database.clone(), table.name.clone()))
    }

    fn read(&self) -> std::sync::LockResult<RwLockReadGuard<'_, Catalog>> {
        self.live.read()
    }

    fn write(&self) -> std::sync::LockResult<CatalogWriteGuard<'_>> {
        let publication = self.publication.lock();
        let admission = self.admission.write();
        let wrap = |live| CatalogWriteGuard {
            live,
            _admission: admission,
            _publication: publication,
        };
        match self.live.write() {
            Ok(live) => Ok(wrap(live)),
            Err(err) => Err(std::sync::PoisonError::new(wrap(err.into_inner()))),
        }
    }

    fn publish(&self) {
        self.epoch.fetch_add(1, Ordering::Release);
    }

    fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::Acquire)
    }

    fn cache_limit_bytes(&self) -> usize {
        self.cache_limit_bytes.load(Ordering::Acquire)
    }

    fn set_cache_limit_bytes(&self, bytes: usize) {
        self.cache_limit_bytes.store(bytes, Ordering::Release);
    }

    fn highwater_target(next_id: u64) -> u64 {
        const BLOCK: u64 = 1024;
        next_id.saturating_add(BLOCK - 1) / BLOCK * BLOCK
    }
}

struct CatalogWriteGuard<'a> {
    live: RwLockWriteGuard<'a, Catalog>,
    _admission: crate::util::catalog_admission::CatalogWritePermit<'a>,
    _publication: parking_lot::ReentrantMutexGuard<'a, ()>,
}

/// Clear the old descriptor before releasing the logical writer reservation.
struct CatalogPendingPublication<'a> {
    catalog: &'a CatalogManager,
    _writer: parking_lot::ReentrantMutexGuard<'a, ()>,
}

impl Drop for CatalogPendingPublication<'_> {
    fn drop(&mut self) {
        self.catalog.pending.store(None);
    }
}

struct StatisticsPublicationMdl<'a>(&'a Database, u64);

impl Drop for StatisticsPublicationMdl<'_> {
    fn drop(&mut self) {
        self.0.release_mdl_owner(self.1);
    }
}

impl std::ops::Deref for CatalogWriteGuard<'_> {
    type Target = Catalog;
    fn deref(&self) -> &Catalog {
        &self.live
    }
}

impl std::ops::DerefMut for CatalogWriteGuard<'_> {
    fn deref_mut(&mut self) -> &mut Catalog {
        &mut self.live
    }
}

/// A primary-key selector for one bounded family of data-dictionary rows.
///
/// The v46 catalog store never rewrites unrelated objects.  Child metadata
/// tables use an object-id prefix; singleton metadata uses its complete
/// primary key.  `All` exists only for fresh-directory bootstrap and the
/// bounded auth catalog families.
#[derive(Debug, Clone)]
enum CatalogRowSelector {
    All,
    PrimaryValues(Vec<Value>),
    PrefixValues(Vec<Value>),
}

impl CatalogRowSelector {
    fn whole_object(&self) -> bool {
        matches!(self, Self::PrimaryValues(v) | Self::PrefixValues(v) if v.len() == 1)
    }

    fn object_id(&self) -> Option<u64> {
        let values = match self {
            Self::PrimaryValues(values) | Self::PrefixValues(values) => values,
            Self::All => return None,
        };
        values.first().and_then(|value| match value {
            Value::UInt(value) => Some(*value),
            Value::Int(value) if *value >= 0 => Some(*value as u64),
            _ => None,
        })
    }
}

#[derive(Debug)]
struct CatalogRowReplacement {
    dd_table_id: u64,
    selector: CatalogRowSelector,
    rows: Vec<Vec<Value>>,
}

/// Transactional incremental catalog writer.
///
/// A transaction owns only the rows for objects named by `replacements`.
/// Heap versions, undo, primary-index maintenance and CommitTxn provide the
/// same crash atomicity as user DML; no generation marker or full catalog
/// snapshot participates in the commit.
struct CatalogTxn<'a> {
    db: &'a Database,
    sequence_changes: Vec<(Arc<SequenceSchema>, Option<Arc<SequenceSchema>>)>,
    sequence_leases: Vec<SequenceValueLease<'a>>,
    replacements: Vec<CatalogRowReplacement>,
    fulltext_retirements: BTreeMap<u64, Vec<RetiredFulltextPrefix>>,
    auto_increment_publications: Vec<(Arc<AutoIncrementState>, u64, u64)>,
    delta_object_ids: Vec<u64>,
    delta_invalidate_all: bool,
    defer_table_publication: bool,
    #[cfg(test)]
    auth_mutation: bool,
    #[cfg(test)]
    ai_mutation: bool,
}

fn auth_json_value<T: serde::Serialize>(value: &T) -> Result<Value, QueryError> {
    serde_json::to_string(value)
        .map(Value::String)
        .map_err(|err| {
            error(
                crate::error::catalog::ER_GET_ERRNO,
                format!("serialize auth DD row: {err}"),
            )
        })
}

impl<'a> CatalogTxn<'a> {
    fn new(db: &'a Database) -> Self {
        Self {
            db,
            sequence_changes: Vec::new(),
            sequence_leases: Vec::new(),
            replacements: Vec::new(),
            fulltext_retirements: BTreeMap::new(),
            auto_increment_publications: Vec::new(),
            delta_object_ids: Vec::new(),
            delta_invalidate_all: false,
            defer_table_publication: false,
            #[cfg(test)]
            auth_mutation: false,
            #[cfg(test)]
            ai_mutation: false,
        }
    }

    #[inline(always)]
    fn mark_ai_catalog(&mut self) {
        #[cfg(test)]
        {
            self.ai_mutation = true;
        }
    }
    fn set_delta(&mut self, mut object_ids: Vec<u64>, invalidate_all: bool) {
        object_ids.sort_unstable();
        object_ids.dedup();
        self.delta_object_ids = object_ids;
        self.delta_invalidate_all = invalidate_all;
    }

    fn replace(&mut self, dd_table_id: u64, selector: CatalogRowSelector, rows: Vec<Vec<Value>>) {
        self.replacements.push(CatalogRowReplacement {
            dd_table_id,
            selector,
            rows,
        });
    }

    fn commit(self) -> Result<(), QueryError> {
        let txn = self.db.begin_txn()?;
        self.commit_in(txn, false)
    }

    fn retire_fulltext_prefix(&mut self, table_id: u64, prefix: RetiredFulltextPrefix) {
        let prefixes = self.fulltext_retirements.entry(table_id).or_default();
        if prefixes.iter().any(|existing| existing.covers(&prefix)) {
            return;
        }
        prefixes.retain(|existing| !prefix.covers(existing));
        prefixes.push(prefix);
    }

    fn commit_ddl(self) -> Result<(), QueryError> {
        let txn = self.db.begin_txn()?;
        self.commit_in(txn, true)
    }

    fn commit_existing(self, txn: TxnView) -> Result<(), QueryError> {
        self.commit_in(txn, true)
    }

    fn commit_in(mut self, txn: TxnView, stage_ddl_binlog: bool) -> Result<(), QueryError> {
        let _rollback = RollbackTxnGuard::<true> {
            db: self.db,
            txn_id: txn.txn_id,
        };
        #[cfg(test)]
        let retires_fulltext = !self.fulltext_retirements.is_empty();
        for (table_id, prefixes) in std::mem::take(&mut self.fulltext_retirements) {
            // Generation zero is outside physical index ownership. The actual
            // writing transaction provides a durable unique identity, so a
            // later DROP cannot overwrite a partially reclaimed older job.
            let intent = DropTableIntent {
                table_id,
                retired_index: Some((txn.txn_id, 0)),
                had_auto_increment: false,
                database: String::new(),
                table_name: String::new(),
                files: Vec::new(),
                vector_files: Vec::new(),
                vector_directories: Vec::new(),
                retired_table_cache: None,
                retired_fulltext: Some(RetiredFulltextCounters {
                    prefixes,
                    resume: None,
                }),
            };
            self.db.add_index_retirement(&mut self, &intent)?;
        }
        if stage_ddl_binlog {
            if let Some((key, value)) = crate::replication::current_ddl_receipt()? {
                self.replace(
                    crate::storage::data_dictionary::DD_DD_PROPERTIES,
                    CatalogRowSelector::PrimaryValues(vec![Value::String(key.clone())]),
                    vec![vec![Value::String(key), Value::String(value)]],
                );
            }
        }
        // Bind new FULLTEXT access to the actual nonempty catalog commit,
        // including builds that reuse an existing corpus. The fence must not
        // refer to an empty/read-only build transaction that can be discarded.
        let mut fulltext_origins = Vec::new();
        for replacement in &mut self.replacements {
            if replacement.dd_table_id != crate::storage::data_dictionary::DD_INDEXES { continue; }
            for row in &mut replacement.rows {
                if !row.get(3).and_then(crate::types::value_str).is_some_and(|kind| kind.eq_ignore_ascii_case("FULLTEXT")) { continue; }
                let encoded = row.get(11).and_then(crate::types::value_str)
                    .ok_or_else(|| fulltext_statistics_error("missing tokenizer at publication"))?;
                let mut meta = serde_json::from_str::<Option<crate::storage::FulltextMeta>>(encoded).map_err(fulltext_statistics_error)?
                    .ok_or_else(|| fulltext_statistics_error("missing corpus at publication"))?;
                if meta.snapshot_origin_txn_id != u64::MAX { continue; }
                meta.snapshot_origin_txn_id = txn.txn_id;
                row[11] = Value::String(serde_json::to_string(&Some(meta)).map_err(fulltext_statistics_error)?);
                let (Some(Value::UInt(table_id)),Some(Value::UInt(index_id))) = (row.first(),row.get(10)) else {
                    return Err(fulltext_statistics_error("invalid publication identity"));
                };
                fulltext_origins.push((*table_id,*index_id));
            }
        }
        if !fulltext_origins.is_empty() {
            let mut catalog = self.db.catalog_write()?;
            for (table_id,index_id) in fulltext_origins {
                let key = self.db.catalog.table_key_by_id(table_id)
                    .ok_or_else(|| fulltext_statistics_error("missing publication owner"))?;
                let table = catalog.tables.get_mut(&key).ok_or_else(|| fulltext_statistics_error("missing publication table"))?;
                if let Some(meta) = Arc::make_mut(table).indexes.iter_mut().find(|index| index.index_id == index_id)
                    .and_then(|index| index.fulltext.as_mut()) {
                    meta.snapshot_origin_txn_id = txn.txn_id;
                }
            }
        }
        // The deferred candidate path reserves its publication before taking
        // the live-catalog latch. Other DDL prepares here, before DD shards,
        // to preserve the policy-publication -> DD-shard lock order.
        let security_publication = if self.defer_table_publication { None } else {
            self.db.prepare_row_security_replacements(&self.replacements)?
        };
        self.replacements
            .sort_by_key(|replacement| replacement.dd_table_id);
        // Independent table descriptors touch disjoint primary-key families
        // in every DD heap. Serialize by stable object id instead of one
        // process-wide latch; multi-object DDL acquires shards in numeric
        // order, so it cannot deadlock. Non-object singleton families (schema,
        // auth/properties) intentionally share shard 0.
        let mut lock_shards = self
            .replacements
            .iter()
            .map(|replacement| {
                replacement
                    .selector
                    .object_id()
                    .or_else(|| {
                        if replacement.dd_table_id
                            != crate::storage::data_dictionary::DD_DDL_RETIREMENTS
                        {
                            return None;
                        }
                        match &replacement.selector {
                            CatalogRowSelector::PrimaryValues(values) => match values.first() {
                                Some(Value::UInt(id)) => Some(*id),
                                _ => None,
                            },
                            _ => None,
                        }
                    })
                    .map(|id| id as usize % CATALOG_DD_COMMIT_SHARDS)
                    .unwrap_or(0)
            })
            .collect::<Vec<_>>();
        lock_shards.sort_unstable();
        lock_shards.dedup();
        if lock_shards.is_empty() {
            lock_shards.push(0);
        }
        // Checkpoint materialization takes this fence before DD shards.
        // Preserve that lock order for AUTO_INCREMENT attribute retirement.
        let _auto_fence = if !self.auto_increment_publications.is_empty()
            || self.replacements.iter().any(|r| {
                r.dd_table_id == crate::storage::data_dictionary::DD_COLUMNS
                    && !r.rows.iter().any(|row| row.get(9) == Some(&Value::Int(1)))
            }) {
            Some(self.db.auto_increment_checkpoint_fence.write())
        } else {
            None
        };
        let mut _dd_commit_guards = Vec::with_capacity(lock_shards.len());
        for shard in lock_shards {
            _dd_commit_guards.push(CATALOG_DD_COMMIT_LOCKS[shard].lock().map_err(|_| {
                error(
                    crate::error::catalog::ER_GET_ERRNO,
                    "catalog DD commit shard lock poisoned",
                )
            })?);
        }
        // Bind a fold/reset to its actual source transaction. Subsequent
        // histogram or DDL rewrites retain the marker and must not replay it.
        let mut generation_changes = HashSet::new();
        let mut population_resets = HashSet::new();
        for replacement in &self.replacements {
            if replacement.dd_table_id != crate::storage::data_dictionary::DD_TABLES {
                continue;
            }
            for row in &replacement.rows {
                let Some(Value::UInt(id)) = row.first() else {
                    continue;
                };
                let old = self.db.catalog_rows_for_selector(
                    replacement.dd_table_id,
                    CatalogRowSelector::PrimaryValues(vec![Value::UInt(*id)]),
                )?;
                if let Some(Value::String(json)) = row.get(18) {
                    let options: crate::storage::schema::TableOptions =
                        serde_json::from_str(json).map_err(|_| crate::storage::stats_codec::corrupt())?;
                    if options.row_generation_txn_id == txn.txn_id {
                        population_resets.insert(*id);
                    }
                }
                if old.first().is_some_and(|old| old.get(19) != row.get(19)) {
                    generation_changes.insert(*id);
                }
            }
        }
        let statistics_with_columns: HashSet<_> = self
            .replacements
            .iter()
            .filter(|r| r.dd_table_id == crate::storage::data_dictionary::DD_COLUMN_STATS)
            .flat_map(|r| r.rows.iter())
            .filter_map(|r| match r.first() {
                Some(Value::UInt(id)) => Some(*id),
                _ => None,
            })
            .collect();
        for replacement in &mut self.replacements {
            if replacement.dd_table_id != crate::storage::data_dictionary::DD_TABLE_STATS {
                continue;
            }
            for row in &mut replacement.rows {
                if row.get(1) != Some(&Value::UInt(0)) {
                    continue;
                }
                let Some(Value::UInt(id)) = row.first() else {
                    return Err(crate::storage::stats_codec::corrupt());
                };
                let id = *id;
                let old = self.db.catalog_rows_for_selector(
                    replacement.dd_table_id,
                    CatalogRowSelector::PrimaryValues(vec![Value::UInt(id), Value::UInt(0)]),
                )?;
                if population_resets.contains(&id) {
                    row[14] = Value::UInt(txn.txn_id);
                    continue;
                }
                if let Some(old) = old.first() {
                    row[13] = if row[9] != old[9] && row[9] != Value::UInt(0) {
                        Value::UInt(txn.txn_id)
                    } else {
                        old[13].clone()
                    };
                    row[14] = if (row[9] == Value::UInt(0) && old[9] != row[9])
                        || (generation_changes.contains(&id)
                            && row[3] == Value::UInt(0)
                            && !statistics_with_columns.contains(&id))
                    {
                        Value::UInt(txn.txn_id)
                    } else {
                        old[14].clone()
                    };
                }
            }
        }
        let mut auto_retirements = Vec::new();
        for replacement in &self.replacements {
            if replacement.dd_table_id != crate::storage::data_dictionary::DD_COLUMNS
                || replacement.rows.iter().any(|row| row.get(9) == Some(&Value::Int(1))) { continue; }
            let Some(id) = replacement.selector.object_id() else { continue; };
            let previous = self.db.catalog_rows_for_selector(replacement.dd_table_id, replacement.selector.clone())?;
            if previous.iter().any(|row| row.get(9) == Some(&Value::Int(1))) { auto_retirements.push(id); }
        }
        for &id in &auto_retirements {
            let disk_version = self.db.read_auto_increment_metadata(id)?.map_or(0, |row| row.0);
            let version = self.db.auto_increment.get(id).map_or(0, |state| state.version.load(Ordering::Acquire))
                .max(disk_version).checked_add(1).ok_or_else(|| error(crate::error::catalog::ER_AUTOINC_READ_FAILED, "AUTO_INCREMENT version overflow"))?;
            self.replace(crate::storage::data_dictionary::DD_TABLE_DYNAMIC_METADATA,
                CatalogRowSelector::PrimaryValues(vec![Value::UInt(id)]),
                vec![vec![Value::UInt(id), Value::UInt(version), Value::UInt(0), Value::UInt(0)]]);
        }
        // DD row mutations are the physical implementation of the enclosing
        // DDL query. They must not appear as a second user binlog transaction;
        // statement replication already records the DDL itself.
        let _suppress_binlog = crate::binlog::SessionSqlLogBinGuard::new(false);
        let mut mutation_rows = 0u64;
        let mut locator_updates = Vec::new();
        let result = (|| -> Result<(), QueryError> {
            // Replicas must pin old descriptors before DD index entries are
            // replaced. After physical row replay, even a pre-commit MVCC
            // read may no longer find an old primary key through the index.
            self.db.append_wal(
                txn.txn_id,
                WalPayload::CatalogDelta {
                    object_ids: self.delta_object_ids.clone(),
                    invalidate_all: self.delta_invalidate_all,
                },
            )?;
            for replacement in &self.replacements {
                let (changed, inserted) =
                    self.db.apply_catalog_row_replacement(txn, replacement)?;
                #[cfg(test)]
                if self.defer_table_publication {
                    let hook = STATS_PUBLICATION_HOOK.with(|slot| slot.borrow_mut().take());
                    if let Some(hook) = hook {
                        hook.pause();
                    }
                }
                mutation_rows = mutation_rows.saturating_add(changed as u64);
                #[cfg(test)]
                if self.defer_table_publication && STATS_CRASH_POINT.with(|p| p.get()) == 1 {
                    self.db.flush_txn_wal_buffer(txn.txn_id, None)?;
                    self.db.flush_dirty_data()?;
                    let lsn = self.db.log.lock().last_lsn();
                    LogManager::sync_durable_to(&self.db.log, lsn)?;
                    std::process::exit(0);
                }
                #[cfg(test)]
                if self.defer_table_publication
                    && STATS_FAIL_AFTER_DD_ROWS.with(|v| v.replace(false))
                {
                    return Err(error(
                        crate::error::catalog::ER_GET_ERRNO,
                        "injected statistics DD row failure",
                    ));
                }
                if let Some(object_id) = replacement.selector.object_id() {
                    locator_updates.push((
                        replacement.dd_table_id,
                        object_id,
                        if replacement.selector.whole_object() {
                            Some(inserted)
                        } else {
                            None
                        },
                    ));
                }
            }
            #[cfg(test)]
            if self.auth_mutation {
                crate::engine::auth::test_faults::hit("after_dd_rows")?;
            }
            #[cfg(test)]
            if retires_fulltext {
                self.db.crash_fulltext_retirement_for_test(txn.txn_id, 1)?;
            }
            #[cfg(test)]
            if self.replacements.iter().any(|replacement| {
                replacement.dd_table_id == crate::storage::data_dictionary::DD_FULLTEXT_COUNTERS
            }) {
                self.db.crash_fulltext_retirement_for_test(txn.txn_id, 3)?;
            }
            #[cfg(test)]
            if self.ai_mutation {
                crate::engine::ai::catalog_faults::hit("after_dd_rows")?;
            }
            #[cfg(test)]
            if stage_ddl_binlog
                && self.replacements.iter().any(|replacement| {
                    replacement.dd_table_id == crate::storage::data_dictionary::DD_RECYCLEBIN
                })
                && std::env::var("WB_RECYCLEBIN_TEST_CRASH").ok().as_deref()
                    == Some("after_dd_rows")
            {
                self.db.flush_txn_wal_buffer(txn.txn_id, None)?;
                self.db.flush_dirty_data()?;
                let lsn = self.db.log.lock().last_lsn();
                LogManager::sync_durable_to(&self.db.log, lsn)?;
                std::process::exit(86);
            }
            if stage_ddl_binlog {
                crate::binlog::stage_current_ddl_transaction(txn.txn_id)?;
            }
            let committed = if self.defer_table_publication {
                let mut token = self
                    .db
                    .commit_txn_deferred_with_vector_maintenance(txn.txn_id, false)?;
                self.db.finish_deferred_commits(&mut [&mut token])
            } else {
                self.db.commit_txn(txn.txn_id).map(|_| ())
            };
            committed.map_err(|err| {
                log_message(&format!(
                    "CatalogTxn commit failed txn_id={} replacements={}: {err}",
                    txn.txn_id,
                    self.replacements.len()
                ));
                err
            })
        })();
        if let Err(err) = result {
            let _ = self.db.rollback_txn(txn.txn_id);
            CATALOG_TXN_ROLLBACKS.fetch_add(1, Ordering::Relaxed);
            return Err(err);
        }
        #[cfg(test)]
        if retires_fulltext {
            self.db.crash_fulltext_retirement_for_test(txn.txn_id, 2)?;
        }
        // The DD counter row and the schema share CommitTxn. Runtime ranges
        // change only after that durable decision, while source DML is still
        // behind the caller's publication barrier. Checkpoint cannot replace
        // this row with an older logged state while the fence is held.
        for (state, version, maximum) in &self.auto_increment_publications {
            let mut logged = state.logged.lock();
            state.max_value.store(*maximum, Ordering::Release);
            state.version.store(*version, Ordering::Release);
            *logged = crate::storage::txn::AutoIncrementLoggedState {
                version: *version,
                max_value: *maximum,
                lsn: 0,
            };
        }
        for id in auto_retirements {
            self.db.auto_increment.forget_table(id);
        }
        CATALOG_MUTATED_ROWS.fetch_add(mutation_rows, Ordering::Relaxed);
        CATALOG_TXN_COMMITS.fetch_add(1, Ordering::Relaxed);
        for (old, new) in &self.sequence_changes {
            match new {
                Some(def) => self.db.sequences.update_def(def.clone()),
                None => self.db.sequences.remove(old.id),
            }
        }
        self.sequence_changes.clear();
        self.db.catalog.publish_dd_object_rows(locator_updates);
        drop(_dd_commit_guards);
        // Reclaiming unreachable internal rows is not schema publication.
        // Preserve prepared DML and dependency caches across every cleanup
        // batch, while retaining normal publication for all defining DDL.
        let retirement_only = self.delta_object_ids.is_empty()
            && !self.delta_invalidate_all
            && !self.replacements.is_empty()
            && self.replacements.iter().all(|replacement| {
                matches!(replacement.dd_table_id,
                    crate::storage::data_dictionary::DD_FULLTEXT_COUNTERS
                        | crate::storage::data_dictionary::DD_DDL_RETIREMENTS)
            });
        if !self.defer_table_publication && !retirement_only {
            self.db.catalog.publish_table_deltas(&self.delta_object_ids);
        }
        if let Some(publication) = security_publication { publication.publish(); }
        Ok(())
    }
}

impl Database {
    pub(crate) fn catalog_admission(&self) -> &crate::util::catalog_admission::CatalogAdmission {
        &self.catalog.admission
    }

    pub(crate) fn set_password_validation_component(
        &self,
        installed: bool,
    ) -> Result<(), QueryError> {
        self.mutate_auth_catalog(|auth| {
            auth.password_validation_component = installed;
            Ok(())
        })
    }

    fn delete_auto_increment_metadata(&self, table_id: u64) -> Result<(), QueryError> {
        use crate::storage::data_dictionary::DD_TABLE_DYNAMIC_METADATA;
        let mut txn = CatalogTxn::new(self);
        txn.replace(
            DD_TABLE_DYNAMIC_METADATA,
            CatalogRowSelector::PrimaryValues(vec![Value::UInt(table_id)]),
            Vec::new(),
        );
        txn.set_delta(Vec::new(), false);
        txn.commit()
    }

    fn persist_auto_increment_checkpoint(
        &self,
        states: &[Arc<AutoIncrementState>],
    ) -> Result<(), QueryError> {
        if states.is_empty() || self.config.durability == DurabilityMode::Memory {
            return Ok(());
        }
        use crate::storage::data_dictionary::DD_TABLE_DYNAMIC_METADATA;
        let mut by_table = BTreeMap::<u64, (u64, u64, u64)>::new();
        for state in states {
            if state.retired.load(Ordering::Acquire) || is_temp_table_id(state.table_id) {
                continue;
            }
            let logged = *state.logged.lock();
            let candidate = (logged.version.max(1), logged.max_value, logged.lsn);
            by_table
                .entry(state.table_id)
                .and_modify(|current| {
                    if candidate.0 > current.0
                        || (candidate.0 == current.0 && candidate.1 > current.1)
                    {
                        *current = candidate;
                    }
                })
                .or_insert(candidate);
        }
        if by_table.is_empty() {
            return Ok(());
        }
        let mut txn = CatalogTxn::new(self);
        for (table_id, (version, max_value, covered_lsn)) in by_table {
            let existing = self.read_auto_increment_metadata(table_id)?;
            let chosen = match existing {
                Some(current) if current.0 > version => current,
                Some(current) if current.0 == version && current.1 > max_value => current,
                Some(current) if current.0 == version && current.1 == max_value => {
                    (version, max_value, current.2.max(covered_lsn))
                }
                _ => (version, max_value, covered_lsn),
            };
            txn.replace(
                DD_TABLE_DYNAMIC_METADATA,
                CatalogRowSelector::PrimaryValues(vec![Value::UInt(table_id)]),
                vec![vec![
                    Value::UInt(table_id),
                    Value::UInt(chosen.0),
                    Value::UInt(chosen.1),
                    Value::UInt(chosen.2),
                ]],
            );
        }
        txn.set_delta(Vec::new(), false);
        txn.commit()
    }

    pub(crate) fn commit_auth_catalog_delta(
        &self,
        before: &crate::engine::auth::AuthCatalog,
        after: &crate::engine::auth::AuthCatalog,
    ) -> Result<(), QueryError> {
        crate::binlog::prepare_auth_ddl_transaction(after)?;
        use crate::storage::data_dictionary::{
            auth_grant_key, auth_restriction_key, auth_role_edge_key, DD_DD_PROPERTIES,
            DD_GRANTS, DD_RESTRICTIONS, DD_ROLE_EDGES, DD_USERS,
        };

        let mut txn = CatalogTxn::new(self);
        txn.set_delta(Vec::new(), true);
        if before.password_validation_component != after.password_validation_component {
            txn.replace(
                DD_DD_PROPERTIES,
                CatalogRowSelector::PrimaryValues(vec![Value::String(
                    "component_validate_password".into(),
                )]),
                vec![vec![
                    Value::String("component_validate_password".into()),
                    Value::String(
                        if after.password_validation_component {
                            "1"
                        } else {
                            "0"
                        }
                        .into(),
                    ),
                ]],
            );
        }
        #[cfg(test)]
        {
            txn.auth_mutation = true;
        }
        for change in before.accounts.diff(&after.accounts) {
            use imbl::ordmap::DiffItem::*;
            let (old, new) = match change {
                Add(_, v) => (None, Some(v)),
                Remove(_, v) => (Some(v), None),
                Update {
                    old: (_, a),
                    new: (_, b),
                } => (Some(a), Some(b)),
            };
            let account = new.or(old).unwrap();
            let rows = new
                .map(|a| {
                    Ok(vec![vec![
                        Value::String(a.key.user.clone()),
                        Value::String(a.key.host.clone()),
                        auth_json_value(a)?,
                    ]])
                })
                .transpose()?
                .unwrap_or_default();
            txn.replace(
                DD_USERS,
                CatalogRowSelector::PrimaryValues(vec![
                    Value::String(account.key.user.clone()),
                    Value::String(account.key.host.clone()),
                ]),
                rows,
            );
        }

        for change in before.api_keys.diff(&after.api_keys) {
            use imbl::ordmap::DiffItem::*;
            let (id, record) = match change {
                Add(id, v) => (id, Some(v)),
                Remove(id, _) => (id, None),
                Update { new: (id, v), .. } => (id, Some(v)),
            };
            let rows = record
                .map(|r| Ok(vec![vec![Value::String(id.clone()), auth_json_value(r)?]]))
                .transpose()?
                .unwrap_or_default();
            txn.replace(
                crate::storage::data_dictionary::DD_API_KEYS,
                CatalogRowSelector::PrimaryValues(vec![Value::String(id.clone())]),
                rows,
            );
        }
        // Ordinals are snapshot-local. Only inspect changed slots, then
        // coalesce by persistent stable key (swap-remove may move a survivor).
        let mut grant_delta = BTreeMap::new();
        for i in after.grants.changed_slots() {
            if let Some(old) = before.grants.get(i) {
                grant_delta
                    .entry(auth_grant_key(old))
                    .or_insert((None, None))
                    .0 = Some(old);
            }
            if let Some(new) = after.grants.get(i) {
                grant_delta
                    .entry(auth_grant_key(new))
                    .or_insert((None, None))
                    .1 = Some(new);
            }
        }
        for (key, (old, new)) in grant_delta {
            if old == new {
                continue;
            }
            let rows = new
                .map(|grant| {
                    Ok(vec![vec![
                        Value::String(key.clone()),
                        auth_json_value(grant)?,
                    ]])
                })
                .transpose()?
                .unwrap_or_default();
            txn.replace(
                DD_GRANTS,
                CatalogRowSelector::PrimaryValues(vec![Value::String(key)]),
                rows,
            );
        }

        let mut edge_delta = BTreeMap::new();
        for (old, new, default) in [
            (&before.role_edges, &after.role_edges, false),
            (&before.default_roles, &after.default_roles, true),
        ] {
            for i in new.changed_slots() {
                if let Some(e) = old.get(i) {
                    edge_delta
                        .entry(auth_role_edge_key(e, default))
                        .or_insert((None, None, default))
                        .0 = Some(e);
                }
                if let Some(e) = new.get(i) {
                    edge_delta
                        .entry(auth_role_edge_key(e, default))
                        .or_insert((None, None, default))
                        .1 = Some(e);
                }
            }
        }
        for (key, (old, new, default)) in edge_delta {
            if old == new {
                continue;
            }
            let rows = new
                .map(|e| {
                    Ok(vec![vec![
                        Value::String(key.clone()),
                        Value::Int(i64::from(default)),
                        auth_json_value(e)?,
                    ]])
                })
                .transpose()?
                .unwrap_or_default();
            txn.replace(
                DD_ROLE_EDGES,
                CatalogRowSelector::PrimaryValues(vec![Value::String(key)]),
                rows,
            );
        }

        let mut restriction_delta = BTreeMap::new();
        for i in after.restrictions.changed_slots() {
            if let Some(r) = before.restrictions.get(i) {
                restriction_delta
                    .entry(auth_restriction_key(r))
                    .or_insert((None, None))
                    .0 = Some(r);
            }
            if let Some(r) = after.restrictions.get(i) {
                restriction_delta
                    .entry(auth_restriction_key(r))
                    .or_insert((None, None))
                    .1 = Some(r);
            }
        }
        for (key, (old, new)) in restriction_delta {
            if old == new {
                continue;
            }
            let rows = new
                .map(|r| Ok(vec![vec![Value::String(key.clone()), auth_json_value(r)?]]))
                .transpose()?
                .unwrap_or_default();
            txn.replace(
                DD_RESTRICTIONS,
                CatalogRowSelector::PrimaryValues(vec![Value::String(key)]),
                rows,
            );
        }

        txn.replace(
            DD_DD_PROPERTIES,
            CatalogRowSelector::PrimaryValues(vec![Value::String("auth_epoch".to_string())]),
            vec![vec![
                Value::String("auth_epoch".to_string()),
                Value::String(after.epoch.to_string()),
            ]],
        );
        // The candidate hashes have already replaced cleartext credentials.
        // Commit the logical binlog event together with the dictionary delta.
        txn.commit_ddl()
    }

    pub(crate) fn count_catalog_index_parts(
        &self,
        table_ids: &HashSet<u64>,
    ) -> Result<u64, QueryError> {
        use crate::storage::data_dictionary::{DD_INDEXES, DD_INDEX_COLUMN_USAGE};
        if table_ids.is_empty() {
            return Ok(0);
        }
        let txns = self.txns_read()?;
        let table_id = |values: &[Value]| {
            values.first().and_then(|value| match value {
                Value::UInt(value) => Some(*value),
                Value::Int(value) if *value >= 0 => Some(*value as u64),
                _ => None,
            })
        };
        let mut building: HashMap<u64, HashSet<String>> = HashMap::new();
        self.with_heap_read(DD_INDEXES, |heap| {
            heap.scan_mvcc_until(|row| {
                if row.header.is_deleted()
                    || matches!(
                        txns.status(row.header.last_txn_id),
                        Some(TxnStatus::Active | TxnStatus::Prepared | TxnStatus::RolledBack)
                    )
                {
                    return Ok(false);
                }
                if row.values.get(7).and_then(crate::types::value_str) == Some("BUILDING") {
                    if let (Some(table), Some(name)) = (
                        table_id(&row.values).filter(|id| table_ids.contains(id)),
                        row.values.get(2).and_then(crate::types::value_str),
                    ) {
                        building.entry(table).or_default().insert(name.to_owned());
                    }
                }
                Ok(false)
            })
        })?;
        let mut count = 0u64;
        self.with_heap_read(DD_INDEX_COLUMN_USAGE, |heap| {
            heap.scan_mvcc_until(|row| {
                if row.header.is_deleted()
                    || matches!(
                        txns.status(row.header.last_txn_id),
                        Some(TxnStatus::Active | TxnStatus::Prepared | TxnStatus::RolledBack)
                    )
                {
                    return Ok(false);
                }
                let table_id = table_id(&row.values);
                let included = matches!(row.values.get(6), Some(Value::Int(1) | Value::UInt(1)));
                let is_building = table_id
                    .and_then(|id| building.get(&id))
                    .is_some_and(|names| {
                        row.values
                            .get(1)
                            .and_then(crate::types::value_str)
                            .is_some_and(|name| names.contains(name))
                    });
                if table_id.is_some_and(|table_id| table_ids.contains(&table_id))
                    && !included
                    && !is_building
                {
                    count = count.saturating_add(1);
                }
                Ok(false)
            })
        })?;
        Ok(count)
    }

    pub fn catalog_cache_mb(&self) -> u64 {
        (self.catalog.cache_limit_bytes() / (1024 * 1024)) as u64
    }

    pub fn set_catalog_cache_mb(&self, value: u64) {
        let bytes = value
            .min((usize::MAX / (1024 * 1024)) as u64)
            .saturating_mul(1024 * 1024) as usize;
        self.catalog.set_cache_limit_bytes(bytes);
    }

    fn ensure_table_id_highwater(&self, next_id: u64) -> Result<(), QueryError> {
        let _guard = self.catalog.id_allocator_lock.lock().map_err(|_| {
            error(
                crate::error::catalog::ER_GET_ERRNO,
                "catalog ID allocator lock poisoned",
            )
        })?;
        let target = CatalogManager::highwater_target(next_id);
        if target <= self.catalog.table_id_highwater.load(Ordering::Acquire) {
            return Ok(());
        }
        use crate::storage::data_dictionary::DD_DD_PROPERTIES;
        let mut txn = CatalogTxn::new(self);
        txn.replace(
            DD_DD_PROPERTIES,
            CatalogRowSelector::PrimaryValues(vec![Value::String("next_table_id".to_string())]),
            vec![vec![
                Value::String("next_table_id".to_string()),
                Value::String(target.to_string()),
            ]],
        );
        txn.set_delta(Vec::new(), false);
        txn.commit()?;
        self.catalog
            .table_id_highwater
            .store(target, Ordering::Release);
        Ok(())
    }

    fn current_next_table_id(&self) -> Result<u64, QueryError> {
        Ok(self.catalog_read()?.next_table_id)
    }

    fn ensure_sequence_id_highwater(&self, next_id: u64) -> Result<(), QueryError> {
        let _guard = self.catalog.id_allocator_lock.lock().map_err(|_| {
            error(
                crate::error::catalog::ER_GET_ERRNO,
                "catalog ID allocator lock poisoned",
            )
        })?;
        let target = CatalogManager::highwater_target(next_id);
        if target <= self.catalog.sequence_id_highwater.load(Ordering::Acquire) {
            return Ok(());
        }
        use crate::storage::data_dictionary::DD_DD_PROPERTIES;
        let mut txn = CatalogTxn::new(self);
        txn.replace(
            DD_DD_PROPERTIES,
            CatalogRowSelector::PrimaryValues(vec![Value::String("next_sequence_id".to_string())]),
            vec![vec![
                Value::String("next_sequence_id".to_string()),
                Value::String(target.to_string()),
            ]],
        );
        txn.set_delta(Vec::new(), false);
        txn.commit()?;
        self.catalog
            .sequence_id_highwater
            .store(target, Ordering::Release);
        Ok(())
    }

    fn current_next_sequence_id(&self) -> Result<u64, QueryError> {
        Ok(self.catalog_read()?.next_sequence_id)
    }

    fn note_catalog_mutation(&self, mutation: CatalogMutation) {
        let _ = self;
        CATALOG_MUTATIONS.with(|mutations| {
            mutations.borrow_mut().insert(mutation);
        });
    }

    fn note_catalog_schema(&self, name: &str) {
        self.note_catalog_mutation(CatalogMutation::Schema(normalize_name(name)));
    }

    // Version-only changes must never serialize a lazy header as a full table.
    fn note_catalog_table_version(&self, table_id: u64, version: u64) {
        self.note_catalog_mutation(CatalogMutation::TableVersion(table_id, version));
        if let Some(key) = self.catalog.table_key_by_id(table_id) {
            // Keep the eviction fallback coherent with the live version.
            if let Ok(mut headers) = self.catalog.table_headers.write() {
                if let Some(header) = headers.get_mut(&key).filter(|t| t.id == table_id) {
                    Arc::make_mut(header).schema_version = version;
                }
            }
            if let Ok(mut catalog) = self.catalog.write() {
                if let Some(table) = catalog.tables.get_mut(&key).filter(|t| t.id == table_id) {
                    Arc::make_mut(table).schema_version = version;
                }
            }
        }
    }

    fn note_catalog_auto_increment(&self, table_id: u64, maximum: u64, reset: bool) {
        CATALOG_MUTATIONS.with(|mutations| {
            let mut mutations = mutations.borrow_mut();
            mutations.retain(
                |m| !matches!(m, CatalogMutation::AutoIncrement(id, _, _) if *id == table_id),
            );
            mutations.insert(CatalogMutation::AutoIncrement(table_id, maximum, reset));
        });
    }

    fn note_catalog_table(&self, table_id: u64) {
        self.note_catalog_mutation(CatalogMutation::Table(table_id));
    }

    fn note_catalog_table_key(&self, key: &str) -> Result<u64, QueryError> {
        let table = self
            .catalog_read()?
            .tables
            .get(key)
            .cloned()
            .ok_or_else(|| {
                error(
                    crate::error::catalog::ER_NO_SUCH_TABLE,
                    format!("catalog table '{key}' disappeared before DD commit"),
                )
            })?;
        self.catalog.register_table(key, &table);
        self.note_catalog_table(table.id);
        Ok(table.id)
    }

    fn register_catalog_table_mapping(&self, key: &str) -> Result<(), QueryError> {
        let table = self
            .catalog_read()?
            .tables
            .get(key)
            .cloned()
            .ok_or_else(|| {
                error(
                    crate::error::catalog::ER_NO_SUCH_TABLE,
                    format!("catalog table '{key}' disappeared before physical prepare"),
                )
            })?;
        self.catalog.reserve_table_header(key, &table)?;
        self.catalog.register_table(key, &table);
        Ok(())
    }

    fn note_catalog_view(&self, schema: &str, name: &str) {
        self.note_catalog_mutation(CatalogMutation::View {
            schema: normalize_name(schema),
            name: normalize_name(name),
        });
    }

    fn note_catalog_routine(&self, schema: &str, kind: &str, name: &str) {
        self.note_catalog_mutation(CatalogMutation::Routine {
            schema: normalize_name(schema),
            kind: kind.to_ascii_uppercase(),
            name: normalize_name(name),
        });
    }

    fn note_catalog_trigger(&self, schema: &str, name: &str) {
        self.note_catalog_mutation(CatalogMutation::Trigger {
            schema: normalize_name(schema),
            name: normalize_name(name),
        });
    }

    fn note_catalog_event(&self, schema: &str, name: &str) {
        self.note_catalog_mutation(CatalogMutation::Event {
            schema: normalize_name(schema),
            name: normalize_name(name),
        });
    }

    fn note_catalog_sequence(&self, sequence_id: u64) {
        self.note_catalog_mutation(CatalogMutation::Sequence(sequence_id));
    }

    fn note_catalog_auth(&self) {
        self.note_catalog_mutation(CatalogMutation::Auth);
    }

    fn take_catalog_mutations() -> Vec<CatalogMutation> {
        CATALOG_MUTATIONS.with(|mutations| mutations.borrow_mut().drain().collect())
    }

    fn build_catalog_txn_incremental(&self) -> Result<Option<CatalogTxn<'_>>, QueryError> {
        use crate::storage::data_dictionary::{
            dd_row_for_event, dd_row_for_routine, dd_row_for_schema, dd_row_for_sequence,
            dd_row_for_trigger, dd_row_for_view, dd_rows_for_auth, dd_rows_for_table,
            DD_CHECK_CONSTRAINTS, DD_ROW_SECURITY_POLICIES, DD_ROW_SECURITY_DEPENDENCIES, DD_COLUMNS, DD_COLUMN_HISTOGRAMS, DD_COLUMN_STATS,
            DD_DD_PROPERTIES, DD_EVENTS, DD_EXTENDED_STATS, DD_FOREIGN_KEYS,
            DD_FOREIGN_KEY_COLUMN_USAGE, DD_GRANTS, DD_INDEXES, DD_INDEX_COLUMN_USAGE,
            DD_INDEX_STATS, DD_RESTRICTIONS, DD_ROLE_EDGES, DD_ROUTINES, DD_SCHEMATA, DD_SEQUENCES,
            DD_TABLES, DD_TABLE_STATS, DD_TRIGGERS, DD_USERS, DD_VIEWS,
        };
        let mut mutations = Self::take_catalog_mutations();
        if mutations.is_empty() {
            return Ok(None);
        }
        let mut txn = CatalogTxn::new(self);
        txn.stage_sequence_dependencies(&mut mutations)?;
        let delta_object_ids = mutations
            .iter()
            .filter_map(|mutation| match mutation {
                CatalogMutation::Table(table_id)
                | CatalogMutation::TableVersion(table_id, _)
                | CatalogMutation::AutoIncrement(table_id, _, _) => Some(*table_id),
                _ => None,
            })
            .collect::<Vec<_>>();
        let delta_invalidate_all = mutations.iter().any(|mutation| {
            !matches!(
                mutation,
                CatalogMutation::Table(_)
                    | CatalogMutation::Recycle(_, _)
                    | CatalogMutation::Retirement(_, _)
                    | CatalogMutation::TableVersion(_, _)
                    | CatalogMutation::SequenceValue(_, _)
                    | CatalogMutation::SequenceRetirement(_, _)
                    | CatalogMutation::AutoIncrement(_, _, _)
            )
        });
        txn.set_delta(delta_object_ids, delta_invalidate_all);
        // Resolve counter state outside the live catalog guard. No counter
        // advance or nontransactional redo is allowed during preparation.
        for mutation in &mutations {
            if let CatalogMutation::AutoIncrement(id, minimum, reset) = mutation {
                let state = self.auto_increment_state(*id, 0)?;
                let version = state
                    .version
                    .load(Ordering::Acquire)
                    .checked_add(1)
                    .ok_or_else(|| {
                        error(
                            crate::error::catalog::ER_AUTOINC_READ_FAILED,
                            "AUTO_INCREMENT version overflow",
                        )
                    })?;
                let maximum = if *reset {
                    *minimum
                } else {
                    state.max_value.load(Ordering::Acquire).max(*minimum)
                };
                txn.replace(
                    crate::storage::data_dictionary::DD_TABLE_DYNAMIC_METADATA,
                    CatalogRowSelector::PrimaryValues(vec![Value::UInt(*id)]),
                    vec![vec![
                        Value::UInt(*id),
                        Value::UInt(version),
                        Value::UInt(maximum),
                        Value::UInt(0),
                    ]],
                );
                txn.auto_increment_publications
                    .push((state, version, maximum));
            }
        }
        let mut versions = BTreeMap::<u64, u64>::new();
        let mut replaced_tables = HashSet::new();
        for mutation in &mutations {
            match mutation {
                CatalogMutation::TableVersion(id, version) => {
                    versions
                        .entry(*id)
                        .and_modify(|v| *v = (*v).max(*version))
                        .or_insert(*version);
                }
                CatalogMutation::Table(id) => {
                    replaced_tables.insert(*id);
                }
                _ => {}
            }
        }
        // Read DD rows outside the live catalog guard. Coalesce deferred bumps,
        // and leave full replacements to the ordinary Table mutation below.
        for (table_id, version) in versions {
            if replaced_tables.contains(&table_id) {
                continue;
            }
            let selector = CatalogRowSelector::PrimaryValues(vec![Value::UInt(table_id)]);
            let mut rows = self.catalog_rows_for_selector(DD_TABLES, selector.clone())?;
            if rows.len() != 1 {
                return Err(error(
                    crate::error::catalog::ER_GET_ERRNO,
                    "version update requires an existing DD table row",
                ));
            }
            let schema = crate::storage::data_dictionary::dd_table_schema(DD_TABLES)
                .expect("compiled DD tables schema");
            rows[0][schema.column_index("schema_version")?] = Value::UInt(version);
            txn.replace(DD_TABLES, selector, rows);
        }
        // Retire scoring families with their defining DDL. MVCC tombstones
        // retain old-snapshot visibility while ordinary purge can reclaim the
        // rows; repeated DROP/CREATE or COPY must not leak live counters.
        let mut old_fulltext = HashMap::<u64, (u64, HashSet<u64>, Vec<u64>)>::new();
        for table_id in &replaced_tables {
            let old = self.catalog_rows_for_selector(DD_TABLES,
                CatalogRowSelector::PrimaryValues(vec![Value::UInt(*table_id)]))?;
            let Some(Value::UInt(generation)) = old.first().and_then(|row| row.get(19)) else { continue; };
            let indexes = self.catalog_rows_for_selector(DD_INDEXES,
                CatalogRowSelector::PrefixValues(vec![Value::UInt(*table_id)]))?;
            let mut corpora = HashSet::new();
            for index in indexes {
                if !index.get(3).and_then(crate::types::value_str).is_some_and(|kind| kind.eq_ignore_ascii_case("FULLTEXT")) { continue; }
                let encoded = index.get(11).and_then(crate::types::value_str)
                    .ok_or_else(|| fulltext_statistics_error("missing persisted tokenizer"))?;
                let meta = serde_json::from_str::<Option<crate::storage::FulltextMeta>>(encoded)
                    .map_err(fulltext_statistics_error)?
                    .ok_or_else(|| fulltext_statistics_error("missing persisted corpus"))?;
                corpora.insert(meta.corpus_id);
            }
            if !corpora.is_empty() {
                let partitioning = old
                    .first()
                    .and_then(|row| row.get(15))
                    .and_then(crate::types::value_str)
                    .map(serde_json::from_str::<Option<crate::storage::partitioning::PartitionInfo>>)
                    .transpose()
                    .map_err(fulltext_statistics_error)?
                    .flatten();
                let sids = partitioning.map_or_else(|| vec![*table_id], |p| p.storage_ids());
                old_fulltext.insert(*table_id, (*generation, corpora, sids));
            }
        }
        let catalog = self.catalog_read()?;
        for mutation in mutations {
            match mutation {
                CatalogMutation::Schema(name) => {
                    let rows = catalog
                        .databases
                        .get(&name)
                        .map(dd_row_for_schema)
                        .into_iter()
                        .collect();
                    txn.replace(
                        DD_SCHEMATA,
                        CatalogRowSelector::PrimaryValues(vec![Value::String(name)]),
                        rows,
                    );
                }
                CatalogMutation::Table(table_id) => {
                    let table = self
                        .catalog
                        .table_key_by_id(table_id)
                        .and_then(|key| catalog.tables.get(&key))
                        .filter(|table| table.id == table_id)
                        .or_else(|| catalog.tables.values().find(|table| table.id == table_id));
                    if table.is_some_and(|table| !table.system && table.columns.is_empty()) {
                        return Err(error(
                            crate::error::catalog::ER_GET_ERRNO,
                            "refusing to persist an incomplete table descriptor",
                        ));
                    }
                    if table.is_none() {
                        // Include private families left by an interrupted
                        // offline build that never acquired catalog metadata.
                        self.stage_fulltext_table_retirement(&mut txn, table_id)?;
                    } else if let Some((generation, corpora, old_sids)) = old_fulltext.remove(&table_id) {
                        let retained = table.filter(|table| table.active_generation == generation)
                            .map(|table| table.indexes.iter().filter_map(|index| index.fulltext.as_ref().map(|meta| meta.corpus_id)).collect::<HashSet<_>>())
                            .unwrap_or_default();
                        if let Some(table) = table.filter(|t| t.active_generation == generation) {
                            let live_sids = table.storage_ids().into_iter().collect::<HashSet<_>>();
                            for sid in old_sids.iter().filter(|sid| !live_sids.contains(*sid)) {
                                for index in table.indexes.iter().filter(|index| {
                                    index
                                        .fulltext
                                        .as_ref()
                                        .is_some_and(|meta| retained.contains(&meta.corpus_id))
                                }) {
                                    txn.retire_fulltext_prefix(table_id, RetiredFulltextPrefix::Storage {
                                        generation,
                                        corpus_id: index.fulltext.as_ref().unwrap().corpus_id,
                                        definition: fulltext_corpus_definition(table, index)?,
                                        storage_id: *sid,
                                    });
                                }
                            }
                        }
                        if let Some(table) = table.filter(|table| table.active_generation != generation) {
                            // Old scoring families are unreachable after a physical
                            // generation switch. Retire them atomically, then reclaim
                            // bounded batches without holding the publication lock.
                            self.stage_fulltext_generation_retirement(&mut txn, table, generation)?;
                        } else {
                            for corpus in corpora.difference(&retained) {
                                txn.retire_fulltext_prefix(
                                    table_id,
                                    RetiredFulltextPrefix::Corpus { generation, corpus_id: *corpus },
                                );
                            }
                        }
                    }
                    let rows = table
                        .map(|table| dd_rows_for_table(table))
                        .transpose()?
                        .unwrap_or_default();
                    txn.replace(
                        DD_TABLES,
                        CatalogRowSelector::PrimaryValues(vec![Value::UInt(table_id)]),
                        rows.tables,
                    );
                    for (dd_table_id, child_rows) in [
                        (DD_COLUMNS, rows.columns),
                        (DD_INDEXES, rows.indexes),
                        (DD_INDEX_COLUMN_USAGE, rows.index_column_usage),
                        (DD_CHECK_CONSTRAINTS, rows.check_constraints),
                        (DD_ROW_SECURITY_POLICIES, rows.row_security_policies),
                        (DD_ROW_SECURITY_DEPENDENCIES, rows.row_security_dependencies),
                        (DD_FOREIGN_KEYS, rows.foreign_keys),
                        (DD_FOREIGN_KEY_COLUMN_USAGE, rows.foreign_key_column_usage),
                        (DD_TABLE_STATS, rows.table_stats),
                        (DD_COLUMN_STATS, rows.column_stats),
                        (DD_INDEX_STATS, rows.index_stats),
                        (DD_EXTENDED_STATS, rows.extended_stats),
                        (DD_COLUMN_HISTOGRAMS, rows.column_histograms),
                    ] {
                        txn.replace(
                            dd_table_id,
                            CatalogRowSelector::PrefixValues(vec![Value::UInt(table_id)]),
                            child_rows,
                        );
                    }
                }
                CatalogMutation::TableVersion(_, _) | CatalogMutation::AutoIncrement(_, _, _) => {}
                CatalogMutation::View { schema, name } => {
                    let key = table_key(&schema, &name);
                    let rows = catalog
                        .views
                        .get(&key)
                        .map(dd_row_for_view)
                        .into_iter()
                        .collect();
                    txn.replace(
                        DD_VIEWS,
                        CatalogRowSelector::PrimaryValues(vec![
                            Value::String(schema),
                            Value::String(name),
                        ]),
                        rows,
                    );
                }
                CatalogMutation::Routine { schema, kind, name } => {
                    let key = routine_key(&schema, &kind, &name);
                    let rows = catalog
                        .routines
                        .get(&key)
                        .map(|routine| dd_row_for_routine(routine))
                        .into_iter()
                        .collect();
                    txn.replace(
                        DD_ROUTINES,
                        CatalogRowSelector::PrimaryValues(vec![
                            Value::String(schema),
                            Value::String(kind),
                            Value::String(name),
                        ]),
                        rows,
                    );
                }
                CatalogMutation::Trigger { schema, name } => {
                    let key = trigger_key(&schema, &name);
                    let rows = catalog
                        .triggers
                        .get(&key)
                        .map(dd_row_for_trigger)
                        .into_iter()
                        .collect();
                    txn.replace(
                        DD_TRIGGERS,
                        CatalogRowSelector::PrimaryValues(vec![
                            Value::String(schema),
                            Value::String(name),
                        ]),
                        rows,
                    );
                }
                CatalogMutation::Event { schema, name } => {
                    let key = event_key(&schema, &name);
                    let rows = catalog
                        .events
                        .get(&key)
                        .map(dd_row_for_event)
                        .into_iter()
                        .collect();
                    txn.replace(
                        DD_EVENTS,
                        CatalogRowSelector::PrimaryValues(vec![
                            Value::String(schema),
                            Value::String(name),
                        ]),
                        rows,
                    );
                }
                CatalogMutation::Sequence(sequence_id) => {
                    let rows = catalog
                        .sequences
                        .values()
                        .find(|sequence| sequence.id == sequence_id)
                        .map(|sequence| dd_row_for_sequence(sequence))
                        .into_iter()
                        .collect();
                    txn.replace(
                        DD_SEQUENCES,
                        CatalogRowSelector::PrimaryValues(vec![Value::UInt(sequence_id)]),
                        rows,
                    );
                }
                CatalogMutation::SequenceRetirement(counter_id, sequence_id) => {
                    let through = self.log.lock().next_lsn().saturating_sub(1);
                    txn.replace(
                        crate::storage::data_dictionary::DD_SEQUENCE_RETIREMENTS,
                        CatalogRowSelector::PrimaryValues(vec![Value::UInt(counter_id)]),
                        vec![vec![
                            Value::UInt(counter_id),
                            Value::UInt(sequence_id),
                            Value::UInt(through),
                        ]],
                    );
                }
                CatalogMutation::SequenceValue(counter_id, value) => {
                    txn.replace(
                        crate::storage::data_dictionary::DD_SEQUENCE_VALUES,
                        CatalogRowSelector::PrimaryValues(vec![Value::UInt(counter_id)]),
                        value.map(|v| v.to_row()).into_iter().collect(),
                    );
                }
                CatalogMutation::Retirement(id, manifest) => {
                    txn.replace(crate::storage::data_dictionary::DD_DDL_RETIREMENTS,
                        CatalogRowSelector::PrimaryValues(vec![Value::UInt(id), Value::UInt(0), Value::UInt(0)]),
                        vec![vec![Value::UInt(id), Value::UInt(0), Value::UInt(0), Value::String(manifest)]]);
                }
                CatalogMutation::Recycle(id, json) => {
                    let rows = json.map(|json| serde_json::from_str::<crate::recyclebin::Entry>(&json).map_err(|e| crate::recyclebin::failure(e.to_string())).and_then(|entry| entry.row())).transpose()?.into_iter().collect();
                    txn.replace(crate::storage::data_dictionary::DD_RECYCLEBIN, CatalogRowSelector::PrimaryValues(vec![Value::UInt(id)]), rows);
                }
                CatalogMutation::Auth => {
                    let rows = dd_rows_for_auth(&catalog.auth)?;
                    for (dd_table_id, family) in [
                        (DD_USERS, rows.users),
                        (crate::storage::data_dictionary::DD_API_KEYS, rows.api_keys),
                        (DD_GRANTS, rows.grants),
                        (DD_ROLE_EDGES, rows.role_edges),
                        (DD_RESTRICTIONS, rows.restrictions),
                    ] {
                        txn.replace(dd_table_id, CatalogRowSelector::All, family);
                    }
                    for property in rows.dd_properties {
                        let name = property
                            .first()
                            .and_then(crate::types::value_str)
                            .unwrap_or_default()
                            .to_string();
                        txn.replace(
                            DD_DD_PROPERTIES,
                            CatalogRowSelector::PrimaryValues(vec![Value::String(name)]),
                            vec![property],
                        );
                    }
                }
            }
        }
        drop(catalog);
        Ok(Some(txn))
    }

    fn commit_catalog_txn_incremental(&self) -> Result<(), QueryError> {
        match self.build_catalog_txn_incremental()? {
            Some(txn) => txn.commit(),
            None => Ok(()),
        }
    }

    fn commit_catalog_txn_existing(&self, txn_view: TxnView) -> Result<(), QueryError> {
        #[cfg(test)]
        if DDL_CATALOG_COMMIT_FAILURE.with(|fail| fail.replace(false)) {
            return Err(error(
                crate::error::catalog::ER_GET_ERRNO,
                "injected catalog commit failure",
            ));
        }
        match self.build_catalog_txn_incremental()? {
            Some(txn) => txn.commit_existing(txn_view),
            None => self.commit_txn(txn_view.txn_id).map(|_| ()),
        }
    }

    /// Persist a complete candidate before changing any live statistics or folded counter.
    /// The catalog publication guard also serializes the final DDL revision check.
    fn publish_stats_candidate(
        &self,
        expected: &TableSchema,
        candidate: TableSchema,
    ) -> Result<(), QueryError> {
        self.publish_stats_candidate_checked(expected, candidate, false)
            .map(|_| ())
    }

    fn reserve_stats_publication(
        &self,
        key: &str,
        expected: &TableSchema,
        skip_pinned: bool,
    ) -> Result<Option<CatalogPendingPublication<'_>>, QueryError> {
        let writer = self.catalog.publication.lock();
        let live = self.catalog_read()?;
        if skip_pinned && self.catalog.descriptor_is_pinned(expected.id) {
            return Ok(None);
        }
        let current = live.tables.get(key).ok_or_else(|| {
            error(
                crate::error::catalog::ER_TABLE_DEF_CHANGED,
                "table disappeared during ANALYZE",
            )
        })?;
        if current.id != expected.id || current.schema_version != expected.schema_version {
            return Err(error(
                crate::error::catalog::ER_TABLE_DEF_CHANGED,
                "table changed during ANALYZE; retry",
            ));
        }
        self.catalog.pending.store(Some(Arc::new(expected.clone())));
        Ok(Some(CatalogPendingPublication {
            catalog: &self.catalog,
            _writer: writer,
        }))
    }

    fn publish_stats_candidate_checked(
        &self,
        expected: &TableSchema,
        mut candidate: TableSchema,
        background_analyze: bool,
    ) -> Result<bool, QueryError> {
        use crate::storage::data_dictionary::{
            dd_rows_for_table, validate_persisted_layouts, DD_STATS_TABLES, DD_TABLES,
        };
        crate::engine::cancel::check_cancelled()?;
        // Neither side of the statistics diff may be a lazy object header.
        // Validate before serializing or starting a transaction so malformed
        // candidates cannot erase the authoritative row layout or primary key.
        validate_persisted_layouts(expected)?;
        validate_persisted_layouts(&candidate)?;
        candidate.bind_statistics_definitions();
        candidate.bump_schema_version_without_system_time_epoch();
        let rows = dd_rows_for_table(&candidate)?;
        let previous = dd_rows_for_table(expected)?;
        let _candidate_charge = crate::engine::executor::mem_budget::force_charge_scoped(
            CatalogManager::descriptor_bytes(&candidate)
                .saturating_add(CatalogManager::descriptor_bytes(expected)),
        )?;
        // Background analysis has no SQL statement MDL owner. Reserve the
        // definition before entering the catalog writer lane, just like SQL
        // DDL, while remaining compatible with ordinary reads and writes.
        // Never queue optional maintenance behind an in-flight DDL.
        let mdl = if background_analyze {
            let owner = crate::storage::mdl::allocate_internal_owner()?;
            let guard = StatisticsPublicationMdl(self, owner);
            match self.acquire_mdl(
                owner,
                None,
                MdlDuration::Statement,
                vec![MdlRequest {
                    key: MdlObjectKey::table(&expected.database, &expected.name),
                    lock_type: MdlLockType::SharedUpgradable,
                }],
                "statistics/publication",
            ) {
                Ok(()) => Some(guard),
                Err(err) if is_lock_wait_pending_error(&err) => return Ok(false),
                Err(err) => return Err(err),
            }
        } else {
            None
        };
        let security_publication = if candidate.row_security.version != expected.row_security.version {
            self.catalog.row_security.prepare(
                vec![(candidate.object_id, Some((candidate.id, candidate.row_security.clone())))],
                |id, version| {
                    if expected.id == id && expected.row_security.version == version { Ok(expected.row_security.clone()) }
                    else { self.load_row_security_snapshot(id, version) }
                },
            )?
        } else { None };
        let key = expected.qualified_name();
        let Some(publication) = self.reserve_stats_publication(&key, expected, background_analyze)? else {
            return Ok(false);
        };
        #[cfg(test)]
        if DDL_CATALOG_COMMIT_FAILURE.with(|fail| fail.replace(false)) {
            return Err(error(
                crate::error::catalog::ER_GET_ERRNO,
                "injected statistics commit failure",
            ));
        }
        let mut txn = CatalogTxn::new(self);
        txn.defer_table_publication = true;
        txn.set_delta(vec![expected.id], false);
        txn.replace(
            DD_TABLES,
            CatalogRowSelector::PrimaryValues(vec![Value::UInt(expected.id)]),
            rows.tables.clone(),
        );
        for (id, values) in [
            (crate::storage::data_dictionary::DD_ROW_SECURITY_POLICIES, &rows.row_security_policies),
            (crate::storage::data_dictionary::DD_ROW_SECURITY_DEPENDENCIES, &rows.row_security_dependencies),
        ] {
            txn.replace(id, CatalogRowSelector::PrefixValues(vec![Value::UInt(expected.id)]), values.clone());
        }
        for ((id, values), (_, old_values)) in
            rows.per_table().into_iter().zip(previous.per_table())
        {
            if !DD_STATS_TABLES.contains(&id) {
                continue;
            }
            let schema =
                crate::storage::data_dictionary::dd_table_schema(id).expect("statistics schema");
            let key_len = schema.primary_key.len();
            let key = |row: &Vec<Value>| {
                row[..key_len]
                    .iter()
                    .map(|v| match v {
                        Value::UInt(n) => *n,
                        _ => unreachable!("statistics key"),
                    })
                    .collect::<Vec<_>>()
            };
            let old: BTreeMap<_, _> = old_values.iter().map(|row| (key(row), row)).collect();
            let new: BTreeMap<_, _> = values.iter().map(|row| (key(row), row)).collect();
            for (k, row) in &new {
                let unchanged = old.get(k).is_some_and(|old| {
                    // Each object carries its last-change revision, bounded by the
                    // root revision. MVCC makes unchanged objects part of the snapshot.
                    !(id == crate::storage::data_dictionary::DD_TABLE_STATS && k[1] == 0)
                        && old
                            .iter()
                            .zip(row.iter())
                            .enumerate()
                            .all(|(i, (a, b))| i == key_len || a == b)
                });
                if !unchanged {
                    txn.replace(
                        id,
                        CatalogRowSelector::PrimaryValues(row[..key_len].to_vec()),
                        vec![(*row).clone()],
                    );
                }
            }
            for (k, row) in old {
                if !new.contains_key(&k) {
                    txn.replace(
                        id,
                        CatalogRowSelector::PrimaryValues(row[..key_len].to_vec()),
                        Vec::new(),
                    );
                }
            }
        }
        if candidate.row_security.version != expected.row_security.version { txn.commit_ddl()?; } else { txn.commit()?; }
        #[cfg(test)]
        if STATS_CRASH_POINT.with(|p| p.get()) == 2 {
            std::process::exit(0);
        }
        #[cfg(test)]
        if let Some(hook) = STATS_AFTER_COMMIT_HOOK.with(|slot| slot.borrow_mut().take()) {
            hook.pause();
        }
        // Publish the descriptor and its folded counters under one memory
        // latch, after durability, while the writer reservation is still held.
        let mut catalog = self.catalog_write()?;
        if candidate.stats.analyze_revision != expected.stats.analyze_revision {
            if let Some(counter) = self.table_live_row_deltas.read().get(&expected.id) {
                counter.fetch_sub(
                    candidate.stats.last_analyze_live_baseline,
                    Ordering::Relaxed,
                );
            }
            if let Some(counter) = self.table_modification_deltas.read().get(&expected.id) {
                counter.fetch_sub(
                    candidate.stats.last_analyze_modification_baseline,
                    Ordering::Relaxed,
                );
            }
        }
        // The reservation excludes logical writers and cache changes to this
        // descriptor throughout the durable transaction.
        catalog.tables.insert(key.clone(), Arc::new(candidate));
        if let Some(publication) = security_publication { publication.publish(); }
        drop(catalog);
        self.catalog.publish_table_deltas(&[expected.id]);
        drop(publication);
        drop(mdl);
        // Commit maintenance may resolve table descriptors, so run it only
        // after releasing the statistics publication latch.
        self.drain_vector_purges();
        Ok(true)
    }

    fn dd_primary_index(table: &TableSchema) -> Result<&IndexSchema, QueryError> {
        table
            .indexes
            .iter()
            .find(|index| index.primary)
            .ok_or_else(|| {
                error(
                    crate::error::catalog::ER_GET_ERRNO,
                    format!(
                        "data dictionary table mysql.{} has no primary index",
                        table.name
                    ),
                )
            })
    }

    fn catalog_selected_row_ids(
        &self,
        table: &TableSchema,
        selector: &CatalogRowSelector,
    ) -> Result<Vec<RowId>, QueryError> {
        // Physical WAL replaces dictionary rows without running CatalogTxn's
        // local locator publication. Resolve through the replicated indexes.
        if !self.physical_replica_mode() && selector.whole_object() {
            if let Some(object_id) = selector.object_id() {
                if let Some(row_ids) = self.catalog.dd_object_rows(table.id, object_id) {
                    return Ok(row_ids);
                }
            }
        }
        match selector {
            CatalogRowSelector::All => {
                let mut row_ids = Vec::new();
                self.with_heap_read(table.id, |heap| {
                    heap.scan_mvcc_until(|row| {
                        row_ids.push(row.row_id);
                        Ok(false)
                    })
                })?;
                Ok(row_ids)
            }
            CatalogRowSelector::PrimaryValues(values) => {
                let primary = Self::dd_primary_index(table)?;
                let key = Self::dd_selector_key(table, primary, values)?;
                self.lookup_index(table, primary, key)
            }
            CatalogRowSelector::PrefixValues(values) => {
                let primary = Self::dd_primary_index(table)?;
                let key = Self::dd_selector_key(table, primary, values)?;
                self.prefix_index(table, primary, key)
            }
        }
    }

    fn catalog_rows_for_selector(
        &self,
        dd_table_id: u64,
        selector: CatalogRowSelector,
    ) -> Result<Vec<Vec<Value>>, QueryError> {
        let table =
            crate::storage::data_dictionary::dd_table_schema(dd_table_id).ok_or_else(|| {
                error(
                    crate::error::catalog::ER_GET_ERRNO,
                    format!("unknown data dictionary table id {dd_table_id}"),
                )
            })?;
        let row_ids = self
            .catalog_selected_row_ids(&table, &selector)
            .map_err(|err| {
                log_message(&format!(
                    "DD selector failed table_id={dd_table_id} selector={selector:?}: {err}"
                ));
                err
            })?;
        let mut rows = Vec::with_capacity(row_ids.len());
        for row_id in row_ids {
            let Some(row) = self.read_mvcc_row(dd_table_id, row_id).map_err(|err| {
                log_message(&format!(
                    "DD row read failed table_id={dd_table_id} row_id={row_id:?}: {err}"
                ));
                err
            })?
            else {
                continue;
            };
            if row.header.is_deleted() {
                continue;
            }
            rows.push(row.values);
        }
        Ok(rows)
    }

    fn catalog_rows_for_selector_at(
        &self,
        dd_table_id: u64,
        selector: CatalogRowSelector,
        txn: TxnView,
    ) -> Result<Vec<Vec<Value>>, QueryError> {
        let table =
            crate::storage::data_dictionary::dd_table_schema(dd_table_id).ok_or_else(|| {
                error(
                    crate::error::catalog::ER_GET_ERRNO,
                    "unknown dictionary table",
                )
            })?;
        let ids = self.catalog_selected_row_ids(&table, &selector)?;
        let mut rows = Vec::with_capacity(ids.len());
        for id in ids {
            if let Some(row) = self.read_row(&table, id, txn)? {
                rows.push(row.values);
            }
        }
        Ok(rows)
    }

    /// Decode one table descriptor using bounded primary-index range probes.
    /// This is the CatalogManager miss path; it never scans unrelated tables.
    fn load_table_descriptor_from_dd(
        &self,
        table_id: u64,
    ) -> Result<Option<Arc<TableSchema>>, QueryError> {
        // Cold readers must see the same pre-publication revision as hot
        // readers, even after DD commit and before the memory swap. Recheck
        // after decoding to cover a publication that began during page-in.
        let pending = || self.catalog.pending.load_full().filter(|table| table.id == table_id);
        if let Some(table) = pending() {
            return Ok(Some(table));
        }
        if let Some(pin) = self.online_index_descriptors.read().get(&table_id) {
            return Ok(Some(pin.schema.clone()));
        }
        let Some(base) = self.decode_table_descriptor_rows(table_id)? else {
            return Ok(None);
        };
        // A seeded catalog can contain coverage boundaries newer than the
        // restored visible frontier. Keep lazy descriptors subject to the
        // same snapshot filtering as definitions published online.
        let highwater = base.indexes.iter().map(|index| index.readable_from_scn)
            .chain(base.columns.iter().map(|column| column.not_null_from_scn))
            .max().unwrap_or(0);
        self.read_definition_highwater.fetch_max(highwater, Ordering::Release);
        let mut graph = super::catalog::empty_catalog();
        let parent_key = table_key(&base.database, &base.name);
        graph.tables.insert(parent_key.clone(), base);
        for child_id in self.inbound_fk_child_ids(&graph.tables[&parent_key])? {
            if child_id == table_id {
                continue;
            }
            if let Some(child) = self.decode_table_descriptor_rows(child_id)? {
                graph
                    .tables
                    .insert(table_key(&child.database, &child.name), child);
            }
        }
        crate::storage::schema::build_fk_runtime(&mut graph);
        Ok(pending().or_else(|| graph.tables.remove(&parent_key)))
    }

    fn decode_table_descriptor_rows(
        &self,
        table_id: u64,
    ) -> Result<Option<Arc<TableSchema>>, QueryError> {
        self.decode_table_descriptor_rows_with_building(table_id, false)
    }

    fn decode_table_descriptor_rows_with_building(
        &self,
        table_id: u64,
        keep_building: bool,
    ) -> Result<Option<Arc<TableSchema>>, QueryError> {
        use crate::storage::data_dictionary::{
            catalog_schema_from_dd_rows, DdRowSet, DD_CHECK_CONSTRAINTS, DD_ROW_SECURITY_POLICIES, DD_ROW_SECURITY_DEPENDENCIES, DD_COLUMNS,
            DD_COLUMN_HISTOGRAMS, DD_COLUMN_STATS, DD_EXTENDED_STATS, DD_FOREIGN_KEYS,
            DD_FOREIGN_KEY_COLUMN_USAGE, DD_INDEXES, DD_INDEX_COLUMN_USAGE, DD_INDEX_STATS,
            DD_TABLES, DD_TABLE_STATS,
        };
        let _dd_guard = CATALOG_DD_COMMIT_LOCKS[table_id as usize % CATALOG_DD_COMMIT_SHARDS]
            .lock()
            .map_err(|_| {
                error(
                    crate::error::catalog::ER_GET_ERRNO,
                    "catalog DD shard lock poisoned",
                )
            })?;
        let snapshot = StorageReadSnapshot::new(self);
        let tables = self.catalog_rows_for_selector_at(
            DD_TABLES,
            CatalogRowSelector::PrimaryValues(vec![Value::UInt(table_id)]),
            snapshot.txn,
        )?;
        if tables.is_empty() {
            return Ok(None);
        }
        let prefix = || CatalogRowSelector::PrefixValues(vec![Value::UInt(table_id)]);
        let set = DdRowSet {
            tables,
            columns: self.catalog_rows_for_selector_at(DD_COLUMNS, prefix(), snapshot.txn)?,
            indexes: self.catalog_rows_for_selector_at(DD_INDEXES, prefix(), snapshot.txn)?,
            index_column_usage: self.catalog_rows_for_selector_at(
                DD_INDEX_COLUMN_USAGE,
                prefix(),
                snapshot.txn,
            )?,
            row_security_policies: self.catalog_rows_for_selector_at(DD_ROW_SECURITY_POLICIES, prefix(), snapshot.txn)?,
            row_security_dependencies: self.catalog_rows_for_selector_at(DD_ROW_SECURITY_DEPENDENCIES, prefix(), snapshot.txn)?,
            check_constraints: self.catalog_rows_for_selector_at(
                DD_CHECK_CONSTRAINTS,
                prefix(),
                snapshot.txn,
            )?,
            foreign_keys: self.catalog_rows_for_selector_at(
                DD_FOREIGN_KEYS,
                prefix(),
                snapshot.txn,
            )?,
            foreign_key_column_usage: self.catalog_rows_for_selector_at(
                DD_FOREIGN_KEY_COLUMN_USAGE,
                prefix(),
                snapshot.txn,
            )?,
            table_stats: self.catalog_rows_for_selector_at(
                DD_TABLE_STATS,
                prefix(),
                snapshot.txn,
            )?,
            column_stats: self.catalog_rows_for_selector_at(
                DD_COLUMN_STATS,
                prefix(),
                snapshot.txn,
            )?,
            index_stats: self.catalog_rows_for_selector_at(
                DD_INDEX_STATS,
                prefix(),
                snapshot.txn,
            )?,
            extended_stats: self.catalog_rows_for_selector_at(
                DD_EXTENDED_STATS,
                prefix(),
                snapshot.txn,
            )?,
            column_histograms: self.catalog_rows_for_selector_at(
                DD_COLUMN_HISTOGRAMS,
                prefix(),
                snapshot.txn,
            )?,
            ..DdRowSet::default()
        };
        let mut decoded = catalog_schema_from_dd_rows(&set)?;
        for table in decoded.tables.values_mut() {
            if let Some(table) = Arc::get_mut(table) {
                if !keep_building {
                    table
                        .indexes
                        .retain(|index| index.state != IndexState::Building);
                    table.pending_primary_key = None;
                }
                table.build_column_index();
            }
        }
        // Compile child-column positions for this immutable descriptor. The
        // reverse relationship is resolved through DD indexes; it is not a
        // reason to materialize every parent/child table at startup.
        crate::storage::schema::build_fk_runtime(&mut decoded);
        Ok(decoded.tables.into_values().next())
    }

    fn inbound_fk_child_ids(&self, parent: &TableSchema) -> Result<Vec<u64>, QueryError> {
        use crate::storage::data_dictionary::DD_FOREIGN_KEYS;
        let table =
            crate::storage::data_dictionary::dd_table_schema(DD_FOREIGN_KEYS).ok_or_else(|| {
                error(
                    crate::error::catalog::ER_GET_ERRNO,
                    "missing mysql.foreign_keys compiled schema",
                )
            })?;
        let index = table
            .indexes
            .iter()
            .find(|index| index.name == "IDX_REFERENCED_TABLE")
            .ok_or_else(|| {
                error(
                    crate::error::catalog::ER_GET_ERRNO,
                    "mysql.foreign_keys reverse index is missing",
                )
            })?;
        let mut probe = vec![Value::Null; table.columns.len()];
        probe[table.column_index("referenced_schema")?] =
            Value::String(normalize_name(&parent.database));
        probe[table.column_index("referenced_table")?] =
            Value::String(normalize_name(&parent.name));
        let key = table.index_key(index, &probe)?;
        let mut child_ids = Vec::new();
        for row_id in self.lookup_index(&table, index, key)? {
            if let Some(row) = self.read_mvcc_row(DD_FOREIGN_KEYS, row_id)? {
                if !row.header.is_deleted() {
                    if let Some(id) = row.values.first().and_then(|value| match value {
                        Value::UInt(id) => Some(*id),
                        Value::Int(id) if *id >= 0 => Some(*id as u64),
                        _ => None,
                    }) {
                        child_ids.push(id);
                    }
                }
            }
        }
        child_ids.sort_unstable();
        child_ids.dedup();
        Ok(child_ids)
    }

    fn dd_selector_key(
        table: &TableSchema,
        primary: &IndexSchema,
        values: &[Value],
    ) -> Result<IndexKey, QueryError> {
        if values.is_empty() || values.len() > primary.columns.len() {
            return Err(error(
                crate::error::catalog::ER_GET_ERRNO,
                "invalid data dictionary primary-key selector",
            ));
        }
        let mut row = vec![Value::Null; table.columns.len()];
        for (name, value) in primary.columns.iter().zip(values) {
            let position = table.column_index(name)?;
            row[position] = value.clone();
        }
        let mut key = table.index_key(primary, &row)?;
        key.0.truncate(values.len());
        Ok(key)
    }

    fn apply_catalog_row_replacement(
        &self,
        txn: TxnView,
        replacement: &CatalogRowReplacement,
    ) -> Result<(usize, Vec<RowId>), QueryError> {
        let table = crate::storage::data_dictionary::dd_table_schema(replacement.dd_table_id)
            .ok_or_else(|| {
                error(
                    crate::error::catalog::ER_GET_ERRNO,
                    format!(
                        "unknown data dictionary table id {}",
                        replacement.dd_table_id
                    ),
                )
            })?;
        let old_row_ids = self.catalog_selected_row_ids(&table, &replacement.selector)?;
        let old_count = old_row_ids.len();
        for row_id in old_row_ids {
            let Some(old) = self.read_mvcc_row(table.id, row_id)? else {
                continue;
            };
            if old.header.is_deleted() {
                continue;
            }
            self.delete_row_at(txn, &table, table.id, row_id, &old.values)
                .map_err(|err| {
                    log_message(&format!(
                        "DD replacement delete failed table_id={} row_id={row_id:?}: {err}",
                        table.id
                    ));
                    err
                })?;
        }
        if replacement.rows.is_empty() {
            return Ok((old_count, Vec::new()));
        }
        let headers = vec![RowHeader::visible(txn.txn_id); replacement.rows.len()];
        let inserted = self
            .insert_mvcc_batch_externalized(
                txn.txn_id,
                table.id,
                &table.row_codec,
                &headers,
                &replacement.rows,
            )
            .map_err(|err| {
                log_message(&format!(
                    "DD replacement insert failed table_id={} rows={}: {err}",
                    table.id,
                    replacement.rows.len()
                ));
                err
            })?;
        if let Err(err) = (|| -> Result<(), QueryError> {
            self.push_insert_batch_undo_deferred(txn.txn_id, table.id, &inserted)?;
            self.insert_index_batches_deferred_for_rows(
                txn.txn_id,
                &table,
                &replacement.rows,
                &inserted,
            )
        })() {
            log_message(&format!(
                "DD replacement index/undo failed table_id={} rows={}: {err}",
                table.id,
                replacement.rows.len()
            ));
            self.rollback_inserted_rows(txn.txn_id, table.id, &inserted)?;
            return Err(err);
        }
        Ok((old_count.saturating_add(replacement.rows.len()), inserted))
    }

    fn bootstrap_catalog_store(&self, catalog: &Catalog) -> Result<(), QueryError> {
        use crate::storage::data_dictionary::catalog_to_dd_rows;
        let rows = catalog_to_dd_rows(catalog)?;
        let mut txn = CatalogTxn::new(self);
        for (dd_table_id, table_rows) in rows.per_table() {
            txn.replace(dd_table_id, CatalogRowSelector::All, table_rows.clone());
        }
        txn.set_delta(Vec::new(), true);
        txn.commit()?;
        // Provision every compiled DD B-tree even when its heap is empty.
        // Lazy creation under the first concurrent descriptor miss can make
        // readers observe an initializing tree; fixed catalog indexes are a
        // bootstrap invariant, not an optional user-index cache.
        for table in crate::storage::data_dictionary::dd_tables() {
            for index in &table.indexes {
                self.with_index_read(table.id, &index.name, |_| Ok(()))?;
            }
        }
        if self.config.durability != DurabilityMode::Memory {
            // Initialize every root before the shared WAL barrier, rather
            // than issuing a strict WAL sync for each newly opened index.
            if self.config.durability == DurabilityMode::Strict {
                let covered = self.log.lock().last_lsn();
                crate::wal::LogManager::sync_durable_to(&self.log, covered)?;
            }
            // Replica recovery skips physical index images. An empty DD heap
            // has no logical IndexBatch to repair a meta-only base file.
            for table in crate::storage::data_dictionary::dd_tables() {
                for index in &table.indexes {
                    self.with_index_read(table.id, &index.name, |file| file.flush())?;
                }
            }
        }
        Ok(())
    }

    pub(crate) fn catalog_store_stats(&self) -> (u64, u64, u64, u64, u64, u64, u64) {
        let _ = self;
        let (cache_bytes, cache_entries) = self
            .catalog
            .descriptor_cache
            .lock()
            .map(|cache| {
                let retired_bytes = cache.retired.iter().fold(0usize, |total, (_, charge)| {
                    total.saturating_add(charge.bytes())
                });
                (
                    cache.bytes.saturating_add(retired_bytes) as u64,
                    cache.entries.len().saturating_add(cache.retired.len()) as u64,
                )
            })
            .unwrap_or_default();
        (
            CATALOG_TXN_COMMITS.load(Ordering::Relaxed),
            CATALOG_TXN_ROLLBACKS.load(Ordering::Relaxed),
            CATALOG_MUTATED_ROWS.load(Ordering::Relaxed),
            self.catalog.epoch(),
            self.catalog.cache_limit_bytes() as u64,
            cache_bytes,
            cache_entries,
        )
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum CatalogMutation {
    Recycle(u64, Option<String>),
    Retirement(u64, String),
    Schema(String),
    Table(u64),
    TableVersion(u64, u64),
    AutoIncrement(u64, u64, bool),
    View {
        schema: String,
        name: String,
    },
    Routine {
        schema: String,
        kind: String,
        name: String,
    },
    Trigger {
        schema: String,
        name: String,
    },
    Event {
        schema: String,
        name: String,
    },
    Sequence(u64),
    SequenceValue(u64, Option<crate::storage::sequence::SequenceValue>),
    SequenceRetirement(u64, u64),
    Auth,
}

#[derive(Debug, Default)]
struct CatalogApplyDelta {
    dd_touched: bool,
    invalidate_all: bool,
    object_ids: HashSet<u64>,
    /// Full, governed descriptor leases captured before physical DD replay.
    old_tables: Vec<CatalogApplyTableLease>,
    /// Recovery-only XA files share the existing apply transaction lifetime.
    has_binlog_intent: bool,
}

#[derive(Debug)]
struct CatalogApplyTableLease {
    table: Arc<TableSchema>,
    _memory: crate::engine::executor::mem_budget::ControlledMemoryCharge,
}

thread_local! {
    static CATALOG_MUTATIONS: RefCell<HashSet<CatalogMutation>> = RefCell::new(HashSet::new());
    #[cfg(test)]
    static STATS_FAIL_AFTER_DD_ROWS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    #[cfg(test)]
    static STATS_PUBLICATION_HOOK: RefCell<Option<Arc<DdlBackfillTestHook>>> = const { RefCell::new(None) };
    #[cfg(test)]
    static STATS_AFTER_COMMIT_HOOK: RefCell<Option<Arc<DdlBackfillTestHook>>> = const { RefCell::new(None) };
    #[cfg(test)]
    static STATS_CRASH_POINT: std::cell::Cell<u8> = const { std::cell::Cell::new(0) };
}
static CATALOG_TXN_COMMITS: AtomicU64 = AtomicU64::new(0);
static CATALOG_TXN_ROLLBACKS: AtomicU64 = AtomicU64::new(0);
static CATALOG_MUTATED_ROWS: AtomicU64 = AtomicU64::new(0);
const CATALOG_DD_COMMIT_SHARDS: usize = 256;
static CATALOG_DD_COMMIT_LOCKS: [Mutex<()>; CATALOG_DD_COMMIT_SHARDS] =
    [const { Mutex::new(()) }; CATALOG_DD_COMMIT_SHARDS];

/// A separately charged, reference-counted lease survives cache eviction and
/// nested DDL helpers. The caller must hold the object's definition MDL.
pub(crate) struct DdlTableLease<'a> {
    db: &'a Database,
    table: Arc<TableSchema>,
    _charge: crate::engine::executor::mem_budget::ControlledMemoryCharge,
}
impl Drop for DdlTableLease<'_> {
    fn drop(&mut self) {
        {
            let mut pins = self.db.catalog.ddl_pinned_ids.write();
            if let Some(count) = pins.get_mut(&self.table.id) {
                *count -= 1;
                if *count == 0 {
                    pins.remove(&self.table.id);
                }
            }
        }
        // Return the committed/current descriptor to the bounded cache. A
        // dropped object must never be reinstalled by its former lease.
        let key = self.db.catalog.table_key_by_id(self.table.id);
        let current = key.and_then(|key| {
            self.db
                .catalog
                .read()
                .ok()
                .and_then(|c| {
                    c.tables
                        .get(&key)
                        .filter(|t| t.id == self.table.id)
                        .cloned()
                })
                .map(|table| (key, table))
        });
        if let Some((key, table)) = current {
            self.db.catalog.install_descriptor(key, table);
        }
    }
}
impl Database {
    pub(crate) fn pin_ddl_table(&self, name: &str) -> Result<DdlTableLease<'_>, QueryError> {
        check_table_ddl_writable(&split_table_name(DEFAULT_DATABASE, name).0)?;
        loop {
            let table = self.table(name)?;
            if table.columns.is_empty() {
                return Err(error(
                    crate::error::catalog::ER_GET_ERRNO,
                    "incomplete DDL table descriptor",
                ));
            }
            let charge = crate::engine::executor::mem_budget::ControlledMemoryCharge::try_new(
                crate::engine::executor::mem_budget::ControlledMemoryCategory::SystemMetadata,
                CatalogManager::descriptor_bytes(&table),
            )?;
            let mut catalog = self.catalog_write()?;
            let key = table.qualified_name();
            let current = catalog
                .tables
                .get(&key)
                .ok_or_else(|| ddl_table_not_found(name))?;
            if current.id != table.id || current.schema_version != table.schema_version {
                continue;
            }
            *self
                .catalog
                .ddl_pinned_ids
                .write()
                .entry(table.id)
                .or_default() += 1;
            catalog.tables.insert(key, table.clone());
            return Ok(DdlTableLease {
                db: self,
                table,
                _charge: charge,
            });
        }
    }
}

impl Database {
    pub(crate) fn replication_property(&self, key: &str) -> Result<Option<String>, QueryError> {
        let table = crate::storage::data_dictionary::dd_table_schema(
            crate::storage::data_dictionary::DD_DD_PROPERTIES,
        )
        .ok_or_else(|| {
            error(
                crate::error::catalog::ER_GET_ERRNO,
                "missing DD properties schema",
            )
        })?;
        let primary = Self::dd_primary_index(&table)?;
        let key = Self::dd_selector_key(&table, primary, &[Value::String(key.to_owned())])?;
        let txn = self.begin_read_only_txn()?;
        let result = (|| {
            for id in self.lookup_index_visible(&table, primary, key, txn)? {
                if let Some(row) = self.read_row(&table, id, txn)? {
                    return Ok(row
                        .values
                        .get(1)
                        .and_then(crate::types::value_str)
                        .map(str::to_owned));
                }
            }
            Ok(None)
        })();
        self.rollback_txn(txn.txn_id)?;
        result
    }

    pub(crate) fn write_replication_property(
        &self,
        txn: TxnView,
        key: &str,
        value: Option<&str>,
    ) -> Result<(), QueryError> {
        let _binlog = crate::binlog::SessionSqlLogBinGuard::new(false);
        self.apply_catalog_row_replacement(
            txn,
            &CatalogRowReplacement {
                dd_table_id: crate::storage::data_dictionary::DD_DD_PROPERTIES,
                selector: CatalogRowSelector::PrimaryValues(vec![Value::String(key.to_owned())]),
                rows: value
                    .map(|value| {
                        vec![vec![
                            Value::String(key.to_owned()),
                            Value::String(value.to_owned()),
                        ]]
                    })
                    .unwrap_or_default(),
            },
        )
        .map(|_| ())
    }

    pub(crate) fn set_replication_property(
        &self,
        key: &str,
        value: Option<&str>,
    ) -> Result<(), QueryError> {
        let txn = self.begin_txn()?;
        if let Err(err) = self.write_replication_property(txn, key, value) {
            let _ = self.rollback_txn(txn.txn_id);
            return Err(err);
        }
        self.commit_txn(txn.txn_id).map(|_| ())
    }
}

#[cfg(test)]
mod audit1123_fulltext_retirement_tests {
    use super::*;
    #[test]
    fn audit1123_partition_ddl_retires_fulltext_counter_leaves() {
        let root = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
        let engine =
            crate::engine::StorageQueryEngine::open_with_storage_config_without_background_workers(
                root.path(),
                crate::storage::StorageConfig::from_env(),
            )
            .unwrap();
        engine.execute("CREATE TABLE ft(k INT,s TEXT,FULLTEXT KEY f(s)) PARTITION BY RANGE(k)(PARTITION p0 VALUES LESS THAN(10),PARTITION pmax VALUES LESS THAN MAXVALUE)").unwrap();
        engine
            .execute("INSERT INTO ft VALUES(1,'alpha beta'),(11,'gamma delta')")
            .unwrap();
        let db = engine.database();
        let id = db.table("ft").unwrap().id;
        let counter_rows = || {
            db.catalog_rows_for_selector(
                crate::storage::data_dictionary::DD_FULLTEXT_COUNTERS,
                CatalogRowSelector::PrefixValues(vec![Value::UInt(id)]),
            )
            .unwrap()
        };
        assert!(!counter_rows().is_empty());
        let old_sids = db.table("ft").unwrap().storage_ids();
        engine.execute("ALTER TABLE ft DROP PARTITION p0").unwrap();
        let current = db.table("ft").unwrap().storage_ids();
        for sid in old_sids.iter().filter(|sid| !current.contains(sid)) {
            assert!(db.catalog.table_key_by_id(*sid).is_none(), "retired leaf alias survived publication");
        }
        for _ in 0..32 {
            if db.catalog_retirement_count_for_test() == 0 {
                break;
            }
            db.maintain_catalog_retirements_until(|| false).unwrap();
        }
        let live = db.table("ft").unwrap().storage_ids();
        assert!(counter_rows()
            .iter()
            .all(|row| matches!(row.get(4),Some(Value::UInt(sid)) if live.contains(sid))));
    }
}
