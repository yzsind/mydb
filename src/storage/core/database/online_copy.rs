static DDL_COPY_BARRIER_WAIT_US: AtomicU64 = AtomicU64::new(0);
static DDL_COPY_LOCK_HOLD_US: AtomicU64 = AtomicU64::new(0);
static DDL_COPY_LOCK_HOLD_MAX_US: AtomicU64 = AtomicU64::new(0);
static DDL_COPY_FINAL_TAIL_ROWS: AtomicU64 = AtomicU64::new(0);

struct OnlineCopyHoldTimer(Instant);
impl Drop for OnlineCopyHoldTimer {
    fn drop(&mut self) {
        let us = self.0.elapsed().as_micros().min(u64::MAX as u128) as u64;
        DDL_COPY_LOCK_HOLD_US.fetch_add(us, Ordering::Relaxed);
        DDL_COPY_LOCK_HOLD_MAX_US.fetch_max(us, Ordering::Relaxed);
    }
}

// All writable COPY entry points share the same derived-index backends.
// Partitioned FULLTEXT readers use storage-qualified heap identities; private
// COPY leaves build and replay their postings and corpus counters separately.
fn online_copy_indexes_supported(source: &TableSchema) -> bool {
    source.indexes.iter().all(|index| {
        index.index_type.eq_ignore_ascii_case("BTREE")
            || index.is_vector()
            || index.is_spatial()
            || index.is_fulltext()
    })
}

const ONLINE_COPY_MAP_BLOCK_BYTES: usize = 4096;
const ONLINE_COPY_MAP_DIRECTORY_BYTES: usize = 8 * 1024 * 1024;
// The bounded dense region cannot reach this offset, even if every admitted
// source page contains all 65,536 possible slots.
const ONLINE_COPY_MAP_SPARSE_BASE: u64 = 1 << 40;

#[derive(Clone, Copy)]
struct OnlineCopyMapPage {
    offset: u64,
    slots: u32,
}

struct OnlineCopyMapBlock {
    bytes: Box<[u8; ONLINE_COPY_MAP_BLOCK_BYTES]>,
    offset: Option<u64>,
    dirty: bool,
}

struct OnlineCopyMapFile {
    file: File,
    block: Option<OnlineCopyMapBlock>,
    #[cfg(test)]
    writes: usize,
}

impl OnlineCopyMapFile {
    fn write_at(&mut self, bytes: &[u8], offset: u64) -> Result<(), QueryError> {
        #[cfg(unix)]
        use std::os::unix::fs::FileExt;
        self.file.write_all_at(bytes, offset).map_err(io_err)?;
        #[cfg(test)]
        {
            self.writes += 1;
        }
        Ok(())
    }

    fn load_block(&mut self, offset: u64) -> Result<(), QueryError> {
        #[cfg(unix)]
        use std::os::unix::fs::FileExt;
        let block = self.block.as_mut().expect("buffered mapping");
        if block.offset == Some(offset) {
            return Ok(());
        }
        if block.dirty {
            self.file
                .write_all_at(&block.bytes[..], block.offset.expect("dirty mapping block"))
                .map_err(io_err)?;
            #[cfg(test)]
            {
                self.writes += 1;
            }
            block.dirty = false;
        }
        block.offset = None;
        block.bytes.fill(0);
        let mut read = 0;
        while read < block.bytes.len() {
            match self
                .file
                .read_at(&mut block.bytes[read..], offset + read as u64)
            {
                Ok(0) => break,
                Ok(n) => read += n,
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(err) => return Err(io_err(err)),
            }
        }
        block.offset = Some(offset);
        Ok(())
    }

    fn write(&mut self, bytes: &[u8; 16], offset: u64) -> Result<(), QueryError> {
        if self.block.is_none() {
            return self.write_at(bytes, offset);
        }
        let start = offset % ONLINE_COPY_MAP_BLOCK_BYTES as u64;
        self.load_block(offset - start)?;
        let block = self.block.as_mut().unwrap();
        block.bytes[start as usize..start as usize + 16].copy_from_slice(bytes);
        block.dirty = true;
        Ok(())
    }

    fn read(&mut self, offset: u64) -> Result<[u8; 16], QueryError> {
        #[cfg(unix)]
        use std::os::unix::fs::FileExt;
        let mut bytes = [0; 16];
        if self.block.is_none() {
            match self.file.read_exact_at(&mut bytes, offset) {
                Ok(()) => {}
                Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => return Ok([0; 16]),
                Err(err) => return Err(io_err(err)),
            }
            return Ok(bytes);
        }
        let start = offset % ONLINE_COPY_MAP_BLOCK_BYTES as u64;
        self.load_block(offset - start)?;
        let block = self.block.as_ref().unwrap();
        bytes.copy_from_slice(&block.bytes[start as usize..start as usize + 16]);
        Ok(bytes)
    }
}

// Online physical ALTER uses immutable read views and a private generation.
// The log records transaction-qualified dirty rows, not speculative row images:
// once a transaction is visible at a gap-free read watermark we materialize its
// final state there. This also handles savepoint rollback and key permutations.
// The initial snapshot pins undo and prevents source RowId reuse until publish.
struct OnlineCopyRows {
    rows: BTreeMap<RowId, crate::storage::DmlRowRef>,
    spill: Option<OnlineCopyMapFile>,
    spill_path: PathBuf,
    reserved_rows: usize,
    dense_pages: Vec<OnlineCopyMapPage>,
    dense_bytes: u64,
    directory_frozen: bool,
    charge: crate::engine::executor::mem_budget::ControlledMemoryCharge,
}

impl OnlineCopyRows {
    fn new(data_dir: &Path, job_id: u64) -> Result<Self, QueryError> {
        Ok(Self {
            rows: BTreeMap::new(),
            spill: None,
            reserved_rows: 0,
            dense_pages: Vec::new(),
            dense_bytes: 0,
            directory_frozen: false,
            spill_path: data_dir.join(format!(".alter-copy-map-{job_id}")),
            charge: crate::engine::executor::mem_budget::ControlledMemoryCharge::try_new(
                crate::engine::executor::mem_budget::ControlledMemoryCategory::DdlCopy,
                0,
            )?,
        })
    }
    fn spill(&mut self) -> Result<(), QueryError> {
        if self.spill.is_some() {
            return Ok(());
        }
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&self.spill_path)
            .map_err(io_err)?;
        // This is rebuildable scratch state, never part of the commit protocol.
        crate::platform::file::make_sparse(&file).map_err(io_err)?;
        // Unlink immediately: cancellation/crash cannot leak a large mapping.
        fs::remove_file(&self.spill_path).map_err(io_err)?;
        // Sequential source rows share a mapping block. Batch their tiny writes
        // while keeping the scratch cache bounded and charged to DDL memory.
        // The current dirty block remains authoritative until eviction; scratch
        // state is discarded with this object and never needs a durability flush.
        let rows_charge = self.charge.bytes();
        let buffered = self.charge.try_grow_optional(ONLINE_COPY_MAP_BLOCK_BYTES);
        self.spill = Some(OnlineCopyMapFile {
            file,
            block: buffered.then(|| OnlineCopyMapBlock {
                bytes: Box::new([0; ONLINE_COPY_MAP_BLOCK_BYTES]),
                offset: None,
                dirty: false,
            }),
            #[cfg(test)]
            writes: 0,
        });
        let rows = std::mem::take(&mut self.rows);
        for (source, shadow) in rows {
            self.write_disk(source, Some(shadow))?;
        }
        self.charge.shrink(rows_charge);
        self.reserved_rows = 0;
        Ok(())
    }
    fn offset(source: RowId) -> u64 {
        // Sparse fixed slots support every physical RowId without requiring a PK.
        ((u64::from(source.page_id) << 16) | u64::from(source.slot_id)) * 16
    }
    fn disk_offset(&mut self, source: RowId, insert: bool) -> u64 {
        let page = source.page_id as usize;
        let page_bytes = std::mem::size_of::<OnlineCopyMapPage>();
        if insert
            && page >= self.dense_pages.len()
            && !self.directory_frozen
            && page < ONLINE_COPY_MAP_DIRECTORY_BYTES / page_bytes
        {
            let length = ((page + 256) & !255).min(ONLINE_COPY_MAP_DIRECTORY_BYTES / page_bytes);
            let extra = (length - self.dense_pages.len()) * page_bytes;
            if self.charge.try_grow_optional(extra) {
                if self
                    .dense_pages
                    .try_reserve_exact(length - self.dense_pages.len())
                    .is_ok()
                {
                    self.dense_pages.resize(
                        length,
                        OnlineCopyMapPage {
                            offset: u64::MAX,
                            slots: 0,
                        },
                    );
                } else {
                    self.charge.shrink(extra);
                    self.directory_frozen = true;
                }
            } else {
                // Never migrate a page after its first write used the sparse
                // fallback: existing entries must keep the same address.
                self.directory_frozen = true;
            }
        }
        if let Some(entry) = self.dense_pages.get_mut(page) {
            let slots = u32::from(source.slot_id) + 1;
            if insert && entry.offset == u64::MAX {
                entry.offset = self.dense_bytes;
                entry.slots = slots;
                self.dense_bytes += u64::from(slots) * 16;
            } else if insert
                && slots > entry.slots
                && entry.offset != u64::MAX
                && entry.offset + u64::from(entry.slots) * 16 == self.dense_bytes
            {
                // Only the last region can grow. Late inserts beyond a sealed
                // page's capacity use the stable sparse fallback instead.
                self.dense_bytes += u64::from(slots - entry.slots) * 16;
                entry.slots = slots;
            }
            debug_assert!(self.dense_bytes < ONLINE_COPY_MAP_SPARSE_BASE);
            if entry.offset != u64::MAX && slots <= entry.slots {
                return entry.offset + u64::from(source.slot_id) * 16;
            }
        }
        ONLINE_COPY_MAP_SPARSE_BASE + Self::offset(source)
    }
    fn write_disk(
        &mut self,
        source: RowId,
        shadow: Option<crate::storage::DmlRowRef>,
    ) -> Result<(), QueryError> {
        let mut bytes = [0; 16];
        if let Some(row) = shadow {
            bytes[..8].copy_from_slice(&row.storage_id.to_le_bytes());
            let value = ((u64::from(row.row_id.page_id) << 16) | u64::from(row.row_id.slot_id)) + 1;
            bytes[8..].copy_from_slice(&value.to_le_bytes());
        }
        let offset = self.disk_offset(source, shadow.is_some());
        self.spill
            .as_mut()
            .expect("spilled mapping")
            .write(&bytes, offset)
    }
    fn insert(
        &mut self,
        source: RowId,
        shadow: crate::storage::DmlRowRef,
    ) -> Result<(), QueryError> {
        if self.spill.is_some() {
            return self.write_disk(source, Some(shadow));
        }
        if !self.rows.contains_key(&source) {
            if self.reserved_rows > 0 {
                self.reserved_rows -= 1;
            } else if self.charge.bytes() >= 8 * 1024 * 1024 || !self.charge.try_grow_optional(80) {
                self.spill()?;
                return self.write_disk(source, Some(shadow));
            }
        }
        self.rows.insert(source, shadow);
        Ok(())
    }
    fn prepare_final_tail(&mut self) -> Result<(), QueryError> {
        if self.spill.is_some() {
            self.directory_frozen = true;
            return Ok(());
        }
        if self.reserved_rows >= 1024 {
            return Ok(());
        }
        let extra = 1024 - self.reserved_rows;
        if self.charge.bytes().saturating_add(extra * 80) > 8 * 1024 * 1024
            || !self.charge.try_grow_optional(extra * 80)
        {
            self.spill()?;
            self.directory_frozen = true;
            return Ok(());
        }
        self.reserved_rows += extra;
        Ok(())
    }

    fn remove(&mut self, source: &RowId) -> Result<Option<crate::storage::DmlRowRef>, QueryError> {
        if self.spill.is_some() {
            let offset = self.disk_offset(*source, false);
            let bytes = self.spill.as_mut().unwrap().read(offset)?;
            let storage_id = u64::from_le_bytes(bytes[..8].try_into().unwrap());
            let value = u64::from_le_bytes(bytes[8..].try_into().unwrap());
            if value == 0 {
                return Ok(None);
            }
            self.write_disk(*source, None)?;
            let value = value - 1;
            return Ok(Some(crate::storage::DmlRowRef {
                storage_id,
                row_id: RowId {
                    page_id: (value >> 16) as u32,
                    slot_id: value as u16,
                },
            }));
        }
        let removed = self.rows.remove(source);
        if removed.is_some() {
            self.reserved_rows += 1;
        }
        Ok(removed)
    }
}

impl Database {
    /// Reserve the private assignments before exposing the new definition.
    /// A replaced AUTO_INCREMENT column can leave an older cached allocator;
    /// advancing its floor also preserves source-side reservations and gaps.
    fn publish_alter_copy_auto_increment(
        &self,
        table: &TableSchema,
        job: &AlterCopyJob,
        physical: &TableSchema,
    ) -> Result<Option<CatalogAutoIncrementGuard>, QueryError> {
        let assigned = job.auto_increment_max.load(Ordering::Relaxed);
        let request = *job
            .auto_increment_request
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if assigned == 0 && request.is_none() {
            return Ok(None);
        }
        if table.auto_increment_column_index().is_none() {
            if request == Some(0) {
                return Ok(None);
            }
            return Err(error(
                crate::error::catalog::ER_WRONG_AUTO_KEY,
                "table has no AUTO_INCREMENT column",
            ));
        }
        let reset = request == Some(0);
        let minimum = if reset {
            self.current_auto_increment_max(physical)?
        } else {
            assigned.max(request.unwrap_or(1).saturating_sub(1))
        };
        self.note_catalog_auto_increment(table.id, minimum, reset);
        Ok(Some(CatalogAutoIncrementGuard { table_id: table.id }))
    }

    #[cfg(test)]
    pub(crate) fn install_online_copy_publish_test_hook(&self) -> Arc<DdlBackfillTestHook> {
        let hook = Arc::new(DdlBackfillTestHook::new());
        *self.online_copy_publish_test_hook.lock().unwrap() = Some(hook.clone());
        hook
    }

    /// One capability decision shared by MDL selection and execution. Explicit
    /// unsupported LOCK=NONE requests must never fall through to offline COPY.
    pub(crate) fn online_type_copy_supported(
        &self,
        table_name: &str,
        actions: &[crate::parser::AlterAction],
        _strict: bool,
        lock: crate::parser::AlterLock,
        copy_requested: bool,
    ) -> bool {
        if !ddl_copy_streaming_enabled() {
            return false;
        }
        if actions.is_empty() || !actions.iter().all(Self::compound_copy_action_supported) {
            return false;
        }
        let Ok(source) = self.table(table_name) else {
            return false;
        };
        (online_copy_indexes_supported(&source)
            || (lock == crate::parser::AlterLock::Shared && !source.is_partitioned()))
            && (copy_requested
                || actions.iter().any(|action| {
                    self.alter_action_requires_copy(table_name, action)
                        .unwrap_or(false)
                }))
    }

    fn run_online_type_copy(
        &self,
        table_name: &str,
        source: Arc<TableSchema>,
        target: TableSchema,
        strict: bool,
        owner: u64,
        lock: crate::parser::AlterLock,
    ) -> Result<Vec<crate::engine::api::SqlWarning>, QueryError> {
        self.run_online_type_copy_with_request(
            table_name, source, target, strict, owner, lock, None,
        )
    }

    fn run_online_type_copy_with_request(
        &self,
        table_name: &str,
        source: Arc<TableSchema>,
        mut target: TableSchema,
        strict: bool,
        owner: u64,
        lock: crate::parser::AlterLock,
        request: Option<u64>,
    ) -> Result<Vec<crate::engine::api::SqlWarning>, QueryError> {
        let barrier = OnlineIndexMdlGuard { db: self, owner };
        // Serialize the pin with statistics publication. Background ANALYZE
        // must not revise the descriptor during COPY, including barrier waits.
        let _descriptor_guard = {
            let _catalog = self.catalog_write()?;
            self.catalog.online_pinned_ids.write().insert(source.id);
            OnlineIndexDescriptorGuard {
                db: self,
                table_id: source.id,
            }
        };
        self.online_index_barrier(&source, owner, false)?;
        let actual = self.table(table_name)?;
        if !same_online_copy_definition(&actual, &source)? {
            return Err(error(
                crate::error::catalog::ER_TABLE_DEF_CHANGED,
                "table changed while preparing online ALTER",
            ));
        }
        // Statistics may have changed after planning but before the pin.
        // Preserve a strictly newer publication revision for plan invalidation.
        target.schema_version = target
            .schema_version
            .max(actual.schema_version.saturating_add(1));
        let source = actual;
        let job = self.register_alter_copy_job(&source);
        *job.auto_increment_request
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = request;
        if source.auto_increment_column_index().is_none()
            && target.auto_increment_column_index().is_some()
        {
            job.auto_increment_max
                .store(request.unwrap_or(1).saturating_sub(1), Ordering::Relaxed);
        }
        target.reset_row_layouts_for_rewrite();
        target.build_column_index();
        let result = (|| {
            let mut foreign_keys =
                self.prepare_compound_foreign_keys(&source, &target, &job, owner)?;
            let result = if source.is_partitioned() {
                self.rewrite_partitioned_type_copy(
                    source.clone(),
                    target,
                    strict,
                    job.clone(),
                    Some(owner),
                    None,
                    None,
                )
            } else {
                self.rewrite_table_for_alter_copy_streaming_direct(
                    table_name,
                    source.clone(),
                    target,
                    strict,
                    Some(job.clone()),
                    Some((owner, lock)),
                )
            };
            if let Some(lease) = &mut foreign_keys {
                lease.completed = result.is_ok();
                lease.failure = result.as_ref().err().cloned();
            }
            result
        })();
        drop(barrier);
        self.unregister_alter_copy_job(source.id, result.as_ref().err());
        if result.is_ok() {
            self.request_catalog_retirement_cleanup();
        }
        result
    }

    fn take_online_copy_ready_rows(
        &self,
        job: &AlterCopyJob,
        snapshot: TxnView,
    ) -> Result<OnlineCopyReadyRows, QueryError> {
        // Rotate each shard briefly; replay reads and classifies outside the
        // writer latches. Concurrent writers remain captured for the next pass.
        let batches = job.changes.take(self.data_dir());
        if job.changes.invalidated.load(Ordering::Acquire) {
            return Err(error(
                crate::error::catalog::ER_OUTOFMEMORY,
                "online ALTER change log exceeded its budget or could not be written",
            ));
        }
        let count = batches.iter().map(AlterCopyChangeLog::len).sum::<usize>();
        let charge = crate::engine::executor::mem_budget::ControlledMemoryCharge::try_new(
            crate::engine::executor::mem_budget::ControlledMemoryCategory::DdlOnlineLog,
            count.saturating_mul(std::mem::size_of::<(u64, RowId)>()),
        )?;
        let mut ready = Vec::with_capacity(count);
        for batch in batches {
            batch.visit(|(txn_id, storage_id, row)| {
                let status = self.slot_status_cache.lookup(txn_id).or_else(|| {
                    self.txns
                        .read()
                        .slot(txn_id)
                        .map(|slot| (slot.status, slot.commit_scn.unwrap_or(0)))
                });
                if matches!(status, Some((TxnStatus::RolledBack, _))) {
                    return Ok(());
                }
                if self.row_version_visible(RowHeader::visible(txn_id), snapshot)? {
                    ready.push((storage_id, row));
                } else {
                    job.changes.record(txn_id, storage_id, [row])?;
                }
                Ok(())
            })?;
        }
        ready.sort_unstable();
        ready.dedup();
        Ok(OnlineCopyReadyRows {
            rows: ready,
            _charge: charge,
        })
    }

    fn replay_online_copy_rows(
        &self,
        source: &TableSchema,
        shadow: &TableSchema,
        statistics: Option<&TableSchema>,
        ddl_txn: TxnView,
        job: &Arc<AlterCopyJob>,
        mapping: &mut OnlineCopyRows,
        strict: bool,
        warnings: &mut Vec<crate::engine::api::SqlWarning>,
        deadline: Option<Instant>,
    ) -> Result<usize, QueryError> {
        let defaults = AlterCopyDefaults::new(source, shadow, job)?;
        let snapshot = StorageReadSnapshot::new(self);
        let read = snapshot.txn;
        let rows = self.take_online_copy_ready_rows(job, read)?;
        let mut auto_values = BTreeMap::new();
        let _auto_charge = crate::engine::executor::mem_budget::ControlledMemoryCharge::try_new(
            crate::engine::executor::mem_budget::ControlledMemoryCategory::DdlOnlineLog,
            if defaults.auto_increment.is_some() {
                rows.rows.len().saturating_mul(192)
            } else {
                0
            },
        )?;
        let mut tail_bytes = 0usize;
        let count = rows.rows.len();
        // Remove the complete cohort before adding its replacement keys. A
        // committed transaction can swap unique values between multiple rows.
        for (storage_id, row) in &rows.rows {
            Self::check_alter_copy_cancelled(job)?;
            check_online_copy_deadline(deadline)?;
            if let Some(old_ref) = mapping.remove(row)? {
                let assigned = self.delete_online_copy_value(
                    shadow,
                    statistics,
                    ddl_txn,
                    old_ref,
                    deadline,
                    &mut tail_bytes,
                )?;
                if defaults.auto_increment.is_some() {
                    if let Some(value) = assigned {
                        auto_values.insert((*storage_id, *row), value);
                    }
                }
            }
        }
        for (storage_id, source_id) in rows.rows {
            Self::check_alter_copy_cancelled(job)?;
            check_online_copy_deadline(deadline)?;
            let Some(row) = self.read_mvcc_row(storage_id, source_id)? else {
                continue;
            };
            let Some(mut row) = self.visible_row(row, read)? else {
                continue;
            };
            Self::pad_full_row_to_schema(&mut row.values, source);
            let values = self.prepare_alter_copy_values_with_auto(
                shadow,
                row.values,
                strict,
                warnings,
                &defaults,
                auto_values.remove(&(storage_id, source_id)),
            )?;
            check_online_copy_tail_value(&values, deadline, &mut tail_bytes)?;
            let location = self.insert_online_copy_value(shadow, statistics, ddl_txn, values, false)?;
            mapping.insert(source_id, location)?;
        }
        check_online_copy_deadline(deadline)?;
        Self::set_alter_copy_job_replay_watermark(job, read.snapshot_scn);
        Ok(count)
    }

    fn insert_online_copy_batch(
        &self,
        txn_id: u64,
        storage_id: u64,
        codec: &RowCodec,
        headers: &[RowHeader],
        rows: &[Vec<Value>],
    ) -> Result<Vec<RowId>, QueryError> {
        let external = rows
            .iter()
            .map(|values| self.externalize_row_lobs(storage_id, codec, values))
            .collect::<Result<Vec<_>, _>>()?;
        self.with_heap_read(storage_id, |heap| {
            heap.insert_mvcc_batch(txn_id, headers, rows, &external)
        })
    }

    fn flush_online_copy_shadow(&self, shadow: &TableSchema) -> Result<(), QueryError> {
        self.flush_online_copy_vectors(shadow, shadow.id)?;
        // Only copy immutable flush handles under the heap latch. Holding its
        // read guard throughout writeback would block ordinary heap writers.
        let heap = self.heap_handle(shadow.id)?;
        let (heap_key, heap_file, durability) = {
            let heap = heap.read();
            (
                heap.file_key.clone(),
                heap.file.try_clone().map_err(io_err)?,
                heap.durability(),
            )
        };
        if durability != DurabilityMode::Memory {
            self.buffer_pool.flush_file(&heap_key)?;
            if durability == DurabilityMode::Strict {
                heap_file.sync_data().map_err(io_err)?;
            }
        }
        for index in shadow.indexes.iter().filter(|index| !index.is_global()) {
            self.with_index_read(shadow.id, &index.name, |file| file.flush())?;
        }
        let lob = self.overflow_path(shadow.id);
        if lob.exists() {
            let overflow = self.overflow_handle(shadow.id)?;
            let (key, file) = {
                let overflow = overflow.read();
                (
                    overflow.file_key.clone(),
                    overflow
                        .file
                        .as_ref()
                        .map(File::try_clone)
                        .transpose()
                        .map_err(io_err)?,
                )
            };
            self.buffer_pool.flush_file(&key)?;
            if self.config.durability == DurabilityMode::Strict {
                if let Some(file) = file {
                    file.sync_all().map_err(io_err)?;
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod online_copy_mapping_tests {
    use super::*;

    #[test]
    fn spilled_online_copy_map_matches_oracle_across_dense_and_sparse_updates() {
        let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
        let mut map = OnlineCopyRows::new(dir.path(), 5).unwrap();
        map.spill().unwrap();
        let mut expected = BTreeMap::new();
        let mut state = 17u64;
        for _ in 0..3000 {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            let page = [1, 2, 3, 9999, 524288][(state.rotate_right(17) % 5) as usize];
            let slot = [0, 1, 3, 255, 256, u16::MAX][(state.rotate_right(31) % 6) as usize];
            let row = RowId::new(page, slot);
            if state & 3 == 0 {
                assert_eq!(map.remove(&row).unwrap(), expected.remove(&row));
            } else {
                let shadow = crate::storage::DmlRowRef {
                    storage_id: state,
                    row_id: RowId::new((state >> 32) as u32, state as u16),
                };
                map.insert(row, shadow).unwrap();
                expected.insert(row, shadow);
            }
        }
        for (row, shadow) in expected {
            assert_eq!(map.remove(&row).unwrap(), Some(shadow));
            assert_eq!(map.remove(&row).unwrap(), None);
        }
        assert!(
            map.dense_pages.len() * std::mem::size_of::<OnlineCopyMapPage>()
                <= ONLINE_COPY_MAP_DIRECTORY_BYTES
        );
    }

    #[test]
    fn spilled_online_copy_map_packs_pages_and_keeps_sparse_routes_stable() {
        let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
        let mut map = OnlineCopyRows::new(dir.path(), 4).unwrap();
        let shadow = crate::storage::DmlRowRef {
            storage_id: 7,
            row_id: RowId::new(4, 2),
        };
        map.spill().unwrap();
        for page in 0..1000 {
            for slot in 0..4 {
                map.insert(RowId::new(page, slot), shadow).unwrap();
            }
        }
        assert_eq!(map.dense_bytes, 4000 * 16);
        assert!(map.spill.as_ref().unwrap().writes <= 16);
        let late = RowId::new(3, 7);
        map.insert(late, shadow).unwrap();
        let late_offset = map.disk_offset(late, false);
        assert!(late_offset >= ONLINE_COPY_MAP_SPARSE_BASE);
        map.insert(RowId::new(999, 8), shadow).unwrap();
        assert_eq!(map.disk_offset(late, false), late_offset);
        assert_eq!(map.remove(&late).unwrap(), Some(shadow));
        map.insert(late, shadow).unwrap();
        let bytes = map.charge.bytes();
        let length = map.dense_pages.len();
        map.prepare_final_tail().unwrap();
        let outside = RowId::new(length as u32 + 100, 2);
        map.insert(outside, shadow).unwrap();
        assert_eq!(map.charge.bytes(), bytes);
        assert_eq!(map.dense_pages.len(), length);
        assert!(map.disk_offset(outside, false) >= ONLINE_COPY_MAP_SPARSE_BASE);
        for page in (0..1000).rev() {
            for slot in (0..4).rev() {
                assert_eq!(map.remove(&RowId::new(page, slot)).unwrap(), Some(shadow));
            }
        }
        for row in [late, outside, RowId::new(999, 8)] {
            assert_eq!(map.remove(&row).unwrap(), Some(shadow));
            assert_eq!(map.remove(&row).unwrap(), None);
        }
        let high = RowId::new(u32::MAX, u16::MAX);
        assert_eq!(
            map.disk_offset(high, false),
            ONLINE_COPY_MAP_SPARSE_BASE + (1u64 << 52) - 16
        );
    }

    #[test]
    fn spilled_online_copy_map_batches_writes_and_preserves_evicted_updates() {
        for buffered in [true, false] {
            let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
            let mut map = OnlineCopyRows::new(dir.path(), 3).unwrap();
            map.spill().unwrap();
            if !buffered && map.spill.as_mut().unwrap().block.take().is_some() {
                map.charge.shrink(ONLINE_COPY_MAP_BLOCK_BYTES);
            }
            assert_eq!(map.spill.as_ref().unwrap().block.is_some(), buffered);
            let shadow = crate::storage::DmlRowRef {
                storage_id: u64::MAX,
                row_id: RowId::new(u32::MAX, u16::MAX),
            };
            for page in 1..=8 {
                for slot in 0..512 {
                    map.insert(RowId::new(page, slot), shadow).unwrap();
                }
            }
            let writes = map.spill.as_ref().unwrap().writes;
            assert_eq!(writes, if buffered { 15 } else { 4096 });
            // Visit both ends of each block, including the current dirty block,
            // then evict cleared slots and verify that they stay absent.
            for page in (1..=8).rev() {
                for slot in [511, 256, 255, 0] {
                    let row = RowId::new(page, slot);
                    assert_eq!(map.remove(&row).unwrap(), Some(shadow));
                    assert_eq!(map.remove(&row).unwrap(), None);
                }
            }
            for page in 1..=8 {
                for slot in 0..512 {
                    let expected = if [0, 255, 256, 511].contains(&slot) {
                        None
                    } else {
                        Some(shadow)
                    };
                    assert_eq!(map.remove(&RowId::new(page, slot)).unwrap(), expected);
                }
            }
            assert_eq!(map.remove(&RowId::new(9999, 500)).unwrap(), None);
            let replaced = crate::storage::DmlRowRef {
                storage_id: 0,
                ..shadow
            };
            map.insert(RowId::new(9999, 500), shadow).unwrap();
            map.insert(RowId::new(9999, 500), replaced).unwrap();
            assert_eq!(map.remove(&RowId::new(9999, 500)).unwrap(), Some(replaced));
            assert_eq!(map.remove(&RowId::new(1, 1)).unwrap(), None);
            assert_eq!(map.remove(&RowId::new(9999, 500)).unwrap(), None);
        }
        assert_eq!(
            OnlineCopyRows::offset(RowId::new(u32::MAX, u16::MAX)),
            (1u64 << 52) - 16
        );
    }

    #[test]
    fn spilled_online_copy_map_preserves_absence_replacement_and_large_row_ids() {
        let dir = tempfile::tempdir().unwrap();
        let mut map = OnlineCopyRows::new(dir.path(), 1).unwrap();
        let rows = [
            RowId::new(0, 0),
            RowId::new(4, 123),
            RowId::new(65537, 65535),
        ];
        for (i, row) in rows.iter().enumerate() {
            map.insert(
                *row,
                crate::storage::DmlRowRef {
                    storage_id: 5,
                    row_id: RowId::new(10 + i as u32, 2),
                },
            )
            .unwrap();
        }
        map.spill().unwrap();
        assert_eq!(map.remove(&RowId::new(3, 10)).unwrap(), None);
        for (i, row) in rows.iter().enumerate() {
            assert_eq!(
                map.remove(row).unwrap(),
                Some(crate::storage::DmlRowRef {
                    storage_id: 5,
                    row_id: RowId::new(10 + i as u32, 2)
                })
            );
            assert_eq!(map.remove(row).unwrap(), None);
            map.insert(
                *row,
                crate::storage::DmlRowRef {
                    storage_id: 6,
                    row_id: RowId::new(20, 3),
                },
            )
            .unwrap();
            assert_eq!(
                map.remove(row).unwrap(),
                Some(crate::storage::DmlRowRef {
                    storage_id: 6,
                    row_id: RowId::new(20, 3)
                })
            );
        }
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
    }
}

impl Database {
    fn delete_online_copy_value(
        &self,
        target: &TableSchema,
        statistics: Option<&TableSchema>,
        txn: TxnView,
        location: crate::storage::DmlRowRef,
        deadline: Option<Instant>,
        tail_bytes: &mut usize,
    ) -> Result<Option<Value>, QueryError> {
        let old = self
            .read_mvcc_row(location.storage_id, location.row_id)?
            .ok_or_else(|| {
                error(
                    crate::error::catalog::ER_GET_ERRNO,
                    "online ALTER shadow row is missing",
                )
            })?;
        check_online_copy_tail_value(&old.values, deadline, tail_bytes)?;
        if let Some(statistics) = statistics {
            self.maintain_fulltext_statistics(
                txn.txn_id,
                statistics,
                if statistics.is_partitioned() {
                    location.storage_id
                } else {
                    statistics.id
                },
                std::iter::once((Some(old.values.as_slice()), None)),
            )?;
        }
        for index in &target.indexes {
            for key in target.index_keys(index, &old.values)? {
                let (owner, key) = Self::index_write_address(target, index, location.storage_id, key)?;
                self.with_index_dml(owner, &index.name, |file| {
                    file.delete_deferred(txn.txn_id, key, location.row_id, Some(self))
                })?;
            }
        }
        self.log_private_copy_vector_mutation(
            target,
            txn.txn_id,
            location.storage_id,
            location.row_id,
            None,
        )?;
        for index in target.indexes.iter().filter(|index| index.is_vector()) {
            self.vector_graph_mark_deleted(target, index, location.row_id, location.storage_id)?;
        }
        let refs = self.read_row_external_refs(location.storage_id, location.row_id)?;
        self.with_heap_read(location.storage_id, |heap| {
            heap.delete(txn.txn_id, location.row_id)
        })?;
        self.free_external_refs(location.storage_id, &refs);
        Ok(target
            .auto_increment_column_index()
            .and_then(|idx| old.values.get(idx).cloned()))
    }

    fn insert_online_copy_value(
        &self,
        target: &TableSchema,
        statistics: Option<&TableSchema>,
        txn: TxnView,
        values: Vec<Value>,
        private_global: bool,
    ) -> Result<crate::storage::DmlRowRef, QueryError> {
        let storage_id = if target.is_partitioned() {
            target.route_row_to_partition(&values)?.storage_id
        } else {
            target.id
        };
        self.insert_online_copy_value_at(
            target,
            statistics,
            txn,
            values,
            private_global,
            storage_id,
        )
    }

    fn insert_online_copy_value_at(
        &self,
        target: &TableSchema,
        statistics: Option<&TableSchema>,
        txn: TxnView,
        values: Vec<Value>,
        private_global: bool,
        storage_id: u64,
    ) -> Result<crate::storage::DmlRowRef, QueryError> {
        let mut keys = Vec::new();
        for index in &target.indexes {
            for key in target.index_keys(index, &values)? {
                // The live tree enforces the unchanged constraint while a
                // reorganization copies the rows to their new locators.
                if (!index.is_global() || private_global) && index.unique
                    && (index.primary || !key.contains_null())
                {
                    let owner = if index.is_global() { target.id } else { storage_id };
                    let bound = IndexBound { key: key.clone(), inclusive: true };
                    let occupied = self.with_index_read(owner, &index.name, |file| {
                        if index.is_global() {
                            Ok(!file.range_entries_chunk(Some(&bound), Some(&bound), None, 1)?.is_empty())
                        } else {
                            Ok(file.get_unique_one(&key)?.is_some())
                        }
                    })?;
                    if occupied {
                        return Err(duplicate_entry_error(target, index, &key));
                    }
                }
                let (owner, key) = Self::index_write_address(target, index, storage_id, key)?;
                keys.push((owner, &index.name, key));
            }
        }
        let vector_values = target
            .indexes
            .iter()
            .filter(|index| index.is_vector())
            .map(|index| {
                let pos = target.column_index(&index.columns[0])?;
                Ok((index.name.clone(), values.get(pos).cloned()))
            })
            .collect::<Result<Vec<_>, QueryError>>()?;
        let rows = [values];
        let row_id = self.insert_online_copy_batch(
            txn.txn_id,
            storage_id,
            &target.row_codec,
            &[RowHeader::visible(txn.txn_id)],
            &rows,
        )?[0];
        if let Some(statistics) = statistics {
            self.maintain_fulltext_statistics(
                txn.txn_id,
                statistics,
                if statistics.is_partitioned() {
                    storage_id
                } else {
                    statistics.id
                },
                rows.iter().map(|row| (None, Some(row.as_slice()))),
            )?;
        }
        for (owner, name, key) in keys {
            self.with_index_dml(owner, name, |file| {
                file.insert_deferred(txn.txn_id, key, row_id, Some(self))
            })?;
        }
        let mut journal_values = vec![Value::Null; target.columns.len()];
        for (name, value) in &vector_values {
            let index = target
                .indexes
                .iter()
                .find(|index| index.name == *name)
                .ok_or_else(vector::persistence::corrupt)?;
            journal_values[target.column_index(&index.columns[0])?] =
                value.clone().unwrap_or(Value::Null);
        }
        self.log_private_copy_vector_mutation(
            target,
            txn.txn_id,
            storage_id,
            row_id,
            Some(&journal_values),
        )?;
        for (name, value) in vector_values {
            if let Some(Value::Vector(bytes)) = value {
                let graph = self
                    .vector_indexes
                    .read()
                    .get(&(
                        target.id,
                        storage_id,
                        target.active_generation.max(1),
                        normalize_name(&name),
                    ))
                    .cloned();
                if let Some(graph) = graph {
                    let vector = vector::to_f32(&bytes);
                    match graph.as_ref() {
                        VectorGraph::NativeHnsw(g) => g.insert(row_id, bytes)?,
                        VectorGraph::NativeIvf(g) => g.insert(row_id, bytes)?,
                        VectorGraph::Memory(g) => {
                            g.insert(row_id, vector)?;
                        }
                        VectorGraph::Paged(g) => {
                            g.insert_ddl(row_id, &vector)?;
                        }
                    }
                    self.note_vector_snapshot_change(&graph);
                }
            }
        }
        Ok(crate::storage::DmlRowRef { storage_id, row_id })
    }

    fn replay_partitioned_type_copy(
        &self,
        source: &TableSchema,
        target: &TableSchema,
        txn: TxnView,
        job: &Arc<AlterCopyJob>,
        maps: &mut BTreeMap<u64, OnlineCopyRows>,
        counts: &mut BTreeMap<u64, u64>,
        retained: &mut RetainedPartitionCounts,
        strict: bool,
        warnings: &mut Vec<crate::engine::api::SqlWarning>,
        deadline: Option<Instant>,
    ) -> Result<std::collections::BTreeSet<u64>, QueryError> {
        let _timer = OnlineIndexTimer(&DDL_COPY_REPLAY_US, Instant::now());
        let compound_rows = Self::compound_row_plan(job);
        let defaults = if compound_rows.is_none() {
            Some(AlterCopyDefaults::new(source, target, job)?)
        } else {
            None
        };
        let has_auto = defaults
            .as_ref()
            .is_some_and(|defaults| defaults.auto_increment.is_some());
        let statistics = target
            .indexes
            .iter()
            .any(IndexSchema::is_fulltext)
            .then_some(target);
        let snapshot = StorageReadSnapshot::new(self);
        let read = snapshot.txn;
        let rows = self.take_online_copy_ready_rows(job, read)?;
        let mut auto_values = BTreeMap::new();
        let _auto_charge = crate::engine::executor::mem_budget::ControlledMemoryCharge::try_new(
            crate::engine::executor::mem_budget::ControlledMemoryCategory::DdlOnlineLog,
            if has_auto {
                rows.rows.len().saturating_mul(192)
            } else {
                0
            },
        )?;
        let mut tail_bytes = 0usize;
        let mut dirty = std::collections::BTreeSet::new();
        for (storage_id, row_id) in &rows.rows {
            Self::check_alter_copy_cancelled(job)?;
            check_online_copy_deadline(deadline)?;
            let Some(map) = maps.get_mut(storage_id) else {
                continue;
            };
            if let Some(old) = map.remove(row_id)? {
                let assigned = self.delete_online_copy_value(
                    target,
                    statistics,
                    txn,
                    old,
                    deadline,
                    &mut tail_bytes,
                )?;
                if has_auto {
                    if let Some(value) = assigned {
                        auto_values.insert((*storage_id, *row_id), value);
                    }
                }
                dirty.insert(old.storage_id);
                *counts.entry(old.storage_id).or_default() -= 1;
            }
        }
        for (storage_id, row_id) in rows.rows {
            if !maps.contains_key(&storage_id) {
                if let Some(stats) = retained.stats.get_mut(&storage_id) {
                    Self::check_alter_copy_cancelled(job)?;
                    check_online_copy_deadline(deadline)?;
                    let heap = self.heap_handle(storage_id)?;
                    let before = self.is_row_id_visible_with_handle(
                        &heap,
                        source,
                        row_id,
                        retained.watermark,
                    )?;
                    let after = self.is_row_id_visible_with_handle(&heap, source, row_id, read)?;
                    stats.row_count = stats
                        .row_count
                        .checked_add_signed(i64::from(after) - i64::from(before))
                        .ok_or_else(|| {
                            error(
                                crate::error::catalog::ER_GET_ERRNO,
                                "retained partition row count overflow",
                            )
                        })?;
                }
                continue;
            }
            Self::check_alter_copy_cancelled(job)?;
            check_online_copy_deadline(deadline)?;
            let Some(row) = self.read_mvcc_row(storage_id, row_id)? else {
                continue;
            };
            let Some(mut row) = self.visible_row(row, read)? else {
                continue;
            };
            Self::pad_full_row_to_schema(&mut row.values, source);
            let (values, placement) = if let Some(plan) = &compound_rows {
                let Some((destination, values)) = self.prepare_compound_row(
                    target, plan, job, storage_id, row_id, row.values, strict, warnings,
                )?
                else {
                    continue;
                };
                (values, Some(destination))
            } else {
                (
                    self.prepare_alter_copy_values_with_auto(
                        target,
                        row.values,
                        strict,
                        warnings,
                        defaults.as_ref().expect("COPY defaults"),
                        auto_values.remove(&(storage_id, row_id)),
                    )?,
                    None,
                )
            };
            check_online_copy_tail_value(&values, deadline, &mut tail_bytes)?;
            let target_id = if let Some(destination) = placement {
                destination
            } else if target.is_partitioned() {
                target.route_row_to_partition(&values)?.storage_id
            } else {
                target.id
            };
            if !counts.contains_key(&target_id) {
                return Err(error(
                    crate::error::catalog::ER_REORG_OUTSIDE_RANGE,
                    "online partition rewrite would write into a retained leaf",
                ));
            }
            let location = self.insert_online_copy_value_at(
                target,
                statistics,
                txn,
                values,
                target.id != source.id,
                target_id,
            )?;
            dirty.insert(location.storage_id);
            maps.get_mut(&storage_id)
                .unwrap()
                .insert(row_id, location)?;
            *counts.entry(location.storage_id).or_default() += 1;
        }
        check_online_copy_deadline(deadline)?;
        Self::set_alter_copy_job_replay_watermark(job, read.snapshot_scn);
        retained.watermark = read;
        Ok(dirty)
    }

    /// Establish exact retained-leaf counts outside the publication barrier.
    /// The job captures all source leaves, so subsequent replay adjusts only
    /// changed row identities at a common MVCC watermark without a rescan.
    fn snapshot_retained_partition_counts(
        &self,
        source: &TableSchema,
        target: &TableSchema,
        build_ids: &[u64],
        snapshot: TxnView,
        job: &AlterCopyJob,
    ) -> Result<RetainedPartitionCounts, QueryError> {
        let mut result = RetainedPartitionCounts {
            stats: BTreeMap::new(),
            watermark: snapshot,
        };
        if !target.is_partitioned() {
            return Ok(result);
        }
        let built = build_ids.iter().copied().collect::<BTreeSet<_>>();
        for id in target
            .storage_ids()
            .into_iter()
            .filter(|id| !built.contains(id))
        {
            let pages = self.with_heap_read(id, |heap| heap.page_count())?;
            let mut stats = target
                .stats
                .partition_stats
                .get(&id)
                .cloned()
                .unwrap_or_else(crate::storage::PartitionStats::empty);
            stats.row_count = 0;
            stats.heap_page_count = pages;
            for start in (0..pages).step_by(32) {
                Self::check_alter_copy_cancelled(job)?;
                crate::engine::cancel::check_cancelled()?;
                self.scan_rows_columns_storage_streaming_range(
                    source,
                    id,
                    snapshot,
                    &[],
                    start,
                    (start + 32).min(pages),
                    |_| {
                        stats.row_count += 1;
                        Ok(())
                    },
                )?;
            }
            result.stats.insert(id, stats);
        }
        Ok(result)
    }

    fn build_partition_copy_indexes(
        &self,
        target: &TableSchema,
        build_ids: &[u64],
        txn: TxnView,
        check: impl Fn() -> Result<(), QueryError>,
    ) -> Result<(), QueryError> {
        let _timer = OnlineIndexTimer(&DDL_COPY_INDEX_US, Instant::now());
        let _build_timer = OnlineIndexTimer(&DDL_COPY_INDEX_BUILD_US, Instant::now());
        if target.indexes.is_empty() {
            return Ok(());
        }
        for id in build_ids {
            let mut leaf = target.clone();
            leaf.id = *id;
            leaf.partitioning = None;
            leaf.indexes.retain(|index| !index.is_global());
            let mut builders = DdlCopyIndexBuilders::new(&leaf)?;
            let plans = builders.key_plans(&leaf);
            let pages = self.with_heap_read(*id, |heap| heap.page_count())?;
            for page in 0..pages {
                check()?;
                let rows = self.scan_rows_storage_range(&leaf, *id, txn, page, page + 1)?;
                let mut ids = Vec::with_capacity(rows.len());
                let mut batch = Vec::with_capacity(rows.len());
                for mut row in rows {
                    ids.push(row.row_id);
                    let keys = DdlCopyIndexBuilders::prepare_keys(&leaf, &plans, &mut row.values)?;
                    batch.push(DdlCopyPreparedRow {
                        source_row: row.row_id,
                        values: None,
                        payload: Vec::new(),
                        keys,
                    });
                }
                builders.push_prepared_batch(self.data_dir(), batch, &ids)?;
            }
            builders.finish_partition(self, &leaf)?;
        }
        Ok(())
    }

    fn rewrite_partitioned_type_copy<'a>(
        &'a self,
        source: Arc<TableSchema>,
        mut target: TableSchema,
        strict: bool,
        job: Arc<AlterCopyJob>,
        owner: Option<u64>,
        rewrite: Option<PartitionRewriteLayout>,
        mut compound_foreign_keys: Option<CompoundForeignKeyLease<'a>>,
    ) -> Result<Vec<crate::engine::api::SqlWarning>, QueryError> {
        DDL_COPY_TOTAL.fetch_add(1, Ordering::Relaxed);
        let _job_cancel_scope = crate::engine::cancel::enter(job.cancel_token.clone());
        let _binlog = crate::binlog::SessionSqlLogBinGuard::new(false);
        // A private writer transaction alone does not pin RC undo. Register
        // the read horizon atomically with purge before choosing its snapshot.
        let is_reorg = rewrite.is_some();
        let is_compound = rewrite
            .as_ref()
            .is_some_and(|layout| layout.operation == "compound_alter");
        let compound_graph = job
            .compound_catalog
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let compound_rows = Self::compound_row_plan(&job);
        let analyzed = compound_rows.as_ref().is_some_and(|plan| plan.analyze);
        let checked = compound_rows.as_ref().is_some_and(|plan| plan.check);
        let private_globals =
            (!is_reorg || is_compound) && target.indexes.iter().any(IndexSchema::is_global);
        let _capture = self.guard_global_index_publication(private_globals)?;
        let truncate = rewrite
            .as_ref()
            .is_some_and(|layout| layout.operation == "truncate_partition");
        let mut _source_snapshot = if is_reorg {
            None
        } else {
            Some(StorageReadSnapshot::new(self))
        };
        let mut sync_guard = (self.config.durability != DurabilityMode::Memory)
            .then(|| CopyPublicationGuard::new(self, job.job_id)).transpose()?;
        let txn = self.begin_txn()?;
        let _txn = OnlineCopyTxnGuard {
            db: self,
            txn_id: txn.txn_id,
        };
        target.row_generation_txn_id = txn.txn_id;
        for index in target.indexes.iter_mut().filter(|index| index.is_fulltext()) {
            index.fulltext.as_mut().expect("FULLTEXT metadata").snapshot_origin_txn_id = txn.txn_id;
        }
        let source_ids = rewrite
            .as_ref()
            .map(|r| r.source_ids.clone())
            .unwrap_or_else(|| source.storage_ids());
        let mut lock_ids = source_ids.clone();
        lock_ids.push(source.id);
        lock_ids.sort_unstable();
        lock_ids.dedup();
        if !is_reorg {
            self.try_online_index_data_barrier(txn.txn_id, &lock_ids)?;
        }
        if private_globals {
            let new_owner = if target.id == source.id {
                self.catalog_write()?.allocate_table_id()?
            } else {
                target.id
            };
            target.id = new_owner;
            target.active_generation = new_owner;
            for index in target.indexes.iter_mut().filter(|index| index.is_global()) {
                index.global.as_mut().unwrap().file_generation = new_owner;
            }
        }
        let build_ids = if let Some(layout) = &rewrite {
            layout.build_ids.clone()
        } else {
            let build_ids = {
                let mut catalog = self.catalog_write()?;
                (0..source_ids.len())
                    .map(|_| catalog.allocate_table_id())
                    .collect::<Result<Vec<_>, _>>()?
            };
            self.ensure_table_id_highwater(self.current_next_table_id()?)?;
            let remap = source_ids
                .iter()
                .copied()
                .zip(build_ids.iter().copied())
                .collect::<BTreeMap<_, _>>();
            for partition in &mut target.partitioning.as_mut().unwrap().partitions {
                if partition.subpartitions.is_empty() {
                    partition.storage_id = remap[&partition.storage_id];
                } else {
                    for sub in &mut partition.subpartitions {
                        sub.storage_id = remap[&sub.storage_id];
                    }
                }
            }
            build_ids
        };
        let private_global_paths = if private_globals {
            target.partitioning.as_mut().expect("partitioned copy").global_index_members =
                GlobalIndexMembers::from_leaves(
                    build_ids.iter().map(|&id| (id, target.active_generation)),
                );
            target.indexes.iter().filter(|index| index.is_global())
                .map(|index| self.relative_path(
                    &self.index_path_for_table_schema(&target, target.id, &index.name),
                ))
                .collect()
        } else {
            Vec::new()
        };
        target.build_column_index();
        let names = target
            .indexes
            .iter()
            .filter(|index| !index.is_global())
            .map(|index| index.name.clone())
            .collect::<Vec<_>>();
        let mut journal = PartitionReorgJournal {
            rebound_table_id: (target.id != source.id).then_some(target.id),
            private_global_paths,
            global_index_cleanup: Default::default(),
            shadow_global_members: is_reorg
                && !truncate
                && !private_globals
                && target.indexes.iter().any(IndexSchema::is_global),
            global_exchange: None,
            retired_global_members: Self::global_members_for_storage(&source, &source_ids),
            job_id: job.job_id,
            table_id: source.id,
            database: source.database.clone(),
            table_name: source.name.clone(),
            op: rewrite
                .as_ref()
                .map(|r| r.operation.clone())
                .unwrap_or_else(|| "online_type_copy".into()),
            index_names: names.clone(),
            generation: target.active_generation.max(1),
            index_ids: target
                .indexes
                .iter()
                .map(|i| (i.name.clone(), i.index_id))
                .collect(),
            source_sids: source_ids.clone(),
            build_sids: build_ids.clone(),
            phase: PartitionDdlPhase::SnapshotBuild,
            cancel_requested: false,
            copied_rows: 0,
            total_rows: None,
            replay_watermark: None,
            error_message: None,
        };
        self.register_reorg_storage_definition(&build_ids, &target);
        let journal_path = match self.write_partition_reorg_journal(&journal) {
            Ok(path) => path,
            Err(err) => {
                self.unregister_reorg_storage_locs(&build_ids);
                return Err(err);
            }
        };
        let mut committed = false;
        let mut preserve_intent = false;
        let result = (|| {
            validate_row_fits_page(&target)?;
            for id in &build_ids {
                if *id == source.id && is_reorg {
                    self.reclaim_partition_target_before_reuse(*id, &journal)?;
                }
                self.create_logged_file(txn.txn_id, self.table_path(*id), Vec::new())?;
                self.set_cached_heap_codec(*id, target.row_codec.clone())?;
            }
            if is_compound {
                if let Some(owner) = owner {
                    if let Some(lease) = &mut compound_foreign_keys {
                        self.arm_compound_foreign_keys(lease, &source, &target, &job, owner)?;
                    } else if compound_graph.is_none() {
                        compound_foreign_keys =
                            self.prepare_compound_foreign_keys(&source, &target, &job, owner)?;
                    }
                    lock_ids = Self::compound_copy_lock_ids(&source, &job);
                }
            }
            // File creation and codec/LOB initialization need only SU: the
            // targets are private. Drain writers and choose the copy snapshot
            // afterwards, so preparation I/O does not hold X and transactions
            // that wrote before capture registration are included in the scan.
            let mut source_read = txn;
            let mut prepare_hold = None;
            if let Some(layout) = &rewrite {
                let owner = owner.ok_or_else(|| {
                    error(
                        crate::error::catalog::ER_NOT_SUPPORTED_YET,
                        "online partition rewrite requires a SQL metadata lock owner",
                    )
                })?;
                let started = Instant::now();
                if is_compound {
                    self.online_index_barrier_checked(
                        &source,
                        owner,
                        false,
                        MdlLockType::SharedNoWrite,
                        || Self::check_alter_copy_cancelled(&job),
                    )?;
                } else {
                    self.online_table_exclusive_barrier(&source, owner, layout.timeout, || {
                        Self::check_alter_copy_cancelled(&job)
                    })?;
                }
                DDL_COPY_BARRIER_WAIT_US
                    .fetch_add(started.elapsed().as_micros() as u64, Ordering::Relaxed);
                prepare_hold = Some(OnlineCopyHoldTimer(Instant::now()));
                self.try_online_index_data_barrier_mode(txn.txn_id, &lock_ids, is_compound)?;
                let pin = StorageReadSnapshot::new(self);
                source_read = pin.txn;
                _source_snapshot = Some(pin);
            }
            if let Some(owner) = owner {
                for id in &lock_ids {
                    self.table_locks_sharded
                        .downgrade_exclusive_to_intent_shared(txn.txn_id, *id)?;
                }
                self.release_mdl_duration(owner, MdlDuration::Transaction);
                self.notify_non_row_lock_waiters();
            }
            drop(prepare_hold);
            let mut retained = self.snapshot_retained_partition_counts(
                &source,
                &target,
                &build_ids,
                source_read,
                &job,
            )?;
            let mut maps = BTreeMap::new();
            // TRUNCATE publishes empty replacement leaves at the final
            // barrier. Source writes in those leaves are intentionally
            // discarded, including writes committed during preparation.
            // Only retained-leaf population changes need replay; an absent
            // mapping already selects that path in the shared replay code.
            let copy_sources = if truncate { &[][..] } else { &source_ids[..] };
            for id in copy_sources {
                let mut map = OnlineCopyRows::new(self.data_dir(), job.job_id)?;
                map.spill_path = self
                    .data_dir
                    .join(format!(".alter-copy-map-{}-{id}", job.job_id));
                maps.insert(*id, map);
            }
            let mut warnings = Vec::new();
            let mut counts = build_ids
                .iter()
                .map(|id| (*id, 0))
                .collect::<BTreeMap<u64, u64>>();
            #[cfg(test)]
            self.pause_ddl_backfill_for_test();
            let defaults = if compound_rows.is_none() {
                Some(AlterCopyDefaults::new(&source, &target, &job)?)
            } else {
                None
            };
            let scan_timer = OnlineIndexTimer(&DDL_COPY_SCAN_US, Instant::now());
            for source_id in copy_sources {
                let pages = self.with_heap_read(*source_id, |heap| heap.page_count())?;
                DDL_COPY_SOURCE_BYTES
                    .fetch_add(pages.saturating_mul(PAGE_SIZE as u64), Ordering::Relaxed);
                // One physical page bounds the external-value materialization cohort.
                for page in 0..pages {
                    Self::check_alter_copy_cancelled(&job)?;
                    let rows = self.scan_rows_storage_range(
                        &source,
                        *source_id,
                        source_read,
                        page,
                        page + 1,
                    )?;
                    if is_reorg {
                        note_reorg_batch_rows(rows.len());
                    }
                    let mut buckets = BTreeMap::<u64, Vec<(RowId, Vec<Value>)>>::new();
                    for row in rows {
                        let (values, placement) = if let Some(plan) = &compound_rows {
                            let mut values = row.values;
                            Self::pad_full_row_to_schema(&mut values, &source);
                            let Some((destination, values)) = self.prepare_compound_row(
                                &target,
                                plan,
                                &job,
                                *source_id,
                                row.row_id,
                                values,
                                strict,
                                &mut warnings,
                            )?
                            else {
                                continue;
                            };
                            (values, Some(destination))
                        } else {
                            (
                                self.prepare_alter_copy_values(
                                    &target,
                                    row.values,
                                    strict,
                                    &mut warnings,
                                    defaults.as_ref().expect("COPY defaults"),
                                )?,
                                None,
                            )
                        };
                        let target_id = if let Some(destination) = placement {
                            destination
                        } else if target.is_partitioned() {
                            target.route_row_to_partition(&values)?.storage_id
                        } else {
                            target.id
                        };
                        if !counts.contains_key(&target_id) {
                            return Err(error(
                                crate::error::catalog::ER_REORG_OUTSIDE_RANGE,
                                "online partition rewrite would write into a retained leaf",
                            ));
                        }
                        buckets
                            .entry(target_id)
                            .or_default()
                            .push((row.row_id, values));
                    }
                    for (target_id, rows) in buckets {
                        let source_rows = rows.iter().map(|r| r.0).collect::<Vec<_>>();
                        let values = rows.into_iter().map(|r| r.1).collect::<Vec<_>>();
                        let _charge = crate::engine::executor::mem_budget::ControlledMemoryCharge::try_new(
                            crate::engine::executor::mem_budget::ControlledMemoryCategory::DdlCopy,
                            values.iter().map(|v|crate::engine::executor::mem_budget::estimate_row_bytes(v)).sum(),
                        )?;
                        let headers = vec![RowHeader::visible(txn.txn_id); values.len()];
                        let inserted = self.insert_online_copy_batch(
                            txn.txn_id,
                            target_id,
                            &target.row_codec,
                            &headers,
                            &values,
                        )?;
                        if owner.is_some() {
                            for (source_row, row_id) in source_rows.into_iter().zip(inserted) {
                                maps.get_mut(source_id).unwrap().insert(
                                    source_row,
                                    crate::storage::DmlRowRef {
                                        storage_id: target_id,
                                        row_id,
                                    },
                                )?;
                            }
                        }
                        *counts.entry(target_id).or_default() += values.len() as u64;
                        Self::advance_alter_copy_job_copied_by(&job, values.len() as u64);
                    }
                }
            }
            drop(scan_timer);
            Self::set_alter_copy_job_state(&job, "INDEX_BUILD");
            self.build_partition_copy_indexes(&target, &build_ids, txn, || {
                Self::check_alter_copy_cancelled(&job)
            })?;
            if private_globals {
                for index in target.iter_public_indexes().filter(|index| index.is_global()) {
                    let mut file = self.build_global_index_file(&target, index)?;
                    file.flush()?;
                    self.log_global_index_baseline(
                        &self.index_path_for_table_schema(&target, target.id, &index.name),
                    )?;
                    file.retain_buffered_pages_on_drop();
                    self.publish_index_handle(
                        target.id, &index.name, Arc::new(parking_lot::RwLock::new(file)),
                    );
                }
            }
            if journal.shadow_global_members {
                self.build_shadow_global_members(&target, &build_ids, txn.txn_id)?;
            }
            for id in &build_ids {
                self.build_online_copy_vectors(&target, *id)?;
            }
            for id in &build_ids {
                self.backfill_copied_fulltext_statistics(txn, &target, *id, *id)?;
            }
            self.prepare_compound_partition_maintenance(&source, &mut target, txn, &job)?;
            Self::set_alter_copy_job_state(&job, "CATCH_UP");
            let mut _held = None;
            let mut reader_drain = None;
            if let Some(owner) = owner {
                for attempt in 0..32 {
                    self.replay_partitioned_type_copy(
                        &source,
                        &target,
                        txn,
                        &job,
                        &mut maps,
                        &mut counts,
                        &mut retained,
                        strict,
                        &mut warnings,
                        None,
                    )?;
                    for id in source_ids.iter().filter(|_| source.id == target.id).chain(&build_ids) {
                        let mut leaf = target.clone();
                        leaf.id = *id;
                        self.flush_online_copy_shadow(&leaf)?;
                        self.flush_online_copy_vectors(&target, *id)?;
                    }
                    if let Some(guard) = &mut sync_guard {
                        for id in &build_ids { guard.retain_storage(&target, *id)?; }
                    }
                    if private_globals {
                        for index in target.iter_public_indexes().filter(|index| index.is_global()) {
                            self.with_index_read(target.id, &index.name, |file| file.flush())?;
                            if let Some(guard) = &mut sync_guard {
                                guard.retain_file(&self.index_path_for_table_schema(&target, target.id, &index.name))?;
                            }
                        }
                    }
                    for map in maps.values_mut() {
                        map.prepare_final_tail()?;
                    }
                    if let Some(plan) = &compound_rows {
                        plan.prepare_final_tail()?;
                    }
                    let certification =
                        self.certify_compound_foreign_keys(&source, &target, &target, txn, &job)?;
                    #[cfg(test)]
                    if is_reorg && attempt == 0 {
                        self.pause_ddl_backfill_for_test();
                    }
                    #[cfg(test)]
                    if attempt == 0 {
                        let hook = self.online_copy_publish_test_hook.lock().unwrap().take();
                        if let Some(hook) = hook {
                            hook.pause();
                        }
                    }
                    let started = Instant::now();
                    if Self::compound_copy_context(&job).is_some() {
                        self.compound_copy_barrier(&source, &job, owner)?;
                    } else if let Some(layout) = &rewrite {
                        self.online_table_exclusive_barrier(
                            &source,
                            owner,
                            layout.timeout,
                            || Self::check_alter_copy_cancelled(&job),
                        )?;
                    } else {
                        self.online_index_barrier_checked(
                            &source,
                            owner,
                            false,
                            MdlLockType::Exclusive,
                            || Self::check_alter_copy_cancelled(&job),
                        )?;
                    }
                    DDL_COPY_BARRIER_WAIT_US
                        .fetch_add(started.elapsed().as_micros() as u64, Ordering::Relaxed);
                    let held = OnlineCopyHoldTimer(Instant::now());
                    self.try_online_index_data_barrier(txn.txn_id, &lock_ids)?;
                    let tail = job.changes.len();
                    let certified = certification.as_ref().is_none_or(|c| c.stable(&job));
                    if certified && tail <= 1024 {
                        if let Some(certification) = certification {
                            certification.result?;
                        }
                        DDL_COPY_FINAL_TAIL_ROWS.fetch_add(tail as u64, Ordering::Relaxed);
                        let dirty_targets = self.replay_partitioned_type_copy(
                            &source,
                            &target,
                            txn,
                            &job,
                            &mut maps,
                            &mut counts,
                            &mut retained,
                            strict,
                            &mut warnings,
                            Some(online_copy_deadline()),
                        )?;
                        // Every target was flushed before taking X. Only
                        // tail-touched leaves require a second flush here.
                        for id in &dirty_targets {
                            if let Some(guard) = &mut sync_guard {
                                guard.retain_storage(&target, *id)?;
                                guard.pending = true;
                                self.flush_copy_storage_pages_without_sync(&target, *id)?;
                            }
                        }
                        if private_globals && !dirty_targets.is_empty() {
                            for index in target.iter_public_indexes().filter(|index| index.is_global()) {
                                self.with_index_read(target.id, &index.name, |file| file.flush_without_sync())?;
                            }
                            if let Some(guard) = &mut sync_guard {
                                guard.pending = true;
                            }
                        }
                        _held = Some(held);
                        break;
                    }
                    if reader_drain.is_none() {
                        reader_drain = Some(self.retain_online_reader_drain(&source, owner)?);
                    }
                    for id in &lock_ids {
                        self.table_locks_sharded
                            .downgrade_exclusive_to_intent_shared(txn.txn_id, *id)?;
                    }
                    self.release_mdl_duration(owner, MdlDuration::Transaction);
                    self.notify_non_row_lock_waiters();
                    if attempt == 31 {
                        return Err(error(
                            crate::error::catalog::ER_LOCK_WAIT_TIMEOUT,
                            "online partition ALTER could not converge",
                        ));
                    }
                }
            } else {
                for id in &build_ids {
                    let mut leaf = target.clone();
                    leaf.id = *id;
                    self.flush_online_copy_shadow(&leaf)?;
                    self.flush_online_copy_vectors(&target, *id)?;
                }
            }
            if (is_reorg || private_globals) && partition_reorg_crash_at("before_swap") {
                preserve_intent = true;
                return Ok(warnings);
            }
            Self::enter_alter_copy_finalizing(&job)?;
            if source.id != target.id {
                if is_compound {
                    let retirement = self.build_drop_table_intent(&source)?;
                    self.stage_table_retirement(&retirement)?;
                    if source.auto_increment_column_index().is_some() {
                        let maximum = self
                            .auto_increment_state(source.id, 0)?
                            .max_value
                            .load(Ordering::Acquire);
                        job.auto_increment_max.fetch_max(maximum, Ordering::Relaxed);
                    }
                } else {
                    self.stage_rebound_partition_owner(&source, &target)?;
                }
            }
            let _auto_increment_publication =
                self.publish_alter_copy_auto_increment(&target, &job, &target)?;
            if is_reorg {
                let live = self.table(&source.qualified_name())?;
                if !analyzed {
                    target.stats = live.stats.clone();
                }
                for id in &source_ids {
                    target.stats.partition_stats.remove(id);
                }
                journal.phase = PartitionDdlPhase::Publishing;
                self.update_partition_reorg_journal(&journal_path, &mut journal)?;
            } else {
                target.stats.partition_stats.clear();
            }
            for id in &build_ids {
                let mut stats = if analyzed {
                    target
                        .stats
                        .partition_stats
                        .remove(id)
                        .unwrap_or_else(crate::storage::PartitionStats::empty)
                } else {
                    crate::storage::PartitionStats::empty()
                };
                if checked {
                    stats.check_ok = Some(true);
                }
                stats.row_count = counts.get(id).copied().unwrap_or(0);
                stats.heap_page_count = self.with_heap_read(*id, |heap| heap.page_count())?;
                if target.is_partitioned() {
                    target.stats.partition_stats.insert(*id, stats);
                }
            }
            if target.is_partitioned() {
                let mut stats = std::mem::take(&mut target.stats.partition_stats);
                for (id, mut retained_stats) in retained.stats {
                    retained_stats.heap_page_count =
                        self.with_heap_read(id, |heap| heap.page_count())?;
                    stats.insert(id, retained_stats);
                }
                target.stats.row_count = stats.values().map(|s| s.row_count).sum();
                target.stats.partition_stats = stats;
            } else {
                target.stats.row_count = counts.values().sum();
            }
            target.stats.heap_page_count = if target.is_partitioned() {
                target
                    .stats
                    .partition_stats
                    .values()
                    .map(|s| s.heap_page_count)
                    .sum()
            } else {
                self.with_heap_read(target.id, |heap| heap.page_count())?
            };
            if let Some(plan) = &compound_rows {
                if analyzed
                    && plan.analysis_epoch.load(Ordering::Acquire)
                        != job.changes.captured_entries.load(Ordering::Acquire)
                {
                    target.stats.modified_rows_since_analyze =
                        target.stats.modified_rows_since_analyze.max(1);
                }
            }
            let key = target.qualified_name();
            if let Some(graph) = &compound_graph {
                self.publish_compound_catalog_graph(graph, &mut target)?;
            } else {
                let mut catalog = self.catalog_write()?;
                catalog.tables.insert(key.clone(), Arc::new(target.clone()));
                if Self::compound_copy_context(&job).is_some() {
                    build_fk_runtime(&mut catalog);
                }
            }
            if compound_graph.is_none() {
                self.note_compound_foreign_key_publication(&job)?;
            }
            self.note_catalog_table(source.id);
            if source.id != target.id {
                self.note_catalog_table(target.id);
            }
            #[cfg(test)]
            self.copy_file_test_point(3)?;
            if let Err(err) = self.commit_catalog_txn_existing(txn) {
                self.quarantine_mvcc(format!(
                    "online partition publication failed; restart recovery required: {}",
                    err.message()
                ));
                preserve_intent = true;
                return Err(err);
            }
            self.drop_table_modification_delta(source.id);
            committed = true;
            if source.id != target.id {
                self.finish_retired_table_publication(&source);
                self.request_catalog_retirement_cleanup();
            }
            #[cfg(test)]
            self.copy_file_test_point(4)?;
            if (is_reorg || private_globals) && partition_reorg_crash_at("after_swap") {
                preserve_intent = true;
            }
            self.primary_definition_highwater
                .fetch_max(self.visible_scn(), Ordering::Release);
            self.table_locks_sharded
                .set_schema_floor(target.id, target.schema_version);
            for id in &build_ids {
                self.table_locks_sharded
                    .set_schema_floor(*id, target.schema_version);
            }
            if !analyzed {
                if let Err(err) = self.mark_table_stats_stale(&key, target.stats.row_count.max(1)) {
                    log_message(format!(
                        "committed partition DDL statistics refresh pending: {}",
                        err.message()
                    ));
                }
            }
            Ok(warnings)
        })();
        if let Some(lease) = &mut compound_foreign_keys {
            lease.completed = committed;
            lease.failure = result.as_ref().err().cloned();
        }
        if result.is_err() && !committed && !self.mvcc_quarantined.load(Ordering::Acquire) {
            if let Some(graph) = &compound_graph {
                self.restore_compound_catalog_graph(graph);
            } else {
                self.restore_compound_foreign_key_publication(&job);
            }
        }
        if committed {
            let graphs = self.vector_indexes.read();
            job.retired_vector_graphs
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .extend(
                    graphs
                        .iter()
                        .filter(|((tid, sid, _, _), _)| {
                            *tid == source.id && source_ids.contains(sid)
                        })
                        .map(|(_, graph)| graph.clone()),
                );
        }
        let rollback = !committed && !self.mvcc_quarantined.load(Ordering::Acquire);
        if let Some(owner) = owner {
            if rollback {
                for id in &lock_ids {
                    if self.table_locks_sharded.holds_exclusive(txn.txn_id, *id) {
                        self.table_locks_sharded
                            .downgrade_exclusive_to_intent_shared(txn.txn_id, *id)?;
                    }
                }
            }
            self.release_mdl_duration(owner, MdlDuration::Transaction);
            self.notify_non_row_lock_waiters();
        }
        if rollback {
            #[cfg(test)]
            self.copy_file_test_point(7)?;
            let _ = self.rollback_txn(txn.txn_id);
        }
        #[cfg(test)]
        self.copy_file_test_point(5)?;
        if let Some(guard) = &mut sync_guard {
            if let Err(err) = guard.sync() {
                self.quarantine_mvcc(format!("partition COPY deferred sync needs recovery: {}", err.message()));
                self.unregister_reorg_storage_locs(&build_ids);
                return Err(err);
            }
        }
        #[cfg(test)]
        self.copy_file_test_point(6)?;
        if preserve_intent {
            self.unregister_reorg_storage_locs(&build_ids);
            return result;
        }
        journal.phase = if committed {
            PartitionDdlPhase::Cleanup
        } else {
            PartitionDdlPhase::Failed
        };
        journal.error_message = result.as_ref().err().map(|err| err.message().to_string());
        if let Err(err) = self.update_partition_reorg_journal(&journal_path, &mut journal) {
            self.unregister_reorg_storage_locs(&build_ids);
            if committed {
                log_message(format!(
                    "committed partition DDL cleanup journal pending: {}",
                    err.message()
                ));
                return result;
            }
            return Err(err);
        }
        if committed && source.id != target.id {
            self.unregister_reorg_storage_locs(&build_ids);
            self.remove_partition_reorg_journal(&journal_path)?;
            return result;
        }
        if journal.shadow_global_members
            || committed
            && (self.partition_cleanup_background.load(Ordering::Acquire)
                || target.indexes.iter().any(IndexSchema::is_global))
        {
            self.unregister_reorg_storage_locs(&build_ids);
            return result;
        }
        if !committed && private_globals {
            for index in target.iter_public_indexes().filter(|index| index.is_global()) {
                self.remove_index_cache_entry(target.id, &index.name)?;
            }
            self.remove_private_global_files(&journal.private_global_paths)?;
        }
        let victims = if committed { &source_ids } else { &build_ids };
        self.vector_indexes
            .write()
            .retain(|(tid, sid, _, _), _| *tid != source.id || !victims.contains(sid));
        let mut cleanup_error = None;
        for id in victims {
            let _ = self.remove_heap_cache_entry(*id);
            let _ = self.remove_overflow_cache_entry(*id);
            for name in &names {
                let _ = self.remove_index_cache_entry(*id, name);
            }
            if let Err(err) = self.remove_partition_storage_files(
                &source.database,
                &source.name,
                source.id,
                *id,
                &names,
                &journal,
            ) {
                cleanup_error.get_or_insert(err);
            }
        }
        self.unregister_reorg_storage_locs(&build_ids);
        if cleanup_error.is_none() {
            if let Err(err) = self.remove_partition_reorg_journal(&journal_path) {
                cleanup_error = Some(err);
            }
        }
        if committed {
            if let Some(err) = cleanup_error {
                log_message(format!(
                    "committed partition DDL cleanup pending: {}",
                    err.message()
                ));
            }
            return result;
        }
        match (result, cleanup_error) {
            (Err(err), _) | (Ok(_), Some(err)) => Err(err),
            (Ok(warnings), None) => Ok(warnings),
        }
    }
}

struct OnlineCopyReadyRows {
    rows: Vec<(u64, RowId)>,
    _charge: crate::engine::executor::mem_budget::ControlledMemoryCharge,
}

struct RetainedPartitionCounts {
    stats: BTreeMap<u64, crate::storage::PartitionStats>,
    watermark: TxnView,
}

fn online_copy_scratch(data_dir: &Path) -> Result<File, QueryError> {
    let seq = NEXT_INDEX_SORT_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let path = data_dir.join(format!(".alter-copy-log-{}-{seq}", std::process::id()));
    let file = OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .open(&path)
        .map_err(io_err)?;
    fs::remove_file(path).map_err(io_err)?;
    Ok(file)
}

impl std::fmt::Debug for AlterCopyChangeLog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AlterCopyChangeLog").field("buffered_rows", &self.touched_rows.len())
            .field("spilled_rows", &self.spilled_rows).finish_non_exhaustive()
    }
}

impl AlterCopyChangeLog {
    fn len(&self) -> usize {
        (self.spilled_rows as usize).saturating_add(self.touched_rows.len())
    }

    fn encode(entry: (u64, u64, RowId)) -> [u8; 24] {
        let mut bytes = [0; 24];
        bytes[..8].copy_from_slice(&entry.0.to_le_bytes());
        bytes[8..16].copy_from_slice(&entry.1.to_le_bytes());
        bytes[16..20].copy_from_slice(&entry.2.page_id.to_le_bytes());
        bytes[20..22].copy_from_slice(&entry.2.slot_id.to_le_bytes());
        bytes
    }

    #[cfg(test)]
    fn record(&mut self, entry: (u64, u64, RowId)) -> Result<(), QueryError> {
        self.record_buffered(entry, 4096)
    }

    fn record_buffered(
        &mut self,
        entry: (u64, u64, RowId),
        buffered_rows: usize,
    ) -> Result<(), QueryError> {
        #[cfg(unix)]
        use std::os::unix::fs::FileExt;
        if self.len() >= 64 * 1024 * 1024 / 24 {
            return Err(error(
                crate::error::catalog::ER_OUTOFMEMORY,
                "online ALTER change log reached its 64 MiB limit",
            ));
        }
        if self.touched_rows.len() == self.touched_rows.capacity() {
            let extra = self.touched_rows.capacity().max(64);
            if self.touched_rows.capacity() < buffered_rows
                && self
                    .memory_charge
                    .try_grow_optional(extra * std::mem::size_of::<(u64, u64, RowId)>())
            {
                self.touched_rows.try_reserve_exact(extra).map_err(|_| {
                    error(
                        crate::error::catalog::ER_OUTOFMEMORY,
                        "online ALTER log allocation failed",
                    )
                })?;
            } else {
                if self.spill.is_none() {
                    self.spill = Some(online_copy_scratch(&self.data_dir)?);
                }
                let file = self.spill.as_ref().unwrap();
                for chunk in self.touched_rows.chunks(128) {
                    let mut bytes = [0; 24 * 128];
                    for (i, entry) in chunk.iter().enumerate() {
                        bytes[i * 24..(i + 1) * 24].copy_from_slice(&Self::encode(*entry));
                    }
                    let bytes_written = (chunk.len() * 24) as u64;
                    let _pending = self.spill_charge.as_ref().map_err(Clone::clone)?.reserve_write(bytes_written, bytes_written)?;
                    file.write_all_at(&bytes[..chunk.len() * 24], self.spilled_rows * 24)
                        .map_err(io_err)?;
                    self.spilled_rows += chunk.len() as u64;
                }
                self.touched_rows.clear();
                if self.touched_rows.capacity() == 0 {
                    let _pending = self.spill_charge.as_ref().map_err(Clone::clone)?.reserve_write(24, 24)?;
                    file.write_all_at(&Self::encode(entry), self.spilled_rows * 24)
                        .map_err(io_err)?;
                    self.spilled_rows += 1;
                    return Ok(());
                }
            }
        }
        self.touched_rows.push(entry);
        Ok(())
    }

    fn visit(
        &self,
        mut f: impl FnMut((u64, u64, RowId)) -> Result<(), QueryError>,
    ) -> Result<(), QueryError> {
        #[cfg(unix)]
        use std::os::unix::fs::FileExt;
        if let Some(file) = &self.spill {
            for offset in (0..self.spilled_rows).step_by(128) {
                let count = (self.spilled_rows - offset).min(128) as usize;
                let mut bytes = [0; 24 * 128];
                file.read_exact_at(&mut bytes[..count * 24], offset * 24)
                    .map_err(io_err)?;
                for b in bytes[..count * 24].chunks_exact(24) {
                    f((
                        u64::from_le_bytes(b[..8].try_into().unwrap()),
                        u64::from_le_bytes(b[8..16].try_into().unwrap()),
                        RowId::new(
                            u32::from_le_bytes(b[16..20].try_into().unwrap()),
                            u16::from_le_bytes(b[20..22].try_into().unwrap()),
                        ),
                    ))?;
                }
            }
        }
        for entry in &self.touched_rows {
            f(*entry)?;
        }
        Ok(())
    }
}

struct OnlineCopyTxnGuard<'a> { db: &'a Database, txn_id: u64 }
impl Drop for OnlineCopyTxnGuard<'_> {
    fn drop(&mut self) {
        // An uncertain catalog decision is fail-stop; only restart may undo
        // it. Ordinary pre-decision failures still roll back their candidate.
        if !self.db.mvcc_quarantined.load(Ordering::Acquire)
            && self.db.txns.read().slot(self.txn_id).is_some_and(|slot| slot.status == TxnStatus::Active)
        { let _ = self.db.rollback_txn(self.txn_id); }
    }
}

impl Database {
    fn build_online_copy_vectors(
        &self,
        table: &TableSchema,
        storage_id: u64,
    ) -> Result<(), QueryError> {
        for index in table.indexes.iter().filter(|index| index.is_vector()) {
            self.vector_graph_build_on_ddl_one(table, index, storage_id)?;
        }
        Ok(())
    }
    fn flush_online_copy_vectors(
        &self,
        table: &TableSchema,
        storage_id: u64,
    ) -> Result<(), QueryError> {
        for index in table.indexes.iter().filter(|index| index.is_vector()) {
            let graph = self
                .vector_indexes
                .read()
                .get(&(
                    table.id,
                    storage_id,
                    table.active_generation.max(1),
                    normalize_name(&index.name),
                ))
                .cloned();
            if let Some(graph) = graph {
                match graph.as_ref() {
                    VectorGraph::Paged(g) => g.file().flush()?,
                    VectorGraph::NativeHnsw(g) => {
                        if let Some(file) = g.file() {
                            file.flush_meta(0)?;
                            file.flush()?;
                        }
                    }
                    VectorGraph::NativeIvf(g) => {
                        if let Some(file) = g.file() {
                            file.flush_meta(0)?;
                            file.flush()?;
                        }
                    }
                    VectorGraph::Memory(_) => {}
                }
            }
        }
        Ok(())
    }
}

fn online_copy_deadline() -> Instant {
    let millis = std::env::var("WB_DDL_COPY_MAX_FINAL_MS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|v| *v > 0)
        .unwrap_or(1000)
        .min(60000);
    Instant::now() + Duration::from_millis(millis)
}
// Budget both old and new images. A deleted/shortened FULLTEXT document
// must not bypass the byte limit before its old text is tokenized.
fn check_online_copy_tail_value(
    values: &[Value],
    deadline: Option<Instant>,
    tail_bytes: &mut usize,
) -> Result<(), QueryError> {
    if deadline.is_some() {
        check_online_copy_deadline(deadline)?;
        *tail_bytes = tail_bytes.saturating_add(
            crate::engine::executor::mem_budget::estimate_row_bytes(values),
        );
        if *tail_bytes > 4 * 1024 * 1024 {
            return Err(error(
                crate::error::catalog::ER_LOCK_WAIT_TIMEOUT,
                "online ALTER final tail exceeded 4 MiB; retry the ALTER",
            ));
        }
    }
    Ok(())
}

fn check_online_copy_deadline(deadline: Option<Instant>) -> Result<(), QueryError> {
    if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
        return Err(error(
            crate::error::catalog::ER_LOCK_WAIT_TIMEOUT,
            "online ALTER final tail exceeded its time budget; retry the ALTER",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod online_copy_log_tests {
    use super::*;

    #[test]
    fn ddl_1027_capture_rotation_preserves_concurrent_transactions() {
        std::fs::create_dir_all("/tmp/mydb").unwrap();
        let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
        let capture = AlterCopyCapture::new(dir.path());
        let finished = AtomicUsize::new(0);
        let mut found = BTreeSet::new();
        crate::util::thread_spawn::scope(|scope| {
            for writer in 0..4u64 {
                let capture = &capture;
                let finished = &finished;
                scope.spawn(move || {
                    for n in 0..12000u32 {
                        capture
                            .record(
                                1 + writer + u64::from(n) * 4,
                                writer + 50,
                                [RowId::new(n, 1)],
                            )
                            .unwrap();
                    }
                    finished.fetch_add(1, Ordering::Release);
                });
            }
            loop {
                for batch in capture.take(dir.path()) {
                    batch
                        .visit(|entry| {
                            assert!(found.insert(entry));
                            Ok(())
                        })
                        .unwrap();
                }
                if finished.load(Ordering::Acquire) == 4 && capture.len() == 0 {
                    break;
                }
                std::thread::yield_now();
            }
        });
        assert_eq!(found.len(), 48000);
        assert!(!capture.invalidated.load(Ordering::Acquire));
        // The cap is global, independent of the shard selected by a transaction.
        capture.rows.store(64 * 1024 * 1024 / 24, Ordering::Release);
        assert!(capture.record(1, 50, [RowId::new(0, 0)]).is_err());
        assert!(capture.invalidated.load(Ordering::Acquire));
        capture.rows.store(0, Ordering::Release);
        assert!(capture.record(2, 50, [RowId::new(0, 0)]).is_err());
    }

    #[test]
    #[ignore = "manual online DDL capture contention benchmark"]
    fn ddl_1027_capture_contention_benchmark() {
        std::fs::create_dir_all("/tmp/mydb").unwrap();
        let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
        for writers in [1, 4] {
            for round in 0..3 {
                for sharded in [false, true] {
                    let shared = Mutex::new(AlterCopyChangeLog::new(dir.path()));
                    let capture = AlterCopyCapture::new(dir.path());
                    let start = Instant::now();
                    crate::util::thread_spawn::scope(|scope| {
                        for writer in 0..writers {
                            let shared = &shared;
                            let capture = &capture;
                            scope.spawn(move || {
                                for n in 0..100000u32 {
                                    let txn = u64::from(n) * writers + writer;
                                    let row = RowId::new(n, 1);
                                    if sharded {
                                        capture.record(txn, 50, [row]).unwrap();
                                    } else {
                                        shared.lock().unwrap().record((txn, 50, row)).unwrap();
                                    }
                                }
                            });
                        }
                    });
                    eprintln!("capture writers={writers} round={round} sharded={sharded} rows={} elapsed_us={}", writers * 100000, start.elapsed().as_micros());
                }
            }
        }
    }

    #[test]
    fn disk_log_preserves_transaction_and_partition_identity() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = AlterCopyChangeLog::new(dir.path());
        for i in 0..20000u32 {
            log.record((
                i as u64 / 5,
                10 + i as u64 % 4,
                RowId::new(i / 30, (i % 30) as u16),
            ))
            .unwrap();
        }
        assert!(log.spilled_rows > 0);
        assert_eq!(log.len(), 20000);
        let mut n = 0u32;
        log.visit(|entry| {
            assert_eq!(
                entry,
                (
                    n as u64 / 5,
                    10 + n as u64 % 4,
                    RowId::new(n / 30, (n % 30) as u16)
                )
            );
            n += 1;
            Ok(())
        })
        .unwrap();
        assert_eq!(n, 20000);
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
    }
}

#[cfg(test)]
mod online_copy_tail_reservation_tests {
    use super::*;
    #[test]
    fn final_tail_growth_is_reserved_before_the_barrier() {
        let dir = tempfile::tempdir().unwrap();
        let mut map = OnlineCopyRows::new(dir.path(), 2).unwrap();
        let location = crate::storage::DmlRowRef {
            storage_id: 10,
            row_id: RowId::new(0, 1),
        };
        for i in 0..104000 {
            map.insert(RowId::new(i / 512, (i % 512) as u16), location)
                .unwrap();
        }
        assert!(map.spill.is_none());
        map.prepare_final_tail().unwrap();
        assert!(
            map.spill.is_some(),
            "spill must happen before acquiring the final barrier"
        );
        for i in 104000..105024 {
            map.insert(RowId::new(i / 512, (i % 512) as u16), location)
                .unwrap();
        }
        assert_eq!(
            map.remove(&RowId::new(105023 / 512, (105023 % 512) as u16))
                .unwrap(),
            Some(location)
        );
    }
}

struct PartitionRewriteLayout {
    source_ids: Vec<u64>,
    build_ids: Vec<u64>,
    operation: String,
    timeout: Duration,
}

/// Statistics share the plan-cache revision with DDL, but are not a structural
/// change. Compare all persisted definition fields on the uncommon mismatch
/// path so new schema fields cannot accidentally bypass this safety check.
fn same_online_copy_definition(a: &TableSchema, b: &TableSchema) -> Result<bool, QueryError> {
    if a.id != b.id {
        return Ok(false);
    }
    if a.schema_version == b.schema_version {
        return Ok(true);
    }
    let normalize = |table: &TableSchema| -> Result<serde_json::Value, QueryError> {
        let mut value = serde_json::to_value(table).map_err(|err| {
            error(
                crate::error::catalog::ER_GET_ERRNO,
                format!("cannot compare online ALTER definition: {err}"),
            )
        })?;
        let fields = value.as_object_mut().expect("table schema is an object");
        fields.remove("stats");
        fields.remove("schema_version");
        Ok(value)
    };
    Ok(normalize(a)? == normalize(b)?)
}

#[cfg(test)]
mod table_ddl_audit_storage_tests {
    use super::*;

    fn fixture() -> (tempfile::TempDir, crate::engine::StorageQueryEngine) {
        std::fs::create_dir_all("/tmp/mydb").unwrap();
        let dir = tempfile::Builder::new()
            .prefix("ddl-audit-1012-storage-")
            .tempdir_in("/tmp/mydb")
            .unwrap();
        let mut config = StorageConfig::from_env();
        config.durability = DurabilityMode::Relaxed;
        config.undo_retention = Duration::ZERO;
        let engine =
            crate::engine::StorageQueryEngine::open_with_storage_config_without_background_workers(
                dir.path(),
                config,
            )
            .unwrap();
        (dir, engine)
    }

    #[test]
    fn table_ddl_audit_copy_accepts_stats_revision_but_rejects_structural_change() {
        let (_dir, engine) = fixture();
        engine
            .execute("CREATE TABLE t(id INT PRIMARY KEY,v INT)")
            .unwrap();
        engine.execute("INSERT INTO t VALUES(1,10),(2,20)").unwrap();
        let db = engine.database();
        let source = db.table("test.t").unwrap();
        assert!(db.refresh_table_stats("test.t", false).unwrap());
        let actual = db.table("test.t").unwrap();
        assert!(actual.schema_version > source.schema_version);
        let mut target = source.as_ref().clone();
        target.bump_schema_version();
        db.run_online_type_copy(
            "test.t",
            source.clone(),
            target,
            true,
            9301,
            crate::parser::AlterLock::None,
        )
        .unwrap();
        assert!(db.table("test.t").unwrap().schema_version > actual.schema_version);
        assert!(!db.catalog.online_pinned_ids.read().contains(&source.id));
        assert!(db.refresh_table_stats("test.t", false).unwrap());
        let source = db.table("test.t").unwrap();
        engine.execute("ALTER TABLE t ADD c INT").unwrap();
        let mut target = source.as_ref().clone();
        target.bump_schema_version();
        assert_eq!(
            db.run_online_type_copy(
                "test.t",
                source.clone(),
                target,
                true,
                9302,
                crate::parser::AlterLock::None
            )
            .unwrap_err()
            .code(),
            1412
        );
        assert!(!db.catalog.online_pinned_ids.read().contains(&source.id));
    }

    #[test]
    fn table_ddl_audit_check_detects_corrupt_secondary_partition_page() {
        #[cfg(unix)]
        use std::os::unix::fs::FileExt;
        let (_dir, engine) = fixture();
        engine.execute("CREATE TABLE t(id INT PRIMARY KEY,v INT,KEY vi(v)) PARTITION BY HASH(id) PARTITIONS 2").unwrap();
        engine.execute("INSERT INTO t VALUES(1,10),(2,20)").unwrap();
        let db = engine.database();
        let schema = db.table("test.t").unwrap();
        let check = || {
            let crate::engine::QueryResponse::ResultSet(result) = engine
                .execute("CHECK TABLE t")
                .unwrap()
                .materialize()
                .unwrap()
            else {
                panic!("expected rows")
            };
            result.rows
        };
        assert_eq!(check()[0][2], Value::String("status".into()));
        db.flush_dirty_data().unwrap();
        let sid = schema.storage_ids()[1];
        let path = db.index_path(sid, "vi");
        db.remove_index_cache_entry(sid, "vi").unwrap();
        let file = OpenOptions::new().write(true).open(path).unwrap();
        file.write_all_at(b"BAD!", PAGE_SIZE as u64).unwrap();
        file.sync_all().unwrap();
        let result = check();
        assert!(
            result
                .iter()
                .any(|row| row[2] == Value::String("error".into())
                    && row[3].to_display_string().contains("vi")),
            "{result:?}"
        );
        assert!(
            !result
                .iter()
                .any(|row| row[3] == Value::String("OK".into())),
            "{result:?}"
        );
    }

    #[test]
    fn table_ddl_audit_projected_physical_hole_does_not_replace_decoded_value() {
        let (_dir, engine) = fixture();
        for sql in [
            "CREATE TABLE t(id INT PRIMARY KEY,a INT,b INT)",
            "ALTER TABLE t DROP a",
            "ALTER TABLE t ADD c INT DEFAULT 9",
        ] {
            engine.execute(sql).unwrap();
        }
        let schema = engine.database().table("test.t").unwrap();
        let c = schema.columns.iter().position(|c| c.name == "c").unwrap();
        let plan = ProjectedReadPlan::new(&[c], &schema);
        let mut values = [Value::Int(99)];
        plan.apply(&mut values, &[c], 3, &schema);
        assert_eq!(values, [Value::Int(99)]);
        let mut values = [Value::Null];
        plan.apply(&mut values, &[c], 3, &schema);
        assert_eq!(values, [Value::Null]);
    }
}
