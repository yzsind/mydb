use crate::storage::global_index::{
    global_index_key, resolve_global_index_row, split_global_index_key, GlobalIndexMemberId,
    GlobalIndexMembers,
};

struct GlobalIndexPublicationGuard<'a> {
    _admission: crate::storage::capture::AdmittedPhysicalDdl<'a>,
    _job: ForegroundBulkDdlGuard<'a>,
}

struct GlobalIndexBuildWalGuard<'a> {
    db: &'a Database,
    owner: u64,
}

impl Drop for GlobalIndexBuildWalGuard<'_> {
    fn drop(&mut self) {
        self.db.copy_publication_wal.lock().remove(&self.owner);
    }
}

#[derive(Debug, Default)]
struct ReplicaGlobalIndexImages {
    worker: Option<ReplicaGlobalIndexImageWorker>,
    sealed: BTreeSet<String>,
}

#[derive(Debug)]
struct ReplicaGlobalIndexImageWorker {
    sender: Option<std::sync::mpsc::SyncSender<ReplicaGlobalIndexImageWork>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

enum ReplicaGlobalIndexImageWork {
    Write { lsn: u64, path: String, offset: u64, total: u64, bytes: Vec<u8> },
    Barrier(std::sync::mpsc::Sender<Result<(), QueryError>>),
}

impl ReplicaGlobalIndexImageWorker {
    fn start(data_dir: PathBuf) -> Result<Self, QueryError> {
        let (sender, receiver) = std::sync::mpsc::sync_channel(2);
        let thread = std::thread::Builder::new().name("global-index-replica-image".into())
            .spawn(move || {
                let mut result = Ok(());
                for work in receiver {
                    match work {
                        ReplicaGlobalIndexImageWork::Write { lsn, path, offset, total, bytes } => {
                            if result.is_ok() {
                                result = redo_global_index_image(&data_dir, &path, offset, total, &bytes, lsn);
                            }
                        }
                        ReplicaGlobalIndexImageWork::Barrier(reply) => {
                            if result.is_err() {
                                let _ = reply.send(result);
                                return;
                            }
                            let _ = reply.send(Ok(()));
                        }
                    }
                }
            }).map_err(io_err)?;
        Ok(Self { sender: Some(sender), thread: Some(thread) })
    }

    fn send(&self, work: ReplicaGlobalIndexImageWork) -> Result<(), QueryError> {
        self.sender.as_ref().unwrap().send(work).map_err(|_| {
            error(crate::error::catalog::ER_INDEX_CORRUPT, "replica global index baseline worker stopped")
        })
    }
}

impl Drop for ReplicaGlobalIndexImageWorker {
    fn drop(&mut self) {
        drop(self.sender.take());
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Database {
    fn stage_replica_global_index_baseline(
        &self,
        lsn: u64,
        path: &str,
        offset: u64,
        total: u64,
        bytes: &[u8],
    ) -> Result<(), QueryError> {
        // The receiver has already flushed these WAL records. Keep the
        // restartpoint before the first slice until the file seal is durable.
        if offset == 0 {
            self.replica_vector_state.lock().images.insert(path.to_owned(), lsn);
        }
        let mut state = self.replica_global_index_images.lock();
        if state.worker.is_none() {
            state.worker = Some(ReplicaGlobalIndexImageWorker::start(self.data_dir.clone())?);
        }
        state.worker.as_ref().unwrap().send(ReplicaGlobalIndexImageWork::Write {
            lsn, path: path.to_owned(), offset, total, bytes: bytes.to_vec(),
        })?;
        if offset.checked_add(bytes.len() as u64) == Some(total) {
            state.sealed.insert(path.to_owned());
        }
        Ok(())
    }

    fn await_replica_global_index_baselines(
        &self,
        path: Option<&str>,
        drain_partial: bool,
    ) -> Result<(), QueryError> {
        let mut state = self.replica_global_index_images.lock();
        if !drain_partial && match path {
            Some(path) => !state.sealed.contains(path),
            None => state.sealed.is_empty(),
        } {
            return Ok(());
        }
        let Some(worker) = &state.worker else { return Ok(()); };
        let (sender, receiver) = std::sync::mpsc::channel();
        worker.send(ReplicaGlobalIndexImageWork::Barrier(sender))?;
        receiver.recv().map_err(|_| {
            error(crate::error::catalog::ER_INDEX_CORRUPT, "replica global index baseline barrier failed")
        })??;
        state.sealed.clear();
        // Keep the WAL pin until Public binds this generation. A replica
        // crash during private tail replay can then restart from its image.
        Ok(())
    }

    fn pin_global_index_build_wal(&self, owner: u64) -> GlobalIndexBuildWalGuard<'_> {
        self.copy_publication_wal.lock().insert(owner, self.log_state_atomics.next_lsn());
        GlobalIndexBuildWalGuard { db: self, owner }
    }

    fn log_global_index_baseline(&self, path: &Path) -> Result<(), QueryError> {
        if self.config.durability == DurabilityMode::Memory {
            return Ok(());
        }
        const CHUNK_BYTES: usize = 1024 * 1024;
        let mut file = fs::File::open(path).map_err(io_err)?;
        let total = file.metadata().map_err(io_err)?.len();
        let relative = self.relative_path(path);
        let mut offset = 0;
        let mut last_lsn = 0;
        while offset < total {
            crate::engine::cancel::check_cancelled()?;
            let mut bytes = vec![0; (total - offset).min(CHUNK_BYTES as u64) as usize];
            file.read_exact(&mut bytes).map_err(io_err)?;
            let size = bytes.len() as u64;
            last_lsn = self.append_wal(
                txn_id_for_ddl(),
                WalPayload::GlobalIndexImage {
                    path: relative.clone(),
                    offset,
                    total,
                    bytes,
                },
            )?;
            offset += size;
        }
        crate::wal::LogManager::sync_durable_to(&self.log, last_lsn)?;
        persist_index_image_receipt(&global_index_image_receipt(path), last_lsn)
    }

    fn remove_private_global_files(&self, paths: &[String]) -> Result<(), QueryError> {
        for relative in paths {
            if !is_global_index_image_path(relative) {
                return Err(error(
                    crate::error::catalog::ER_INDEX_CORRUPT,
                    "invalid private global index path in cleanup intent",
                ));
            }
            let path = self.data_dir.join(relative);
            self.delete_logged_file(txn_id_for_ddl(), path.clone())?;
            self.delete_logged_file(txn_id_for_ddl(), global_index_image_receipt(&path))?;
            let incoming = path.with_extension("idx.incoming");
            match fs::remove_file(incoming) {
                Ok(()) => {}
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => return Err(io_err(err)),
            }
        }
        Ok(())
    }

    fn guard_global_index_publication(
        &self,
        writes_baseline: bool,
    ) -> Result<Option<GlobalIndexPublicationGuard<'_>>, QueryError> {
        if !writes_baseline {
            return Ok(None);
        }
        // A native seed resumes at a fixed WAL boundary. Drain the job
        // before selecting that boundary so it cannot bisect a private image.
        let job = self.enter_foreground_bulk_ddl();
        let admission = self.capture.admit_physical_ddl()?;
        Ok(Some(GlobalIndexPublicationGuard { _admission: admission, _job: job }))
    }

    fn prepare_empty_global_index(
        &self,
        table: &TableSchema,
        index: &IndexSchema,
    ) -> Result<(), QueryError> {
        let path = self.index_path_for_table_schema(table, table.id, &index.name);
        self.prepare_empty_index_file_at_path(table.id, &index.name, path.clone())?;
        self.log_global_index_baseline(&path)
    }

    fn validate_global_index_contents(
        &self,
        table: &TableSchema,
        index: &IndexSchema,
        storage_ids: &[u64],
        txn: TxnView,
    ) -> Result<(), QueryError> {
        let members = Self::global_index_members(table)?;
        let part = table
            .partitioning
            .as_ref()
            .expect("global partition layout");
        members.validate(&part.storage_ids(), table.active_generation.max(1))?;
        let ids = storage_ids.iter().copied().collect::<HashSet<_>>();
        let bytes = 16 * 1024 * 1024;
        let (_lease, _charge, scratch) = reserve_offline_index_build_scratch(self, bytes, bytes)?;
        let mut expected = IndexEntryExternalSorter::with_exact_run_bytes(scratch);
        for &sid in storage_ids {
            let member = Self::global_index_member_at(table, sid)?;
            let pages = self.with_heap_read(sid, |heap| heap.page_count())?;
            for page in 0..pages {
                crate::engine::cancel::check_cancelled()?;
                for row in self.scan_rows_storage_range(table, sid, txn, page, page + 1)? {
                    for key in table.stored_index_keys(index, &row.values)? {
                        expected.push(
                            self.data_dir(),
                            IndexEntry {
                                key: global_index_key(key, member),
                                row_id: row.row_id,
                            },
                        )?;
                    }
                }
            }
        }
        let mut expected: Box<dyn Iterator<Item = Result<IndexEntry, QueryError>>> =
            match expected.finish(self.data_dir())? {
                SortedIndexEntries::Memory(entries) => Box::new(entries.into_iter().map(Ok)),
                SortedIndexEntries::Spilled(runs) => Box::new(runs.into_merger()?),
            };
        let mismatch = || {
            QueryError::internal_control(
                crate::error::InternalErrorKind::PartitionIntegrity,
                crate::error::catalog::ER_GET_ERRNO,
                format!(
                    "global index '{}' differs from active partition heaps",
                    index.name
                ),
            )
        };
        let mut cursor =
            IndexRangeCursor::new(self.index_handle(table.id, &index.name)?, true, None, None)?;
        let mut previous_unique = None;
        let key_parts = index.columns.len() + index.included_columns.len();
        cursor.visit_entries(|entries| {
            crate::engine::cancel::check_cancelled()?;
            for (key, row_id) in entries {
                let (logical, member) = split_global_index_key((*key).clone(), key_parts)?;
                let Some(binding) = members.member(member) else {
                    continue;
                };
                if !ids.contains(&binding.storage_id) {
                    continue;
                }
                let expect = expected.next().transpose()?.ok_or_else(&mismatch)?;
                if *key != &expect.key || *row_id != expect.row_id {
                    return Err(mismatch());
                }
                if index.enforces_uniqueness() {
                    if logical.contains_null() {
                        if index.primary {
                            return Err(mismatch());
                        }
                    } else {
                        if previous_unique.as_ref() == Some(&logical) {
                            return Err(duplicate_entry_error(table, index, &logical));
                        }
                        previous_unique = Some(logical);
                    }
                }
            }
            Ok(())
        })?;
        if expected.next().transpose()?.is_some() {
            return Err(mismatch());
        }
        Ok(())
    }

    fn check_global_index_online(
        &self,
        table: &TableSchema,
        index: &IndexSchema,
    ) -> Result<(), QueryError> {
        let storage_ids = table.storage_ids();
        for _ in 0..8 {
            let Some(alignment) = AnalyzePopulationBarrier::try_new(self, table) else {
                std::thread::yield_now();
                continue;
            };
            let snapshot = StorageReadSnapshot::new(self);
            let stamp = self.table_write_epoch(table.id);
            drop(alignment);
            let checked =
                self.validate_global_index_contents(table, index, &storage_ids, snapshot.txn);
            let Some(_validated) = AnalyzePopulationBarrier::try_new(self, table) else {
                continue;
            };
            if self.table_write_epoch(table.id) == stamp {
                return checked;
            }
        }
        Err(error(
            crate::error::catalog::ER_LOCK_WAIT_TIMEOUT,
            "CHECK could not align the global index with a stable heap view",
        ))
    }

    fn global_index_members(table: &TableSchema) -> Result<&GlobalIndexMembers, QueryError> {
        table
            .partitioning
            .as_ref()
            .map(|partitioning| &partitioning.global_index_members)
            .ok_or_else(|| {
                error(
                    crate::error::catalog::ER_GET_ERRNO,
                    "global index has no partition layout",
                )
            })
    }

    fn global_index_member_at(
        table: &TableSchema,
        storage_id: u64,
    ) -> Result<GlobalIndexMemberId, QueryError> {
        Self::global_index_members(table)?
            .id_for_storage(storage_id)
            .ok_or_else(|| {
                error(
                    crate::error::catalog::ER_TABLE_DEF_CHANGED,
                    "global index partition binding changed",
                )
            })
    }

    fn global_members_for_storage(table: &TableSchema, storage_ids: &[u64]) -> Vec<u64> {
        table.partitioning.as_ref().map_or_else(Vec::new, |part| {
            storage_ids
                .iter()
                .filter_map(|id| part.global_index_members.id_for_storage(*id).map(|id| id.0))
                .collect()
        })
    }

    fn collect_global_index_entries(
        &self,
        table: &TableSchema,
        index: &IndexSchema,
        storage_ids: &[u64],
        degree: usize,
        scratch: usize,
    ) -> Result<SortedIndexEntries, QueryError> {
        let mut sorter = IndexEntryExternalSorter::with_exact_run_bytes(scratch);
        let projection = (0..table.columns.len()).collect::<Vec<_>>();
        for &storage_id in storage_ids {
            let member = Self::global_index_member_at(table, storage_id)?;
            self.with_heap_read(storage_id, |heap| {
                heap.scan_mvcc_columns_direct_until(
                    &projection,
                    &mut |row: ProjectedMvccStoredRow<'_>| {
                        crate::engine::cancel::check_cancelled()?;
                        if !row.header.is_deleted() {
                            for key in table.index_keys(index, row.values)? {
                                sorter.push(
                                    self.data_dir(),
                                    IndexEntry {
                                        key: global_index_key(key, member),
                                        row_id: row.row_id,
                                    },
                                )?;
                            }
                        }
                        Ok(false)
                    },
                )
            })?;
        }
        sorter.finish_with_degree(self.data_dir(), degree)
    }

    fn build_global_index_file(
        &self,
        table: &TableSchema,
        index: &IndexSchema,
    ) -> Result<IndexFile, QueryError> {
        let _expressions = index
            .has_expression_parts()
            .then(crate::engine::expr::CompensationExpressionGuard::new);
        let minimum_bytes = 16 * 1024 * 1024;
        let (_lease, _charge, scratch) =
            reserve_offline_index_build_scratch(self, minimum_bytes, minimum_bytes)?;
        let stream: Box<dyn Iterator<Item = Result<IndexEntry, QueryError>>> = match self
            .collect_global_index_entries(table, index, &table.storage_ids(), 1, scratch)?
        {
            SortedIndexEntries::Memory(entries) => Box::new(entries.into_iter().map(Ok)),
            SortedIndexEntries::Spilled(runs) => Box::new(runs.into_merger()?),
        };
        let mut prior = None;
        let key_parts = index.columns.len() + index.included_columns.len();
        let stream = stream.map(|entry| {
            let entry = entry?;
            if index.unique {
                let (key, _) = split_global_index_key(entry.key.clone(), key_parts)?;
                if key.contains_null() {
                    if index.primary {
                        return Err(error(
                            crate::error::catalog::ER_INVALID_USE_OF_NULL,
                            "invalid use of NULL value for global primary key",
                        ));
                    }
                } else {
                    if prior.as_ref() == Some(&key) {
                        return Err(duplicate_entry_error(table, index, &key));
                    }
                    prior = Some(key);
                }
            }
            Ok(entry)
        });
        let path = self.index_path_for_table_schema(table, table.id, &index.name);
        let _derived = btree_logical_wal::LsnScope::new(Some(self.log.lock().last_lsn()));
        IndexFile::create_rebuilt_from_sorted_stream_with_durability(
            path,
            stream,
            self.log.clone(),
            self.config.durability,
            self.buffer_pool.clone(),
        )?
        .finish_rebuilt_index()
    }

    fn rebuild_global_index(&self, table: &TableSchema, index: &IndexSchema) -> Result<(), QueryError> {
        let path = self.index_path_for_table_schema(table, table.id, &index.name);
        self.remove_index_cache_entry(table.id, &index.name)?;
        if self.config.durability != DurabilityMode::Memory {
            fs::create_dir_all(path.parent().expect("index directory")).map_err(io_err)?;
            IndexFile::persist_rebuild_marker(&path)?;
        }
        let file = self.build_global_index_file(table, index)?;
        self.publish_index_handle(
            table.id,
            &index.name,
            Arc::new(parking_lot::RwLock::new(file)),
        );
        Ok(())
    }

    /// Append the candidate's shadow members to the shared roots. Public
    /// readers and unique probes ignore their locators until catalog commit.
    fn build_shadow_global_members(
        &self,
        target: &TableSchema,
        storage_ids: &[u64],
        txn_id: u64,
    ) -> Result<(), QueryError> {
        for index in target
            .iter_public_indexes()
            .filter(|index| index.is_global())
        {
            let scratch_bytes = 16 * 1024 * 1024;
            let (_lease, _charge, scratch) =
                reserve_offline_index_build_scratch(self, scratch_bytes, scratch_bytes)?;
            let entries: Box<dyn Iterator<Item = Result<IndexEntry, QueryError>>> =
                match self.collect_global_index_entries(target, index, storage_ids, 1, scratch)? {
                    SortedIndexEntries::Memory(entries) => Box::new(entries.into_iter().map(Ok)),
                    SortedIndexEntries::Spilled(runs) => Box::new(runs.into_merger()?),
                };
            self.append_global_member_entries(target.id, &index.name, txn_id, entries)?;
        }
        Ok(())
    }

    fn append_global_member_entries(
        &self,
        table_id: u64,
        name: &str,
        txn_id: u64,
        entries: impl IntoIterator<Item = Result<IndexEntry, QueryError>>,
    ) -> Result<(), QueryError> {
        const BATCH: usize = 256;
        let mut batch = Vec::with_capacity(BATCH);
        for entry in entries {
            let IndexEntry { key, row_id } = entry?;
            batch.push(IndexBatchEntry {
                kind: WalIndexOpKind::Insert,
                key,
                row_id,
            });
            if batch.len() == BATCH {
                crate::engine::cancel::check_cancelled()?;
                let full = std::mem::replace(&mut batch, Vec::with_capacity(BATCH));
                self.with_index_dml(table_id, name, |file| {
                    file.apply_batch_deferred(txn_id, full, Some(self))
                })?;
            }
        }
        if !batch.is_empty() {
            self.with_index_dml(table_id, name, |file| {
                file.apply_batch_deferred(txn_id, batch, Some(self))
            })?;
        }
        Ok(())
    }

    /// Map a leaf-local key to its owner B-tree and full physical key.
    fn index_write_address(
        table: &TableSchema,
        index: &IndexSchema,
        storage_id: u64,
        key: IndexKey,
    ) -> Result<(u64, IndexKey), QueryError> {
        if index.is_global() {
            let member = Self::global_index_member_at(table, storage_id)?;
            return Ok((table.id, global_index_key(key, member)));
        }
        Ok((storage_id, key))
    }

    /// Probe the current physical tree. Restricting the result to a SQL
    /// partition set is a read-side operation; uniqueness uses all bindings.
    fn global_index_row_locations(
        &self,
        table: &TableSchema,
        index: &IndexSchema,
        key: &IndexKey,
    ) -> Result<Vec<(u64, RowId)>, QueryError> {
        let members = Self::global_index_members(table)?;
        let entries = self.with_index_read(table.id, &index.name, |file| {
            file.prefix_entries(key, false)
        })?;
        let key_parts = index.columns.len() + index.included_columns.len();
        let mut rows = Vec::with_capacity(entries.len());
        for (stored, row_id) in entries {
            let (_, member) = split_global_index_key(stored, key_parts)?;
            if let Some(row) = resolve_global_index_row(members, member, row_id) {
                rows.push((row.storage_id, row.row_id));
            }
        }
        Ok(rows)
    }

    fn sweep_retired_global_index_members(
        &self,
        table: &TableSchema,
        member_ids: &[u64],
        progress: &mut GlobalIndexCleanupProgress,
    ) -> Result<bool, QueryError> {
        let members = Self::global_index_members(table)?;
        if !member_ids
            .iter()
            .any(|&id| members.member(GlobalIndexMemberId(id)).is_none())
        {
            return Ok(true);
        }
        let Some(index) = table
            .iter_public_indexes()
            .filter(|index| index.is_global() && index.index_id >= progress.index_id)
            .min_by_key(|index| index.index_id)
        else {
            return Ok(true);
        };
        if progress.index_id != index.index_id {
            progress.index_id = index.index_id;
            progress.after = None;
        }
        const CLEANUP_ENTRIES: usize = 256;
        let entries = self.with_index_read(table.id, &index.name, |file| {
            file.range_entries_chunk(None, None, progress.after.as_ref(), CLEANUP_ENTRIES)
        })?;
        let Some(last) = entries.last().cloned() else {
            progress.index_id = index.index_id.saturating_add(1);
            progress.after = None;
            return Ok(false);
        };
        let key_parts = index.columns.len() + index.included_columns.len();
        let mut deletes = Vec::new();
        for (key, row_id) in entries {
            let (_, member) = split_global_index_key(key.clone(), key_parts)?;
            if member_ids.contains(&member.0) && members.member(member).is_none() {
                deletes.push(IndexBatchEntry {
                    kind: WalIndexOpKind::Delete,
                    key,
                    row_id,
                });
            }
        }
        if !deletes.is_empty() {
            self.with_index_dml(table.id, &index.name, |file| {
                file.apply_batch_deferred(txn_id_for_ddl(), deletes, Some(self))
            })?;
            self.log.lock().flush()?;
        }
        progress.after = Some(last);
        Ok(false)
    }

    pub(crate) fn lock_global_index_conflict(
        &self,
        txn: TxnView,
        table: &TableSchema,
        index: &IndexSchema,
        key: &IndexKey,
    ) -> Result<Option<crate::storage::DmlRowRef>, QueryError> {
        self.check_primary_read_view(table, txn)?;
        self.check_unique_key_lock_blocking(txn.txn_id, table.id, &index.name, key)?;
        for (storage_id, row_id) in self.global_index_row_locations(table, index, key)? {
            self.acquire_row_lock_blocking(txn.txn_id, storage_id, row_id, LockMode::Exclusive)?;
            let Some(row) = self.read_mvcc_row(storage_id, row_id)? else {
                continue;
            };
            if !row.header.is_deleted()
                && table.stored_index_keys(index, &row.values)?.contains(key)
            {
                return Ok(Some(crate::storage::DmlRowRef { storage_id, row_id }));
            }
        }
        Ok(None)
    }

    /// Return rows ordered by logical key and then by the physical identity.
    /// Same-numbered slots from separate heaps are never candidate aliases.
    pub(crate) fn read_global_index_range(
        &self,
        table: &TableSchema,
        index: &IndexSchema,
        txn: TxnView,
        low: Option<&IndexBound>,
        high: Option<&IndexBound>,
        allowed: Option<&[u64]>,
    ) -> Result<Vec<crate::storage::DmlStoredRow>, QueryError> {
        self.check_index_read_view(table, index, txn)?;
        if allowed.is_some_and(<[u64]>::is_empty) {
            return Ok(Vec::new());
        }
        let (low, low_unsatisfiable) = resolve_index_bound(index, low.cloned())?;
        let (high, high_unsatisfiable) = resolve_index_bound(index, high.cloned())?;
        if low_unsatisfiable || high_unsatisfiable {
            return Ok(Vec::new());
        }
        let (low, high) = (low.as_ref(), high.as_ref());
        let members = Self::global_index_members(table)?;
        let key_parts = index.columns.len() + index.included_columns.len();
        let entries = self.retry_if_rollback_overlapped(table, index, || {
            let mut entries = self.with_index_read(table.id, &index.name, |file| {
                if let (Some(low), Some(high)) = (low, high) {
                    if low.inclusive && high.inclusive && low.key == high.key {
                        return file.prefix_entries(&low.key, false);
                    }
                }
                file.range_entries(low, high, false)
            })?;
            let physical_entries = entries.len();
            self.add_bounded_index_visibility_repair_entries(
                table,
                index,
                txn,
                low,
                high,
                &mut entries,
            )?;
            if entries.len() != physical_entries {
                entries.sort_unstable();
                entries.dedup();
            }
            Ok(entries)
        })?;
        let mut seen = crate::util::fast_hash::ah_hash_set();
        let mut rows = Vec::new();
        for (stored, row_id) in entries {
            crate::engine::cancel::check_cancelled()?;
            let (key, member) = split_global_index_key(stored, key_parts)?;
            let Some(row_ref) = resolve_global_index_row(members, member, row_id) else {
                continue;
            };
            if allowed.is_some_and(|allowed| !allowed.contains(&row_ref.storage_id))
                || seen.contains(&row_ref)
            {
                continue;
            }
            let Some(row) = self.read_row_at(table, row_ref.storage_id, row_ref.row_id, txn)?
            else {
                continue;
            };
            if table.stored_index_keys(index, &row.values)?.contains(&key) {
                seen.insert(row_ref);
                rows.push(crate::storage::DmlStoredRow {
                    row_ref,
                    values: row.values,
                });
            }
        }
        Ok(rows)
    }

    /// Resolve a bounded B-tree window and read it in heap/page order.
    /// The result returns to cursor order before SQL applies predicates.
    pub(crate) fn read_global_index_chunk(
        &self,
        table: &TableSchema,
        index: &IndexSchema,
        txn: TxnView,
        entries: Vec<(IndexKey, RowId)>,
        allowed: Option<&[u64]>,
    ) -> Result<Vec<crate::storage::DmlStoredRow>, QueryError> {
        let members = Self::global_index_members(table)?;
        let key_parts = index.columns.len() + index.included_columns.len();
        let mut candidates = Vec::with_capacity(entries.len());
        for (position, (key, row_id)) in entries.into_iter().enumerate() {
            let (key, member) = split_global_index_key(key, key_parts)?;
            if let Some(row) = resolve_global_index_row(members, member, row_id) {
                if allowed.is_none_or(|allowed| allowed.contains(&row.storage_id)) {
                    candidates.push((row, position, key));
                }
            }
        }
        if let [(row_ref, _, key)] = candidates.as_slice() {
            if let Some(row) = self.read_row_at(table, row_ref.storage_id, row_ref.row_id, txn)? {
                if table.stored_index_keys(index, &row.values)?.contains(key) {
                    return Ok(vec![crate::storage::DmlStoredRow {
                        row_ref: *row_ref,
                        values: row.values,
                    }]);
                }
            }
            return Ok(Vec::new());
        }
        candidates.sort_unstable_by_key(|(row, position, _)| (*row, *position));
        let mut out = Vec::with_capacity(candidates.len());
        for group in candidates.chunk_by(|left, right| left.0.storage_id == right.0.storage_id) {
            let storage_id = group[0].0.storage_id;
            let mut ids = group
                .iter()
                .map(|(row, _, _)| row.row_id)
                .collect::<Vec<_>>();
            ids.dedup();
            let heap = self.cached_heap_handle(storage_id)?;
            for row in self.read_rows_many_with_handle(&heap, table, &ids, txn)? {
                let keys = table.stored_index_keys(index, &row.values)?;
                let start =
                    group.partition_point(|(candidate, _, _)| candidate.row_id < row.row_id);
                let matched = group[start..]
                    .iter()
                    .take_while(|(candidate, _, _)| candidate.row_id == row.row_id)
                    .find(|(_, _, key)| keys.contains(key));
                if let Some((row_ref, position, _)) = matched {
                    out.push((
                        *position,
                        crate::storage::DmlStoredRow {
                            row_ref: *row_ref,
                            values: row.values,
                        },
                    ));
                }
            }
        }
        out.sort_unstable_by_key(|(position, _)| *position);
        Ok(out.into_iter().map(|(_, row)| row).collect())
    }

    pub(crate) fn retain_global_index_members(
        &self,
        table: &TableSchema,
        index: &IndexSchema,
        entries: &mut Vec<(IndexKey, RowId)>,
        allowed: Option<&[u64]>,
    ) -> Result<(), QueryError> {
        let members = Self::global_index_members(table)?;
        let member_position = index.columns.len() + index.included_columns.len();
        let mut write = 0;
        for read in 0..entries.len() {
            let (key, row_id) = &entries[read];
            let [crate::storage::schema::KeyPart::UInt(member)] =
                key.0.get(member_position..).unwrap_or_default()
            else {
                return Err(error(
                    crate::error::catalog::ER_GET_ERRNO,
                    "invalid global index member key",
                ));
            };
            if *member == 0 {
                return Err(error(
                    crate::error::catalog::ER_GET_ERRNO,
                    "invalid global index member key",
                ));
            }
            if resolve_global_index_row(members, GlobalIndexMemberId(*member), *row_id)
                .is_some_and(|row| allowed.is_none_or(|ids| ids.contains(&row.storage_id)))
            {
                entries.swap(write, read);
                write += 1;
            }
        }
        entries.truncate(write);
        Ok(())
    }
}

#[cfg(test)]
mod global_index_tests {
    use super::*;

    fn create_global_index_table(db: &Database) {
        let crate::parser::Statement::CreateTable(table) = crate::parser::parse_statement(
            "CREATE TABLE t (id INT NOT NULL, p INT NOT NULL, k INT, u INT, \
             PRIMARY KEY(id) GLOBAL, KEY ix_k(k) GLOBAL, UNIQUE KEY uq(u) GLOBAL) \
             PARTITION BY HASH(p) PARTITIONS 2",
        )
        .unwrap() else {
            panic!("expected CREATE TABLE")
        };
        db.create_table_with_partition(
            &table.name,
            table.columns,
            table.primary_key,
            table.indexes,
            table.checks,
            table.foreign_keys,
            table.auto_increment_start,
            table.partition,
            table.default_charset,
            table.default_collation,
            table.column_comments,
            table.table_comment,
            table.pctfree,
            table.pctused,
            table.table_options,
            table.engine,
        )
        .unwrap();
    }

    fn rows_for(db: &Database, txn: TxnView, key: i64) -> Vec<crate::storage::DmlStoredRow> {
        let table = db.table("test.t").unwrap();
        let index = table
            .indexes
            .iter()
            .find(|index| index.name == "ix_k")
            .unwrap();
        let bound = IndexBound {
            key: IndexKey::from(vec![KeyPart::Int(key)]),
            inclusive: true,
        };
        db.read_global_index_range(&table, index, txn, Some(&bound), Some(&bound), None)
            .unwrap()
    }

    #[test]
    fn global_index_storage_mvcc_reopens_and_rebuilds() {
        std::fs::create_dir_all("/tmp/mydb").unwrap();
        let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
        let (root_path, old_members);
        {
            let db = Database::open(dir.path()).unwrap();
            create_global_index_table(&db);
            let txn = db.begin_txn().unwrap();
            let inserted = db
                .insert_rows_detailed(
                    txn,
                    "test.t",
                    vec![
                        vec![Value::Int(10), Value::Int(0), Value::Int(7), Value::Int(5)],
                        vec![Value::Int(20), Value::Int(1), Value::Int(7), Value::Null],
                    ],
                )
                .unwrap();
            assert_eq!(inserted.row_ids[0], inserted.row_ids[1]);
            assert_ne!(inserted.storage_ids[0], inserted.storage_ids[1]);
            db.commit_txn(txn.txn_id).unwrap();

            for duplicate in [vec![10, 1, 3, 6], vec![30, 1, 3, 5]] {
                let txn = db.begin_txn().unwrap();
                let row = duplicate.into_iter().map(Value::Int).collect();
                let err = db
                    .insert_rows_detailed(txn, "test.t", vec![row])
                    .unwrap_err();
                assert_eq!(err.code(), 1062);
                db.rollback_txn(txn.txn_id).unwrap();
            }

            let table = db.table("test.t").unwrap();
            let index = table
                .indexes
                .iter()
                .find(|index| index.name == "ix_k")
                .unwrap();
            root_path = db.index_path_for_table_schema(&table, table.id, &index.name);
            old_members = Database::global_index_members(&table).unwrap().clone();
            let reader = db.begin_txn().unwrap();
            let rows = rows_for(&db, reader, 7);
            assert_eq!(rows.len(), 2);
            assert_ne!(rows[0].row_ref, rows[1].row_ref);

            let writer = db.begin_txn().unwrap();
            let row = rows[1].row_ref;
            db.update_row_by_id_with_changed_columns_noop_at(
                writer,
                &table,
                Some(row.storage_id),
                row.row_id,
                None,
                None,
                |current| {
                    let mut values = current.to_vec();
                    values[2] = Value::Int(8);
                    Ok(values)
                },
            )
            .unwrap();
            assert_eq!(rows_for(&db, reader, 7).len(), 2);
            assert_eq!(rows_for(&db, writer, 7).len(), 1);
            assert_eq!(rows_for(&db, writer, 8).len(), 1);
            db.rollback_txn(writer.txn_id).unwrap();
            assert_eq!(rows_for(&db, reader, 7).len(), 2);
            db.commit_txn(reader.txn_id).unwrap();
        }
        {
            let db = Database::open(dir.path()).unwrap();
            let table = db.table("test.t").unwrap();
            assert_eq!(
                Database::global_index_members(&table).unwrap(),
                &old_members
            );
            let txn = db.begin_txn().unwrap();
            assert_eq!(rows_for(&db, txn, 7).len(), 2);
            db.commit_txn(txn.txn_id).unwrap();
        }
        fs::remove_file(root_path).unwrap();
        let db = Database::open(dir.path()).unwrap();
        let txn = db.begin_txn().unwrap();
        assert_eq!(rows_for(&db, txn, 7).len(), 2);
        db.commit_txn(txn.txn_id).unwrap();
    }
}
