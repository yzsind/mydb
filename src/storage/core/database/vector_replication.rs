// A committed source transaction keeps its real MVCC decision while vector
// searches wait for the source's explicit maintenance completion boundary.
#[derive(Debug, Default)]
struct ReplicaVectorState {
    transactions: BTreeMap<u64, ReplicaVectorTxn>,
    readers: HashMap<u64, usize>,
    physical_writes: BTreeSet<u64>,
    images: BTreeMap<String, u64>,
}
#[derive(Debug, Default)]
struct ReplicaVectorTxn {
    first_lsn: Option<u64>,
    tables: BTreeSet<u64>,
    completing: bool,
    charge: Option<crate::engine::executor::mem_budget::ControlledMemoryCharge>,
}
struct VectorReadLease<'a> {
    db: &'a Database,
    table: u64,
}
impl Drop for VectorReadLease<'_> {
    fn drop(&mut self) {
        let mut state = self.db.replica_vector_state.lock();
        if let Some(count) = state.readers.get_mut(&self.table) {
            *count -= 1;
            if *count == 0 {
                state.readers.remove(&self.table);
            }
        }
        self.db.replica_vector_signal.notify_all();
    }
}
impl Database {
    fn wait_for_vector_readers(
        &self,
        state: &mut parking_lot::MutexGuard<'_, ReplicaVectorState>,
        tables: &BTreeSet<u64>,
        timeout: std::time::Duration,
    ) -> Result<(), QueryError> {
        let deadline = std::time::Instant::now() + timeout;
        while tables
            .iter()
            .any(|table| state.readers.get(table).is_some_and(|count| *count != 0))
        {
            crate::engine::cancel::check_cancelled()?;
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                return Err(error(
                    crate::error::catalog::ER_LOCK_WAIT_TIMEOUT,
                    "replica vector maintenance timed out waiting for active readers",
                ));
            }
            self.replica_vector_signal
                .wait_for(state, remaining.min(std::time::Duration::from_millis(100)));
        }
        Ok(())
    }

    fn acquire_vector_read(&self, table: u64) -> Result<Option<VectorReadLease<'_>>, QueryError> {
        let mut state = self.replica_vector_state.lock();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        while state.physical_writes.contains(&table)
            || state
                .transactions
                .values()
                .any(|txn| txn.completing && txn.tables.contains(&table))
        {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero()
                || self
                    .replica_vector_signal
                    .wait_for(&mut state, remaining)
                    .timed_out()
            {
                return Err(error(
                    crate::error::catalog::ER_LOCK_WAIT_TIMEOUT,
                    "vector index is waiting for its durable source maintenance completion",
                ));
            }
        }
        *state.readers.entry(table).or_default() += 1;
        Ok(Some(VectorReadLease { db: self, table }))
    }

    fn note_replica_vector_record(&self, record: &WalRecord) -> Result<(), QueryError> {
        let (parent, tables) = match &record.payload {
            WalPayload::VectorIndexBatch { bytes } => (
                record.txn_id,
                VectorRecoveryMutation::decode_batch(bytes)?
                    .into_iter()
                    .map(|entry| entry.table_id)
                    .collect::<BTreeSet<_>>(),
            ),
            WalPayload::VectorIndexModel { bytes } => {
                let mut reader = vector::persistence::Reader::new(bytes, 6)?;
                (reader.u64()?, BTreeSet::from([reader.u64()?]))
            }
            _ => return Err(vector::persistence::corrupt()),
        };
        if parent == 0 {
            return Err(vector::persistence::corrupt());
        }
        let mut state = self.replica_vector_state.lock();
        let txn = state.transactions.entry(parent).or_default();
        let bytes = tables.difference(&txn.tables).count().saturating_mul(256);
        if let Some(charge) = txn.charge.as_mut() {
            charge.try_grow_recoverable(bytes)?;
        } else {
            txn.charge = Some(
                crate::engine::executor::mem_budget::ControlledMemoryCharge::try_new_recoverable(
                    crate::engine::executor::mem_budget::ControlledMemoryCategory::StorageScratch,
                    bytes,
                )?,
            );
        }
        txn.tables.extend(tables);
        txn.first_lsn.get_or_insert(record.lsn);
        self.vector_pending_wal
            .lock()
            .entry(parent)
            .or_insert(record.lsn);
        Ok(())
    }

    fn begin_replica_vector_commit(&self, txn_id: u64) -> Result<(), QueryError> {
        let mut state = self.replica_vector_state.lock();
        let Some(txn) = state.transactions.get_mut(&txn_id) else {
            return Ok(());
        };
        txn.completing = true;
        let tables = txn.tables.clone();
        self.wait_for_vector_readers(&mut state, &tables, std::time::Duration::from_secs(30))
    }

    fn visit_replica_vector_wal(
        &self,
        first_lsn: u64,
        parent: u64,
        mut visit: impl FnMut(&WalPayload) -> Result<(), QueryError>,
    ) -> Result<(), QueryError> {
        fn walk(
            payload: &WalPayload,
            txn_id: u64,
            parent: u64,
            visit: &mut impl FnMut(&WalPayload) -> Result<(), QueryError>,
            matches: &mut usize,
        ) -> Result<(), QueryError> {
            match payload {
                WalPayload::TxnBatch { records } => {
                    for payload in records {
                        walk(payload, txn_id, parent, visit, matches)?;
                    }
                }
                WalPayload::VectorIndexBatch { .. } if txn_id == parent => {
                    visit(payload)?;
                    *matches += 1;
                }
                WalPayload::VectorIndexModel { bytes } => {
                    let mut reader = vector::persistence::Reader::new(bytes, 6)?;
                    if reader.u64()? == parent {
                        visit(payload)?;
                        *matches += 1;
                    }
                }
                _ => {}
            }
            Ok(())
        }
        let mut reader = crate::wal::WalReader::open(&self.log, first_lsn)
            .map_err(crate::repl::replica::applier::overlap_read_error)?;
        let high = self.log.lock().last_lsn();
        let mut matches = 0;
        while let Some(chunk) = reader
            .next_chunk(high, 1024 * 1024)
            .map_err(crate::repl::replica::applier::overlap_read_error)?
        {
            let mut offset = 0;
            while offset < chunk.bytes.len() {
                let frame = crate::wal::decode_frame_for_replication(&chunk.bytes[offset..])?;
                walk(
                    &frame.payload,
                    frame.header.txn_id,
                    parent,
                    &mut visit,
                    &mut matches,
                )?;
                offset += frame.frame_len;
            }
        }
        if matches == 0 {
            return Err(vector::persistence::corrupt());
        }
        Ok(())
    }

    fn complete_replica_vector_transaction(&self, txn_id: u64, scn: u64) -> Result<(), QueryError> {
        // WAL already owns the payloads. Retain only the pinned starting LSN
        // and stream them at completion, independent of transaction size.
        let first_lsn = {
            let mut state = self.replica_vector_state.lock();
            let Some(txn) = state.transactions.get_mut(&txn_id) else {
                return Ok(());
            };
            if !txn.completing {
                return Err(vector::persistence::corrupt());
            }
            txn.first_lsn.ok_or_else(vector::persistence::corrupt)?
        };
        let result = (|| -> Result<(), QueryError> {
            // Paged directories reflect the source's completed physical pages.
            // Resident structures apply the same durable logical changes.
            let mut reloaded = HashSet::new();
            self.visit_replica_vector_wal(first_lsn, txn_id, |payload| {
                match payload {
                    WalPayload::VectorIndexBatch { bytes } => {
                        for mutation in VectorRecoveryMutation::decode_batch(bytes)? {
                            let Some(table) = self.table_by_id_checked(mutation.table_id)? else {
                                continue;
                            };
                            if table.active_generation.max(1) != mutation.generation
                                || !table.storage_ids().contains(&mutation.storage_id)
                            {
                                continue;
                            }
                            let Some(index) = table
                                .indexes
                                .iter()
                                .find(|index| index.index_id == mutation.index_id)
                            else {
                                continue;
                            };
                            let key = (
                                table.id,
                                mutation.storage_id,
                                mutation.generation,
                                normalize_name(&index.name),
                            );
                            if vector_storage_paged() {
                                if reloaded.insert(key.clone()) {
                                    self.ensure_vector_backend_compatible(
                                        &table,
                                        index,
                                        mutation.storage_id,
                                        true,
                                    )?;
                                    self.vector_indexes.write().remove(&key);
                                }
                                // Source physical redo already owns every
                                // graph mutation. Keep it cold until queried;
                                // reloading the whole graph at every commit
                                // makes incremental replay scale with table
                                // size instead of the incoming changes.
                                continue;
                            }
                            let graph = self.vector_graph_get_or_build_for_partition(
                                &table,
                                index,
                                mutation.storage_id,
                            )?;
                            if !graph.is_paged_storage() {
                                graph.replace_row(mutation.row_id, mutation.value)?;
                                self.note_vector_snapshot_change(&graph);
                            }
                        }
                    }
                    WalPayload::VectorIndexModel { bytes } if !vector_storage_paged() => {
                        self.replay_vector_model(bytes)?
                    }
                    WalPayload::VectorIndexModel { .. } => {}
                    _ => return Err(vector::persistence::corrupt()),
                }
                Ok(())
            })?;
            self.vector_snapshot_floor.fetch_max(scn, Ordering::AcqRel);
            Ok(())
        })();
        result?;
        self.replica_vector_state
            .lock()
            .transactions
            .remove(&txn_id);
        self.vector_pending_wal.lock().remove(&txn_id);
        self.replica_vector_signal.notify_all();
        Ok(())
    }
}

impl Database {
    fn restore_replica_index_jobs(
        &self,
        records: &(impl crate::wal::WalRecordSource + ?Sized),
    ) -> Result<(), QueryError> {
        if !self.physical_replica_mode() {
            return Ok(());
        }
        for record in records.records().only(&[
            crate::wal::WalRecordType::VectorIndexBatch,
            crate::wal::WalRecordType::VectorIndexModel,
            crate::wal::WalRecordType::CommitTxn,
            crate::wal::WalRecordType::VectorIndexComplete,
            crate::wal::WalRecordType::VectorIndexImage,
            crate::wal::WalRecordType::GlobalIndexImage,
            crate::wal::WalRecordType::FileDelete,
            crate::wal::WalRecordType::AbortTxn,
        ]) {
            let record = record?;
            match &record.payload {
                WalPayload::VectorIndexImage {
                    path,
                    offset,
                    total,
                    bytes,
                } => {
                    if *offset == 0 {
                        self.replica_vector_state
                            .lock()
                            .images
                            .insert(path.clone(), record.lsn);
                    }
                    if offset.checked_add(bytes.len() as u64) == Some(*total) {
                        self.replica_vector_state.lock().images.remove(path);
                    }
                }
                WalPayload::GlobalIndexImage {
                    path, offset: 0, ..
                } => {
                    self.replica_vector_state
                        .lock()
                        .images
                        .insert(path.clone(), record.lsn);
                }
                WalPayload::FileDelete { path, .. } => {
                    self.replica_vector_state.lock().images.remove(path);
                }
                WalPayload::VectorIndexBatch { .. } | WalPayload::VectorIndexModel { .. } => {
                    self.note_replica_vector_record(&record)?
                }
                WalPayload::CommitTxn { .. } => self.begin_replica_vector_commit(record.txn_id)?,
                WalPayload::VectorIndexComplete { txn_id, .. } => {
                    self.replica_vector_state.lock().transactions.remove(txn_id);
                    self.vector_pending_wal.lock().remove(txn_id);
                }
                WalPayload::AbortTxn => {
                    self.replica_vector_state
                        .lock()
                        .transactions
                        .remove(&record.txn_id);
                    self.vector_pending_wal.lock().remove(&record.txn_id);
                }
                _ => {}
            }
        }
        let global_paths = self
            .replica_vector_state
            .lock()
            .images
            .keys()
            .filter(|path| path.ends_with(".idx"))
            .cloned()
            .collect::<Vec<_>>();
        for path in global_paths {
            if self.parse_index_table_and_name(&path).is_some() {
                self.replica_vector_state.lock().images.remove(&path);
            }
        }
        Ok(())
    }
}

struct VectorPhysicalRedoLease<'a> {
    db: &'a Database,
    tables: BTreeSet<u64>,
}
impl Drop for VectorPhysicalRedoLease<'_> {
    fn drop(&mut self) {
        let mut state = self.db.replica_vector_state.lock();
        for table in &self.tables {
            state.physical_writes.remove(table);
        }
        self.db.replica_vector_signal.notify_all();
    }
}
impl Database {
    fn begin_vector_physical_redo(
        &self,
        relative: &str,
    ) -> Result<Option<VectorPhysicalRedoLease<'_>>, QueryError> {
        let path = self.data_dir.join(relative);
        let mut keys = Vec::new();
        let mut tables = BTreeSet::new();
        {
            let graphs = self.vector_indexes.read();
            for (key, graph) in graphs.iter() {
                let file = match graph.as_ref() {
                    VectorGraph::Paged(g) => Some(g.file()),
                    VectorGraph::NativeHnsw(g) => g.file(),
                    VectorGraph::NativeIvf(g) => g.file(),
                    _ => None,
                };
                if file.is_some_and(|file| file.persistent_path() == path) {
                    tables.insert(key.0);
                    keys.push(key.clone());
                }
            }
        }
        if let Some((_, info)) = crate::storage::naming::parse_relative_object_path(relative) {
            if let Some(table) = self.table_by_id_checked(info.table_id)? {
                tables.insert(table.id);
                if info.ext == "vmanifest" {
                    if let Some(index) = table
                        .indexes
                        .iter()
                        .find(|index| Some(index.index_id) == info.part.parse::<u64>().ok())
                    {
                        keys.push((
                            table.id,
                            info.table_id,
                            table.active_generation.max(1),
                            normalize_name(&index.name),
                        ));
                    }
                }
            }
        }
        if tables.is_empty() {
            return Ok(None);
        }
        let mut state = self.replica_vector_state.lock();
        state.physical_writes.extend(tables.iter().copied());
        let lease = VectorPhysicalRedoLease { db: self, tables };
        let waited = self.wait_for_vector_readers(
            &mut state,
            &lease.tables,
            std::time::Duration::from_secs(30),
        );
        drop(state);
        waited?;
        self.buffer_pool.discard_pages_for_path(&path)?;
        let mut graphs = self.vector_indexes.write();
        for key in keys {
            graphs.remove(&key);
        }
        Ok(Some(lease))
    }
}

#[cfg(test)]
impl Database {
    pub(crate) fn vector_reader_timeout_for_test(&self) {
        let mut state = self.replica_vector_state.lock();
        state.readers.insert(42, 1);
        let tables = BTreeSet::from([42]);
        state.physical_writes.extend(&tables);
        let lease = VectorPhysicalRedoLease {
            db: self,
            tables: tables.clone(),
        };
        let err = self
            .wait_for_vector_readers(&mut state, &tables, std::time::Duration::from_millis(5))
            .unwrap_err();
        assert!(err.is(crate::error::catalog::ER_LOCK_WAIT_TIMEOUT));
        drop(state);
        drop(lease);
        let mut state = self.replica_vector_state.lock();
        assert!(!state.physical_writes.contains(&42));
        state.readers.remove(&42);
        self.wait_for_vector_readers(&mut state, &tables, std::time::Duration::ZERO)
            .unwrap();
    }
}

impl Database {
    fn finish_promoted_vector_journal(&self) -> Result<(), QueryError> {
        let scan = self.log.lock().scan_live(&self.data_dir)?;
        self.replay_persistent_vector_wal(&scan.records)?;
        self.restore_prepared_vector_mutations(&scan.records)?;
        let mut state = self.replica_vector_state.lock();
        let completed = state
            .transactions
            .keys()
            .copied()
            .filter(|id| self.txns.read().status(*id) != Some(TxnStatus::Prepared))
            .collect::<Vec<_>>();
        for txn_id in completed {
            let commit_scn = self
                .txns
                .read()
                .slot(txn_id)
                .filter(|slot| slot.status == TxnStatus::Committed)
                .and_then(|slot| slot.commit_scn);
            if let Some(commit_scn) = commit_scn {
                self.append_wal(0, WalPayload::VectorIndexComplete { txn_id, commit_scn })?;
            }
            state.transactions.remove(&txn_id);
            self.vector_pending_wal.lock().remove(&txn_id);
        }
        drop(state);
        self.finish_promoted_index_images()?;
        self.resume_failed_vector_jobs()?;
        self.replica_vector_signal.notify_all();
        Ok(())
    }
}

impl Database {
    fn finish_promoted_index_images(&self) -> Result<(), QueryError> {
        self.await_replica_global_index_baselines(None, true)?;
        let images = self
            .replica_vector_state
            .lock()
            .images
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        if images.is_empty() {
            return Ok(());
        }
        let mut active = HashSet::new();
        for table in self.user_table_snapshots()? {
            for index in table.iter_public_indexes() {
                if index.is_global() {
                    active.insert(self.index_path_for_table_schema(&table, table.id, &index.name));
                }
                if !index.is_vector() {
                    continue;
                }
                for sid in table.storage_ids() {
                    let path = if vector_storage_paged() {
                        self.active_native_vector_path(&table, index, sid)?.0
                    } else {
                        self.active_vector_snapshot_path(&table, index, sid)?.0
                    };
                    active.insert(path);
                }
            }
        }
        let mut retiring = Vec::new();
        for relative in &images {
            let path = self.data_dir.join(relative);
            if active.contains(&path) {
                if relative.ends_with(".idx") && global_index_image_receipt(&path).is_file() {
                    continue;
                }
                return Err(error(
                    crate::error::catalog::ER_INDEX_CORRUPT,
                    "promotion blocked: an active index has an incomplete source image",
                ));
            }
            let incoming = path.with_extension(format!(
                "{}.incoming",
                path.extension().unwrap().to_string_lossy()
            ));
            if relative.ends_with(".idx") {
                retiring.push(global_index_image_receipt(&path));
            }
            retiring.extend([path, incoming]);
        }
        let mut last = 0;
        for path in &retiring {
            last = self.append_wal(
                0,
                WalPayload::FileDelete {
                    path: self.relative_path(path),
                    before: Vec::new(),
                },
            )?;
        }
        crate::wal::LogManager::sync_durable_to(&self.log, last)?;
        for path in retiring {
            self.buffer_pool.discard_pages_for_path(&path)?;
            match fs::remove_file(&path) {
                Ok(()) => crate::platform::fs::sync_path(path.parent().unwrap()).map_err(io_err)?,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => return Err(io_err(err)),
            }
        }
        self.replica_vector_state.lock().images.clear();
        Ok(())
    }
}
