static DDL_EXCHANGE_HOLD_US: AtomicU64 = AtomicU64::new(0);

struct ExchangeHoldTimer(Instant);
impl Drop for ExchangeHoldTimer {
    fn drop(&mut self) {
        DDL_EXCHANGE_HOLD_US.fetch_add(
            self.0.elapsed().as_micros().min(u64::MAX as u128) as u64,
            Ordering::Relaxed,
        );
    }
}

struct ExchangePreparation<'a> {
    _hold: ExchangeHoldTimer,
    _data: OnlineIndexTxnGuard<'a>,
    _mdl: Option<OnlineIndexMdlGuard<'a>>,
    counts: (u64, u64, u64),
    publication_txn: TxnView,
    global: Option<PreparedGlobalExchange>,
    _publication: OnlineIndexTxnGuard<'a>,
}

struct PreparedGlobalExchange {
    member: GlobalIndexMemberId,
    local_files: Vec<(String, IndexFile)>,
}

struct ExchangeRowChange {
    storage_id: u64,
    row_id: RowId,
    before: Option<Vec<Value>>,
    after: Option<Vec<Value>>,
}

struct ExchangePublicationGuard<'a> {
    db: &'a Database,
    finished: bool,
}
impl ExchangePublicationGuard<'_> {
    fn finish(mut self) {
        self.finished = true;
    }
}
impl Drop for ExchangePublicationGuard<'_> {
    fn drop(&mut self) {
        if !self.finished {
            self.db
                .quarantine_mvcc("EXCHANGE publication requires restart recovery");
        }
    }
}

impl Database {
    fn sort_exchange_index(
        &self,
        heap_owner: &TableSchema,
        storage_id: u64,
        index: &IndexSchema,
        snapshot: TxnView,
        scratch: usize,
        mut translate: impl FnMut(IndexKey) -> Result<IndexKey, QueryError>,
    ) -> Result<Box<dyn Iterator<Item = Result<IndexEntry, QueryError>>>, QueryError> {
        let mut sorter = IndexEntryExternalSorter::with_exact_run_bytes(scratch);
        let pages = self.with_heap_read(storage_id, |heap| heap.page_count())?;
        for page in 0..pages {
            crate::engine::cancel::check_cancelled()?;
            for row in
                self.scan_rows_storage_range(heap_owner, storage_id, snapshot, page, page + 1)?
            {
                for key in heap_owner.stored_index_keys(index, &row.values)? {
                    sorter.push(
                        self.data_dir(),
                        IndexEntry {
                            key: translate(key)?,
                            row_id: row.row_id,
                        },
                    )?;
                }
            }
        }
        match sorter.finish(self.data_dir())? {
            SortedIndexEntries::Memory(entries) => Ok(Box::new(entries.into_iter().map(Ok))),
            SortedIndexEntries::Spilled(runs) => Ok(Box::new(runs.into_merger()?)),
        }
    }

    fn prepare_global_exchange_members(
        &self,
        table: &TableSchema,
        other: &TableSchema,
        outgoing: u64,
        snapshot: TxnView,
        txn_id: u64,
    ) -> Result<Option<PreparedGlobalExchange>, QueryError> {
        let pairs = table
            .iter_public_indexes()
            .filter(|index| index.is_global())
            .map(|global| {
                (
                    global,
                    other
                        .iter_public_indexes()
                        .find(|local| local.name.eq_ignore_ascii_case(&global.name))
                        .expect("EXCHANGE index signatures"),
                )
            })
            .collect::<Vec<_>>();
        if pairs.is_empty() {
            return Ok(None);
        }
        let pending = GlobalIndexMemberId(self.catalog_write()?.allocate_table_id()?);
        self.ensure_table_id_highwater(self.current_next_table_id()?)?;
        let retired = Self::global_index_member_at(table, outgoing)?;
        let files = pairs
            .iter()
            .map(|(_, local)| {
                self.relative_path(&self.index_path_for_table_schema(other, outgoing, &local.name))
            })
            .collect();
        self.write_partition_reorg_journal(&PartitionReorgJournal {
            rebound_table_id: None,
            private_global_paths: Vec::new(),
            job_id: self.allocate_nontransaction_id(),
            table_id: table.id,
            database: table.database.clone(),
            table_name: table.name.clone(),
            op: "exchange_global_index_cleanup".to_owned(),
            index_names: Vec::new(),
            generation: table.active_generation.max(1),
            index_ids: BTreeMap::new(),
            source_sids: Vec::new(),
            build_sids: Vec::new(),
            phase: PartitionDdlPhase::Cleanup,
            cancel_requested: false,
            copied_rows: 0,
            total_rows: None,
            replay_watermark: None,
            error_message: None,
            global_index_cleanup: Default::default(),
            shadow_global_members: false,
            retired_global_members: Vec::new(),
            global_exchange: Some(GlobalExchangeCleanup {
                pending_member: pending.0,
                retired_member: retired.0,
                outgoing_storage: outgoing,
                outgoing_local_files: files,
            }),
        })?;
        let bytes = 16 * 1024 * 1024;
        let (_lease, _charge, scratch) = reserve_offline_index_build_scratch(self, bytes, bytes)?;
        let mut local_files = Vec::with_capacity(pairs.len());
        for (global, local) in pairs {
            let incoming =
                self.sort_exchange_index(other, other.id, local, snapshot, scratch, |key| {
                    if global.primary && key.contains_null() {
                        return Err(error(
                            crate::error::catalog::ER_INVALID_USE_OF_NULL,
                            "invalid use of NULL value for global primary key",
                        ));
                    }
                    if global.enforces_uniqueness() && !key.contains_null() {
                        let bound = IndexBound {
                            key: key.clone(),
                            inclusive: true,
                        };
                        let rows = self.read_global_index_range(
                            table,
                            global,
                            snapshot,
                            Some(&bound),
                            Some(&bound),
                            None,
                        )?;
                        if rows.iter().any(|row| row.row_ref.storage_id != outgoing) {
                            return Err(duplicate_entry_error(table, global, &key));
                        }
                    }
                    Ok(global_index_key(key, pending))
                })?;
            let mut previous = None;
            let incoming = incoming.map(|entry| {
                let entry = entry?;
                if global.enforces_uniqueness() && !entry.key.contains_null() {
                    if previous.as_ref() == Some(&entry.key) {
                        let (key, _) = split_global_index_key(entry.key, global.columns.len())?;
                        return Err(duplicate_entry_error(table, global, &key));
                    }
                    previous = Some(entry.key.clone());
                }
                Ok(entry)
            });
            self.append_global_member_entries(table.id, &global.name, txn_id, incoming)?;
            let entries =
                self.sort_exchange_index(table, outgoing, global, snapshot, scratch, Ok)?;
            let file_path = self.index_path_for_table_schema(other, outgoing, &local.name);
            self.remove_index_cache_entry(outgoing, &local.name)?;
            self.buffer_pool.discard_pages_for_path(&file_path)?;
            let _derived = btree_logical_wal::LsnScope::new(Some(self.log.lock().last_lsn()));
            let file = IndexFile::create_rebuilt_from_sorted_stream_with_durability(
                file_path,
                entries,
                self.log.clone(),
                self.config.durability,
                self.buffer_pool.clone(),
            )?
            .finish_rebuilt_index()?;
            local_files.push((local.name.clone(), file));
        }
        Ok(Some(PreparedGlobalExchange {
            member: pending,
            local_files,
        }))
    }

    /// Use both capture streams under the final dual-table barrier. The
    /// previously pinned snapshot supplies old keys even after row migration.
    fn replay_global_exchange_tail(
        &self,
        table: &TableSchema,
        other: &TableSchema,
        outgoing: u64,
        part_index: usize,
        validation: bool,
        before: TxnView,
        stage: &mut PreparedGlobalExchange,
        txn_id: u64,
        source_job: &AlterCopyJob,
        other_job: &AlterCopyJob,
        outgoing_count: &mut u64,
        incoming_count: &mut u64,
    ) -> Result<(), QueryError> {
        let deadline = Some(online_copy_deadline());
        let snapshot = StorageReadSnapshot::new(self);
        let mut changes = Vec::new();
        let mut charge = crate::engine::executor::mem_budget::ControlledMemoryCharge::try_new(
            crate::engine::executor::mem_budget::ControlledMemoryCategory::DdlOnlineLog,
            0,
        )?;
        for (owner, job) in [(table, source_job), (other, other_job)] {
            let rows = self.take_online_copy_ready_rows(job, snapshot.txn)?;
            for (storage_id, row_id) in rows.rows {
                Self::check_alter_copy_cancelled(job)?;
                check_online_copy_deadline(deadline)?;
                let current = self
                    .read_row_at(owner, storage_id, row_id, snapshot.txn)?
                    .map(|row| row.values);
                let previous = self
                    .read_row_at(owner, storage_id, row_id, before)?
                    .map(|row| row.values);
                if current == previous {
                    continue;
                }
                let bytes: usize = previous
                    .iter()
                    .chain(&current)
                    .map(|values| crate::engine::executor::mem_budget::estimate_row_bytes(values))
                    .sum();
                if charge.bytes().saturating_add(bytes) > 4 * 1024 * 1024 {
                    return Err(error(
                        crate::error::catalog::ER_LOCK_WAIT_TIMEOUT,
                        "EXCHANGE publication tail exceeds its byte budget",
                    ));
                }
                charge.try_grow(bytes)?;
                let count_delta = i64::from(current.is_some()) - i64::from(previous.is_some());
                if storage_id == other.id {
                    if let Some(values) = current.as_ref().filter(|_| validation) {
                        let routed = table.route_row_to_partition(values)?;
                        if routed.index != part_index || routed.storage_id != outgoing {
                            return Err(error(
                                crate::error::catalog::ER_ROW_DOES_NOT_MATCH_PARTITION,
                                "EXCHANGE PARTITION: found row not matching the partition's bounds",
                            ));
                        }
                    }
                    *incoming_count = incoming_count.saturating_add_signed(count_delta);
                } else if storage_id == outgoing {
                    *outgoing_count = outgoing_count.saturating_add_signed(count_delta);
                }
                changes.push(ExchangeRowChange {
                    storage_id,
                    row_id,
                    before: previous,
                    after: current,
                });
            }
        }
        for (name, outgoing_file) in &stage.local_files {
            check_online_copy_deadline(deadline)?;
            let index = table
                .iter_public_indexes()
                .find(|index| index.name.eq_ignore_ascii_case(name))
                .expect("prepared EXCHANGE index");
            let mut incoming_ops = Vec::new();
            let mut outgoing_ops = Vec::new();
            let mut unique_keys = BTreeSet::new();
            for (kind, after) in [
                (WalIndexOpKind::Delete, false),
                (WalIndexOpKind::Insert, true),
            ] {
                for change in &changes {
                    let values = if after { &change.after } else { &change.before };
                    let Some(values) = values else { continue };
                    for key in table.stored_index_keys(index, values)? {
                        if index.primary && key.contains_null() {
                            return Err(error(
                                crate::error::catalog::ER_INVALID_USE_OF_NULL,
                                "invalid use of NULL value for global primary key",
                            ));
                        }
                        if index.enforces_uniqueness()
                            && !key.contains_null()
                            && change.storage_id != outgoing
                        {
                            unique_keys.insert(key.clone());
                        }
                        if change.storage_id == other.id {
                            incoming_ops.push(IndexBatchEntry {
                                kind,
                                key: global_index_key(key, stage.member),
                                row_id: change.row_id,
                            });
                        } else if change.storage_id == outgoing {
                            outgoing_ops.push(IndexBatchEntry {
                                kind,
                                key,
                                row_id: change.row_id,
                            });
                        }
                    }
                }
            }
            if !incoming_ops.is_empty() {
                self.with_index_dml(table.id, name, |file| {
                    file.apply_batch_deferred(txn_id, incoming_ops, Some(self))
                })?;
            }
            for key in unique_keys {
                check_online_copy_deadline(deadline)?;
                let pending = self.with_index_read(table.id, name, |file| {
                    let mut count = 0;
                    for (key, _) in file.prefix_entries(&key, false)? {
                        let (_, member) = split_global_index_key(key, index.columns.len())?;
                        count += usize::from(member == stage.member);
                    }
                    Ok(count)
                })?;
                if pending == 0 {
                    continue;
                }
                let bound = IndexBound {
                    key: key.clone(),
                    inclusive: true,
                };
                let retained = self.read_global_index_range(
                    table,
                    index,
                    snapshot.txn,
                    Some(&bound),
                    Some(&bound),
                    None,
                )?;
                if pending > 1
                    || retained
                        .iter()
                        .any(|row| row.row_ref.storage_id != outgoing)
                {
                    return Err(duplicate_entry_error(table, index, &key));
                }
            }
            if !outgoing_ops.is_empty() {
                // The outgoing file is derived locally until publication.
                // Native receivers reconstruct this new local index from
                // the transferred heap while applying the catalog commit.
                let lsn = self.log.lock().last_lsn();
                outgoing_file.apply_batch_with_lsn(txn_id, outgoing_ops, Some(lsn))?;
                outgoing_file.flush()?;
            }
        }
        check_online_copy_deadline(deadline)
    }

    #[cfg(test)]
    fn exchange_test_point(&self, phase: u8) -> Result<(), QueryError> {
        if std::env::var("MYDB_EXCHANGE_FAIL_STAGE").ok().as_deref() == Some(&phase.to_string()) {
            return Err(error(
                crate::error::catalog::ER_GET_ERRNO,
                "injected EXCHANGE publication failure",
            ));
        }
        if std::env::var("MYDB_EXCHANGE_CRASH_STAGE").ok().as_deref() == Some(&phase.to_string()) {
            crate::wal::LogManager::sync_durable_to(
                &self.log,
                self.log_state_atomics.next_lsn().saturating_sub(1),
            )?;
            std::process::exit(86);
        }
        Ok(())
    }
    #[cfg(test)]
    pub(crate) fn exchange_hold_us_for_test(&self) -> u64 {
        DDL_EXCHANGE_HOLD_US.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn heap_dirty_pages_for_test(&self, table: &str) -> u64 {
        let table = self.table(table).unwrap();
        let heap = self.heap_handle(table.id).unwrap();
        let key = heap.read().file_key.clone();
        self.buffer_pool.file_residency_stats(&key).unwrap().1
    }

    fn exchange_online_supported(&self, table: &TableSchema, other: &TableSchema) -> bool {
        table.indexes.iter().chain(&other.indexes).all(|index| {
            index.state == IndexState::Public
                && (index.index_type.eq_ignore_ascii_case("BTREE")
                    || index.is_spatial()
                    || index.is_fulltext())
        })
    }

    fn exchange_write_stamp(&self, table: &TableSchema, other: &TableSchema) -> (u64, u64) {
        (
            self.table_write_epoch(table.id),
            self.table_write_epoch(other.id),
        )
    }

    fn exchange_mdl_barrier(
        &self,
        table: &TableSchema,
        other: &TableSchema,
        owner: u64,
        timeout: Duration,
        mode: MdlLockType,
        job: &AlterCopyJob,
    ) -> Result<(), QueryError> {
        let requests = [table, other]
            .into_iter()
            .map(|t| MdlRequest {
                key: MdlObjectKey::table(&t.database, &t.name),
                lock_type: mode,
            })
            .collect::<Vec<_>>();
        let started = Instant::now();
        let result = (|| loop {
            Self::check_alter_copy_cancelled(job)?;
            crate::engine::cancel::check_cancelled()?;
            self.ensure_operational()?;
            match self.acquire_mdl(
                owner,
                Some(owner),
                MdlDuration::Transaction,
                requests.clone(),
                "ddl/exchange/publication",
            ) {
                Ok(()) => return Ok(()),
                Err(err) if is_lock_wait_pending_error(&err) => {
                    if started.elapsed() >= timeout {
                        return Err(error(
                            crate::error::catalog::ER_LOCK_WAIT_TIMEOUT,
                            "EXCHANGE timed out waiting for metadata locks",
                        ));
                    }
                    self.wait_for_ddl_signal(timeout.saturating_sub(started.elapsed()))?;
                }
                Err(err) => return Err(err),
            }
        })();
        if result.is_err() {
            self.mdl.clear_pending_for_owner(owner);
        }
        result
    }

    fn exchange_read_barrier(
        &self,
        owner: u64,
        ids: &[u64],
        timeout: Duration,
        job: &AlterCopyJob,
    ) -> Result<(), QueryError> {
        let started = Instant::now();
        loop {
            Self::check_alter_copy_cancelled(job)?;
            crate::engine::cancel::check_cancelled()?;
            self.ensure_operational()?;
            let mut acquired = true;
            for id in ids {
                match self
                    .table_locks_sharded
                    .try_acquire(owner, *id, TableLockMode::Shared)
                {
                    TableAcquireOutcome::Acquired { .. } | TableAcquireOutcome::AlreadyHeld => {}
                    _ => {
                        acquired = false;
                        break;
                    }
                }
            }
            if acquired {
                return Ok(());
            }
            self.table_locks_sharded.release_txn(owner);
            self.notify_non_row_lock_waiters();
            if started.elapsed() >= timeout {
                return Err(error(
                    crate::error::catalog::ER_LOCK_WAIT_TIMEOUT,
                    "EXCHANGE timed out aligning its read snapshot",
                ));
            }
            self.wait_for_ddl_signal(timeout.saturating_sub(started.elapsed()))?;
        }
    }

    fn prepare_exchange<'a>(
        &'a self,
        table: &TableSchema,
        other: &TableSchema,
        storage: u64,
        part_index: usize,
        validation: bool,
        cutover: Option<(u64, Duration, bool)>,
        job: &AlterCopyJob,
        other_job: Option<&AlterCopyJob>,
    ) -> Result<ExchangePreparation<'a>, QueryError> {
        let txn = self.begin_read_only_txn()?;
        let data = OnlineIndexTxnGuard {
            db: self,
            txn_id: txn.txn_id,
        };
        let mdl = cutover.map(|(owner, _, _)| OnlineIndexMdlGuard { db: self, owner });
        let mut ids = vec![table.id, storage, other.id];
        ids.sort_unstable();
        ids.dedup();
        let online = cutover.is_some_and(|(_, _, enabled)| enabled);
        let part = table
            .partitioning
            .as_ref()
            .expect("EXCHANGE partition definition");
        let mut columns = HashSet::new();
        if validation {
            for name in part
                .columns
                .iter()
                .chain(part.subpartitioning.iter().flat_map(|p| p.columns.iter()))
            {
                columns.insert(table.column_index(name)?);
            }
            for program in [&part.expr_program, &part.sub_expr_program]
                .into_iter()
                .flatten()
            {
                if !program.try_collect_referenced_columns(&mut columns) {
                    columns.extend(0..table.columns.len());
                }
            }
            // A missing compiled expression uses the router's AST fallback.
            if columns.is_empty()
                || (!part.expr_sql.is_empty() && part.expr_program.is_none())
                || (part.sub_expr_ast.is_some() && part.sub_expr_program.is_none())
            {
                columns.extend(0..table.columns.len());
            }
        }
        let mut columns = columns.into_iter().collect::<Vec<_>>();
        columns.sort_unstable();
        for _attempt in 0..8 {
            let snapshot;
            let stamp;
            let mut held = None;
            if online {
                let (_, timeout, _) = cutover.unwrap();
                self.exchange_read_barrier(txn.txn_id, &ids, timeout, job)?;
                snapshot = StorageReadSnapshot::new(self);
                stamp = self.exchange_write_stamp(table, other);
                self.table_locks_sharded.release_txn(txn.txn_id);
                self.notify_non_row_lock_waiters();
            } else {
                if let Some((owner, timeout, _)) = cutover {
                    self.exchange_mdl_barrier(
                        table,
                        other,
                        owner,
                        timeout,
                        MdlLockType::SharedNoWrite,
                        job,
                    )?;
                    self.exchange_read_barrier(txn.txn_id, &ids, timeout, job)?;
                } else {
                    held = Some(ExchangeHoldTimer(Instant::now()));
                    self.try_online_index_data_barrier(txn.txn_id, &ids)?;
                }
                snapshot = StorageReadSnapshot::new(self);
                stamp = self.exchange_write_stamp(table, other);
            }
            #[cfg(test)]
            self.pause_ddl_backfill_for_test();
            let mut incoming = 0u64;
            let mut projected = vec![Value::Null; table.columns.len()];
            let checked = self.scan_rows_columns_storage_streaming_range(
                other,
                other.id,
                snapshot.txn,
                &columns,
                0,
                u64::MAX,
                |row| {
                    Self::check_alter_copy_cancelled(job)?;
                    crate::engine::cancel::check_cancelled()?;
                    incoming += 1;
                    if validation {
                        for (pos, value) in columns.iter().zip(row) {
                            projected[*pos] = value.clone();
                        }
                        let routed = table.route_row_to_partition(&projected)?;
                        if routed.index != part_index || routed.storage_id != storage {
                            return Err(error(
                                crate::error::catalog::ER_ROW_DOES_NOT_MATCH_PARTITION,
                                "EXCHANGE PARTITION: found row not matching the partition's bounds",
                            ));
                        }
                    }
                    Ok(())
                },
            );
            let mut outgoing = 0u64;
            self.scan_rows_columns_storage_streaming_range(
                table,
                storage,
                snapshot.txn,
                &[],
                0,
                u64::MAX,
                |_| {
                    outgoing += 1;
                    Ok(())
                },
            )?;
            if online {
                #[cfg(test)]
                if _attempt == 0 {
                    if let Some(hook) = self.online_copy_publish_test_hook.lock().unwrap().take() {
                        hook.pause();
                    }
                }
            }
            // Future counter namespaces are unreachable from either live
            // participant. Build them outside writer exclusion in the same
            // transaction that will publish the ownership swap. A changed
            // source epoch rolls this entire private attempt back.
            let publication_txn = self.begin_txn()?;
            let publication = OnlineIndexTxnGuard {
                db: self,
                txn_id: publication_txn.txn_id,
            };
            let mut global_member = checked.as_ref().ok().map(|_| {
                self.prepare_global_exchange_members(
                    table,
                    other,
                    storage,
                    snapshot.txn,
                    publication_txn.txn_id,
                )
            });
            if checked.is_ok() && table.indexes.iter().any(IndexSchema::is_fulltext) {
                let view = TxnView {
                    snapshot_scn: snapshot.txn.snapshot_scn,
                    snapshot_registered: true,
                    ..publication_txn
                };
                let mut next_other = other.clone();
                next_other.id = storage;
                self.transfer_fulltext_statistics(view, other, other.id, table, other.id)?;
                self.transfer_fulltext_statistics(view, table, storage, &next_other, storage)?;
                self.flush_txn_wal_buffer(publication_txn.txn_id, None)?;
                if self.config.durability != DurabilityMode::Memory {
                    crate::wal::LogManager::sync_durable_to(
                        &self.log,
                        self.log_state_atomics.next_lsn().saturating_sub(1),
                    )?;
                }
            }
            if let Some((owner, timeout, _)) = cutover {
                self.exchange_mdl_barrier(
                    table,
                    other,
                    owner,
                    timeout,
                    MdlLockType::Exclusive,
                    job,
                )?;
                held = Some(ExchangeHoldTimer(Instant::now()));
                self.try_online_index_data_barrier(txn.txn_id, &ids)?;
                if online && self.exchange_write_stamp(table, other) != stamp {
                    if let (Some(Ok(Some(stage))), Some(other_job)) =
                        (&mut global_member, other_job)
                    {
                        if job.changes.len().saturating_add(other_job.changes.len()) <= 1024 {
                            self.replay_global_exchange_tail(
                                table,
                                other,
                                storage,
                                part_index,
                                validation,
                                snapshot.txn,
                                stage,
                                publication_txn.txn_id,
                                job,
                                other_job,
                                &mut outgoing,
                                &mut incoming,
                            )?;
                        } else {
                            self.table_locks_sharded.release_txn(txn.txn_id);
                            self.release_mdl_duration(owner, MdlDuration::Transaction);
                            self.notify_non_row_lock_waiters();
                            drop(held);
                            // The next baseline includes this committed work.
                            let current = StorageReadSnapshot::new(self);
                            self.take_online_copy_ready_rows(job, current.txn)?;
                            self.take_online_copy_ready_rows(other_job, current.txn)?;
                            continue;
                        }
                    } else {
                        self.table_locks_sharded.release_txn(txn.txn_id);
                        self.release_mdl_duration(owner, MdlDuration::Transaction);
                        self.notify_non_row_lock_waiters();
                        continue;
                    }
                }
            }
            checked?;
            let global_member = global_member.transpose()?.flatten();
            Self::enter_alter_copy_finalizing(job)?;
            let total = table
                .stats
                .row_count
                .saturating_add_signed(self.table_live_row_delta(table.id));
            return Ok(ExchangePreparation {
                _hold: held.unwrap(),
                _data: data,
                _mdl: mdl,
                counts: (outgoing, incoming, total),
                publication_txn,
                global: global_member,
                _publication: publication,
            });
        }
        Err(error(
            crate::error::catalog::ER_LOCK_WAIT_TIMEOUT,
            "EXCHANGE could not obtain a stable validation snapshot within its retry budget",
        ))
    }
}
