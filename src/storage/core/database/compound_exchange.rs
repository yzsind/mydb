// EXCHANGE composes as a row-flow operation. Every participant gets fresh
// physical ownership; the dictionary transaction publishes all outputs at once.
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct CompoundGenerationIntent {
    version: u32,
    job: u64,
    targets: Vec<TableSchema>,
}

#[derive(Debug)]
struct CompoundCopyOutputs {
    tables: Vec<Arc<TableSchema>>,
    jobs: Vec<Arc<AlterCopyJob>>,
    owners: HashMap<u64, usize>,
}

struct CompoundGenerationResources<'a> {
    db: &'a Database,
    ids: Vec<u64>,
    jobs: Vec<u64>,
}
impl Drop for CompoundGenerationResources<'_> {
    fn drop(&mut self) {
        let failure = error(
            crate::error::catalog::ER_QUERY_INTERRUPTED,
            "compound generation did not finish",
        );
        for id in &self.jobs {
            self.db.unregister_alter_copy_job(*id, Some(&failure));
        }
        self.db.unregister_reorg_storage_locs(&self.ids);
    }
}

impl Database {
    fn compound_generation_intent_path(&self, job: u64) -> PathBuf {
        self.data_dir
            .join("ddl/compound_generation")
            .join(format!("{job}.json"))
    }

    fn write_compound_generation_intent(
        &self,
        intent: &CompoundGenerationIntent,
    ) -> Result<(), QueryError> {
        if self.config.durability == DurabilityMode::Memory {
            return Ok(());
        }
        let path = self.compound_generation_intent_path(intent.job);
        let parent = path.parent().expect("intent directory");
        fs::create_dir_all(parent).map_err(io_err)?;
        let bytes = serde_json::to_vec(intent)
            .map_err(|e| error(crate::error::catalog::ER_GET_ERRNO, e.to_string()))?;
        crate::util::file::write_staged_file(&path, &path.with_extension("json.tmp"), &bytes, true)
            .map_err(io_err)
    }

    fn finish_compound_generation_intent(
        &self,
        intent: &CompoundGenerationIntent,
        committed: bool,
    ) -> Result<(), QueryError> {
        if !committed {
            for target in &intent.targets {
                if self.table_by_id(target.id).is_some() {
                    return Err(error(
                        crate::error::catalog::ER_GET_ERRNO,
                        "uncommitted compound generation is reachable",
                    ));
                }
                self.register_reorg_storage_definition(&target.storage_ids(), target);
                let cleanup = self
                    .build_drop_table_intent(target)
                    .map(|manifest| self.purge_dropped_table_files(&manifest));
                self.unregister_reorg_storage_locs(&target.storage_ids());
                if !cleanup? {
                    return Err(error(
                        crate::error::catalog::ER_GET_ERRNO,
                        "compound generation cleanup pending",
                    ));
                }
            }
        }
        if self.config.durability != DurabilityMode::Memory {
            let path = self.compound_generation_intent_path(intent.job);
            match fs::remove_file(&path) {
                Ok(()) => crate::platform::fs::sync_path(path.parent().expect("intent directory"))
                    .map_err(io_err)?,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => return Err(io_err(err)),
            }
        }
        if committed {
            self.set_replication_property(
                &format!("compound_generation_commit.{}", intent.job),
                None,
            )?;
        }
        Ok(())
    }

    fn recover_compound_generations(&self) -> Result<(), QueryError> {
        let directory = self.data_dir.join("ddl/compound_generation");
        let entries = match fs::read_dir(&directory) {
            Ok(entries) => entries,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(err) => return Err(io_err(err)),
        };
        for entry in entries {
            let path = entry.map_err(io_err)?.path();
            if path.extension().and_then(|s| s.to_str()) != Some("json") {
                continue;
            }
            let mut intent: CompoundGenerationIntent =
                serde_json::from_slice(&fs::read(&path).map_err(io_err)?).map_err(|e| {
                    error(
                        crate::error::catalog::ER_GET_ERRNO,
                        format!("invalid compound generation intent: {e}"),
                    )
                })?;
            if intent.version != 1 || path != self.compound_generation_intent_path(intent.job) {
                return Err(error(
                    crate::error::catalog::ER_GET_ERRNO,
                    "unsupported compound generation intent version or identity",
                ));
            }
            for target in &mut intent.targets {
                target.build_column_index();
            }
            let receipt =
                self.replication_property(&format!("compound_generation_commit.{}", intent.job))?;
            if receipt.as_deref().is_some_and(|version| version != "1") {
                return Err(error(
                    crate::error::catalog::ER_GET_ERRNO,
                    "unsupported compound generation commit receipt",
                ));
            }
            self.finish_compound_generation_intent(&intent, receipt.is_some())?;
        }
        Ok(())
    }

    fn prepare_compound_exchange_step(
        &self,
        candidate: &TableSchema,
        partition: &str,
        other: Arc<TableSchema>,
        with_validation: bool,
        companions: &mut Vec<Arc<TableSchema>>,
        rows: &mut CompoundRowPlan,
    ) -> Result<(), QueryError> {
        if other.system || is_system_database(&other.database) {
            return Err(error(
                crate::error::catalog::ER_NO_SYSTEM_TABLE_ACCESS,
                "EXCHANGE cannot target a system table",
            ));
        }
        let layout = candidate.partitioning.as_ref().ok_or_else(|| {
            error(
                crate::error::catalog::ER_PARTITION_MGMT_ON_NONPARTITIONED,
                "EXCHANGE requires a partitioned table",
            )
        })?;
        let mut selected = None;
        for parent in &layout.partitions {
            if parent.name.eq_ignore_ascii_case(partition) {
                if !parent.subpartitions.is_empty() {
                    return Err(error(
                        crate::error::catalog::ER_PARTITION_INSTEAD_OF_SUBPARTITION,
                        "use a subpartition for EXCHANGE",
                    ));
                }
                selected = Some(parent.storage_id);
            }
            for leaf in &parent.subpartitions {
                if leaf.name.eq_ignore_ascii_case(partition) {
                    selected = Some(leaf.storage_id);
                }
            }
        }
        let selected = selected.ok_or_else(|| {
            error(
                crate::error::catalog::ER_UNKNOWN_PARTITION,
                format!("unknown partition '{partition}'"),
            )
        })?;
        if other.is_partitioned() {
            return Err(error(
                crate::error::catalog::ER_PARTITION_EXCHANGE_PART_TABLE,
                "EXCHANGE target must be unpartitioned",
            ));
        }
        if !candidate.foreign_keys.is_empty()
            || !candidate.fk_referenced_by.is_empty()
            || !other.foreign_keys.is_empty()
            || !other.fk_referenced_by.is_empty()
        {
            return Err(error(
                crate::error::catalog::ER_PARTITION_EXCHANGE_FOREIGN_KEY,
                "EXCHANGE is not allowed with foreign key constraints",
            ));
        }
        self.reject_policy_dependency_column_ddl(&other)?;
        validate_compound_exchange_metadata(candidate, &other)?;
        let position = if let Some(position) = companions.iter().position(|t| t.id == other.id) {
            position
        } else {
            rows.memory
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .try_grow(CatalogManager::descriptor_bytes(&other))?;
            companions.push(other.clone());
            companions.len() - 1
        };
        let incoming = other
            .iter_visible_columns()
            .zip(candidate.iter_visible_columns())
            .map(|((from, _), (to, _))| (from, to))
            .collect::<Vec<_>>();
        let outgoing = incoming
            .iter()
            .map(|(from, to)| (*to, *from))
            .collect::<Vec<_>>();
        rows.memory
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .try_grow(incoming.len() * std::mem::size_of::<(usize, usize)>() * 2)?;
        rows.steps.push(CompoundRowStep::Exchange {
            table: rows.snapshot(candidate)?,
            companion: rows.snapshot(&other)?,
            output: position + 1,
            selected,
            with_validation,
            incoming,
            outgoing,
        });
        rows.counters.push(AtomicU64::new(0));
        Ok(())
    }

    fn transform_compound_flow(
        &self,
        targets: &[TableSchema],
        rows: &CompoundRowPlan,
        job: &AlterCopyJob,
        origin: usize,
        storage: u64,
        row: RowId,
        values: Vec<Value>,
        strict: bool,
        warnings: &mut Vec<crate::engine::api::SqlWarning>,
    ) -> Result<Option<(usize, u64, Vec<Value>)>, QueryError> {
        let Some(flow) =
            rows.transform_flow(self, job, origin, storage, row, values, strict, warnings)?
        else {
            return Ok(None);
        };
        let target = &targets[flow.output];
        let mut values = flow.values;
        Self::pad_full_row_to_schema(&mut values, target);
        materialize_generated_columns(target, &mut values, None)?;
        self.validate_compound_copy_row(target, &values)?;
        let storage = if !target.is_partitioned() {
            target.id
        } else if let Some(attachment) = flow.attachment {
            *rows.final_attachments.get(&attachment).ok_or_else(|| {
                error(
                    crate::error::catalog::ER_GET_ERRNO,
                    "compound row lost partition attachment",
                )
            })?
        } else {
            target.route_row_to_partition(&values)?.storage_id
        };
        Ok(Some((flow.output, storage, values)))
    }

    fn replay_compound_generations(
        &self,
        sources: &[Arc<TableSchema>],
        targets: &[TableSchema],
        jobs: &[Arc<AlterCopyJob>],
        rows: &CompoundRowPlan,
        txn: TxnView,
        maps: &mut BTreeMap<u64, OnlineCopyRows>,
        counts: &mut BTreeMap<u64, u64>,
        strict: bool,
        warnings: &mut Vec<crate::engine::api::SqlWarning>,
        deadline: Option<Instant>,
    ) -> Result<BTreeSet<u64>, QueryError> {
        let snapshot = StorageReadSnapshot::new(self);
        let outputs = jobs[0]
            .compound_outputs
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
            .expect("private output cohort");
        let mut ready = Vec::new();
        for job in jobs {
            ready.push(self.take_online_copy_ready_rows(job, snapshot.txn)?);
        }
        let mut bytes = 0;
        let mut dirty = BTreeSet::new();
        // A common delete phase across every input supports key permutations
        // that cross the exchange boundary in one committed transaction.
        for batch in &ready {
            for (storage, row) in &batch.rows {
                Self::check_alter_copy_cancelled(&jobs[0])?;
                check_online_copy_deadline(deadline)?;
                if let Some(old) = maps.get_mut(storage).expect("input mapping").remove(row)? {
                    let target = &targets[outputs.owners[&old.storage_id]];
                    self.delete_online_copy_value(
                        target,
                        target
                            .indexes
                            .iter()
                            .any(IndexSchema::is_fulltext)
                            .then_some(target),
                        txn,
                        old,
                        deadline,
                        &mut bytes,
                    )?;
                    *counts.get_mut(&old.storage_id).expect("output count") -= 1;
                    dirty.insert(old.storage_id);
                }
            }
        }
        for (origin, batch) in ready.iter().enumerate() {
            for (storage, row_id) in &batch.rows {
                Self::check_alter_copy_cancelled(&jobs[0])?;
                check_online_copy_deadline(deadline)?;
                let Some(row) = self.read_mvcc_row(*storage, *row_id)? else {
                    continue;
                };
                let Some(mut row) = self.visible_row(row, snapshot.txn)? else {
                    continue;
                };
                Self::pad_full_row_to_schema(&mut row.values, &sources[origin]);
                let Some((output, destination, values)) = self.transform_compound_flow(
                    targets, rows, &jobs[0], origin, *storage, *row_id, row.values, strict,
                    warnings,
                )?
                else {
                    continue;
                };
                check_online_copy_tail_value(&values, deadline, &mut bytes)?;
                let target = &targets[output];
                let location = self.insert_online_copy_value_at(
                    target,
                    target
                        .indexes
                        .iter()
                        .any(IndexSchema::is_fulltext)
                        .then_some(target),
                    txn,
                    values,
                    true,
                    destination,
                )?;
                maps.get_mut(storage)
                    .expect("input mapping")
                    .insert(*row_id, location)?;
                *counts.get_mut(&destination).expect("output count") += 1;
                dirty.insert(destination);
            }
        }
        for job in jobs {
            Self::set_alter_copy_job_replay_watermark(job, snapshot.txn.snapshot_scn);
        }
        Ok(dirty)
    }

    fn run_compound_exchange_generations(
        &self,
        plan: CompoundGenerationPlan,
        mut dependencies: Option<CompoundForeignKeyLease<'_>>,
        graph: Arc<CompoundCatalogGraph>,
        strict: bool,
        owner: u64,
    ) -> Result<(Vec<crate::engine::api::SqlWarning>, Vec<&'static str>), QueryError> {
        DDL_COPY_TOTAL.fetch_add(1, Ordering::Relaxed);
        let _binlog = crate::binlog::SessionSqlLogBinGuard::new(false);
        let mut sources = vec![plan.source.clone()];
        sources.extend(plan.companions.iter().cloned());
        let mut targets = vec![plan.target];
        for source in sources.iter().skip(1) {
            let mut target = graph
                .related
                .iter()
                .find(|(old, _)| old.id == source.id)
                .map(|(_, next)| next.as_ref().clone())
                .unwrap_or_else(|| source.as_ref().clone());
            let id = self.allocate_compound_storage_ids(1)?[0];
            target.id = id;
            target.active_generation = id;
            target.reset_row_layouts_for_rewrite();
            target.bump_schema_version();
            target.build_column_index();
            targets.push(target);
        }
        let job = self.register_ddl_job_with_subject(
            &sources[0],
            "PARTITION",
            true,
            "compound_exchange".into(),
        );
        let _cancel = crate::engine::cancel::enter(job.cancel_token.clone());
        let _mdl = OnlineIndexMdlGuard { db: self, owner };
        *job.compound_rows.lock().unwrap_or_else(|p| p.into_inner()) = Some(plan.rows.clone());
        *job.compound_catalog
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(graph.clone());
        *job.auto_increment_request
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = plan.request;
        let mut resources = CompoundGenerationResources {
            db: self,
            ids: targets.iter().flat_map(TableSchema::storage_ids).collect(),
            jobs: vec![job.table_id],
        };
        let mut jobs = vec![job.clone()];
        let _memory = crate::engine::executor::mem_budget::ControlledMemoryCharge::try_new(
            crate::engine::executor::mem_budget::ControlledMemoryCategory::DdlCopy,
            targets
                .iter()
                .map(CatalogManager::descriptor_bytes)
                .sum::<usize>()
                .saturating_mul(4)
                .saturating_add(
                    targets
                        .iter()
                        .map(|t| t.storage_ids().len() * 64)
                        .sum::<usize>(),
                ),
        )?;
        let retirements = sources
            .iter()
            .map(|source| self.build_drop_table_intent(source))
            .collect::<Result<Vec<_>, _>>()?;
        let counters = sources
            .iter()
            .map(|source| {
                if source.auto_increment_column_index().is_some() {
                    self.auto_increment_state(source.id, 0).map(Some)
                } else {
                    Ok(None)
                }
            })
            .collect::<Result<Vec<_>, _>>()?;
        let intent = CompoundGenerationIntent {
            version: 1,
            job: job.job_id,
            targets: targets.clone(),
        };
        let mut committed = false;
        let mut sync_guard = (self.config.durability != DurabilityMode::Memory)
            .then(|| CopyPublicationGuard::new(self, job.job_id))
            .transpose()?;
        let txn = self.begin_txn()?;
        let _txn = OnlineCopyTxnGuard {
            db: self,
            txn_id: txn.txn_id,
        };
        let mut names = sources
            .iter()
            .map(|t| t.qualified_name())
            .collect::<Vec<_>>();
        if let Some(lease) = &dependencies {
            names.extend(lease.context.tables.iter().map(|t| t.qualified_name()));
        }
        names.sort();
        names.dedup();
        let mut lock_ids = sources
            .iter()
            .flat_map(|t| t.storage_ids().into_iter().chain([t.id]))
            .collect::<Vec<_>>();
        if let Some(lease) = &dependencies {
            lock_ids.extend(
                lease
                    .context
                    .tables
                    .iter()
                    .flat_map(|t| t.storage_ids().into_iter().chain([t.id])),
            );
        }
        lock_ids.sort_unstable();
        lock_ids.dedup();
        let build_ids = targets
            .iter()
            .flat_map(TableSchema::storage_ids)
            .collect::<Vec<_>>();
        for target in &mut targets {
            validate_row_fits_page(target)?;
            target.row_generation_txn_id = txn.txn_id;
            for index in target.indexes.iter_mut().filter(|i| i.is_fulltext()) {
                index
                    .fulltext
                    .as_mut()
                    .expect("FULLTEXT metadata")
                    .snapshot_origin_txn_id = txn.txn_id;
            }
            self.register_reorg_storage_definition(&target.storage_ids(), target);
        }
        let result = (|| {
            self.write_compound_generation_intent(&intent)?;
            for target in &targets {
                for storage in target.storage_ids() {
                    self.create_logged_file(txn.txn_id, self.table_path(storage), Vec::new())?;
                    self.set_cached_heap_codec(storage, target.row_codec.clone())?;
                }
            }
            if let Some(lease) = &mut dependencies {
                self.arm_compound_foreign_keys_excluding(
                    lease,
                    &sources[0],
                    &targets[0],
                    &job,
                    owner,
                    &sources.iter().skip(1).map(|t| t.id).collect::<Vec<_>>(),
                )?;
            }
            self.constraint_barrier(&names, owner, MdlLockType::SharedNoWrite, false)?;
            for source in sources.iter().skip(1) {
                let capture = self.register_ddl_job(source, "compound_exchange_capture", true);
                resources.jobs.push(capture.table_id);
                jobs.push(capture);
            }
            *job.compound_outputs
                .lock()
                .unwrap_or_else(|p| p.into_inner()) = Some(Arc::new(CompoundCopyOutputs {
                tables: targets.iter().cloned().map(Arc::new).collect(),
                jobs: jobs.iter().skip(1).cloned().collect(),
                owners: targets
                    .iter()
                    .enumerate()
                    .flat_map(|(i, t)| t.storage_ids().into_iter().map(move |id| (id, i)))
                    .collect(),
            }));
            self.try_online_index_data_barrier_mode(txn.txn_id, &lock_ids, true)?;
            let snapshot = StorageReadSnapshot::new(self);
            for id in &lock_ids {
                self.table_locks_sharded
                    .downgrade_exclusive_to_intent_shared(txn.txn_id, *id)?;
            }
            self.release_mdl_duration(owner, MdlDuration::Transaction);
            self.notify_non_row_lock_waiters();
            let mut maps = BTreeMap::new();
            for source in &sources {
                for storage in source.storage_ids() {
                    let mut map = OnlineCopyRows::new(self.data_dir(), job.job_id)?;
                    map.spill_path = self
                        .data_dir
                        .join(format!(".compound-copy-map-{}-{storage}", job.job_id));
                    maps.insert(storage, map);
                }
            }
            let mut counts = build_ids
                .iter()
                .map(|id| (*id, 0u64))
                .collect::<BTreeMap<_, _>>();
            let mut warnings = Vec::new();
            #[cfg(test)]
            self.pause_ddl_backfill_for_test();
            for (origin, source) in sources.iter().enumerate() {
                for storage in source.storage_ids() {
                    let pages = self.with_heap_read(storage, |h| h.page_count())?;
                    for page in 0..pages {
                        Self::check_alter_copy_cancelled(&job)?;
                        let batch = self.scan_rows_storage_range(
                            source,
                            storage,
                            snapshot.txn,
                            page,
                            page + 1,
                        )?;
                        let mut buckets = BTreeMap::<(usize, u64), Vec<(RowId, Vec<Value>)>>::new();
                        for mut row in batch {
                            Self::pad_full_row_to_schema(&mut row.values, source);
                            if let Some((output, destination, values)) = self
                                .transform_compound_flow(
                                    &targets,
                                    &plan.rows,
                                    &job,
                                    origin,
                                    storage,
                                    row.row_id,
                                    row.values,
                                    strict,
                                    &mut warnings,
                                )?
                            {
                                buckets
                                    .entry((output, destination))
                                    .or_default()
                                    .push((row.row_id, values));
                            }
                        }
                        for ((output, destination), batch) in buckets {
                            let source_rows = batch.iter().map(|(row, _)| *row).collect::<Vec<_>>();
                            let values = batch.into_iter().map(|(_, v)| v).collect::<Vec<_>>();
                            let _charge = crate::engine::executor::mem_budget::ControlledMemoryCharge::try_new(crate::engine::executor::mem_budget::ControlledMemoryCategory::DdlCopy, values.iter().map(|v|crate::engine::executor::mem_budget::estimate_row_bytes(v)).sum())?;
                            let headers = vec![RowHeader::visible(txn.txn_id); values.len()];
                            let inserted = self.insert_online_copy_batch(
                                txn.txn_id,
                                destination,
                                &targets[output].row_codec,
                                &headers,
                                &values,
                            )?;
                            for (before, after) in source_rows.into_iter().zip(inserted) {
                                maps.get_mut(&storage).expect("input mapping").insert(
                                    before,
                                    crate::storage::DmlRowRef {
                                        storage_id: destination,
                                        row_id: after,
                                    },
                                )?;
                            }
                            *counts.get_mut(&destination).expect("output count") +=
                                values.len() as u64;
                            Self::advance_alter_copy_job_copied_by(&job, values.len() as u64);
                        }
                    }
                }
            }
            Self::set_alter_copy_job_state(&job, "INDEX_BUILD");
            for target in &targets {
                let ids = target.storage_ids();
                self.build_partition_copy_indexes(target, &ids, txn, || {
                    Self::check_alter_copy_cancelled(&job)
                })?;
                for index in target.iter_public_indexes().filter(|i| i.is_global()) {
                    let mut file = self.build_global_index_file(target, index)?;
                    file.flush()?;
                    self.log_global_index_baseline(&self.index_path_for_table_schema(
                        target,
                        target.id,
                        &index.name,
                    ))?;
                    file.retain_buffered_pages_on_drop();
                    self.publish_index_handle(
                        target.id,
                        &index.name,
                        Arc::new(parking_lot::RwLock::new(file)),
                    );
                }
                for storage in ids {
                    self.build_online_copy_vectors(target, storage)?;
                    self.backfill_copied_fulltext_statistics(txn, target, storage, storage)?;
                }
            }
            self.prepare_compound_partition_maintenance(&sources[0], &mut targets[0], txn, &job)?;
            Self::set_alter_copy_job_state(&job, "CATCH_UP");
            let mut _held = None;
            let mut drains = Vec::new();
            for attempt in 0..32 {
                for capture in &jobs {
                    Self::check_alter_copy_cancelled(capture)?;
                }
                self.replay_compound_generations(
                    &sources,
                    &targets,
                    &jobs,
                    &plan.rows,
                    txn,
                    &mut maps,
                    &mut counts,
                    strict,
                    &mut warnings,
                    None,
                )?;
                for target in &targets {
                    for storage in target.storage_ids() {
                        let mut leaf = target.clone();
                        leaf.id = storage;
                        self.flush_online_copy_shadow(&leaf)?;
                        self.flush_online_copy_vectors(target, storage)?;
                        if let Some(guard) = &mut sync_guard {
                            guard.retain_storage(target, storage)?;
                        }
                    }
                    for index in target.iter_public_indexes().filter(|i| i.is_global()) {
                        self.with_index_read(target.id, &index.name, |f| f.flush())?;
                        if let Some(guard) = &mut sync_guard {
                            guard.retain_file(&self.index_path_for_table_schema(
                                target,
                                target.id,
                                &index.name,
                            ))?;
                        }
                    }
                }
                for map in maps.values_mut() {
                    map.prepare_final_tail()?;
                }
                plan.rows.prepare_final_tail()?;
                let certification = self.certify_compound_foreign_keys(
                    &sources[0],
                    &targets[0],
                    &targets[0],
                    txn,
                    &job,
                )?;
                #[cfg(test)]
                if attempt == 0 {
                    self.copy_file_test_point(1)?;
                    self.copy_file_test_point(2)?;
                    let hook = self.online_copy_publish_test_hook.lock().unwrap().take();
                    if let Some(hook) = hook {
                        hook.pause();
                    }
                }
                self.constraint_barrier(&names, owner, MdlLockType::Exclusive, false)?;
                let held = OnlineCopyHoldTimer(Instant::now());
                self.try_online_index_data_barrier(txn.txn_id, &lock_ids)?;
                let tail = jobs.iter().map(|j| j.changes.len()).sum::<usize>();
                if tail <= 1024 && certification.as_ref().is_none_or(|c| c.stable(&job)) {
                    if let Some(c) = certification {
                        c.result?;
                    }
                    let dirty = self.replay_compound_generations(
                        &sources,
                        &targets,
                        &jobs,
                        &plan.rows,
                        txn,
                        &mut maps,
                        &mut counts,
                        strict,
                        &mut warnings,
                        Some(online_copy_deadline()),
                    )?;
                    for target in &targets {
                        for storage in target
                            .storage_ids()
                            .into_iter()
                            .filter(|id| dirty.contains(id))
                        {
                            if let Some(guard) = &mut sync_guard {
                                guard.pending = true;
                                self.flush_copy_storage_pages_without_sync(target, storage)?;
                            }
                        }
                        if target.storage_ids().iter().any(|id| dirty.contains(id)) {
                            for index in target.iter_public_indexes().filter(|i| i.is_global()) {
                                self.with_index_read(target.id, &index.name, |f| {
                                    f.flush_without_sync()
                                })?;
                            }
                        }
                    }
                    _held = Some(held);
                    break;
                }
                if drains.is_empty() {
                    for source in &sources {
                        drains.push(self.retain_online_reader_drain(source, owner)?);
                    }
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
                        "compound EXCHANGE could not converge",
                    ));
                }
            }
            for capture in &jobs {
                Self::enter_alter_copy_finalizing(capture)?;
            }
            if let Some(lease) = &dependencies {
                for capture in &lease.context.jobs {
                    Self::enter_alter_copy_finalizing(capture)?;
                }
            }
            let mut counter_guards = Vec::new();
            for (position, target) in targets.iter_mut().enumerate() {
                self.stage_table_retirement(&retirements[position])?;
                let mut previous_stats = std::mem::take(&mut target.stats.partition_stats);
                target.stats.row_count = 0;
                target.stats.heap_page_count = 0;
                for storage in target.storage_ids() {
                    let mut stats = previous_stats
                        .remove(&storage)
                        .unwrap_or_else(crate::storage::PartitionStats::empty);
                    if position == 0 && plan.rows.check {
                        stats.check_ok = Some(true);
                    }
                    stats.row_count = counts[&storage];
                    stats.heap_page_count = self.with_heap_read(storage, |h| h.page_count())?;
                    target.stats.row_count += stats.row_count;
                    target.stats.heap_page_count += stats.heap_page_count;
                    if target.is_partitioned() {
                        target.stats.partition_stats.insert(storage, stats);
                    }
                }
                let source_max = counters[position]
                    .as_ref()
                    .map(|state| state.max_value.load(Ordering::Acquire))
                    .unwrap_or(0);
                if position == 0
                    && plan.rows.analyze
                    && jobs
                        .iter()
                        .any(|j| j.changes.captured_entries.load(Ordering::Acquire) != 0)
                {
                    target.stats.modified_rows_since_analyze =
                        target.stats.modified_rows_since_analyze.max(1);
                }
                let current_max = self.current_auto_increment_max(target)?;
                if position == 0 {
                    job.auto_increment_max
                        .fetch_max(source_max.max(current_max), Ordering::Relaxed);
                    counter_guards
                        .push(self.publish_alter_copy_auto_increment(target, &job, target)?);
                } else if target.auto_increment_column_index().is_some() {
                    let maximum = source_max.max(current_max);
                    self.note_catalog_auto_increment(target.id, maximum, false);
                    counter_guards.push(Some(CatalogAutoIncrementGuard {
                        table_id: target.id,
                    }));
                }
            }
            // The receipt is in the same transaction, so delayed cleanup stays
            // safe even if a later DDL drops or exchanges these generations.
            self.write_replication_property(
                txn,
                &format!("compound_generation_commit.{}", job.job_id),
                Some("1"),
            )?;
            let (primary, others) = targets.split_at_mut(1);
            self.publish_compound_catalog_graph_with_outputs(&graph, &mut primary[0], others)?;
            for (source, target) in sources.iter().zip(&targets) {
                self.note_catalog_table(source.id);
                self.note_catalog_table(target.id);
            }
            #[cfg(test)]
            self.copy_file_test_point(3)?;
            if let Err(err) = self.commit_catalog_txn_existing(txn) {
                self.quarantine_mvcc(format!(
                    "compound EXCHANGE publication needs recovery: {}",
                    err.message()
                ));
                return Err(err);
            }
            committed = true;
            for (source, target) in sources.iter().zip(&targets) {
                self.drop_table_modification_delta(source.id);
                self.finish_retired_table_publication(source);
                self.table_locks_sharded
                    .set_schema_floor(target.id, target.schema_version);
                for storage in target.storage_ids() {
                    self.table_locks_sharded
                        .set_schema_floor(storage, target.schema_version);
                }
            }
            self.request_catalog_retirement_cleanup();
            self.primary_definition_highwater
                .fetch_max(self.visible_scn(), Ordering::Release);
            #[cfg(test)]
            self.copy_file_test_point(4)?;
            Ok(warnings)
        })();
        if !committed && !self.mvcc_quarantined.load(Ordering::Acquire) {
            self.restore_compound_catalog_graph(&graph);
            if let Ok(mut catalog) = self.catalog_write() {
                for source in sources.iter().skip(1) {
                    catalog
                        .tables
                        .insert(source.qualified_name(), source.clone());
                }
            }
            let _ = self.rollback_txn(txn.txn_id);
        }
        for id in &lock_ids {
            if self.table_locks_sharded.holds_exclusive(txn.txn_id, *id) {
                self.table_locks_sharded
                    .downgrade_exclusive_to_intent_shared(txn.txn_id, *id)?;
            }
        }
        self.release_mdl_duration(owner, MdlDuration::Transaction);
        self.notify_non_row_lock_waiters();
        if let Some(lease) = &mut dependencies {
            lease.completed = committed;
            lease.failure = result.as_ref().err().cloned();
        }
        for job in &jobs {
            self.unregister_alter_copy_job(job.table_id, result.as_ref().err());
        }
        #[cfg(test)]
        self.copy_file_test_point(5)?;
        if let Some(guard) = &mut sync_guard {
            guard.sync()?;
        }
        #[cfg(test)]
        self.copy_file_test_point(6)?;
        self.unregister_reorg_storage_locs(&build_ids);
        if !self.mvcc_quarantined.load(Ordering::Acquire) {
            if let Err(err) = self.finish_compound_generation_intent(&intent, committed) {
                log_message(format!(
                    "compound generation cleanup pending: {}",
                    err.message()
                ));
            }
            if !committed {
                for target in &targets {
                    self.auto_increment.forget_table(target.id);
                }
            }
        }
        result.map(|warnings| (warnings, plan.operations))
    }
}

fn validate_compound_exchange_metadata(
    left: &TableSchema,
    right: &TableSchema,
) -> Result<(), QueryError> {
    let columns = |t: &TableSchema| {
        t.iter_visible_columns()
            .map(|(_, c)| {
                (
                    normalize_name(&c.name),
                    c.data_type.clone(),
                    c.nullable,
                    c.unsigned,
                    c.auto_increment,
                    c.charset.clone().unwrap_or_else(|| t.charset.clone()),
                    c.collation.clone().unwrap_or_else(|| t.collation.clone()),
                    c.generated_expr.clone(),
                    c.generated_stored,
                )
            })
            .collect::<Vec<_>>()
    };
    let checks = |t: &TableSchema| {
        let mut v = t
            .check_constraints
            .iter()
            .map(|c| (c.expr.clone(), c.enforced))
            .collect::<Vec<_>>();
        v.sort();
        v
    };
    let indexes = |t: &TableSchema| -> Result<Vec<String>, QueryError> {
        let mut out = Vec::new();
        for index in &t.indexes {
            let mut index = index.clone();
            index.index_id = 0;
            index.readable_from_scn = 0;
            index.global = None;
            index.name = normalize_name(&index.name);
            index.index_type = index.index_type.to_ascii_uppercase();
            index.column_prefix_lengths = (0..index.columns.len())
                .map(|position| index.column_prefix_len(position))
                .collect();
            index.column_directions = (0..index.columns.len())
                .map(|position| {
                    index
                        .column_directions
                        .get(position)
                        .copied()
                        .unwrap_or(crate::storage::IndexColumnDirection::Asc)
                })
                .collect();
            index.key_expressions = (0..index.columns.len())
                .map(|position| index.key_expressions.get(position).cloned().flatten())
                .collect();
            for (position, name) in index.columns.iter_mut().enumerate() {
                if index.key_expressions[position].is_none() {
                    *name = normalize_name(name);
                }
            }
            for name in &mut index.included_columns {
                *name = normalize_name(name);
            }
            if let Some(fulltext) = &mut index.fulltext {
                fulltext.corpus_id = 0;
                fulltext.snapshot_origin_txn_id = 0;
            }
            out.push(
                serde_json::to_string(&index)
                    .map_err(|e| error(crate::error::catalog::ER_GET_ERRNO, e.to_string()))?,
            );
        }
        out.sort();
        Ok(out)
    };
    if columns(left) != columns(right)
        || checks(left) != checks(right)
        || left
            .primary_key
            .iter()
            .map(|name| normalize_name(name))
            .collect::<Vec<_>>()
            != right
                .primary_key
                .iter()
                .map(|name| normalize_name(name))
                .collect::<Vec<_>>()
        || indexes(left)? != indexes(right)?
    {
        return Err(error(
            crate::error::catalog::ER_TABLES_DIFFERENT_METADATA,
            "EXCHANGE tables have different column, CHECK or index definitions",
        ));
    }
    Ok(())
}

fn compound_exchange_row_values(
    target: &TableSchema,
    positions: &[(usize, usize)],
    values: &[Value],
) -> Vec<Value> {
    let mut out = vec![Value::Null; target.columns.len()];
    for (from, to) in positions {
        out[*to] = values[*from].clone();
    }
    out
}
