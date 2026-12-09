// Transactional graph-derived data use the same writer admission, capture,
// cancellation and visibility rules as online table/index builds.

pub(crate) enum GraphDdlStep<'a> {
    Prepare,
    Backfill {
        source: TxnView,
        first: u64,
        last: u64,
    },
    Replay {
        source: TxnView,
        elements: &'a [(RowId, u64)],
    },
    Validate,
    Check,
    Publish,
    Abort,
    Cleanup,
}

fn graph_ddl_error(table: &TableSchema, object: &str, error: QueryError) -> QueryError {
    let message = format!(
        "Graph {}.{} object '{}': {}",
        table.database,
        table
            .name
            .strip_prefix(crate::graph::TABLE_PREFIX)
            .unwrap_or(&table.name),
        object,
        error.message(),
    );
    error.with_message(message)
}

#[cfg(test)]
fn graph_ddl_crash_point(phase: u8) {
    if crate::util::env::var("WB_GRAPH_ONLINE_CRASH_PHASE")
        .ok()
        .as_deref()
        == Some(&phase.to_string())
    {
        std::process::exit(86);
    }
}

impl Database {
    pub(crate) fn record_graph_ddl_element(
        &self,
        txn: u64,
        table: u64,
        id: u64,
        row: RowId,
        node: bool,
    ) {
        let Some(job) = self.active_alter_copy_job(table) else {
            return;
        };
        if !job.operation.starts_with("GRAPH_")
            || job.capture_skip_txn.load(Ordering::Acquire) == txn
        {
            return;
        }
        let filter = job.graph_role_filter.load(Ordering::Acquire);
        if (filter == 1 && !node) || (filter == 2 && node) {
            return;
        }
        // The second identity is a graph element ID, rather than a physical
        // partition ID. Capture only completed source mutations, never the
        // index/projection maintenance those mutations generated.
        let _ = job.changes.record(txn, id, [row]);
    }
    #[cfg(test)]
    pub(crate) fn invalidate_graph_capture_for_test(&self, table: u64) {
        self.active_alter_copy_job(table)
            .unwrap()
            .changes
            .invalidated
            .store(true, Ordering::Release);
    }
    fn graph_ddl_transaction<F>(
        &self,
        job: &AlterCopyJob,
        barrier: bool,
        mut work: F,
    ) -> Result<u64, QueryError>
    where
        F: FnMut(TxnView) -> Result<u64, QueryError>,
    {
        let txn = self.begin_txn()?;
        let _rollback = OnlineCopyTxnGuard {
            db: self,
            txn_id: txn.txn_id,
        };
        job.capture_skip_txn.store(txn.txn_id, Ordering::Release);
        let result = (|| {
            if barrier {
                self.acquire_table_shared(txn.txn_id, job.table_id)?;
            }
            let count = work(txn)?;
            let _completion = (job.progress.lock().unwrap_or_else(|e| e.into_inner()).state
                == "FINALIZING")
                .then(crate::engine::cancel::suspend_statement_cancellation);
            self.commit_txn(txn.txn_id)?;
            Ok(count)
        })();
        job.capture_skip_txn.store(0, Ordering::Release);
        result
    }

    /// Called only after primary recovery/promotion has resolved source
    /// transactions. A receiving replica and a sealed image must never emit
    /// local cleanup WAL for the source's still-running build.
    pub(crate) fn recover_graph_candidates(&self) -> Result<(), QueryError> {
        if self.physical_replica_mode() || self.open_mode != DatabaseOpenMode::ReadWrite {
            return Ok(());
        }
        use crate::graph::layout::{ID, PAYLOAD};
        // Filter cheap catalog headers before opening any full descriptors.
        // Ordinary databases must retain lazy startup for unrelated tables.
        let names = self
            .catalog_read()?
            .tables
            .values()
            .filter(|table| crate::graph::is_storage_table(&table.name))
            .map(|table| table.qualified_name())
            .collect::<Vec<_>>();
        for name in names {
            let table = self.graph_descriptor(&name)?;
            for role in [
                crate::graph::layout::INDEX,
                crate::graph::layout::DEFINITION,
            ] {
                let index = table
                    .indexes
                    .iter()
                    .find(|i| i.name == "g_out")
                    .ok_or_else(|| {
                        error(
                            crate::error::catalog::ER_INDEX_CORRUPT,
                            "graph descriptor index is missing",
                        )
                    })?;
                let snapshot = StorageReadSnapshot::new(self);
                let descriptors = self.prefix_index_visible(
                    &table,
                    index,
                    IndexKey(smallvec::smallvec![KeyPart::UInt(role)]),
                    snapshot.txn,
                )?;
                for rid in descriptors {
                    let Some(row) = self.read_row_at(&table, table.id, rid, snapshot.txn)? else {
                        continue;
                    };
                    let Value::Json(bytes) = &row.values[PAYLOAD] else {
                        continue;
                    };
                    let mut descriptor = crate::engine::json::to_serde(bytes)?;
                    if descriptor.get("version").and_then(|value| value.as_u64())
                        != Some(u64::from(
                            crate::storage::format_versions::GRAPH_STORAGE_VERSION,
                        ))
                    {
                        return Err(error(
                            crate::error::catalog::ER_GET_ERRNO,
                            "unsupported graph access-path descriptor version",
                        ));
                    }
                    if !matches!(
                        descriptor.get("state").and_then(|value| value.as_str()),
                        Some("Building" | "Public" | "Failed")
                    ) {
                        return Err(error(
                            crate::error::catalog::ER_GET_ERRNO,
                            "invalid graph access-path publication state",
                        ));
                    }
                    if !matches!(
                        descriptor.get("state").and_then(|v| v.as_str()),
                        Some("Building" | "Failed")
                    ) {
                        continue;
                    }
                    let Value::UInt(owner) = row.values[ID] else {
                        return Err(error(
                            crate::error::catalog::ER_GET_ERRNO,
                            "invalid graph object identity",
                        ));
                    };
                    descriptor["state"] = serde_json::Value::String("Failed".into());
                    let txn = self.begin_txn()?;
                    let _rollback = OnlineCopyTxnGuard {
                        db: self,
                        txn_id: txn.txn_id,
                    };
                    self.update_row_by_id(txn, &table, rid, |values| {
                        let mut updated = values.to_vec();
                        updated[PAYLOAD] =
                            Value::Json(crate::engine::json::from_serde(&descriptor));
                        Ok(updated)
                    })?;
                    self.commit_txn(txn.txn_id)?;
                    let indexes: &[&str] = if role == crate::graph::layout::INDEX {
                        &["g_property_node"]
                    } else {
                        &["g_projection_block", "g_projection_delta"]
                    };
                    for name in indexes {
                        let index =
                            table
                                .indexes
                                .iter()
                                .find(|i| i.name == *name)
                                .ok_or_else(|| {
                                    error(
                                        crate::error::catalog::ER_INDEX_CORRUPT,
                                        "graph derived-data index is missing",
                                    )
                                })?;
                        loop {
                            let txn = self.begin_txn()?;
                            let _rollback = OnlineCopyTxnGuard {
                                db: self,
                                txn_id: txn.txn_id,
                            };
                            let bound = Some(IndexBound {
                                key: IndexKey(smallvec::smallvec![KeyPart::UInt(owner)]),
                                inclusive: true,
                            });
                            let mut cursor = self.range_index_entries_cursor(
                                &table,
                                index,
                                bound.clone(),
                                bound,
                            )?;
                            let mut removed = 0;
                            loop {
                                let (entries, _) = cursor.next_leaf_chunk(256)?;
                                if entries.is_empty() {
                                    break;
                                }
                                for (_, record) in entries {
                                    if self.read_row_at(&table, table.id, record, txn)?.is_some()
                                        && self
                                            .delete_row_by_id_at(txn, &table, table.id, record)?
                                    {
                                        removed += 1;
                                    }
                                    if removed == 256 {
                                        break;
                                    }
                                }
                                if removed == 256 {
                                    break;
                                }
                            }
                            self.commit_txn(txn.txn_id)?;
                            if removed == 0 {
                                break;
                            }
                        }
                    }
                    let txn = self.begin_txn()?;
                    let _rollback = OnlineCopyTxnGuard {
                        db: self,
                        txn_id: txn.txn_id,
                    };
                    self.delete_row_by_id_at(txn, &table, table.id, rid)?;
                    self.commit_txn(txn.txn_id)?;
                }
            }
        }
        Ok(())
    }

    fn replay_graph_ddl<F>(
        &self,
        table: &TableSchema,
        job: &Arc<AlterCopyJob>,
        work: &mut F,
    ) -> Result<(), QueryError>
    where
        F: FnMut(TxnView, GraphDdlStep<'_>) -> Result<u64, QueryError>,
    {
        debug_assert_eq!(table.id, job.table_id);
        let snapshot = StorageReadSnapshot::new(self);
        let ready = self.take_online_copy_ready_rows(job, snapshot.txn)?;
        for rows in ready.rows.chunks(256) {
            Self::check_alter_copy_cancelled(job)?;
            let elements = rows.iter().map(|&(id, rid)| (rid, id)).collect::<Vec<_>>();
            if !elements.is_empty() {
                self.graph_ddl_transaction(job, false, |txn| {
                    work(
                        txn,
                        GraphDdlStep::Replay {
                            source: snapshot.txn,
                            elements: &elements,
                        },
                    )
                })?;
                job.progress
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .replayed_rows += elements.len() as u64;
            }
        }
        Self::set_alter_copy_job_replay_watermark(job, snapshot.txn.snapshot_scn);
        Ok(())
    }

    pub(crate) fn build_graph_online<F>(
        &self,
        table: &TableSchema,
        owner: u64,
        operation: &'static str,
        object: String,
        source_node: bool,
        mut work: F,
    ) -> Result<(), QueryError>
    where
        F: FnMut(TxnView, GraphDdlStep<'_>) -> Result<u64, QueryError>,
    {
        let _mdl = OnlineIndexMdlGuard { db: self, owner };
        let prepare_start = Instant::now();
        self.online_index_barrier_mode(table, owner, false, MdlLockType::SharedNoWrite)
            .map_err(|error| graph_ddl_error(table, &object, error))?;
        let job = self.register_ddl_job_with_subject(table, operation, false, object);
        job.graph_role_filter
            .store(if source_node { 1 } else { 2 }, Ordering::Release);
        let _cancel = crate::engine::cancel::enter(job.cancel_token.clone());
        let mut baseline = None;
        let mut pages = 0;
        let result = (|| {
            self.graph_ddl_transaction(&job, true, |txn| {
                baseline = Some(StorageReadSnapshot::new(self));
                pages = self.heap_page_count_for_storage(table.id)?;
                work(txn, GraphDdlStep::Prepare)
            })?;
            #[cfg(test)]
            graph_ddl_crash_point(1);
            self.release_mdl_duration(owner, MdlDuration::Transaction);
            job.progress
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .prepare_us = prepare_start.elapsed().as_micros().min(u64::MAX as u128) as u64;
            Self::set_alter_copy_job_state(&job, "INDEX_BUILD");
            #[cfg(test)]
            self.pause_ddl_backfill_for_test();
            for first in (0..pages).step_by(64) {
                Self::check_alter_copy_cancelled(&job)?;
                let copied = self.graph_ddl_transaction(&job, false, |txn| {
                    work(
                        txn,
                        GraphDdlStep::Backfill {
                            source: baseline.as_ref().unwrap().txn,
                            first,
                            last: (first + 64).min(pages),
                        },
                    )
                })?;
                Self::advance_alter_copy_job_copied_by(&job, copied);
            }
            #[cfg(test)]
            graph_ddl_crash_point(2);
            self.replay_graph_ddl(table, &job, &mut work)?;
            Self::set_alter_copy_job_state(&job, "VALIDATING");
            self.graph_ddl_transaction(&job, false, |txn| work(txn, GraphDdlStep::Validate))?;
            #[cfg(test)]
            {
                if let Some(hook) = self
                    .online_index_validation_test_hook
                    .lock()
                    .unwrap()
                    .clone()
                {
                    hook.pause();
                }
            }
            for attempt in 0..64 {
                Self::set_alter_copy_job_state(&job, "CATCH_UP");
                self.replay_graph_ddl(table, &job, &mut work)?;
                let publish_start = Instant::now();
                let budget = OnlineIndexCutoverBudget::new();
                self.online_index_barrier_checked_with_budget(
                    table,
                    owner,
                    false,
                    MdlLockType::SharedNoWrite,
                    Some(&budget),
                    || Self::check_alter_copy_cancelled(&job),
                )?;
                if job.changes.len() > 4096 {
                    self.release_mdl_duration(owner, MdlDuration::Transaction);
                    budget.reopened();
                    let mut progress = job.progress.lock().unwrap_or_else(|e| e.into_inner());
                    progress.cutover_retries += 1;
                    progress.publish_us +=
                        publish_start.elapsed().as_micros().min(u64::MAX as u128) as u64;
                    drop(progress);
                    if attempt == 63 {
                        break;
                    }
                    continue;
                }
                let _deadline = crate::engine::cancel::limit_statement_deadline(budget.deadline());
                let mut retry = false;
                self.graph_ddl_transaction(&job, true, |txn| {
                    let source = StorageReadSnapshot::new(self);
                    let ready = self.take_online_copy_ready_rows(&job, source.txn)?;
                    let elements = ready
                        .rows
                        .iter()
                        .map(|&(id, rid)| (rid, id))
                        .collect::<Vec<_>>();
                    if elements.len() > 256 {
                        // Requeue a committed source cohort under this empty
                        // admission transaction, then replay after reopening
                        // writers. No validation counters were changed yet.
                        for &(rid, id) in &elements {
                            job.changes.record(txn.txn_id, id, [rid])?;
                        }
                        retry = true;
                        return Ok(0);
                    }
                    work(
                        txn,
                        GraphDdlStep::Replay {
                            source: source.txn,
                            elements: &elements,
                        },
                    )?;
                    job.progress
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .replayed_rows += elements.len() as u64;
                    if job.changes.len() != 0 {
                        return Err(error(
                            crate::error::catalog::ER_LOCK_WAIT_TIMEOUT,
                            "online graph publication has unresolved writers",
                        ));
                    }
                    let actual = self.graph_descriptor(&table.qualified_name())?;
                    if actual.id != table.id || actual.active_generation != table.active_generation
                    {
                        return Err(error(
                            crate::error::catalog::ER_TABLE_DEF_CHANGED,
                            "graph source changed during online build",
                        ));
                    }
                    work(txn, GraphDdlStep::Check)?;
                    budget.check()?;
                    Self::enter_alter_copy_finalizing(&job)?;
                    let _completion = crate::engine::cancel::suspend_statement_cancellation();
                    let result = work(txn, GraphDdlStep::Publish);
                    #[cfg(test)]
                    graph_ddl_crash_point(3);
                    result
                })?;
                job.progress
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .publish_us += publish_start.elapsed().as_micros().min(u64::MAX as u128) as u64;
                if retry {
                    self.release_mdl_duration(owner, MdlDuration::Transaction);
                    budget.reopened();
                    job.progress
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .cutover_retries += 1;
                    continue;
                }
                #[cfg(test)]
                graph_ddl_crash_point(4);
                return Ok(());
            }
            Err(error(
                crate::error::catalog::ER_LOCK_WAIT_TIMEOUT,
                "online graph build could not converge within its final-tail budget",
            ))
        })();
        let result = result.map_err(|error| graph_ddl_error(table, &job.object_name, error));
        self.release_mdl_duration(owner, MdlDuration::Transaction);
        drop(baseline.take());
        if result.is_err() {
            job.changes.invalidated.store(true, Ordering::Release);
            drop(job.changes.take(self.data_dir()));
        }
        if result.is_err() && !self.mvcc_quarantined.load(Ordering::Acquire) {
            let _uncancelled = crate::engine::cancel::suspend_statement_cancellation();
            if let Err(cleanup) = self
                .graph_ddl_transaction(&job, false, |txn| work(txn, GraphDdlStep::Abort))
                .and_then(|_| loop {
                    let more = self.graph_ddl_transaction(&job, false, |txn| {
                        work(txn, GraphDdlStep::Cleanup)
                    })?;
                    if more == 0 {
                        break Ok(());
                    }
                })
            {
                crate::util::logging::log_message(format_args!(
                    "Graph DDL candidate cleanup deferred: {cleanup}"
                ));
            }
        }
        drop(baseline);
        self.unregister_alter_copy_job(table.id, result.as_ref().err());
        result
    }
}
