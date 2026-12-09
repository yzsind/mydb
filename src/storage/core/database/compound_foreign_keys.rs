// COPY validates transformed child keys in the private generation. Dependency
// capture certifies that the outside-barrier validation still describes the
// final cohort. A changed dependency retries outside writer exclusion.
#[derive(Debug)]
struct CompoundCopyForeignKeys {
    tables: Vec<Arc<TableSchema>>,
    jobs: Vec<Arc<AlterCopyJob>>,
    metadata_changed: bool,
    metadata_published: AtomicBool,
}

struct CompoundForeignKeyLease<'a> {
    db: &'a Database,
    context: Arc<CompoundCopyForeignKeys>,
    _definitions: Vec<OnlineIndexDescriptorGuard<'a>>,
    completed: bool,
    failure: Option<QueryError>,
}
impl Drop for CompoundForeignKeyLease<'_> {
    fn drop(&mut self) {
        let incomplete = error(
            crate::error::catalog::ER_QUERY_INTERRUPTED,
            "compound ALTER did not publish",
        );
        let failure = self
            .failure
            .as_ref()
            .or_else(|| (!self.completed).then_some(&incomplete));
        for job in &self.context.jobs {
            self.db.unregister_alter_copy_job(job.table_id, failure);
        }
    }
}

struct CompoundForeignKeyCertification {
    context: Arc<CompoundCopyForeignKeys>,
    entries: Vec<u64>,
    primary_entries: u64,
    outputs: Option<Arc<CompoundCopyOutputs>>,
    output_entries: Vec<u64>,
    result: Result<(), QueryError>,
}
impl CompoundForeignKeyCertification {
    fn stable(&self, primary: &AlterCopyJob) -> bool {
        self.outputs.as_ref().is_none_or(|outputs| {
            outputs
                .jobs
                .iter()
                .zip(&self.output_entries)
                .all(|(job, entries)| {
                    !job.changes.invalidated.load(Ordering::Acquire)
                        && job.changes.len() == 0
                        && job.changes.captured_entries.load(Ordering::Acquire) == *entries
                })
        }) && primary.changes.len() == 0
            && primary.changes.captured_entries.load(Ordering::Acquire) == self.primary_entries
            && self
                .context
                .jobs
                .iter()
                .zip(&self.entries)
                .all(|(job, entries)| {
                    !job.changes.invalidated.load(Ordering::Acquire)
                        && job.changes.len() == 0
                        && job.changes.captured_entries.load(Ordering::Acquire) == *entries
                })
    }
}

impl Database {
    fn prepare_compound_foreign_key_definitions<'a>(
        &'a self,
        source: &TableSchema,
        candidate: &TableSchema,
    ) -> Result<Option<CompoundForeignKeyLease<'a>>, QueryError> {
        if source.foreign_keys.is_empty()
            && candidate.foreign_keys.is_empty()
            && source.fk_referenced_by.is_empty()
        {
            return Ok(None);
        }
        let source_key = source.qualified_name();
        let mut names = BTreeSet::from([source_key.clone()]);
        for fk in source.foreign_keys.iter().chain(&candidate.foreign_keys) {
            let key = table_key(&fk.referenced_database, &fk.referenced_table);
            if key != candidate.qualified_name() {
                names.insert(key);
            }
        }
        names.extend(
            source
                .fk_referenced_by
                .iter()
                .map(|edge| edge.child_table_key.clone()),
        );
        let names = names.into_iter().collect::<Vec<_>>();
        let mut lease = CompoundForeignKeyLease {
            db: self,
            context: Arc::new(CompoundCopyForeignKeys {
                tables: Vec::new(),
                jobs: Vec::new(),
                metadata_changed: source.id != candidate.id
                    || serde_json::to_vec(&source.foreign_keys)
                        .map_err(|e| error(crate::error::catalog::ER_GET_ERRNO, e.to_string()))?
                        != serde_json::to_vec(&candidate.foreign_keys).map_err(|e| {
                            error(crate::error::catalog::ER_GET_ERRNO, e.to_string())
                        })?,
                metadata_published: AtomicBool::new(false),
            }),
            _definitions: Vec::new(),
            completed: false,
            failure: None,
        };
        for name in names {
            if name == source_key {
                continue;
            }
            let Some(table) = self.fk_table_descriptor(&name)? else {
                if !fk_checks_enabled() {
                    continue;
                }
                return Err(error(
                    crate::error::catalog::ER_FK_CANNOT_OPEN_PARENT,
                    format!("missing parent '{name}'"),
                ));
            };
            self.pin_online_index_descriptor(&table)?;
            lease._definitions.push(OnlineIndexDescriptorGuard {
                db: self,
                table_id: table.id,
            });
            let context = Arc::get_mut(&mut lease.context).expect("private dependency cohort");
            context.tables.push(table);
        }
        Ok(Some(lease))
    }

    fn arm_compound_foreign_keys(
        &self,
        lease: &mut CompoundForeignKeyLease<'_>,
        source: &TableSchema,
        candidate: &TableSchema,
        job: &AlterCopyJob,
        owner: u64,
    ) -> Result<(), QueryError> {
        self.arm_compound_foreign_keys_excluding(lease, source, candidate, job, owner, &[])
    }

    fn arm_compound_foreign_keys_excluding(
        &self,
        lease: &mut CompoundForeignKeyLease<'_>,
        source: &TableSchema,
        candidate: &TableSchema,
        job: &AlterCopyJob,
        owner: u64,
        copied_ids: &[u64],
    ) -> Result<(), QueryError> {
        let mut names = lease
            .context
            .tables
            .iter()
            .map(|t| t.qualified_name())
            .collect::<Vec<_>>();
        names.push(source.qualified_name());
        self.constraint_barrier(&names, owner, MdlLockType::SharedNoWrite, false)?;
        let context = Arc::get_mut(&mut lease.context).expect("private dependency cohort");
        if fk_checks_enabled()
            && (!candidate.foreign_keys.is_empty() || !source.fk_referenced_by.is_empty())
        {
            for table in context
                .tables
                .iter()
                .filter(|t| !copied_ids.contains(&t.id))
            {
                context
                    .jobs
                    .push(self.register_ddl_job(table, "compound_fk_validation", true));
            }
        }
        *job.compound_foreign_keys
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(lease.context.clone());
        Ok(())
    }

    fn prepare_compound_foreign_keys<'a>(
        &'a self,
        source: &TableSchema,
        candidate: &TableSchema,
        job: &AlterCopyJob,
        owner: u64,
    ) -> Result<Option<CompoundForeignKeyLease<'a>>, QueryError> {
        let mut lease = self.prepare_compound_foreign_key_definitions(source, candidate)?;
        if let Some(lease) = &mut lease {
            self.arm_compound_foreign_keys(lease, source, candidate, job, owner)?;
        }
        Ok(lease)
    }

    fn compound_copy_context(job: &AlterCopyJob) -> Option<Arc<CompoundCopyForeignKeys>> {
        job.compound_foreign_keys
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    fn compound_copy_lock_ids(source: &TableSchema, job: &AlterCopyJob) -> Vec<u64> {
        let mut ids = source.storage_ids();
        ids.push(source.id);
        if let Some(context) = Self::compound_copy_context(job) {
            for table in &context.tables {
                ids.extend(table.storage_ids());
                ids.push(table.id);
            }
        }
        ids.sort_unstable();
        ids.dedup();
        ids
    }

    fn compound_copy_barrier(
        &self,
        source: &TableSchema,
        job: &AlterCopyJob,
        owner: u64,
    ) -> Result<(), QueryError> {
        let Some(context) = Self::compound_copy_context(job) else {
            return self.online_index_barrier_checked(
                source,
                owner,
                false,
                MdlLockType::Exclusive,
                || Self::check_alter_copy_cancelled(job),
            );
        };
        let mut names = context
            .tables
            .iter()
            .map(|t| t.qualified_name())
            .collect::<Vec<_>>();
        names.push(source.qualified_name());
        names.sort_unstable();
        names.dedup();
        self.constraint_barrier(&names, owner, MdlLockType::Exclusive, false)
    }

    fn validate_compound_foreign_key(
        &self,
        child: &TableSchema,
        parent: &TableSchema,
        fk: &ForeignKeySchema,
        txn: TxnView,
        primary: &AlterCopyJob,
    ) -> Result<(), QueryError> {
        let index = fk_find_referenced_index(parent, &fk.referenced_columns).ok_or_else(|| {
            error(
                crate::error::catalog::ER_FK_NO_INDEX_PARENT,
                "missing referenced index in compound ALTER candidate",
            )
        })?;
        let handle = self.cached_index_handle(parent.id, &index.name)?;
        for storage in child.storage_ids() {
            self.scan_rows_columns_storage_streaming_range(
                child,
                storage,
                txn,
                &fk.child_col_idx,
                0,
                u64::MAX,
                |values| {
                    Self::check_alter_copy_cancelled(primary)?;
                    crate::engine::cancel::check_cancelled()?;
                    if values.iter().any(|value| matches!(value, Value::Null)) {
                        return Ok(());
                    }
                    let key = fk_build_key(parent, index, &fk.referenced_columns, values)?;
                    if !self.keys_with_visible_match_sorted_with_handle(
                        &handle,
                        parent,
                        index,
                        &[key],
                        txn,
                    )?[0]
                    {
                        return Err(fk_child_violation_err(child, fk));
                    }
                    Ok(())
                },
            )?;
        }
        Ok(())
    }

    fn certify_compound_foreign_keys(
        &self,
        source: &TableSchema,
        candidate: &TableSchema,
        physical: &TableSchema,
        txn: TxnView,
        job: &AlterCopyJob,
    ) -> Result<Option<CompoundForeignKeyCertification>, QueryError> {
        let Some(context) = Self::compound_copy_context(job) else {
            return Ok(None);
        };
        if !fk_checks_enabled()
            || (candidate.foreign_keys.is_empty() && source.fk_referenced_by.is_empty())
        {
            return Ok(None);
        }
        let snapshot = StorageReadSnapshot::new(self);
        // Retain unresolved writers in the capture. An uncommitted index
        // mutation followed by rollback must invalidate a speculative scan.
        for dependency in &context.jobs {
            Self::check_alter_copy_cancelled(dependency)?;
            self.take_online_copy_ready_rows(dependency, snapshot.txn)?;
        }
        let entries = context
            .jobs
            .iter()
            .map(|j| j.changes.captured_entries.load(Ordering::Acquire))
            .collect();
        let primary_entries = job.changes.captured_entries.load(Ordering::Acquire);
        let view = TxnView {
            snapshot_scn: snapshot.txn.snapshot_scn,
            snapshot_registered: true,
            ..txn
        };
        let graph = job
            .compound_catalog
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let definitions = graph
            .as_ref()
            .map(|g| g.related.iter().map(|(_, t)| t.clone()).collect::<Vec<_>>());
        let tables = definitions.as_deref().unwrap_or(&context.tables);
        let outputs = job
            .compound_outputs
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let output_entries = outputs
            .as_ref()
            .map(|o| {
                o.jobs
                    .iter()
                    .map(|j| j.changes.captured_entries.load(Ordering::Acquire))
                    .collect()
            })
            .unwrap_or_default();
        let result = (|| {
            if !fk_checks_enabled() {
                return Ok(());
            }
            for fk in &candidate.foreign_keys {
                let parent_key = table_key(&fk.referenced_database, &fk.referenced_table);
                let parent = if parent_key == candidate.qualified_name() {
                    physical
                } else if let Some(parent) = outputs
                    .as_ref()
                    .and_then(|o| o.tables.iter().find(|t| t.qualified_name() == parent_key))
                {
                    parent.as_ref()
                } else {
                    tables
                        .iter()
                        .find(|t| t.qualified_name() == parent_key)
                        .map(Arc::as_ref)
                        .ok_or_else(|| {
                            error(
                                crate::error::catalog::ER_FK_CANNOT_OPEN_PARENT,
                                "compound ALTER parent disappeared",
                            )
                        })?
                };
                self.validate_compound_foreign_key(physical, parent, fk, view, job)?;
            }
            for child in tables {
                for fk in &child.foreign_keys {
                    if table_key(&fk.referenced_database, &fk.referenced_table)
                        == candidate.qualified_name()
                    {
                        self.validate_compound_foreign_key(child, physical, fk, view, job)?;
                    }
                }
            }
            Ok(())
        })();
        Ok(Some(CompoundForeignKeyCertification {
            context,
            entries,
            primary_entries,
            outputs,
            output_entries,
            result,
        }))
    }

    fn note_compound_foreign_key_publication(&self, job: &AlterCopyJob) -> Result<(), QueryError> {
        if let Some(context) = Self::compound_copy_context(job) {
            if !context.metadata_changed || context.metadata_published.load(Ordering::Acquire) {
                return Ok(());
            }
            let mut catalog = self.catalog_write()?;
            for previous in &context.tables {
                if let Some(table) = catalog.tables.get_mut(&previous.qualified_name()) {
                    Arc::make_mut(table).bump_schema_version();
                    self.note_catalog_table(previous.id);
                }
            }
            context.metadata_published.store(true, Ordering::Release);
        }
        Ok(())
    }

    fn restore_compound_foreign_key_publication(&self, job: &AlterCopyJob) {
        let Some(context) = Self::compound_copy_context(job) else {
            return;
        };
        if !context.metadata_published.swap(false, Ordering::AcqRel) {
            return;
        }
        match self.catalog_write() {
            Ok(mut catalog) => {
                for previous in &context.tables {
                    if let Some(table) = catalog
                        .tables
                        .get_mut(&previous.qualified_name())
                        .filter(|t| t.id == previous.id)
                    {
                        let table = Arc::make_mut(table);
                        table.schema_version = previous.schema_version;
                        table
                            .fk_referenced_by
                            .clone_from(&previous.fk_referenced_by);
                    }
                }
            }
            Err(err) => self.quarantine_mvcc(format!(
                "compound FK catalog rollback failed: {}",
                err.message()
            )),
        }
    }
}
