// A compound partition ALTER prepares one final layout and one row program.
// Row programs retain clause order: a DROP/TRUNCATE filter can discard a row
// before a later conversion, and defaults added earlier are not re-evaluated.
enum CompoundRowStep {
    Convert {
        table: Arc<TableSchema>,
        coercion: Vec<bool>,
        expressions: Vec<(usize, Expr)>,
        auto: Option<usize>,
        reroute: bool,
    },
    Exchange {
        table: Arc<TableSchema>,
        companion: Arc<TableSchema>,
        output: usize,
        selected: u64,
        with_validation: bool,
        incoming: Vec<(usize, usize)>,
        outgoing: Vec<(usize, usize)>,
    },
    Repartition {
        selected: Option<BTreeSet<u64>>,
    },
    Discard {
        table: Arc<TableSchema>,
        storage_ids: BTreeSet<u64>,
    },
}

struct CompoundRowFlow {
    output: usize,
    values: Vec<Value>,
    attachment: Option<u64>,
}

struct CompoundRowPlan {
    steps: Vec<CompoundRowStep>,
    counters: Vec<AtomicU64>,
    final_auto: Option<u32>,
    source_partitioned: bool,
    final_attachments: BTreeMap<u64, u64>,
    analyze: bool,
    check: bool,
    analysis_epoch: AtomicU64,
    assignments: Mutex<BTreeMap<(usize, u64), OnlineCopyRows>>,
    memory: Mutex<crate::engine::executor::mem_budget::ControlledMemoryCharge>,
}
impl std::fmt::Debug for CompoundRowPlan {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompoundRowPlan")
            .field("steps", &self.steps.len())
            .finish()
    }
}

impl OnlineCopyRows {
    fn peek(&mut self, source: RowId) -> Result<Option<crate::storage::DmlRowRef>, QueryError> {
        if self.spill.is_some() {
            let offset = self.disk_offset(source, false);
            let bytes = self.spill.as_mut().expect("scratch mapping").read(offset)?;
            let value = u64::from_le_bytes(bytes[8..].try_into().unwrap());
            if value == 0 {
                return Ok(None);
            }
            let location = value - 1;
            return Ok(Some(crate::storage::DmlRowRef {
                storage_id: u64::from_le_bytes(bytes[..8].try_into().unwrap()),
                row_id: RowId::new((location >> 16) as u32, location as u16),
            }));
        }
        Ok(self.rows.get(&source).copied())
    }
}

impl CompoundRowPlan {
    fn new() -> Result<Self, QueryError> {
        Ok(Self {
            steps: Vec::new(),
            counters: Vec::new(),
            final_auto: None,
            source_partitioned: false,
            final_attachments: BTreeMap::new(),
            analyze: false,
            check: false,
            analysis_epoch: AtomicU64::new(0),
            assignments: Mutex::new(BTreeMap::new()),
            memory: Mutex::new(
                crate::engine::executor::mem_budget::ControlledMemoryCharge::try_new(
                    crate::engine::executor::mem_budget::ControlledMemoryCategory::DdlCopy,
                    0,
                )?,
            ),
        })
    }

    fn snapshot(&self, table: &TableSchema) -> Result<Arc<TableSchema>, QueryError> {
        self.memory
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .try_grow(CatalogManager::descriptor_bytes(table))?;
        let mut descriptor = table.clone();
        descriptor.stats = TableStats::empty();
        validate_and_prepare_generated_columns(&mut descriptor)?;
        Ok(Arc::new(descriptor))
    }

    fn convert(&mut self, before: &TableSchema, after: &TableSchema) -> Result<(), QueryError> {
        let table = self.snapshot(after)?;
        // Compile default expressions once, sharing the same rules as COPY.
        let mut expressions = Vec::new();
        for (position, column) in after.columns.iter().enumerate().skip(before.columns.len()) {
            if let Some(sql) = &column.default_expr {
                let expr = crate::parser::parse_catalog_expr(sql)
                    .map_err(|e| error(crate::error::catalog::ER_PARSE_ERROR, e.to_string()))?;
                if crate::parser::visit::try_for_each_expr(&expr, |node| {
                    if matches!(node, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
                        Err(())
                    } else {
                        Ok(true)
                    }
                })
                .is_err()
                {
                    expressions.push((position, expr));
                }
            }
        }
        let coercion: Vec<bool> = after
            .columns
            .iter()
            .enumerate()
            .map(|(position, column)| {
                before.columns.get(position).is_none_or(|old| {
                    match (serde_json::to_vec(old), serde_json::to_vec(column)) {
                        (Ok(old), Ok(new)) => old != new,
                        _ => true,
                    }
                })
            })
            .collect();
        let auto = after
            .auto_increment_column_index()
            .filter(|position| *position >= before.columns.len());
        let reroute = after.is_partitioned()
            && partition_referenced_columns(after)?.iter().any(|name| {
                after.column_index(name).is_ok_and(|position| {
                    let new = &after.columns[position];
                    before.columns.get(position).is_none_or(|old| {
                        old.data_type != new.data_type
                            || old.unsigned != new.unsigned
                            || old.nullable != new.nullable
                            || old.charset != new.charset
                            || old.collation != new.collation
                            || old.generated_expr != new.generated_expr
                            || old.generated_stored != new.generated_stored
                    })
                })
            });
        self.steps.push(CompoundRowStep::Convert {
            table,
            coercion,
            expressions,
            auto,
            reroute,
        });
        self.counters.push(AtomicU64::new(0));
        Ok(())
    }

    fn discard(&mut self, table: &TableSchema, storage_ids: Vec<u64>) -> Result<(), QueryError> {
        let table = self.snapshot(table)?;
        self.steps.push(CompoundRowStep::Discard {
            table,
            storage_ids: storage_ids.into_iter().collect(),
        });
        self.counters.push(AtomicU64::new(0));
        Ok(())
    }

    fn finish(&mut self, target: &TableSchema, request: Option<u64>) {
        self.final_auto = target
            .auto_increment_column_index()
            .map(|position| target.columns[position].column_id);
        for (step, counter) in self.steps.iter().zip(&self.counters) {
            if let CompoundRowStep::Convert {
                table,
                auto: Some(position),
                ..
            } = step
            {
                if Some(table.columns[*position].column_id) == self.final_auto {
                    counter.store(request.unwrap_or(1).saturating_sub(1), Ordering::Relaxed);
                }
            }
        }
    }

    fn auto_value(
        &self,
        db: &Database,
        job: &AlterCopyJob,
        stage: usize,
        storage: u64,
        row: RowId,
        column: &ColumnSchema,
    ) -> Result<Value, QueryError> {
        let mut maps = self.assignments.lock().unwrap_or_else(|p| p.into_inner());
        if !maps.contains_key(&(stage, storage)) {
            self.memory
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .try_grow(128)?;
            let mut map = OnlineCopyRows::new(db.data_dir(), job.job_id)?;
            map.spill_path = db.data_dir.join(format!(
                ".alter-assignment-{}-{stage}-{storage}",
                job.job_id
            ));
            maps.insert((stage, storage), map);
        }
        let map = maps.get_mut(&(stage, storage)).expect("assignment ledger");
        // The scratch mapping's u64 payload holds a scalar allocation here;
        // these entries never participate in physical storage lookup.
        if let Some(value) = map.peek(row)? {
            return generated_auto_increment_value(value.storage_id, column);
        }
        let (step, offset) = crate::engine::expr::session_auto_increment();
        let current = self.counters[stage].load(Ordering::Relaxed);
        let next = next_auto_increment_after(current, step, offset)?;
        self.counters[stage].store(next, Ordering::Relaxed);
        map.insert(
            row,
            crate::storage::DmlRowRef {
                storage_id: next,
                row_id: RowId::new(0, 0),
            },
        )?;
        if Some(column.column_id) == self.final_auto {
            job.auto_increment_max.fetch_max(next, Ordering::Relaxed);
        }
        generated_auto_increment_value(next, column)
    }

    fn transform_flow(
        &self,
        db: &Database,
        job: &AlterCopyJob,
        origin: usize,
        storage: u64,
        row: RowId,
        mut values: Vec<Value>,
        strict: bool,
        warnings: &mut Vec<crate::engine::api::SqlWarning>,
    ) -> Result<Option<CompoundRowFlow>, QueryError> {
        let mut output = origin;
        let mut attachment = (origin == 0 && self.source_partitioned).then_some(storage);
        for (stage, step) in self.steps.iter().enumerate() {
            match step {
                CompoundRowStep::Convert {
                    table,
                    coercion,
                    expressions,
                    auto,
                    reroute,
                } => {
                    if output != 0 {
                        continue;
                    }
                    if *reroute {
                        attachment = None;
                    }
                    while values.len() < table.columns.len() {
                        values.push(
                            crate::engine::executor::insert::column_read_backfill_default(
                                &table.columns[values.len()],
                            ),
                        );
                    }
                    if let Some(position) = auto {
                        values[*position] = self.auto_value(
                            db,
                            job,
                            stage,
                            storage,
                            row,
                            &table.columns[*position],
                        )?;
                    }
                    for (position, expr) in expressions {
                        values[*position] = crate::engine::expr::eval_expr(expr, table, &values)?;
                    }
                    coerce_row_for_alter_copy_masked(
                        table,
                        &mut values,
                        strict,
                        warnings,
                        Some(coercion),
                    )?;
                    materialize_generated_columns(table, &mut values, None)?;
                }
                CompoundRowStep::Exchange {
                    table,
                    companion,
                    output: other,
                    selected,
                    with_validation,
                    incoming,
                    outgoing,
                } => {
                    if output == 0 {
                        let current = match attachment {
                            Some(id) => id,
                            None => table.route_row_to_partition(&values)?.storage_id,
                        };
                        if current == *selected {
                            values = compound_exchange_row_values(companion, outgoing, &values);
                            output = *other;
                            attachment = None;
                        }
                    } else if output == *other {
                        values = compound_exchange_row_values(table, incoming, &values);
                        if *with_validation
                            && table.route_row_to_partition(&values)?.storage_id != *selected
                        {
                            return Err(error(
                                crate::error::catalog::ER_ROW_DOES_NOT_MATCH_PARTITION,
                                "row does not match exchanged partition",
                            ));
                        }
                        output = 0;
                        attachment = Some(*selected);
                    }
                }
                CompoundRowStep::Repartition { selected } => {
                    if output == 0
                        && selected
                            .as_ref()
                            .is_none_or(|ids| attachment.is_some_and(|id| ids.contains(&id)))
                    {
                        attachment = None;
                    }
                }
                CompoundRowStep::Discard { table, storage_ids } => {
                    if output != 0 {
                        continue;
                    }
                    let current = match attachment {
                        Some(id) => id,
                        None => table.route_row_to_partition(&values)?.storage_id,
                    };
                    if storage_ids.contains(&current) {
                        return Ok(None);
                    }
                }
            }
        }
        Ok(Some(CompoundRowFlow {
            output,
            values,
            attachment,
        }))
    }

    fn prepare_final_tail(&self) -> Result<(), QueryError> {
        for map in self
            .assignments
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values_mut()
        {
            map.prepare_final_tail()?;
        }
        Ok(())
    }
}

pub(crate) struct CompoundGenerationPlan {
    source: Arc<TableSchema>,
    companions: Vec<Arc<TableSchema>>,
    target: TableSchema,
    rows: Arc<CompoundRowPlan>,
    operations: Vec<&'static str>,
    request: Option<u64>,
}

impl Database {
    fn allocate_compound_storage_ids(&self, count: usize) -> Result<Vec<u64>, QueryError> {
        if count > MYSQL80_MAX_PARTITIONS {
            return Err(error(
                crate::error::catalog::ER_TOO_MANY_PARTITIONS_ERROR,
                "Too many partitions",
            ));
        }
        let ids = {
            let mut catalog = self.catalog_write()?;
            (0..count)
                .map(|_| catalog.allocate_table_id())
                .collect::<Result<Vec<_>, _>>()?
        };
        self.ensure_table_id_highwater(self.current_next_table_id()?)?;
        Ok(ids)
    }

    fn compound_index_definition(
        &self,
        table: &TableSchema,
        definition: &crate::parser::IndexDef,
    ) -> Result<IndexSchema, QueryError> {
        let mut name = definition.name.clone().unwrap_or_else(|| {
            definition
                .columns
                .first()
                .cloned()
                .unwrap_or_else(|| "functional_index".to_string())
        });
        if definition.name.is_none() {
            let base = name.clone();
            let mut suffix = 2;
            while name.eq_ignore_ascii_case("PRIMARY")
                || table
                    .indexes
                    .iter()
                    .any(|i| i.name.eq_ignore_ascii_case(&name))
            {
                name = format!("{base}_{suffix}");
                suffix += 1;
            }
        }
        let fulltext = definition
            .index_type
            .eq_ignore_ascii_case("FULLTEXT")
            .then(|| {
                let mut meta = crate::storage::FulltextMeta {
                    parser: definition.fulltext_parser.clone(),
                    ..Default::default()
                };
                crate::storage::fulltext::snapshot_tokenizer_config_into(&mut meta);
                meta
            });
        Ok(IndexSchema {
            name,
            index_id: 0,
            readable_from_scn: 0,
            global: (definition.scope == crate::parser::IndexScope::Global).then_some(
                crate::storage::global_index::GlobalIndexMeta {
                    file_generation: 1,
                    file_owner: None,
                },
            ),
            predicate: definition
                .predicate
                .clone()
                .map(crate::storage::schema::IndexPredicate::new),
            columns: definition.columns.clone(),
            column_prefix_lengths: definition.column_prefix_lengths.clone(),
            column_directions: definition
                .column_descending
                .iter()
                .map(|desc| {
                    if *desc {
                        crate::storage::IndexColumnDirection::Desc
                    } else {
                        crate::storage::IndexColumnDirection::Asc
                    }
                })
                .collect(),
            key_expressions: definition
                .key_expressions
                .iter()
                .enumerate()
                .map(|(position, expr)| {
                    expr.as_ref().map(|expr| crate::storage::IndexExpression {
                        expr_sql: expr.clone(),
                        data_type: DataTypeKind::VarChar { len: None },
                        nullable: true,
                        referenced_columns: Vec::new(),
                        multi_valued: definition
                            .key_expression_multi_valued
                            .get(position)
                            .copied()
                            .unwrap_or(false),
                        collation_id: None,
                        ast: None,
                        program: None,
                    })
                })
                .collect(),
            unique: definition.unique,
            primary: definition
                .name
                .as_deref()
                .is_some_and(|n| n.eq_ignore_ascii_case("PRIMARY")),
            included_columns: definition.included_columns.clone(),
            state: IndexState::Public,
            index_type: definition.index_type.clone(),
            visible: definition.visible,
            comment: definition.comment.clone(),
            fulltext,
            vector: crate::storage::vector_config::VectorIndexConfig::from_options(
                &definition.index_type,
                definition.vector_options.as_ref(),
                &definition.comment,
            )?,
        })
    }
}

impl Database {
    fn compound_partition_targets(
        table: &TableSchema,
        targets: &crate::parser::partition::PartitionTargets,
    ) -> Result<Vec<u64>, QueryError> {
        use crate::parser::partition::PartitionTargets;
        let partitioning = table.partitioning.as_ref().ok_or_else(|| {
            error(
                crate::error::catalog::ER_PARTITION_MGMT_ON_NONPARTITIONED,
                "table is not partitioned",
            )
        })?;
        match targets {
            PartitionTargets::All => Ok(partitioning.storage_ids()),
            PartitionTargets::Names(names) => {
                let mut result = BTreeSet::new();
                for name in names {
                    let ids = partitioning.storage_ids_for_name(name).ok_or_else(|| {
                        error(
                            crate::error::catalog::ER_DROP_PARTITION_NON_EXISTENT,
                            format!("partition '{name}' does not exist"),
                        )
                    })?;
                    for id in ids {
                        if !result.insert(id) {
                            return Err(error(
                                crate::error::catalog::ER_SAME_NAME_PARTITION,
                                format!("duplicate partition '{name}'"),
                            ));
                        }
                    }
                }
                Ok(result.into_iter().collect())
            }
        }
    }

    fn compound_partition_definition(
        &self,
        candidate: &TableSchema,
        definition: &crate::parser::partition::PartitionDef,
    ) -> Result<crate::storage::partitioning::PartitionInfo, QueryError> {
        let count = partition_count_from_def(Some(definition))?;
        let ids = self.allocate_compound_storage_ids(count)?;
        build_partition_info_from_def(definition, candidate, &ids)
    }

    fn prepare_compound_partition_step(
        &self,
        candidate: &mut TableSchema,
        action: &crate::parser::partition::PartitionAction,
        rows: &mut CompoundRowPlan,
        operations: &mut Vec<&'static str>,
    ) -> Result<(), QueryError> {
        use crate::parser::partition::{PartitionAction as P, PartitionTargets};
        match action {
            P::PartitionBy(definition) => {
                if !candidate.foreign_keys.is_empty() || !candidate.fk_referenced_by.is_empty() {
                    return Err(error(
                        crate::error::catalog::ER_FOREIGN_KEY_ON_PARTITIONED,
                        "Foreign keys are not supported on partitioned tables",
                    ));
                }
                candidate.partitioning =
                    Some(self.compound_partition_definition(candidate, definition)?);
            }
            P::RemovePartitioning => {
                if candidate.partitioning.take().is_none() {
                    return Err(error(
                        crate::error::catalog::ER_PARTITION_MGMT_ON_NONPARTITIONED,
                        "table is not partitioned",
                    ));
                }
                for index in &mut candidate.indexes {
                    index.global = None;
                }
            }
            P::TruncatePartitions(targets) => {
                let ids = Self::compound_partition_targets(candidate, targets)?;
                rows.discard(candidate, ids)?;
            }
            P::DropPartitions(names) => {
                let partitioning = candidate.partitioning.as_ref().ok_or_else(|| {
                    error(
                        crate::error::catalog::ER_PARTITION_MGMT_ON_NONPARTITIONED,
                        "table is not partitioned",
                    )
                })?;
                if !partitioning.method.is_range() && !partitioning.method.is_list() {
                    return Err(error(
                        crate::error::catalog::ER_ONLY_ON_RANGE_LIST_PARTITION,
                        "DROP PARTITION requires RANGE or LIST partitioning",
                    ));
                }
                let mut drop_names = BTreeSet::new();
                for name in names {
                    if !partitioning
                        .partitions
                        .iter()
                        .any(|p| p.name.eq_ignore_ascii_case(name))
                    {
                        return Err(error(
                            crate::error::catalog::ER_DROP_PARTITION_NON_EXISTENT,
                            format!("partition '{name}' does not exist"),
                        ));
                    }
                    if !drop_names.insert(name.to_ascii_lowercase()) {
                        return Err(error(
                            crate::error::catalog::ER_SAME_NAME_PARTITION,
                            format!("duplicate partition '{name}'"),
                        ));
                    }
                }
                if drop_names.len() == partitioning.partitions.len() {
                    return Err(error(
                        crate::error::catalog::ER_DROP_LAST_PARTITION,
                        "Cannot remove all partitions; use DROP TABLE instead",
                    ));
                }
                let ids = Self::compound_partition_targets(
                    candidate,
                    &PartitionTargets::Names(names.clone()),
                )?;
                rows.discard(candidate, ids)?;
                let partitioning = candidate
                    .partitioning
                    .as_mut()
                    .expect("partitioned candidate");
                partitioning
                    .partitions
                    .retain(|p| !drop_names.contains(&p.name.to_ascii_lowercase()));
                partitioning.runtime = std::sync::OnceLock::new();
                partitioning.metadata_runtime = std::sync::OnceLock::new();
            }
            P::AddPartitions(items) => {
                let partitioning = candidate.partitioning.as_ref().ok_or_else(|| {
                    error(
                        crate::error::catalog::ER_PARTITION_MGMT_ON_NONPARTITIONED,
                        "table is not partitioned",
                    )
                })?;
                if partitioning.method.is_hash_like() {
                    return Err(error(
                        crate::error::catalog::ER_PARTITION_WRONG_VALUES_ERROR,
                        "ADD PARTITION definitions require RANGE or LIST partitioning",
                    ));
                }
                if partitioning.method.is_range() && partitioning.partitions.iter().any(|p|matches!(&p.bounds,crate::storage::PartitionBounds::RangeLessThan(v) if v.first().is_some_and(|v|v.is_max_value()))) {
                    return Err(error(crate::error::catalog::ER_PARTITION_MAXVALUE_ERROR,"MAXVALUE partition already exists"));
                }
                let definition = partition_def_from_info(partitioning, None, items.clone())?;
                let added = self.compound_partition_definition(candidate, &definition)?;
                let partitioning = candidate
                    .partitioning
                    .as_mut()
                    .expect("partitioned candidate");
                partitioning.partitions.extend(added.partitions);
                partitioning.runtime = std::sync::OnceLock::new();
                partitioning.metadata_runtime = std::sync::OnceLock::new();
            }
            P::AddPartitionCount(count) | P::CoalescePartitions(count) => {
                let partitioning = candidate.partitioning.as_ref().ok_or_else(|| {
                    error(
                        crate::error::catalog::ER_PARTITION_MGMT_ON_NONPARTITIONED,
                        "table is not partitioned",
                    )
                })?;
                if !partitioning.method.is_hash_like() {
                    return Err(error(
                        crate::error::catalog::ER_ONLY_ON_RANGE_LIST_PARTITION,
                        "partition count changes require HASH or KEY partitioning",
                    ));
                }
                let old_count = partitioning.partitions.len();
                let new_count = if matches!(action, P::AddPartitionCount(_)) {
                    old_count
                        .checked_add(*count as usize)
                        .filter(|n| *n <= MYSQL80_MAX_PARTITIONS)
                } else {
                    old_count.checked_sub(*count as usize).filter(|n| *n > 0)
                }
                .ok_or_else(|| {
                    error(
                        crate::error::catalog::ER_NO_PARTS_ERROR,
                        "invalid partition count",
                    )
                })?;
                if *count == 0 {
                    return Err(error(
                        crate::error::catalog::ER_NO_PARTS_ERROR,
                        "Number of partitions must be greater than zero",
                    ));
                }
                let mut items = partitioning
                    .partitions
                    .iter()
                    .take(new_count)
                    .map(|p| crate::parser::partition::PartitionItemDef {
                        name: p.name.clone(),
                        bounds: crate::parser::partition::PartitionBoundsDef::Hash,
                        comment: p.comment.clone(),
                        options: Default::default(),
                        subpartitions: Vec::new(),
                    })
                    .collect::<Vec<_>>();
                let mut suffix = old_count;
                while items.len() < new_count {
                    let name = format!("p{suffix}");
                    suffix += 1;
                    if items.iter().any(|p| p.name.eq_ignore_ascii_case(&name)) {
                        continue;
                    }
                    items.push(crate::parser::partition::PartitionItemDef {
                        name,
                        bounds: crate::parser::partition::PartitionBoundsDef::Hash,
                        comment: String::new(),
                        options: Default::default(),
                        subpartitions: Vec::new(),
                    });
                }
                let definition =
                    partition_def_from_info(partitioning, Some(new_count as u32), items)?;
                candidate.partitioning =
                    Some(self.compound_partition_definition(candidate, &definition)?);
            }
            P::ReorganizePartitions {
                old_partitions,
                new_partitions,
            } => {
                let partitioning = candidate.partitioning.as_ref().ok_or_else(|| {
                    error(
                        crate::error::catalog::ER_PARTITION_MGMT_ON_NONPARTITIONED,
                        "table is not partitioned",
                    )
                })?;
                if !partitioning.method.is_range() && !partitioning.method.is_list() {
                    return Err(error(
                        crate::error::catalog::ER_ONLY_ON_RANGE_LIST_PARTITION,
                        "REORGANIZE requires RANGE or LIST partitioning",
                    ));
                }
                let mut old = BTreeSet::new();
                for name in old_partitions {
                    let index = partitioning
                        .partitions
                        .iter()
                        .position(|p| p.name.eq_ignore_ascii_case(name))
                        .ok_or_else(|| {
                            error(
                                crate::error::catalog::ER_DROP_PARTITION_NON_EXISTENT,
                                format!("partition '{name}' does not exist"),
                            )
                        })?;
                    if !old.insert(index) {
                        return Err(error(
                            crate::error::catalog::ER_SAME_NAME_PARTITION,
                            format!("duplicate partition '{name}'"),
                        ));
                    }
                }
                let first = *old.first().ok_or_else(|| {
                    error(
                        crate::error::catalog::ER_DROP_PARTITION_NON_EXISTENT,
                        "REORGANIZE requires source partitions",
                    )
                })?;
                let last = *old.last().expect("nonempty source partitions");
                if partitioning.method.is_range() && last - first + 1 != old.len() {
                    return Err(error(
                        crate::error::catalog::ER_CONSECUTIVE_REORG_PARTITIONS,
                        "REORGANIZE source partitions must be contiguous",
                    ));
                }
                let definition =
                    partition_def_from_info(partitioning, None, new_partitions.clone())?;
                let added = self.compound_partition_definition(candidate, &definition)?;
                if partitioning.method.is_range() {
                    if let (
                        crate::storage::PartitionBounds::RangeLessThan(old_bound),
                        Some(crate::storage::partitioning::Partition {
                            bounds: crate::storage::PartitionBounds::RangeLessThan(new_bound),
                            ..
                        }),
                    ) = (
                        &partitioning.partitions[last].bounds,
                        added.partitions.last(),
                    ) {
                        let order = compare_partition_bounds(
                            new_bound,
                            old_bound,
                            &partition_bound_collations(candidate),
                        );
                        if order == std::cmp::Ordering::Less
                            || (last + 1 < partitioning.partitions.len()
                                && order != std::cmp::Ordering::Equal)
                        {
                            return Err(error(
                                crate::error::catalog::ER_REORG_OUTSIDE_RANGE,
                                "REORGANIZE must preserve the covered range",
                            ));
                        }
                    }
                }
                let mut partitions = partitioning
                    .partitions
                    .iter()
                    .enumerate()
                    .filter(|(index, _)| !old.contains(index))
                    .map(|(_, p)| p.clone())
                    .collect::<Vec<_>>();
                partitions.splice(first..first, added.partitions);
                let partitioning = candidate
                    .partitioning
                    .as_mut()
                    .expect("partitioned candidate");
                partitioning.partitions = partitions;
                partitioning.runtime = std::sync::OnceLock::new();
                partitioning.metadata_runtime = std::sync::OnceLock::new();
            }
            P::AnalyzePartitions(targets)
            | P::OptimizePartitions(targets)
            | P::CheckPartitions(targets)
            | P::RepairPartitions(targets)
            | P::RebuildPartitions(targets) => {
                Self::compound_partition_targets(candidate, targets)?;
                let operation = match action {
                    P::AnalyzePartitions(_) => "analyze",
                    P::OptimizePartitions(_) => "optimize",
                    P::CheckPartitions(_) => "check",
                    P::RepairPartitions(_) => "repair",
                    _ => "rebuild",
                };
                if operation != "rebuild" {
                    operations.push(operation);
                }
            }
            P::ExchangePartition { .. } => {
                return Err(error(
                    crate::error::catalog::ER_ALTER_OPERATION_NOT_SUPPORTED_REASON,
                    "compound EXCHANGE requires a coordinated multi-table generation",
                ))
            }
        }
        candidate.build_column_index();
        if let Some(partitioning) = &candidate.partitioning {
            partitioning.validate_rowid_tags()?;
            validate_partition_layout_mysql80(candidate)?;
            validate_partition_expr_type_mysql80(candidate)?;
        }
        Ok(())
    }

    pub(crate) fn prepare_compound_generation_alter(
        &self,
        table_name: &str,
        statement: &crate::parser::AlterTable,
    ) -> Result<CompoundGenerationPlan, QueryError> {
        use crate::parser::{AlterAction as A, AlterActionOrder as O};
        let source = self.table(table_name)?;
        self.reject_policy_dependency_column_ddl(&source)?;
        let mut candidate = source.as_ref().clone();
        let mut rows = CompoundRowPlan::new()?;
        rows.source_partitioned = source.is_partitioned();
        let mut operations = Vec::new();
        let mut companions = Vec::new();
        let order = if statement.action_order.is_empty() {
            (0..statement.actions.len())
                .map(O::Action)
                .chain((0..statement.partition_actions.len()).map(O::Partition))
                .collect::<Vec<_>>()
        } else {
            statement.action_order.clone()
        };
        let mut seen = BTreeSet::new();
        if order.len() != statement.actions.len() + statement.partition_actions.len()
            || order.iter().any(|step| match step {
                O::Action(i) => *i >= statement.actions.len() || !seen.insert((false, *i)),
                O::Partition(i) => {
                    *i >= statement.partition_actions.len() || !seen.insert((true, *i))
                }
            })
        {
            return Err(error(
                crate::error::catalog::ER_PARSE_ERROR,
                "invalid compound ALTER clause order",
            ));
        }
        for step in order {
            match step {
                O::Action(index) => {
                    let action = &statement.actions[index];
                    if !Self::compound_generation_action_supported(action) {
                        return Err(error(
                            crate::error::catalog::ER_ALTER_OPERATION_NOT_SUPPORTED_REASON,
                            "action requires a multi-table compound plan",
                        ));
                    }
                    let indexes = if let A::AddIndex(definition) = action {
                        vec![self.compound_index_definition(&candidate, definition)?]
                    } else {
                        Vec::new()
                    };
                    let next = if let A::RenameTable { new_name } = action {
                        let mut next = candidate.clone();
                        let (database, name) = split_table_name(&source.database, new_name);
                        self.prepare_compound_table_rename(
                            &mut next,
                            &table_key(&database, &name),
                        )?;
                        next
                    } else {
                        self.prepare_compound_alter_candidate(
                            &candidate,
                            std::slice::from_ref(action),
                            indexes,
                            false,
                        )?
                    };
                    if matches!(
                        action,
                        A::AddColumn(_)
                            | A::DropColumn(_)
                            | A::ModifyColumn(_)
                            | A::ChangeColumn { .. }
                            | A::ConvertToCharset { .. }
                    ) {
                        rows.convert(&candidate, &next)?;
                    }
                    candidate = next;
                }
                O::Partition(index) => {
                    let action = &statement.partition_actions[index];
                    if let crate::parser::partition::PartitionAction::ExchangePartition {
                        partition,
                        table,
                        with_validation,
                    } = action
                    {
                        let (database, name) = split_table_name(&source.database, table);
                        let other = self.table(&table_key(&database, &name))?;
                        self.prepare_compound_exchange_step(
                            &candidate,
                            partition,
                            other,
                            *with_validation,
                            &mut companions,
                            &mut rows,
                        )?;
                    } else {
                        let selected = match action {
                            crate::parser::partition::PartitionAction::RebuildPartitions(
                                targets,
                            )
                            | crate::parser::partition::PartitionAction::OptimizePartitions(
                                targets,
                            )
                            | crate::parser::partition::PartitionAction::RepairPartitions(targets) => {
                                Some(
                                    Self::compound_partition_targets(&candidate, targets)?
                                        .into_iter()
                                        .collect(),
                                )
                            }
                            crate::parser::partition::PartitionAction::ReorganizePartitions {
                                old_partitions,
                                ..
                            } => Some(
                                Self::compound_partition_targets(
                                    &candidate,
                                    &crate::parser::partition::PartitionTargets::Names(
                                        old_partitions.clone(),
                                    ),
                                )?
                                .into_iter()
                                .collect(),
                            ),
                            _ => None,
                        };
                        self.prepare_compound_partition_step(
                            &mut candidate,
                            action,
                            &mut rows,
                            &mut operations,
                        )?;
                        if matches!(
                            action,
                            crate::parser::partition::PartitionAction::PartitionBy(_)
                                | crate::parser::partition::PartitionAction::RemovePartitioning
                                | crate::parser::partition::PartitionAction::CoalescePartitions(_)
                                | crate::parser::partition::PartitionAction::AddPartitionCount(_)
                                | crate::parser::partition::PartitionAction::ReorganizePartitions { .. }
                                | crate::parser::partition::PartitionAction::RebuildPartitions(_)
                                | crate::parser::partition::PartitionAction::OptimizePartitions(_)
                                | crate::parser::partition::PartitionAction::RepairPartitions(_)
                        ) {
                            rows.steps.push(CompoundRowStep::Repartition { selected });
                            rows.counters.push(AtomicU64::new(0));
                        }
                    }
                }
            }
        }
        // Inbound names are rewritten in the private definition graph below.
        let incoming = std::mem::take(&mut candidate.fk_referenced_by);
        candidate = self.prepare_compound_alter_candidate(&candidate, &[], Vec::new(), true)?;
        candidate.fk_referenced_by = incoming;
        rows.convert(&candidate, &candidate)?;
        let request = statement.actions.iter().rev().find_map(|action| {
            if let A::SetAutoIncrement(value) = action {
                Some(*value)
            } else {
                None
            }
        });
        if request.is_some_and(|value| value != 0)
            && candidate.auto_increment_column_index().is_none()
        {
            return Err(error(
                crate::error::catalog::ER_WRONG_AUTO_KEY,
                "table has no AUTO_INCREMENT column",
            ));
        }
        rows.analyze = operations
            .iter()
            .any(|op| matches!(*op, "analyze" | "optimize" | "repair"));
        rows.check = operations.contains(&"check");
        rows.finish(&candidate, request);
        // Private physical ownership avoids overwriting any source namespace.
        let owner = self.allocate_compound_storage_ids(1)?[0];
        candidate.id = owner;
        candidate.active_generation = owner;
        let has_global = candidate.indexes.iter().any(IndexSchema::is_global);
        if let Some(partitioning) = &mut candidate.partitioning {
            let ids = self.allocate_compound_storage_ids(partitioning.storage_ids().len())?;
            let mut ids = ids.into_iter();
            for partition in &mut partitioning.partitions {
                if partition.subpartitions.is_empty() {
                    let next = ids.next().expect("allocated leaf");
                    rows.final_attachments.insert(partition.storage_id, next);
                    partition.storage_id = next;
                } else {
                    for leaf in &mut partition.subpartitions {
                        let next = ids.next().expect("allocated leaf");
                        rows.final_attachments.insert(leaf.storage_id, next);
                        leaf.storage_id = next;
                    }
                }
            }
            partitioning.runtime = std::sync::OnceLock::new();
            partitioning.metadata_runtime = std::sync::OnceLock::new();
            partitioning.global_index_members = if has_global {
                GlobalIndexMembers::from_leaves(
                    partitioning.storage_ids().into_iter().map(|id| (id, owner)),
                )
            } else {
                GlobalIndexMembers::default()
            };
        }
        for index in &mut candidate.indexes {
            if let Some(global) = &mut index.global {
                global.file_generation = owner;
                global.file_owner = None;
            }
        }
        candidate.build_column_index();
        Ok(CompoundGenerationPlan {
            source,
            companions,
            target: candidate,
            rows: Arc::new(rows),
            operations,
            request,
        })
    }
}

impl Database {
    fn compound_generation_action_supported(action: &crate::parser::AlterAction) -> bool {
        Self::compound_copy_action_supported(action)
            || matches!(action, crate::parser::AlterAction::RenameTable { .. })
    }

    pub(crate) fn compound_generation_supported(statement: &crate::parser::AlterTable) -> bool {
        let dependency_change = statement.actions.iter().any(|action| {
            matches!(
                action,
                crate::parser::AlterAction::DropForeignKey { .. }
                    | crate::parser::AlterAction::DropCheck {
                        include_foreign_keys: true,
                        ..
                    }
            )
        }) && statement.actions.iter().any(|action| {
            matches!(
                action,
                crate::parser::AlterAction::ModifyColumn(_)
                    | crate::parser::AlterAction::ChangeColumn { .. }
                    | crate::parser::AlterAction::DropColumn(_)
                    | crate::parser::AlterAction::ConvertToCharset { .. }
            )
        });
        (!matches!(
            statement.algorithm,
            crate::parser::AlterAlgorithm::Instant | crate::parser::AlterAlgorithm::Inplace
        ) || !statement.partition_actions.is_empty()
            || dependency_change)
            && (dependency_change
                || !statement.partition_actions.is_empty()
                || statement.actions.iter().any(|a| {
                    matches!(
                        a,
                        crate::parser::AlterAction::RenameTable { .. }
                            | crate::parser::AlterAction::RenameColumn { .. }
                            | crate::parser::AlterAction::ChangeColumn { .. }
                    )
                }))
            && (statement.actions.len() + statement.partition_actions.len() > 1
                || statement.algorithm == crate::parser::AlterAlgorithm::Copy)
            && statement
                .actions
                .iter()
                .all(Self::compound_generation_action_supported)
    }

    pub(crate) fn execute_compound_generation_alter(
        &self,
        table_name: &str,
        statement: &crate::parser::AlterTable,
        strict: bool,
        owner: u64,
    ) -> Result<(Vec<crate::engine::api::SqlWarning>, Vec<&'static str>), QueryError> {
        let _mutations = CompoundCatalogMutationScope::new();
        if !matches!(
            statement.algorithm,
            crate::parser::AlterAlgorithm::Default | crate::parser::AlterAlgorithm::Copy
        ) {
            return Err(error(
                crate::error::catalog::ER_ALTER_OPERATION_NOT_SUPPORTED_REASON,
                "this compound partition plan requires ALGORITHM=COPY",
            ));
        }
        let source = self.table(table_name)?;
        self.pin_online_index_descriptor(&source)?;
        let _definition = OnlineIndexDescriptorGuard {
            db: self,
            table_id: source.id,
        };
        let mut companion_pins = Vec::new();
        let mut companion_keys = BTreeSet::new();
        for action in &statement.partition_actions {
            if let crate::parser::partition::PartitionAction::ExchangePartition { table, .. } =
                action
            {
                let (database, name) = split_table_name(&source.database, table);
                companion_keys.insert(table_key(&database, &name));
            }
        }
        for key in companion_keys {
            let table = self.table(&key)?;
            self.pin_online_index_descriptor(&table)?;
            companion_pins.push(OnlineIndexDescriptorGuard {
                db: self,
                table_id: table.id,
            });
        }
        let mut plan = self.prepare_compound_generation_alter(table_name, statement)?;
        let mut target = plan.target.clone();
        target.reset_row_layouts_for_rewrite();
        target.build_column_index();
        let dependencies = self.prepare_compound_foreign_key_definitions(&plan.source, &target)?;
        let tables = dependencies
            .as_ref()
            .map(|lease| lease.context.tables.as_slice())
            .unwrap_or(&[]);
        let graph =
            self.prepare_compound_catalog_graph(plan.source.clone(), &mut target, tables)?;
        if !plan.companions.is_empty() {
            plan.target = target;
            return self.run_compound_exchange_generations(
                plan,
                dependencies,
                graph,
                strict,
                owner,
            );
        }
        let job = self.register_ddl_job_with_subject(
            &plan.source,
            "PARTITION",
            true,
            "compound_alter".to_string(),
        );
        *job.compound_catalog
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(graph);
        *job.compound_rows.lock().unwrap_or_else(|p| p.into_inner()) = Some(plan.rows);
        *job.auto_increment_request
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = plan.request;
        let barrier = OnlineIndexMdlGuard { db: self, owner };
        let result = self.rewrite_partitioned_type_copy(
            plan.source.clone(),
            target.clone(),
            strict,
            job.clone(),
            Some(owner),
            Some(PartitionRewriteLayout {
                source_ids: plan.source.storage_ids(),
                build_ids: target.storage_ids(),
                operation: "compound_alter".to_string(),
                timeout: crate::storage::txn::metadata_wait_timeout(),
            }),
            dependencies,
        );
        drop(barrier);
        self.unregister_alter_copy_job(plan.source.id, result.as_ref().err());
        if result.is_err() && !self.mvcc_quarantined.load(Ordering::Acquire) {
            self.auto_increment.forget_table(target.id);
        }
        result.map(|warnings| (warnings, plan.operations))
    }

    fn compound_row_plan(job: &AlterCopyJob) -> Option<Arc<CompoundRowPlan>> {
        job.compound_rows
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    fn prepare_compound_row(
        &self,
        target: &TableSchema,
        plan: &CompoundRowPlan,
        job: &AlterCopyJob,
        storage: u64,
        row: RowId,
        values: Vec<Value>,
        strict: bool,
        warnings: &mut Vec<crate::engine::api::SqlWarning>,
    ) -> Result<Option<(u64, Vec<Value>)>, QueryError> {
        self.transform_compound_flow(
            std::slice::from_ref(target),
            plan,
            job,
            0,
            storage,
            row,
            values,
            strict,
            warnings,
        )
        .map(|result| result.map(|(_, destination, values)| (destination, values)))
    }
}

impl Database {
    fn prepare_compound_partition_maintenance(
        &self,
        source: &TableSchema,
        target: &mut TableSchema,
        txn: TxnView,
        job: &AlterCopyJob,
    ) -> Result<(), QueryError> {
        let Some(plan) = Self::compound_row_plan(job) else {
            return Ok(());
        };
        let view = TxnView {
            snapshot_registered: true,
            ..txn
        };
        if plan.check {
            self.validate_partition_storage_ids(target, &target.storage_ids(), view, false)?;
        }
        if plan.analyze {
            let epoch = job.changes.captured_entries.load(Ordering::Acquire);
            let epoch = if job.changes.len() == 0 { epoch } else { 0 };
            plan.analysis_epoch.store(epoch, Ordering::Release);
            let (mut stats, _) =
                self.collect_table_stats_with_sample_pages_and_zone(target, None, None, view)?;
            stats.analyze_revision =
                source
                    .stats
                    .analyze_revision
                    .checked_add(1)
                    .ok_or_else(|| {
                        error(
                            crate::error::catalog::ER_GET_ERRNO,
                            "statistics revision exhausted",
                        )
                    })?;
            target.stats = stats;
        }
        Ok(())
    }
}
