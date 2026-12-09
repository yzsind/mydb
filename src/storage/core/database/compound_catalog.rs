// Prepare the complete definition cohort before excluding writers. Physical
// ownership, logical names, FK bindings and trigger ownership publish together.
#[derive(Debug)]
struct CompoundCatalogGraph {
    source: Arc<TableSchema>,
    related: Vec<(Arc<TableSchema>, Arc<TableSchema>)>,
    triggers: Vec<(String, TriggerSchema, TriggerSchema)>,
    foreign_keys: Vec<ForeignKeySchema>,
    inbound: Vec<crate::storage::schema::InboundFk>,
    published: AtomicBool,
    _memory: crate::engine::executor::mem_budget::ControlledMemoryCharge,
}

impl Database {
    fn prepare_compound_table_rename(
        &self,
        candidate: &mut TableSchema,
        new_name: &str,
    ) -> Result<(), QueryError> {
        let (database, name) = split_table_name(&candidate.database, new_name);
        validate_mysql_identifier(&database)?;
        validate_mysql_identifier(&name)?;
        if table_ddl_schema_is_read_only(&database) {
            return Err(error(
                crate::error::catalog::ER_DBACCESS_DENIED_ERROR,
                "access denied for system database",
            ));
        }
        let catalog = self.catalog_read()?;
        if !catalog.databases.contains_key(&database) {
            return Err(error(
                crate::error::catalog::ER_BAD_DB_ERROR,
                format!("unknown database '{database}'"),
            ));
        }
        let key = table_key(&database, &name);
        if key != candidate.qualified_name()
            && (catalog
                .tables
                .get(&key)
                .is_some_and(|t| t.id != candidate.id)
                || catalog.views.contains_key(&key)
                || catalog.sequences.contains_key(&key))
        {
            return Err(error(
                crate::error::catalog::ER_TABLE_EXISTS_ERROR,
                format!("Table '{new_name}' already exists"),
            ));
        }
        let original_key = self
            .catalog
            .table_key_by_id(candidate.id)
            .unwrap_or_else(|| candidate.qualified_name());
        if database != candidate.database {
            if !self
                .sequences
                .owned_definitions(&[candidate.object_id])
                .is_empty()
            {
                return Err(error(
                    crate::error::catalog::ER_NOT_SUPPORTED_YET,
                    "moving a table with owned sequences to another database is not supported",
                ));
            }
            if catalog.triggers.values().any(|trigger| {
                table_key(&trigger.table_database, &trigger.table_name) == original_key
            }) {
                return Err(error(
                    crate::error::catalog::ER_TRG_IN_WRONG_SCHEMA,
                    "Trigger in wrong schema",
                ));
            }
        }
        drop(catalog);
        let old_key = candidate.qualified_name();
        retarget_column_table_references(
            &mut candidate.columns,
            &candidate.name,
            &old_key,
            &name,
            &key,
        )?;
        for fk in &mut candidate.foreign_keys {
            if table_key(&fk.referenced_database, &fk.referenced_table) == old_key {
                fk.referenced_database = database.clone();
                fk.referenced_table = name.clone();
            }
        }
        candidate.database = database;
        candidate.name = name;
        candidate.bump_schema_version();
        Ok(())
    }

    fn prepare_compound_catalog_graph(
        &self,
        source: Arc<TableSchema>,
        candidate: &mut TableSchema,
        dependencies: &[Arc<TableSchema>],
    ) -> Result<Arc<CompoundCatalogGraph>, QueryError> {
        let mut memory = crate::engine::executor::mem_budget::ControlledMemoryCharge::try_new(
            crate::engine::executor::mem_budget::ControlledMemoryCategory::DdlCopy,
            CatalogManager::descriptor_bytes(&source),
        )?;
        let old_key = source.qualified_name();
        let new_key = candidate.qualified_name();
        let names = candidate
            .columns
            .iter()
            .map(|c| (c.column_id, c.name.as_str()))
            .collect::<HashMap<_, _>>();
        let renames = source
            .columns
            .iter()
            .filter_map(|c| {
                let name = names.get(&c.column_id)?;
                (c.name != **name).then(|| (c.name.clone(), (*name).to_string()))
            })
            .collect::<Vec<_>>();
        let mut related = Vec::new();
        for previous in dependencies {
            memory.try_grow(CatalogManager::descriptor_bytes(previous))?;
            let mut next = previous.as_ref().clone();
            for fk in &mut next.foreign_keys {
                if table_key(&fk.referenced_database, &fk.referenced_table) == old_key {
                    fk.referenced_database = candidate.database.clone();
                    fk.referenced_table = candidate.name.clone();
                    for name in &mut fk.referenced_columns {
                        if let Some((_, new)) = renames
                            .iter()
                            .find(|(old, _)| old.eq_ignore_ascii_case(name))
                        {
                            *name = new.clone();
                        }
                    }
                }
            }
            // Rebuild only edges involving this ALTER; unrelated children may
            // have cold descriptors and their reverse edges must survive.
            next.fk_referenced_by
                .retain(|edge| edge.child_table_id != source.id);
            next.bump_schema_version();
            next.build_column_index();
            related.push((previous.clone(), next));
        }
        candidate.rebind_foreign_key_indexes();
        let child_indices = candidate
            .foreign_keys
            .iter()
            .map(|fk| {
                fk.columns
                    .iter()
                    .map(|name| candidate.column_index(name))
                    .collect::<Result<Vec<_>, _>>()
            })
            .collect::<Result<Vec<_>, _>>()?;
        for (fk, indices) in candidate.foreign_keys.iter_mut().zip(child_indices) {
            fk.child_col_idx = indices;
        }
        candidate.fk_referenced_by.clear();
        for fk in &candidate.foreign_keys {
            let parent_key = table_key(&fk.referenced_database, &fk.referenced_table);
            let parent = if parent_key == new_key {
                &*candidate
            } else if let Some((_, parent)) = related
                .iter()
                .find(|(_, t)| t.qualified_name() == parent_key)
            {
                parent
            } else if !fk_checks_enabled() {
                continue;
            } else {
                return Err(error(
                    crate::error::catalog::ER_FK_CANNOT_OPEN_PARENT,
                    format!("missing parent '{parent_key}'"),
                ));
            };
            validate_compound_fk_domains(candidate, parent, fk)?;
            let edge = compound_inbound_edge(candidate, parent, fk)?;
            if parent_key == new_key {
                // Collected separately to avoid mutating during the FK walk.
            } else if let Some((_, parent)) = related
                .iter_mut()
                .find(|(_, t)| t.qualified_name() == parent_key)
            {
                parent.fk_referenced_by.push(edge);
            }
        }
        let mut inbound = Vec::new();
        for (_, child) in &related {
            for fk in &child.foreign_keys {
                if table_key(&fk.referenced_database, &fk.referenced_table) == new_key {
                    validate_compound_fk_domains(child, candidate, fk)?;
                    inbound.push(compound_inbound_edge(child, candidate, fk)?);
                }
            }
        }
        for fk in &candidate.foreign_keys {
            if table_key(&fk.referenced_database, &fk.referenced_table) == new_key {
                inbound.push(compound_inbound_edge(candidate, candidate, fk)?);
            }
        }
        candidate.fk_referenced_by = inbound.clone();
        let mut triggers = Vec::new();
        if old_key != new_key {
            for (key, previous) in &self.catalog_read()?.triggers {
                if table_key(&previous.table_database, &previous.table_name) == old_key {
                    memory.try_grow(
                        serde_json::to_vec(previous)
                            .map_err(|e| error(crate::error::catalog::ER_GET_ERRNO, e.to_string()))?
                            .len(),
                    )?;
                    let mut next = previous.clone();
                    next.table_database = candidate.database.clone();
                    next.table_name = candidate.name.clone();
                    next.bump_schema_version();
                    triggers.push((key.clone(), previous.clone(), next));
                }
            }
        }
        let foreign_keys = candidate.foreign_keys.clone();
        Ok(Arc::new(CompoundCatalogGraph {
            source,
            related: related
                .into_iter()
                .map(|(old, new)| (old, Arc::new(new)))
                .collect(),
            triggers,
            foreign_keys,
            inbound,
            published: AtomicBool::new(false),
            _memory: memory,
        }))
    }

    fn publish_compound_catalog_graph(
        &self,
        graph: &CompoundCatalogGraph,
        target: &mut TableSchema,
    ) -> Result<(), QueryError> {
        self.publish_compound_catalog_graph_with_outputs(graph, target, &[])
    }

    fn publish_compound_catalog_graph_with_outputs(
        &self,
        graph: &CompoundCatalogGraph,
        target: &mut TableSchema,
        outputs: &[TableSchema],
    ) -> Result<(), QueryError> {
        target.foreign_keys.clone_from(&graph.foreign_keys);
        target.fk_referenced_by.clone_from(&graph.inbound);
        let mut catalog = self.catalog_write()?;
        let old_key = graph.source.qualified_name();
        let new_key = target.qualified_name();
        if old_key != new_key
            && (catalog.tables.contains_key(&new_key)
                || catalog.views.contains_key(&new_key)
                || catalog.sequences.contains_key(&new_key))
        {
            return Err(error(
                crate::error::catalog::ER_TABLE_EXISTS_ERROR,
                format!("Table '{new_key}' already exists"),
            ));
        }
        if catalog.tables.get(&old_key).is_none_or(|t| {
            t.id != graph.source.id || t.schema_version != graph.source.schema_version
        }) {
            return Err(error(
                crate::error::catalog::ER_TABLE_DEF_CHANGED,
                "compound ALTER source definition changed",
            ));
        }
        for (previous, _) in &graph.related {
            if catalog
                .tables
                .get(&previous.qualified_name())
                .is_none_or(|table| {
                    table.id != previous.id || table.schema_version != previous.schema_version
                })
            {
                return Err(error(
                    crate::error::catalog::ER_TABLE_DEF_CHANGED,
                    "compound ALTER dependency definition changed",
                ));
            }
        }
        catalog.tables.remove(&old_key);
        catalog.tables.insert(new_key, Arc::new(target.clone()));
        for (previous, next) in &graph.related {
            catalog.tables.insert(next.qualified_name(), next.clone());
            self.note_catalog_table(previous.id);
        }
        for output in outputs {
            catalog
                .tables
                .insert(output.qualified_name(), Arc::new(output.clone()));
        }
        for (key, _, next) in &graph.triggers {
            catalog.triggers.insert(key.clone(), next.clone());
            self.note_catalog_trigger(&next.database, &next.name);
        }
        graph.published.store(true, Ordering::Release);
        Ok(())
    }

    fn restore_compound_catalog_graph(&self, graph: &CompoundCatalogGraph) {
        if !graph.published.swap(false, Ordering::AcqRel) {
            return;
        }
        match self.catalog_write() {
            Ok(mut catalog) => {
                catalog
                    .tables
                    .retain(|_, table| table.object_id != graph.source.object_id);
                catalog
                    .tables
                    .insert(graph.source.qualified_name(), graph.source.clone());
                for (previous, _) in &graph.related {
                    catalog
                        .tables
                        .insert(previous.qualified_name(), previous.clone());
                }
                for (key, previous, _) in &graph.triggers {
                    catalog.triggers.insert(key.clone(), previous.clone());
                }
            }
            Err(err) => self.quarantine_mvcc(format!(
                "compound definition rollback failed: {}",
                err.message()
            )),
        }
    }
}

fn compound_inbound_edge(
    child: &TableSchema,
    parent: &TableSchema,
    fk: &ForeignKeySchema,
) -> Result<crate::storage::schema::InboundFk, QueryError> {
    Ok(crate::storage::schema::InboundFk {
        child_table_id: child.id,
        child_table_key: child.qualified_name(),
        fk_name: fk.name.clone(),
        on_delete: fk.on_delete,
        on_update: fk.on_update,
        referenced_col_idx: fk
            .referenced_columns
            .iter()
            .map(|name| parent.column_index(name))
            .collect::<Result<_, _>>()?,
        child_col_idx: fk.child_col_idx.clone(),
        child_backing_index: fk.backing_index.clone(),
        child_backing_index_id: fk.backing_index_id,
    })
}

fn validate_compound_fk_domains(
    child: &TableSchema,
    parent: &TableSchema,
    fk: &ForeignKeySchema,
) -> Result<(), QueryError> {
    for (child_name, parent_name) in fk.columns.iter().zip(&fk.referenced_columns) {
        let c = &child.columns[child.column_index(child_name)?];
        let p = &parent.columns[parent.column_index(parent_name)?];
        if !c.nullable
            && (fk.on_delete == ReferentialAction::SetNull
                || fk.on_update == ReferentialAction::SetNull)
        {
            return Err(error(
                crate::error::catalog::ER_FK_COLUMN_NOT_NULL,
                format!(
                    "Column '{}' cannot be NOT NULL: needed in a foreign key '{}' SET NULL",
                    c.name, fk.name
                ),
            ));
        }
        if !fk_types_compatible(&c.data_type, c.unsigned, &p.data_type, p.unsigned)
            || fk_is_string_type(&c.data_type)
                && !c
                    .collation
                    .as_deref()
                    .unwrap_or(&child.collation)
                    .eq_ignore_ascii_case(p.collation.as_deref().unwrap_or(&parent.collation))
        {
            return Err(error(
                crate::error::catalog::ER_FK_INCOMPATIBLE_COLUMNS,
                format!("Incompatible columns in foreign key '{}'", fk.name),
            ));
        }
    }
    Ok(())
}
