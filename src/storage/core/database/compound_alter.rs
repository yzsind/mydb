impl Database {
    /// Actions whose complete state can be prepared in a private COPY
    /// descriptor. Planning and execution must use the same capability gate.
    pub(crate) fn compound_copy_action_supported(action: &crate::parser::AlterAction) -> bool {
        use crate::parser::AlterAction as A;
        if let A::AddIndex(index) = action {
            return Self::online_index_type_supported(&index.index_type);
        }
        matches!(
            action,
            A::Rebuild
                | A::SetAutoIncrement(_)
                | A::AddColumn(_)
                | A::DropColumn(_)
                | A::ModifyColumn(_)
                | A::ChangeColumn { .. }
                | A::RenameColumn { .. }
                | A::DropIndex(_)
                | A::DropPrimaryKey
                | A::ConvertToCharset { .. }
                | A::MoveColumn { .. }
                | A::SetColumnComment { .. }
                | A::SetColumnDefault { .. }
                | A::SetColumnVisibility { .. }
                | A::SetTableOptions { .. }
                | A::SetStorageProperties { .. }
                | A::RenameIndex { .. }
                | A::AlterIndexVisibility { .. }
                | A::AddForeignKey(_)
                | A::DropForeignKey { .. }
                | A::AddCheck(_)
                | A::AlterCheck { .. }
                | A::DropCheck { .. }
                | A::Noop { .. }
        )
    }

    /// Apply catalog-only work to an unreachable descriptor. This deliberately
    /// uses the online constraint candidate builder rather than calling a live
    /// DDL mutator, so errors cannot expose an intermediate schema or redo.
    fn apply_compound_catalog_action(
        &self,
        candidate: &mut TableSchema,
        action: &crate::parser::AlterAction,
    ) -> Result<(), QueryError> {
        if matches!(action, crate::parser::AlterAction::SetAutoIncrement(_)) {
            return Ok(());
        }
        let (mut next, indexes, _, _) =
            self.constraint_candidate(candidate, std::slice::from_ref(action))?;
        if matches!(
            action,
            crate::parser::AlterAction::DropForeignKey { .. }
                | crate::parser::AlterAction::DropCheck {
                    include_foreign_keys: true,
                    ..
                }
        ) {
            let key = next.qualified_name();
            let retained = next
                .foreign_keys
                .iter()
                .filter(|fk| table_key(&fk.referenced_database, &fk.referenced_table) == key)
                .map(|fk| normalize_name(&fk.name))
                .collect::<HashSet<_>>();
            next.fk_referenced_by.retain(|edge| {
                edge.child_table_id != next.id || retained.contains(&normalize_name(&edge.fk_name))
            });
        }
        *candidate = next;
        candidate.indexes.extend(indexes);
        candidate.build_column_index();
        Ok(())
    }
}

/// A failed prepare/publish attempt must not leave a counter mutation in TLS
/// for a later, unrelated catalog transaction. Successful commits drain it.
struct CatalogAutoIncrementGuard {
    table_id: u64,
}

// Pre-decision failures must not leak staged DD retirements or definitions to
// the next statement executed on this worker thread.
struct CompoundCatalogMutationScope(HashSet<CatalogMutation>);
impl CompoundCatalogMutationScope {
    fn new() -> Self {
        Self(CATALOG_MUTATIONS.with(|mutations| mutations.borrow().clone()))
    }
}
impl Drop for CompoundCatalogMutationScope {
    fn drop(&mut self) {
        CATALOG_MUTATIONS.with(|mutations| mutations.borrow_mut().retain(|m| self.0.contains(m)));
    }
}
impl Drop for CatalogAutoIncrementGuard {
    fn drop(&mut self) {
        CATALOG_MUTATIONS.with(|mutations| {
            mutations.borrow_mut().retain(|mutation| {
                !matches!(mutation, CatalogMutation::AutoIncrement(id, _, _) if *id == self.table_id)
            });
        });
    }
}

impl Database {
    /// Physical replication commits the DD counter with the schema. Merge its
    /// version into an already warm allocator before releasing catalog MDL;
    /// absent allocators remain lazy and read this same DD row on first use.
    fn refresh_committed_auto_increment_metadata(
        &self,
        table_id: u64,
        has_column: bool,
    ) -> Result<(), QueryError> {
        if !has_column {
            self.auto_increment.forget_table(table_id);
            return Ok(());
        }
        let Some(state) = self.auto_increment.get(table_id) else {
            return Ok(());
        };
        let Some((version, maximum, covered_lsn)) = self.read_auto_increment_metadata(table_id)?
        else {
            return Ok(());
        };
        self.auto_increment.install(table_id, version, maximum)?;
        let mut logged = state.logged.lock();
        if version > logged.version || (version == logged.version && maximum > logged.max_value) {
            *logged = crate::storage::txn::AutoIncrementLoggedState {
                version,
                max_value: maximum,
                lsn: covered_lsn,
            };
        }
        Ok(())
    }
}

impl Database {
    fn validate_compound_copy_row(
        &self,
        target: &TableSchema,
        values: &[Value],
    ) -> Result<(), QueryError> {
        self.check_not_null_constraints(target, values)
            .map_err(|err| {
                if err.code() == 1048 {
                    error(
                        crate::error::catalog::ER_INVALID_USE_OF_NULL,
                        "Invalid use of NULL value",
                    )
                } else {
                    err
                }
            })?;
        self.check_check_constraints(target, values, None)
    }
}
