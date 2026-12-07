//! Explicit, session-local lossy export. Ordinary reads and recovery never
//! install a corruption-tolerance scope or consume a salvaged result cache.
use super::*;
use crate::engine::api::{ResultCursor, SqlWarnings, StreamingResultSet};
use crate::error::{catalog, ConditionLevel, SqlCondition};

fn unsupported() -> QueryError {
    catalog::ER_NOT_SUPPORTED_YET.error(
        "mydb_skip_corrupt_pages permits only autocommit single-table SELECT of columns/* with optional LIMIT/OFFSET; disable it for other statements",
    )
}

pub(super) fn enforce_statement(
    session: &SessionContext,
    statement: &Statement,
) -> Result<(), QueryError> {
    if let Statement::Set(assignments) = statement {
        if assignments.len() != 1
            && assignments
                .iter()
                .any(|a| a.name.eq_ignore_ascii_case("mydb_skip_corrupt_pages"))
        {
            return Err(catalog::ER_NOT_SUPPORTED_YET
                .error("Set mydb_skip_corrupt_pages in a separate statement"));
        }
    }
    if !session.sysvars.mydb_skip_corrupt_pages {
        return Ok(());
    }
    match statement {
        Statement::Select(select) => {
            validate_select(select)?;
            if !session.autocommit || session.in_transaction() || session.has_explicit_table_locks()
            {
                return Err(unsupported());
            }
        }
        Statement::Set(assignments)
            if assignments.iter().all(|a| {
                a.name.eq_ignore_ascii_case("mydb_skip_corrupt_pages")
                    && matches!(a.scope, None | Some(crate::parser::SetScope::Session))
                    && matches!(
                        &a.value,
                        Expr::Literal(_)
                            | Expr::BoundValue(_)
                            | Expr::Placeholder(_)
                            | Expr::Default(None)
                            | Expr::Identifier(_)
                    )
            }) => {}
        Statement::UseDatabase(_)
        | Statement::ShowDiagnostics { .. }
        | Statement::ShowCountDiagnostics { .. }
        | Statement::ShowVariables { .. }
        | Statement::ShowStatus { .. } => {}
        _ => return Err(unsupported()),
    }
    Ok(())
}

fn validate_select(stmt: &Select) -> Result<(), QueryError> {
    if stmt.from.len() > 1
        || !stmt.joins.is_empty()
        || stmt.derived.is_some()
        || stmt.values.is_some()
        || stmt.json_table.is_some()
        || stmt.selection.is_some()
        || !stmt.group_by.is_empty()
        || !stmt.grouping_sets.is_empty()
        || stmt.having.is_some()
        || !stmt.order_by.is_empty()
        || stmt.distinct
        || stmt.for_update
        || stmt.lock_clause.is_some()
        || stmt.sql_calc_found_rows
        || !stmt.named_windows.is_empty()
        || !stmt.query_hints.is_empty()
        || stmt.rls_security_context.is_some()
        || stmt.rls_expression_settings.is_some()
        || stmt.from.iter().any(|t| {
            t.system_time.is_some()
                || t.sample.is_some()
                || !t.index_hints.is_empty()
                || !t.partitions.is_empty()
                || t.generate_series.is_some()
                || t.graph_table.is_some()
                || !t.column_aliases.is_empty()
        })
    {
        return Err(unsupported());
    }
    let table_free = stmt.from.is_empty() && stmt.table.is_none();
    if !stmt.projection.iter().all(|item| match item {
        SelectItem::Wildcard | SelectItem::QualifiedWildcard(_) => !table_free,
        SelectItem::Expr { expr, .. } => {
            if table_free {
                matches!(
                    expr,
                    Expr::Literal(_) | Expr::BoundValue(_) | Expr::SystemVariable { .. }
                )
            } else {
                matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_))
            }
        }
    }) {
        return Err(unsupported());
    }
    Ok(())
}

pub(super) fn execute_select(
    db: &Arc<Database>,
    session: &mut SessionContext,
    stmt: &Select,
) -> Result<QueryResponse, QueryError> {
    // Qualification/view/RLS rewriting may have changed the original shape.
    validate_select(stmt)?;
    let source = stmt.from.first().ok_or_else(unsupported)?;
    if session.has_temp_table(&source.name) {
        return Err(unsupported());
    }
    let table = db.table(&source.name)?;
    if table.row_security.enabled {
        return Err(catalog::ER_NOT_SUPPORTED_YET
            .error("mydb_skip_corrupt_pages does not support tables with row-level security"));
    }
    let (schema, _) = crate::storage::naming::split_table_name("", &source.name);
    if crate::storage::naming::is_system_database(&schema) {
        return Err(unsupported());
    }
    let qualifier_valid = |qualifier: &str| {
        qualifier.eq_ignore_ascii_case(source.alias.as_deref().unwrap_or(&source.name))
            || (source.alias.is_none()
                && qualifier
                    .eq_ignore_ascii_case(source.name.rsplit('.').next().unwrap_or(&source.name)))
    };
    let mut projection = Vec::new();
    for item in &stmt.projection {
        match item {
            SelectItem::Wildcard => projection.extend(
                table
                    .columns
                    .iter()
                    .enumerate()
                    .filter_map(|(i, c)| (!c.invisible).then_some(i)),
            ),
            SelectItem::QualifiedWildcard(q) if qualifier_valid(q) => projection.extend(
                table
                    .columns
                    .iter()
                    .enumerate()
                    .filter_map(|(i, c)| (!c.invisible).then_some(i)),
            ),
            SelectItem::Expr {
                expr: Expr::Identifier(name),
                ..
            } => projection.push(table.column_index(name)?),
            SelectItem::Expr {
                expr: Expr::CompoundIdentifier(parts),
                ..
            } if parts.len() >= 2 && qualifier_valid(&parts[..parts.len() - 1].join(".")) => {
                projection.push(table.column_index(parts.last().unwrap())?);
            }
            _ => return Err(unsupported()),
        }
    }
    let columns = select::describe_select_columns(db, stmt)?;
    let limit = select::select_limit(stmt)?.unwrap_or(usize::MAX);
    let offset = select::select_offset(stmt)?;
    let (txn, snapshot) = tx::autocommit_read_only_view_with_guard(db, session);
    select::check_primary_definition_for_select(db, txn, stmt)?;
    let mut heaps = Vec::new();
    for id in db.scan_storage_ids(&table) {
        heaps.push((id, db.heap_page_count_for_storage(id)?));
    }
    let budget =
        mem_budget::current_budget().unwrap_or_else(|| mem_budget::MemBudget::for_database(db));
    let _deadline = crate::engine::cancel::install_query_deadline(Duration::from_millis(
        session.sysvars.max_execution_time_ms,
    ));
    let mut warnings = SqlWarnings::new();
    warnings.set_limit(session.sysvars.max_error_count as usize);
    crate::engine::api::push_statement_warning(ConditionLevel::Warning, catalog::ER_GET_ERRNO,
        "Lossy heap export enabled: corrupt pages may be omitted; results are not a complete database backup");
    Ok(QueryResponse::StreamingResultSet(StreamingResultSet {
        columns,
        found_rows: None,
        cursor: Box::new(SalvageCursor {
            db: db.clone(),
            table,
            heaps,
            heap: 0,
            page: 1,
            projection,
            remaining: limit,
            offset,
            rows: Vec::new().into_iter(),
            charge: mem_budget::ScopedCharge::for_budget(Some(budget.clone())),
            budget,
            txn,
            _snapshot: snapshot,
            cancellation: crate::engine::cancel::CancellationSnapshot::capture(),
            warnings,
            skipped: 0,
            finished: false,
        }),
    }))
}

struct SalvageCursor {
    db: Arc<Database>,
    table: Arc<crate::storage::TableSchema>,
    heaps: Vec<(u64, u64)>,
    heap: usize,
    page: u64,
    projection: Vec<usize>,
    remaining: usize,
    offset: usize,
    rows: std::vec::IntoIter<Vec<Value>>,
    charge: mem_budget::ScopedCharge,
    budget: Arc<mem_budget::MemBudget>,
    txn: crate::storage::TxnView,
    _snapshot: crate::storage::SnapshotGuard,
    cancellation: crate::engine::cancel::CancellationSnapshot,
    warnings: SqlWarnings,
    skipped: u64,
    finished: bool,
}

impl std::fmt::Debug for SalvageCursor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SalvageCursor")
            .field("heap", &self.heap)
            .field("page", &self.page)
            .field("skipped", &self.skipped)
            .finish_non_exhaustive()
    }
}

impl SalvageCursor {
    fn next_inner(&mut self) -> Result<Option<Vec<Value>>, QueryError> {
        loop {
            self.cancellation.check()?;
            if self.finished {
                return Ok(None);
            }
            if self.remaining == 0 {
                self.finish();
                return Ok(None);
            }
            if let Some(row) = self.rows.next() {
                if self.offset != 0 {
                    self.offset -= 1;
                    continue;
                }
                self.remaining -= 1;
                return Ok(Some(row));
            }
            self.charge = mem_budget::ScopedCharge::for_budget(Some(self.budget.clone()));
            let Some(&(storage, pages)) = self.heaps.get(self.heap) else {
                self.finish();
                return Ok(None);
            };
            if self.page >= pages {
                self.heap += 1;
                self.page = 1;
                continue;
            }
            let page = self.page;
            self.page += 1;
            let mut rows = Vec::new();
            let skipped =
                self.db
                    .salvage_scan_heap_page(&self.table, storage, page, self.txn, |row| {
                        let values: Vec<Value> = self
                            .projection
                            .iter()
                            .map(|&i| row.values[i].clone())
                            .collect();
                        self.charge.add(
                            mem_budget::estimate_row_bytes(&values)
                                .saturating_add(std::mem::size_of::<Vec<Value>>() * 2),
                        )?;
                        rows.push(values);
                        Ok(())
                    })?;
            if let Some(reason) = skipped {
                self.skipped += 1;
                self.warnings.push(SqlCondition::known(ConditionLevel::Warning, catalog::ER_GET_ERRNO,
                    format!("Skipped corrupt heap page: table={}, storage_id={storage}, page_id={page}; {reason}", self.table.name)));
            }
            self.rows = rows.into_iter();
        }
    }

    fn finish(&mut self) {
        self.finished = true;
        self.rows = Vec::new().into_iter();
        self.charge = mem_budget::ScopedCharge::for_budget(Some(self.budget.clone()));
        self.warnings.push(SqlCondition::known(
            ConditionLevel::Warning,
            catalog::ER_GET_ERRNO,
            format!(
                "Lossy heap export finished: skipped_pages={}; only visited pages were checked",
                self.skipped
            ),
        ));
    }
}

impl ResultCursor for SalvageCursor {
    fn next_row(&mut self) -> Result<Option<Vec<Value>>, QueryError> {
        let budget = self.budget.clone();
        let result = mem_budget::with_query_budget(budget, || self.next_inner());
        if result.is_err() {
            self.finish();
        }
        result
    }

    fn take_warnings(&mut self) -> SqlWarnings {
        self.warnings.take()
    }
}
