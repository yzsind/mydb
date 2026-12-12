use super::*;
use std::collections::HashMap;

pub(super) fn resolve_column_default(column: &crate::storage::ColumnSchema) -> Value {
    crate::engine::expr::resolve_column_default_value(column)
}

pub(super) fn row_default_plans(
    table: &TableSchema,
    supplied: &[usize],
) -> Result<Vec<(usize, Expr)>, QueryError> {
    if supplied.len() == table.columns.len() {
        return Ok(Vec::new());
    }
    let mut plans = Vec::new();
    for (idx, column) in table.columns.iter().enumerate() {
        if column.state == crate::storage::ColumnState::Dropped {
            continue;
        }
        let Some(sql) = column.default_expr.as_deref() else {
            continue;
        };
        if supplied.contains(&idx) {
            continue;
        }
        // The common clock/default-function path has no row dependencies.
        // Do not add a second parser invocation to ordinary timestamp inserts.
        if sql.eq_ignore_ascii_case("CURRENT_TIMESTAMP")
            || sql.strip_suffix("()").is_some_and(|name| {
                !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
            })
        {
            continue;
        }
        let expr = crate::parser::parse_catalog_expr(sql)
            .map_err(|err| error(crate::error::catalog::ER_PARSE_ERROR, err.to_string()))?;
        let depends_on_row = crate::parser::visit::try_for_each_expr(&expr, |node| {
            if matches!(node, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
                Err(())
            } else {
                Ok(true)
            }
        })
        .is_err();
        if depends_on_row {
            plans.push((idx, expr));
        }
    }
    Ok(plans)
}

pub(super) fn materialize_row_defaults(
    db: &Database,
    table: &TableSchema,
    values: &mut [Value],
    plans: &[(usize, Expr)],
) -> Result<(), QueryError> {
    if plans.is_empty() {
        return Ok(());
    }
    db.coerce_row_for_load(table, values)?;
    for (idx, expr) in plans {
        values[*idx] = crate::engine::expr::eval_expr(expr, table, values)?;
    }
    Ok(())
}

/// Value used to backfill an INSTANT-added column's slot when reading a heap
/// row that pre-dates the ADD COLUMN. Normally the column's catalog DEFAULT
/// (or NULL). For a NOT NULL column added without an explicit DEFAULT, MySQL
/// fills existing rows with the type's implicit default (INT→0, VARCHAR→''),
/// distinct from a persisted column DEFAULT — so INSERT-omit still errors
/// 1364 while old rows read a concrete value (issue #84).
pub(crate) fn column_read_backfill_default(column: &crate::storage::ColumnSchema) -> Value {
    if let Some(value) = &column.read_backfill_default {
        return value.clone();
    }
    if let Some(v) = &column.default {
        return v.clone();
    }
    // NOT NULL, no static DEFAULT and no DEFAULT(<expr>): backfill old rows
    // with the type's implicit default rather than NULL. Columns with a
    // DEFAULT(<expr>) keep the original NULL-cache behavior (the expr is
    // resolved on the write path, not cached here).
    if !column.nullable && column.default_expr.is_none() {
        if let Some(implicit) = implicit_default_for_type(&column.data_type) {
            return implicit;
        }
    }
    Value::Null
}

/// True when the session is in strict sql_mode for DML coercion. Same
/// posture as the storage-layer numeric/temporal coercion (`STRICT_*` set,
/// or an empty/unset sql_mode = wodenbase's strict default); only an explicit
/// non-strict sql_mode relaxes it.
fn insert_strict_mode() -> bool {
    let bits = crate::engine::expr::session_temporal_sql_mode_bits();
    bits & crate::engine::api::TEMPORAL_MODE_STRICT != 0
        || bits & crate::engine::api::TEMPORAL_MODE_EXPLICIT == 0
}

/// Non-strict multi-row INSERT and INSERT IGNORE repair explicit NULL in a
/// NOT NULL column with the type's implicit default and warning 1048. A
/// strict single-row statement without IGNORE keeps the hard error.
fn coerce_ignorable_insert_nulls(
    db: &Arc<Database>,
    table_name: &str,
    supplied_columns: Option<&[String]>,
    rows: &mut [Vec<Value>],
    ignore: bool,
) -> Result<(), QueryError> {
    if insert_strict_mode() || ignore {
        return Ok(());
    }
    let table = db.table(table_name)?;
    let target_columns = insert_column_indexes(&table, supplied_columns)?;
    for row in rows {
        for (value_idx, &column_idx) in target_columns.iter().enumerate() {
            if let Some(value) = row.get_mut(value_idx) {
                coerce_insert_null(db, &table.columns[column_idx], value, ignore)?;
            }
        }
    }
    Ok(())
}

fn coerce_insert_null(
    db: &Database,
    column: &crate::storage::ColumnSchema,
    value: &mut Value,
    ignore: bool,
) -> Result<(), QueryError> {
    if column.nullable
        || column.generated_expr.is_some()
        || column.auto_increment
        || !matches!(value, Value::Null)
    {
        return Ok(());
    }
    let Some(default) = implicit_default_for_type(&column.data_type) else {
        return Err(crate::error::messages::bad_null(&column.name));
    };
    crate::engine::api::push_statement_warning(
        crate::error::ConditionLevel::Warning,
        crate::error::catalog::ER_BAD_NULL_ERROR,
        format!("Column '{}' cannot be null", column.name),
    );
    if ignore {
        db.dml_stats().record_ignore_warning();
    }
    *value = default;
    Ok(())
}

fn coerce_legacy_timestamp_nulls(
    db: &Arc<Database>,
    table_name: &str,
    supplied_columns: Option<&[String]>,
    rows: &mut [Vec<Value>],
) -> Result<(), QueryError> {
    if crate::engine::expr::session_explicit_defaults_for_timestamp() {
        return Ok(());
    }
    let table = db.table(table_name)?;
    let target_columns = insert_column_indexes(&table, supplied_columns)?;
    for row in rows {
        for (value_idx, &column_idx) in target_columns.iter().enumerate() {
            let column = &table.columns[column_idx];
            if matches!(
                column.data_type,
                crate::storage::DataTypeKind::Timestamp { .. }
            ) && !column.nullable
                && column.generated_expr.is_none()
                && matches!(row.get(value_idx), Some(Value::Null))
            {
                // Legacy explicit_defaults_for_timestamp=OFF semantics:
                // assigning NULL to a NOT NULL TIMESTAMP means the current
                // timestamp even when the column declares another default.
                row[value_idx] = Value::Timestamp(
                    crate::engine::expr::session_utc_now()
                        .and_utc()
                        .timestamp_micros(),
                );
            }
        }
    }
    Ok(())
}

fn explicit_lob_default(
    expr: &Expr,
    column: &crate::storage::ColumnSchema,
) -> Result<Option<Value>, QueryError> {
    if !expr_is_default_for_column(expr, &column.name)
        || column.nullable
        || column.default.is_some()
        || column.default_expr.is_some()
        || column.auto_increment
        || column.generated_expr.is_some()
        || !matches!(
            column.data_type,
            DataTypeKind::Text { .. } | DataTypeKind::Blob { .. } | DataTypeKind::Json
        )
    {
        return Ok(None);
    }
    let err = crate::error::catalog::ER_NO_DEFAULT_FOR_FIELD.error(format!(
        "Field '{}' doesn't have a default value",
        column.name
    ));
    if insert_strict_mode() {
        return Err(err);
    }
    crate::engine::api::push_statement_condition(crate::error::ConditionLevel::Warning, &err);
    Ok(Some(match &column.data_type {
        DataTypeKind::Json => Value::String("null".into()),
        kind => implicit_default_for_type(kind).expect("TEXT and BLOB have implicit defaults"),
    }))
}

/// MySQL's type-implicit default used when a required column is omitted in
/// non-strict mode (numeric → 0, string → '', temporal → zero value, ENUM →
/// first member). Returns `None` for types that have no implicit default
/// (JSON / GEOMETRY / VECTOR) — those error 1364 even in non-strict mode.
pub(crate) fn implicit_default_for_type(kind: &crate::storage::DataTypeKind) -> Option<Value> {
    use crate::storage::DataTypeKind as K;
    Some(match kind {
        K::TinyInt
        | K::SmallInt
        | K::MediumInt
        | K::Int
        | K::BigInt
        | K::Bool
        | K::Bit { .. }
        | K::Decimal { .. }
        | K::Float { .. }
        | K::Double { .. }
        | K::Year => Value::Int(0),
        K::Char { .. } | K::VarChar { .. } | K::Text { .. } | K::Set { .. } => {
            Value::String(String::new())
        }
        K::Binary { .. } | K::VarBinary { .. } | K::Blob { .. } => Value::Bytes(Vec::new()),
        K::Date => Value::String("0000-00-00".to_string()),
        K::DateTime { .. } | K::Timestamp { .. } => {
            Value::String("0000-00-00 00:00:00".to_string())
        }
        K::Time { .. } => Value::String("00:00:00".to_string()),
        K::Enum { values } => Value::String(values.first().cloned().unwrap_or_default()),
        K::Json | K::Geometry { .. } | K::Vector { .. } => return None,
    })
}

/// Physical indexes of columns omitted from `supplied` that MySQL treats as
/// "field has no default value": NOT NULL, no DEFAULT / DEFAULT(expr), not
/// AUTO_INCREMENT, not generated, not a dropped tombstone.
pub(super) fn missing_required_columns(table: &TableSchema, supplied: &[usize]) -> Vec<usize> {
    table
        .columns
        .iter()
        .enumerate()
        .filter_map(|(idx, column)| {
            if supplied.contains(&idx)
                || column.state == crate::storage::ColumnState::Dropped
                || column.generated_expr.is_some()
                || column.auto_increment
                || column.nullable
                || column.default.is_some()
                || column.default_expr.is_some()
            {
                None
            } else {
                Some(idx)
            }
        })
        .collect()
}

/// Apply MySQL's "field has no default value" policy to a built row for the
/// pre-computed `missing` required columns: strict sql_mode errors 1364;
/// non-strict stores the type-implicit default and records warning 1364.
///
/// `ignore` reflects the statement's `INSERT IGNORE` modifier. MySQL downgrades
/// the hard 1364 error to a warning + implicit default under IGNORE even in
/// strict sql_mode (mirroring how `ignorable_update_error` downgrades the
/// UPDATE IGNORE 1048/1364 class), so IGNORE takes the non-strict branch.
pub(super) fn enforce_missing_required_columns(
    table: &TableSchema,
    values: &mut [Value],
    missing: &[usize],
    ignore: bool,
) -> Result<(), QueryError> {
    if missing.is_empty() {
        return Ok(());
    }
    // IGNORE forces the warn+default path even in strict mode; otherwise strict
    // sql_mode raises the hard error.
    let downgrade = ignore || !insert_strict_mode();
    for &idx in missing {
        let column = &table.columns[idx];
        let msg = format!("Field '{}' doesn't have a default value", column.name);
        match implicit_default_for_type(&column.data_type) {
            Some(default) if downgrade => {
                // MySQL reports one 1364 condition per omitted column for the
                // statement, not once per VALUES row. The message includes
                // the column name, so statement-scoped dedup still preserves
                // separate diagnostics when multiple required columns are
                // omitted.
                crate::engine::expr::with_expression_warning_dedup(
                    0x4d49_5353_494e_475f_u64,
                    || {
                        crate::engine::api::push_statement_warning(
                            crate::error::ConditionLevel::Warning,
                            crate::error::catalog::ER_NO_DEFAULT_FOR_FIELD,
                            msg,
                        );
                    },
                );
                values[idx] = default;
            }
            _ => return Err(error(crate::error::catalog::ER_NO_DEFAULT_FOR_FIELD, msg)),
        }
    }
    Ok(())
}

/// Build the `Records: N Duplicates: D Warnings: W` OK-packet info trailer
/// (MySQL's multi-row / conflict / INSERT…SELECT diagnostic). `records` is
/// the number of source rows the statement attempted; the running duplicate
/// count (IGNORE-skipped / ODKU-matched / REPLACE-deleted rows) is drained
/// from the thread-local accumulator. A plain single-row INSERT with no
/// duplicates gets no trailer — MySQL reports just "1 row affected" there.
pub(super) fn finalize_insert_info(records: u64, is_select: bool) {
    let duplicates = crate::engine::api::take_insert_duplicates();
    if records == 1 && !is_select {
        crate::engine::api::set_statement_info("");
        return;
    }
    let warnings = crate::engine::api::statement_warning_count();
    crate::engine::api::set_statement_info(format!(
        "Records: {records}  Duplicates: {duplicates}  Warnings: {warnings}"
    ));
}

/// M3.B1 — Per-chunk size for streaming INSERT…SELECT. Picked to amortize
/// the per-call storage overhead (table lock acquisition is already
/// per-statement, but each `insert_rows_detailed` builds row headers,
/// index entries vectors etc.) without holding millions of rows in
/// the executor heap at once. 4 KiB rows ≈ 16 MiB per chunk worst-case.
#[cfg(not(test))]
const INSERT_SELECT_CHUNK_ROWS: usize = 4096;
// Unit tests need to cross the same chunk/queue/state-machine boundaries,
// but using the production 4K-row chunk turns every semantic regression into
// a storage throughput benchmark.  A smaller test-only chunk preserves the
// control flow while keeping fixtures bounded.
#[cfg(test)]
const INSERT_SELECT_CHUNK_ROWS: usize = 64;

pub(super) fn execute_insert(
    db: &Arc<Database>,
    session: &mut SessionContext,
    txn: TxnView,
    mut stmt: Insert,
    registry: &SessionRegistry,
) -> Result<QueryResponse, QueryError> {
    super::routines::check_trigger_write_target(&stmt.table)?;
    if stmt.insert_alias.is_some() && stmt.on_duplicate_key_update.is_some() {
        let table = db.table(&stmt.table)?;
        let indexes = insert_column_indexes(&table, stmt.columns.as_deref())?;
        let binding = build_insert_alias_binding(&table, &indexes, stmt.insert_alias.as_ref())?;
        let placeholders = vec![Value::Null; table.columns.len()];
        for assignment in stmt.on_duplicate_key_update.as_ref().unwrap() {
            bind_proposed_row_expr(&assignment.value, &table, &placeholders, binding.as_ref())?;
        }
    }
    let _dml_expression_guard = crate::engine::expr::DmlExpressionGuard::new();
    let _ignore_coercion = crate::storage::DmlIgnoreCoercionGuard::new(stmt.ignore);
    if let Some(predicate) = &mut stmt.view_check_predicate {
        let table = db.table(&stmt.table)?;
        super::dml::prepare_view_check(db, txn, predicate, &table, stmt.target_alias.as_deref())?;
    }
    // M5.C2 — `INSERT INTO t PARTITION (p0, p1) ...` resolves to a set of
    // allowed storage_ids. Every routed row must land in one of them; if
    // not, MySQL error 1748. Resolve once, hand the set into the dispatch
    // helper which validates each row before delegating to the storage layer.
    let partition_filter = if stmt.partitions.is_empty() {
        None
    } else {
        super::partition_clause::resolve_partition_clause(db, &stmt.table, &stmt.partitions)?
    };
    let _partition_write = partition_filter
        .as_ref()
        .map(|allowed| {
            db.table(&stmt.table).map(|table| {
                super::partition_clause::PartitionWriteGuard::enter(table.id, allowed.clone())
            })
        })
        .transpose()?;
    // Take ownership of `source` separately so the rest of `stmt`
    // (table name, columns, conflict flags) stays available to the
    // per-chunk dispatch helper below.
    if txn.isolation == IsolationLevel::Serializable {
        acquire_serializable_select_table_locks(
            db,
            session,
            txn,
            &Statement::Insert(stmt.clone()),
        )?;
    }
    let source = std::mem::replace(&mut stmt.source, InsertSource::Values(Vec::new()));
    match source {
        InsertSource::Values(mut rows) => {
            for row in &mut rows {
                for expr in row {
                    if super::prepared_dml::expr_contains_subquery(expr) {
                        super::dml::materialize_subqueries(db, txn, expr)?;
                    }
                }
            }
            let _rewrite_charge = bind_insert_default_inputs(
                db,
                &stmt.table,
                &mut stmt.columns,
                &mut rows,
                stmt.insert_alias.as_mut(),
            )?;
            let mut rows = eval_insert_value_rows(db, &stmt.table, stmt.columns.as_deref(), rows)?;
            coerce_legacy_timestamp_nulls(db, &stmt.table, stmt.columns.as_deref(), &mut rows)?;
            if rows.len() > 1 && !stmt.ignore {
                coerce_ignorable_insert_nulls(
                    db,
                    &stmt.table,
                    stmt.columns.as_deref(),
                    &mut rows,
                    stmt.ignore,
                )?;
            }
            let records = rows.len() as u64;
            let ctx = InsertChunkCtx::compute(db, session, &stmt);
            let resp = dispatch_insert_chunk(db, session, txn, &stmt, &ctx, rows, registry)?;
            finalize_insert_info(records, false);
            Ok(resp)
        }
        InsertSource::Query(select) => {
            let table = db.table(&stmt.table)?.clone();
            if let Some(column) = insert_targets_generated(&table, stmt.columns.as_deref())? {
                return Err(generated_column_assignment_error(&table, column));
            }
            // For INSERT … SELECT the PARTITION clause similarly enforces
            // the routed-partition constraint. The per-chunk path below
            // catches each chunk before dispatch.
            execute_insert_from_select_stream(
                db,
                session,
                txn,
                &stmt,
                select,
                registry,
                partition_filter,
            )
        }
    }
}

/// Borrowed-AST variant of [`execute_insert`] for the prepared-DML fast
/// path: a plain `INSERT … VALUES` executes without cloning the cached
/// statement. The owned path only uses ownership to move literal bytes
/// out of the AST (`Expr::Literal` / `Expr::BoundValue` fast paths in
/// `eval_insert_value_rows`); a prepared insert's rows are placeholders
/// that are re-evaluated per execute anyway, so borrowing costs nothing
/// there and the occasional literal falls back to a per-value clone —
/// still far cheaper than cloning the whole `Insert`. Prepared DML
/// compilation already excludes view checks, explicit partitions and VALUES
/// subqueries. INSERT … SELECT borrows the target and clones its plan input.
pub(super) fn execute_insert_borrowed(
    db: &Arc<Database>,
    session: &mut SessionContext,
    txn: TxnView,
    stmt: &Insert,
    parameter_insert: Option<&crate::engine::api::PreparedParameterInsert>,
    registry: &SessionRegistry,
) -> Result<QueryResponse, QueryError> {
    let _dml_expression_guard = crate::engine::expr::DmlExpressionGuard::new();
    let _ignore_coercion = crate::storage::DmlIgnoreCoercionGuard::new(stmt.ignore);
    // The compiled target and its trigger eligibility have been revalidated
    // under statement MDL. Multi-row non-strict NULL repair still needs the
    // ordinary column-aware evaluator.
    if let (Some(columns), InsertSource::Values(rows)) = (&stmt.columns, &stmt.source) {
        if let Some((before, after)) = insert_default_inputs(db, &stmt.table, columns, rows)? {
            let _rewrite_charge = insert_default_input_charge(rows, &before, &after, Some(stmt))?;
            let mut bound = stmt.clone();
            let InsertSource::Values(rows) = &mut bound.source else {
                unreachable!()
            };
            apply_insert_default_inputs(
                &mut bound.columns,
                rows,
                before,
                after,
                bound.insert_alias.as_mut(),
            );
            return execute_insert_borrowed(db, session, txn, &bound, None, registry);
        }
    }
    if let Some(binding) =
        parameter_insert.filter(|binding| binding.row_count == 1 || insert_strict_mode())
    {
        return execute_parameter_insert(db, txn, stmt, binding);
    }
    match &stmt.source {
        InsertSource::Values(expr_rows) => {
            let mut rows = eval_insert_value_rows_borrowed(
                db,
                &stmt.table,
                stmt.columns.as_deref(),
                expr_rows,
            )?;
            coerce_legacy_timestamp_nulls(db, &stmt.table, stmt.columns.as_deref(), &mut rows)?;
            if rows.len() > 1 && !stmt.ignore {
                coerce_ignorable_insert_nulls(
                    db,
                    &stmt.table,
                    stmt.columns.as_deref(),
                    &mut rows,
                    stmt.ignore,
                )?;
            }
            let records = rows.len() as u64;
            let ctx = InsertChunkCtx::compute(db, session, stmt);
            let resp = dispatch_insert_chunk(db, session, txn, stmt, &ctx, rows, registry)?;
            finalize_insert_info(records, false);
            Ok(resp)
        }
        // P4 — prepared INSERT…SELECT streams through the borrowed cached
        // `Insert`, cloning only the source query (which the executor
        // must own to plan/rewrite) instead of deep-cloning the whole `Insert`
        // wrapper on every execute.
        InsertSource::Query(select) => {
            let table = db.table(&stmt.table)?;
            if let Some(column) = insert_targets_generated(&table, stmt.columns.as_deref())? {
                return Err(generated_column_assignment_error(&table, column));
            }
            execute_insert_from_select_stream(
                db,
                session,
                txn,
                stmt,
                select.clone(),
                registry,
                None,
            )
        }
    }
}

/// Pin the positional mapping of direct parameters to a complete heap row.
/// Special column conversions and partial/defaulted rows use the canonical
/// VALUES evaluator. Storage still performs coercion, locking and constraints.
pub(super) fn compile_parameter_insert(
    table: &TableSchema,
    stmt: &Insert,
) -> Option<crate::engine::api::PreparedParameterInsert> {
    let InsertSource::Values(rows) = &stmt.source else {
        return None;
    };
    if rows.is_empty() || stmt.returning.is_some() || table.columns.is_empty() {
        return None;
    }
    let width = table.columns.len();
    let indexes = insert_column_indexes(table, stmt.columns.as_deref()).ok()?;
    if indexes.len() != width || !indexes.iter().copied().eq(0..width) {
        return None;
    }
    if table.columns.iter().any(|column| {
        column.state == crate::storage::ColumnState::Dropped
            || column.generated_expr.is_some()
            || column.auto_increment
            || (!column.nullable && matches!(column.data_type, DataTypeKind::Timestamp { .. }))
            || matches!(
                column.data_type,
                DataTypeKind::Binary { .. }
                    | DataTypeKind::VarBinary { .. }
                    | DataTypeKind::Blob { .. }
            )
    }) {
        return None;
    }
    if rows.iter().any(|row| row.len() != width)
        || !rows
            .iter()
            .flatten()
            .enumerate()
            .all(|(pos, expr)| matches!(expr, Expr::Placeholder(index) if *index == pos))
    {
        return None;
    }
    Some(crate::engine::api::PreparedParameterInsert {
        row_width: width,
        row_count: rows.len(),
    })
}

fn execute_parameter_insert(
    db: &Database,
    txn: TxnView,
    stmt: &Insert,
    binding: &crate::engine::api::PreparedParameterInsert,
) -> Result<QueryResponse, QueryError> {
    let rows = crate::engine::params::with_current_params(|params, _| {
        let params = params.unwrap_or_default();
        let mut rows = Vec::with_capacity(binding.row_count);
        for row in 0..binding.row_count {
            crate::engine::cancel::check_cancelled()?;
            let from = row * binding.row_width;
            let values = params.get(from..from + binding.row_width).ok_or_else(|| {
                error(
                    crate::error::catalog::ER_WRONG_ARGUMENTS,
                    "parameter is not bound",
                )
            })?;
            rows.push(values.to_vec());
        }
        Ok::<_, QueryError>(rows)
    })?;
    let _ignore_coercion = crate::storage::DmlIgnoreCoercionGuard::new(false);
    let inserted = db.insert_rows_detailed(txn, &stmt.table, rows)?;
    crate::engine::api::set_statement_insert_id(inserted.first_insert_id);
    if inserted.first_insert_id == 0 {
        crate::engine::api::set_statement_ok_insert_id(inserted.last_copied_insert_id);
    }
    finalize_insert_info(binding.row_count as u64, false);
    Ok(QueryResponse::OkAffected {
        affected_rows: inserted.row_ids.len() as u64,
    })
}

/// Apply a single (possibly partial) batch of rows through the same
/// trigger / conflict / fast paths the original `execute_insert`
/// used. Each call is independent: view-check, trigger dispatch and
/// conflict handling all run per chunk.
/// Per-statement INSERT dispatch context, computed once and reused across
/// every chunk of an INSERT…SELECT. The trigger-routing decision and the
/// AUTO_INCREMENT-fast-path eligibility are stable for the statement's whole
/// lifetime (they depend only on the catalog, the statement, and the session's
/// autocommit state — none of which change between chunks), so resolving them
/// once avoids repeating the catalog-lock lookups per 4096-row chunk.
struct InsertChunkCtx {
    needs_trigger_path: bool,
    autoinc_fast: bool,
}

impl InsertChunkCtx {
    fn compute(db: &Arc<Database>, session: &SessionContext, stmt: &Insert) -> Self {
        // REPLACE deletes the conflicting row before inserting, so it must fire
        // DELETE triggers; ON DUPLICATE KEY UPDATE takes the UPDATE branch on
        // conflict, so it must fire UPDATE triggers. Otherwise a table with
        // only a DELETE / UPDATE trigger would silently skip it on REPLACE /
        // ODKU.
        let needs_trigger_path = table_has_insert_triggers(db, &stmt.table)
            || (stmt.replace && table_has_delete_triggers(db, &stmt.table))
            || (stmt.on_duplicate_key_update.is_some()
                && table_has_update_triggers(db, &stmt.table));
        // Only consulted on the plain path (no triggers / conflict modifiers);
        // resolving it here keeps the per-chunk dispatch branch-free.
        let autoinc_fast = can_use_autoinc_fast_insert(db, session, stmt);
        Self {
            needs_trigger_path,
            autoinc_fast,
        }
    }
}

fn dispatch_insert_chunk(
    db: &Arc<Database>,
    session: &mut SessionContext,
    txn: TxnView,
    stmt: &Insert,
    ctx: &InsertChunkCtx,
    mut rows: Vec<Vec<Value>>,
    registry: &SessionRegistry,
) -> Result<QueryResponse, QueryError> {
    let _ignore_coercion = crate::storage::DmlIgnoreCoercionGuard::new(stmt.ignore);
    // INSERT SELECT has already evaluated its source values. Resolve omitted
    // sequence defaults before any check consumes an image of the new row.
    if !rows.is_empty() {
        if let Some(columns) = stmt.columns.as_deref() {
            if let Some((before, after)) = insert_default_inputs(db, &stmt.table, columns, &[])? {
                let _rewrite_charge =
                    insert_default_input_charge(&rows, &before, &after, Some(stmt))?;
                let mut bound = stmt.clone();
                let mut expressions = rows
                    .into_iter()
                    .map(|row| row.into_iter().map(Expr::BoundValue).collect())
                    .collect::<Vec<Vec<Expr>>>();
                apply_insert_default_inputs(
                    &mut bound.columns,
                    &mut expressions,
                    before,
                    after,
                    bound.insert_alias.as_mut(),
                );
                let values = eval_insert_value_rows(
                    db,
                    &bound.table,
                    bound.columns.as_deref(),
                    expressions,
                )?;
                let bound_ctx = InsertChunkCtx::compute(db, session, &bound);
                return dispatch_insert_chunk(
                    db, session, txn, &bound, &bound_ctx, values, registry,
                );
            }
        }
    }
    if let Some(predicate) = stmt
        .view_check_predicate
        .as_ref()
        .filter(|_| !ctx.needs_trigger_path)
    {
        if stmt.ignore {
            let mut accepted = Vec::with_capacity(rows.len());
            for row in rows {
                match validate_insert_view_check(
                    db,
                    txn,
                    &stmt.table,
                    stmt.columns.as_deref(),
                    std::slice::from_ref(&row),
                    predicate,
                ) {
                    Ok(()) => accepted.push(row),
                    Err(err) if err.is(crate::error::catalog::ER_VIEW_CHECK_FAILED) => {
                        record_ignore_warning(db, &err);
                    }
                    Err(err) => return Err(err),
                }
            }
            rows = accepted;
        } else {
            validate_insert_view_check(
                db,
                txn,
                &stmt.table,
                stmt.columns.as_deref(),
                &rows,
                predicate,
            )?;
        }
    }
    if ctx.needs_trigger_path {
        return execute_insert_rows_with_triggers(
            db,
            session,
            txn,
            &stmt.table,
            stmt.columns.as_deref(),
            rows,
            stmt.ignore,
            stmt.replace,
            stmt.on_duplicate_key_update.as_deref(),
            stmt.insert_alias.as_ref(),
            stmt.view_check_predicate.as_ref(),
            stmt.view_replace_predicate.as_ref(),
            stmt.returning.as_ref(),
            stmt.target_alias.as_deref(),
            registry,
        );
    }
    if stmt.ignore || stmt.replace || stmt.on_duplicate_key_update.is_some() {
        return execute_insert_with_conflict(
            db,
            txn,
            &stmt.table,
            stmt.columns.as_deref(),
            rows,
            stmt.ignore,
            stmt.replace,
            stmt.on_duplicate_key_update.as_deref(),
            stmt.insert_alias.as_ref(),
            stmt.view_check_predicate.as_ref(),
            stmt.view_replace_predicate.as_ref(),
            stmt.returning.as_ref(),
            stmt.target_alias.as_deref(),
        );
    }
    execute_insert_values(
        db,
        txn,
        &stmt.table,
        stmt.columns.as_deref(),
        rows,
        ctx.autoinc_fast,
        stmt.returning.as_ref(),
        stmt.target_alias.as_deref(),
    )
}

/// Decide whether the plain INSERT chunk can route through the
/// AUTO_INCREMENT-only fast path (skip redundant in-batch dedup and row
/// locks, while retaining unique-key locks and storage conflict checks). Returning `true` only when
/// EVERY following condition holds is what keeps the safety argument
/// in [`Database::insert_rows_autoinc_fast_detailed`] intact.
fn can_use_autoinc_fast_insert(
    db: &Arc<Database>,
    session: &SessionContext,
    stmt: &Insert,
) -> bool {
    // The fast path is autocommit-only: the row locks we skip are
    // the same machinery that gives a *multi-
    // statement* txn its in-txn UPDATE/DELETE safety. With autocommit
    // the txn ends right after the INSERT, so the skipped state is
    // never observed. `current_txn` is intentionally NOT in this guard
    // — `execute_dml_in_transaction_with_session` opens the txn for
    // this statement before calling us, so it's always Some here; the
    // autocommit + !explicit_txn pair is the actual contract.
    if !session.autocommit || session.explicit_txn {
        return false;
    }
    // Conflict modifiers carry their own row-level reconciliation paths.
    if stmt.ignore || stmt.replace || stmt.on_duplicate_key_update.is_some() {
        return false;
    }
    // PARTITION (...) routes through the partition-aware insert path
    // which has its own lock structure — keep the slow path for now.
    if !stmt.partitions.is_empty() {
        return false;
    }
    let Ok(table) = db.table(&stmt.table) else {
        return false;
    };
    if table.is_partitioned() {
        return false;
    }
    // FK child-side checks acquire parent locks per row — skipping
    // the row lock here breaks the conflict-detection symmetry on
    // the parent side. Bail.
    if !table.foreign_keys.is_empty() {
        return false;
    }
    // The fast path's "no in-batch dedup needed" argument rests on
    // the AUTO_INCREMENT reservation handing out a strictly-
    // monotonic range. Without an AUTO_INCREMENT column the rows
    // carry user values that may collide.
    let Some(autoinc_idx) = table.auto_increment_column_index() else {
        return false;
    };
    // Every unique index must be over exactly the AUTO_INCREMENT
    // column (one and only one column). A composite or
    // non-AUTOINC-covering unique index could still have a collision
    // from user-supplied values in the non-AUTOINC parts.
    let autoinc_name = &table.columns[autoinc_idx].name;
    for index in &table.indexes {
        if !index.enforces_uniqueness() {
            continue;
        }
        let only_autoinc =
            index.columns.len() == 1 && index.columns[0].eq_ignore_ascii_case(autoinc_name);
        if !only_autoinc {
            return false;
        }
    }
    // The INSERT statement must NOT mention the AUTO_INCREMENT
    // column in its column list — otherwise the per-row value may
    // be a user-supplied literal and lose the reservation's
    // uniqueness guarantee. We only allow the explicit
    // `INSERT INTO t (col_a, col_b) VALUES …` shape that omits the
    // AUTO_INCREMENT column. Without a column list (`INSERT INTO t
    // VALUES …`) every column including the AUTO_INCREMENT one is
    // positionally supplied — bail.
    let Some(columns) = stmt.columns.as_deref() else {
        return false;
    };
    if columns.iter().any(|c| c.eq_ignore_ascii_case(autoinc_name)) {
        return false;
    }
    true
}

#[derive(Default)]
struct InsertSelectSourceBindings {
    expressions: Vec<Expr>,
    slots: Vec<InsertSelectSourceSlot>,
    extra_columns: usize,
}

enum InsertSelectSourceSlot {
    FromStart(usize),
    FromEnd(usize),
    Extra(usize),
}

/// Carry SELECT-source values separately from the target row. In particular,
/// a source reference need not occur in the INSERT projection and must retain
/// its original type before target-column coercion.
fn insert_select_source_bindings(
    db: &Arc<Database>,
    stmt: &Insert,
    query: &mut crate::parser::QueryExpr,
) -> Result<InsertSelectSourceBindings, QueryError> {
    use crate::parser::visit::{visit_expr, AstVisitor};
    let Some(updates) = &stmt.on_duplicate_key_update else {
        return Ok(InsertSelectSourceBindings::default());
    };
    let table = db.table(&stmt.table)?;
    struct Collect<'a> {
        table: &'a TableSchema,
        target_alias: Option<&'a str>,
        found: Vec<Expr>,
        depth: usize,
    }
    impl AstVisitor for Collect<'_> {
        fn walk_expr_children(&self, expr: &Expr) -> bool {
            !matches!(expr, Expr::Function { name, .. } if name.eq_ignore_ascii_case("VALUES") || name.eq_ignore_ascii_case("DEFAULT"))
        }
        fn enter_select(&mut self, _: &Select) {
            self.depth += 1;
        }
        fn exit_select(&mut self, _: &Select) {
            self.depth -= 1;
        }
        fn enter_expr(&mut self, expr: &Expr) {
            if self.depth != 0 {
                return;
            }
            let source = match expr {
                Expr::Identifier(name) => self.table.column_index(name).is_err(),
                Expr::CompoundIdentifier(parts) if parts.len() >= 2 => {
                    let qualifier = &parts[parts.len() - 2];
                    !qualifier.eq_ignore_ascii_case(&self.table.name)
                        && !self
                            .target_alias
                            .is_some_and(|alias| alias.eq_ignore_ascii_case(qualifier))
                }
                _ => false,
            };
            if source && !self.found.contains(expr) {
                self.found.push(expr.clone());
            }
        }
    }
    let mut collect = Collect {
        table: &table,
        target_alias: stmt.target_alias.as_deref(),
        found: Vec::new(),
        depth: 0,
    };
    for assignment in updates {
        visit_expr(&mut collect, &assignment.value);
    }
    // A set query exposes only its output names. Never append a column to
    // set branches: it would change DISTINCT/INTERSECT/EXCEPT semantics.
    let projection = &query
        .leftmost_select()
        .expect("query has a SELECT leaf")
        .projection;
    let mut extra_projection = Vec::new();
    let mut result = InsertSelectSourceBindings::default();
    for source in collect.found {
        let projected = projection.iter().position(|item| match item {
            SelectItem::Expr { expr, alias } => expr == &source
                || matches!(&source, Expr::Identifier(name) if alias.as_ref().is_some_and(|a| a.eq_ignore_ascii_case(name))),
            _ => false,
        });
        let explicit = |item: &SelectItem| matches!(item, SelectItem::Expr { .. });
        let slot = if let Some(index) = projected {
            // Reuse the actual projected value, especially RAND/UUID and other
            // volatile aliases. Evaluating the expression a second time would
            // make ODKU observe a different row from the INSERT candidate.
            if projection[..index].iter().all(explicit) {
                InsertSelectSourceSlot::FromStart(index)
            } else if projection[index + 1..].iter().all(explicit) {
                InsertSelectSourceSlot::FromEnd(projection.len() - index)
            } else {
                return Err(error(
                    crate::error::catalog::ER_NOT_SUPPORTED_YET,
                    "ODKU aliases between multiple wildcard projections are not supported",
                ));
            }
        } else {
            let select = query.as_select().ok_or_else(|| error(
                crate::error::catalog::ER_NOT_SUPPORTED_YET,
                "ON DUPLICATE KEY UPDATE source columns outside a set query projection are not supported",
            ))?;
            if select.distinct
                || (!select.group_by.is_empty() && !select.group_by.contains(&source))
            {
                return Err(error(crate::error::catalog::ER_NOT_SUPPORTED_YET,
                    "ON DUPLICATE KEY UPDATE source columns outside a DISTINCT/GROUP BY projection are not supported"));
            }
            extra_projection.push(SelectItem::Expr {
                expr: source.clone(),
                alias: None,
            });
            let slot = InsertSelectSourceSlot::Extra(result.extra_columns);
            result.extra_columns += 1;
            slot
        };
        result.expressions.push(source);
        result.slots.push(slot);
    }
    if !extra_projection.is_empty() {
        query
            .as_select_mut()
            .expect("extra columns require a SELECT")
            .projection
            .extend(extra_projection);
    }
    Ok(result)
}

fn bind_insert_select_source(stmt: &Insert, bindings: &[Expr], values: &[Value]) -> Insert {
    use crate::parser::visit::{visit_expr_mut, AstVisitorMut};
    struct Bind<'a> {
        bindings: &'a [Expr],
        values: &'a [Value],
        depth: usize,
    }
    impl AstVisitorMut for Bind<'_> {
        fn enter_select(&mut self, _: &mut Select) {
            self.depth += 1;
        }
        fn exit_select(&mut self, _: &mut Select) {
            self.depth -= 1;
        }
        fn enter_expr(&mut self, expr: &mut Expr) {
            if self.depth != 0 {
                return;
            }
            if let Some(index) = self.bindings.iter().position(|source| source == expr) {
                *expr = Expr::BoundValue(self.values[index].clone());
            }
        }
    }
    let mut row_stmt = stmt.clone();
    let mut bind = Bind {
        bindings,
        values,
        depth: 0,
    };
    if let Some(updates) = &mut row_stmt.on_duplicate_key_update {
        for assignment in updates {
            visit_expr_mut(&mut bind, &mut assignment.value);
        }
    }
    row_stmt
}

/// Bind string destinations once, before source descriptors are discarded.
fn insert_select_string_targets(
    db: &Database,
    stmt: &Insert,
) -> Result<Vec<(usize, bool, bool)>, QueryError> {
    let table = db.table(&stmt.table)?;
    let targets = insert_column_indexes(&table, stmt.columns.as_deref())?;
    Ok(targets
        .iter()
        .enumerate()
        .filter_map(|(position, &column)| {
            crate::engine::expr::assignment_consumes_string(&table.columns[column].data_type).then(
                || {
                    (
                        position,
                        matches!(
                            table.columns[column].data_type,
                            DataTypeKind::Binary { .. }
                                | DataTypeKind::VarBinary { .. }
                                | DataTypeKind::Blob { .. }
                                | DataTypeKind::Bit { .. }
                        ),
                        matches!(table.columns[column].data_type, DataTypeKind::Bit { .. }),
                    )
                },
            )
        })
        .collect())
}

struct InsertSelectStringSource {
    position: usize,
    charset: Option<&'static str>,
    temporal_fsp: Option<u8>,
    enum_source: Option<(Arc<TableSchema>, usize)>,
}

fn insert_select_string_sources(
    db: &Database,
    response: &QueryResponse,
    targets: &[(usize, bool, bool)],
    source_epoch: u64,
) -> Result<Vec<InsertSelectStringSource>, QueryError> {
    let columns: &[Column] = match response {
        QueryResponse::ResultSet(result) => &result.columns,
        QueryResponse::SharedResultSet(result) => &result.columns,
        QueryResponse::StreamingResultSet(result) => &result.columns,
        _ => &[],
    };
    let mut sources = Vec::new();
    let mut has_enum_source = false;
    for &(position, binary, bit) in targets {
        let Some(source) = columns.get(position) else {
            continue;
        };
        let enum_source = if bit
            && source.source.flags
                & (crate::mysql::protocol::ENUM_FLAG | crate::mysql::protocol::SET_FLAG)
                != 0
        {
            has_enum_source = true;
            let origin = &source.source;
            let table_name = if origin.schema.is_empty() {
                origin.org_table.clone()
            } else {
                format!("{}.{}", origin.schema, origin.org_table)
            };
            let schema = db.table(&table_name).map_err(|_| {
                error(
                    crate::error::catalog::ER_TABLE_DEF_CHANGED,
                    "ENUM/SET source definition changed during INSERT SELECT",
                )
            })?;
            let index = schema.column_index(&origin.org_name).map_err(|_| {
                error(
                    crate::error::catalog::ER_TABLE_DEF_CHANGED,
                    "ENUM/SET source column changed during INSERT SELECT",
                )
            })?;
            if !matches!(
                schema.columns[index].data_type,
                DataTypeKind::Enum { .. } | DataTypeKind::Set { .. }
            ) {
                return Err(error(
                    crate::error::catalog::ER_TABLE_DEF_CHANGED,
                    "ENUM/SET source type changed during INSERT SELECT",
                ));
            }
            Some((schema, index))
        } else {
            None
        };
        let temporal_fsp = matches!(
            source.column_type,
            ColumnType::Time | ColumnType::DateTime | ColumnType::Timestamp
        )
        .then_some(source.source.decimals.unwrap_or(0));
        if !binary && temporal_fsp.is_none() && enum_source.is_none() {
            continue;
        }
        let charset = binary.then(|| {
            source
                .source
                .collation_id
                .and_then(crate::charset::resolve_collation_id)
                .map_or_else(crate::engine::expr::connection_charset, |collation| {
                    collation.charset
                })
        });
        sources.push(InsertSelectStringSource {
            position,
            charset,
            temporal_fsp,
            enum_source,
        });
    }
    // The native member domain must belong to the source plan's catalog
    // generation. Refuse a concurrent DDL change before writing any chunk.
    if has_enum_source && db.catalog_publication_epoch() != source_epoch {
        return Err(error(
            crate::error::catalog::ER_TABLE_DEF_CHANGED,
            "ENUM/SET source definition changed during INSERT SELECT",
        ));
    }
    Ok(sources)
}

#[cfg(test)]
mod bit_source_binding_tests {
    use super::*;

    #[test]
    fn audit1108_bit_enum_source_rejects_a_changed_catalog_generation() {
        std::fs::create_dir_all("/tmp/mydb").unwrap();
        let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
        let engine = StorageQueryEngine::open_with_storage_config_without_background_workers(
            dir.path(),
            crate::engine::executor::tests::memory_test_storage_config(),
        )
        .unwrap();
        engine
            .execute("CREATE TABLE bit_epoch(e ENUM('a','b'))")
            .unwrap();
        engine.execute("INSERT INTO bit_epoch VALUES('b')").unwrap();
        let db = engine.database();
        let epoch = db.catalog_publication_epoch();
        let old = engine
            .execute("SELECT e FROM bit_epoch")
            .unwrap()
            .materialize()
            .unwrap();
        engine
            .execute("ALTER TABLE bit_epoch MODIFY e ENUM('b','a')")
            .unwrap();
        assert_eq!(
            insert_select_string_sources(db, &old, &[(0, true, true)], epoch)
                .err()
                .unwrap()
                .code(),
            1412
        );
        let epoch = db.catalog_publication_epoch();
        let fresh = engine
            .execute("SELECT e FROM bit_epoch")
            .unwrap()
            .materialize()
            .unwrap();
        let sources = insert_select_string_sources(db, &fresh, &[(0, true, true)], epoch).unwrap();
        let QueryResponse::ResultSet(mut result) = fresh else {
            panic!()
        };
        encode_insert_select_string_sources(&mut result.rows, &sources).unwrap();
        assert_eq!(result.rows, vec![vec![Value::UInt(1)]]);
    }
}

fn validate_insert_select_width(
    response: &QueryResponse,
    expected: usize,
) -> Result<(), QueryError> {
    let width = match response {
        QueryResponse::ResultSet(result) => result.columns.len(),
        QueryResponse::SharedResultSet(result) => result.columns.len(),
        QueryResponse::StreamingResultSet(result) => result.columns.len(),
        _ => 0,
    };
    if width != expected {
        return Err(error(
            crate::error::catalog::ER_WRONG_VALUE_COUNT_ON_ROW,
            "column count does not match value count",
        ));
    }
    Ok(())
}

fn encode_insert_select_string_sources(
    rows: &mut [Vec<Value>],
    sources: &[InsertSelectStringSource],
) -> Result<(), QueryError> {
    if sources.is_empty() {
        return Ok(());
    }
    for row in rows {
        for source in sources {
            if let Some(value) = row.get_mut(source.position) {
                let mut converted = std::mem::replace(value, Value::Null);
                if let Some((schema, index)) = &source.enum_source {
                    converted = crate::storage::enum_set_numeric_assignment(
                        converted,
                        &schema.columns[*index].data_type,
                    )?;
                }
                if let Some(fsp) = source.temporal_fsp {
                    converted = crate::engine::expr::temporal_string_value(converted, fsp)?;
                }
                if let Some(charset) = source.charset {
                    converted =
                        crate::engine::expr::encode_binary_assignment_value(converted, charset)?;
                }
                *value = converted;
            }
        }
    }
    Ok(())
}

/// Stream a query into the INSERT sink, materializing self-referencing
/// sources before the first write. Same-transaction writes are visible to
/// later reads, so an interleaved source could otherwise read its own output.
fn execute_insert_from_select_stream(
    db: &Arc<Database>,
    session: &mut SessionContext,
    txn: TxnView,
    stmt: &Insert,
    mut select: crate::parser::QueryExpr,
    registry: &SessionRegistry,
    partition_filter: Option<Vec<u64>>,
) -> Result<QueryResponse, QueryError> {
    let target = db.table(&stmt.table)?;
    let target_width = insert_column_indexes(&target, stmt.columns.as_deref())?.len();
    let source_bindings = insert_select_source_bindings(db, stmt, &mut select)?;
    let string_targets = insert_select_string_targets(db, stmt)?;
    let mut total_affected: u64 = 0;
    let mut total_records: u64 = 0;
    let mut returning_columns = None;
    let mut returning_rows = Vec::new();
    // Resolve the trigger-routing / autoinc-fast decision once for the whole
    // statement instead of per chunk (P6): both are stable across chunks.
    let ctx = InsertChunkCtx::compute(db, session, stmt);
    // P1 — let a param-carrying source (prepared / auto-parameterised
    // INSERT…SELECT) stream instead of being forced eager. The chunk loop
    // below consumes rows incrementally and the streaming scan worker
    // re-installs the snapshotted params, so streaming is param-safe here.
    let _param_stream_guard = crate::engine::params::StreamingParamSourceGuard::enter();

    // P2 — attempt the parallel-insert fast path for shapes proved safe by
    // `insert_select_parallel_gate`: no autoinc, no triggers, no conflict
    // modifiers, no FK, non-partitioned, no view check, no RETURNING, and the
    // source doesn't reference the target table. When admitted, chunks are
    // dispatched to a worker pool that shares the same `TxnView` and calls
    // `Database::insert_rows` directly (chunk-internal atomicity is
    // unchanged). Everything else routes through the serial sink below,
    // preserving the existing semantics.
    if let Some(parallel_degree) = insert_select_parallel_gate(db, session, stmt, &select, &ctx) {
        let (affected, records) = execute_insert_from_select_parallel(
            db,
            session,
            txn,
            &stmt.table,
            partition_filter.as_deref(),
            select,
            registry,
            parallel_degree,
            &string_targets,
            target_width,
        )?;
        total_affected = affected;
        total_records = records;
    } else {
        // Reading from the target table must complete before the first write.
        // Same-transaction rows are visible by design, so interleaving a live
        // scan with inserts is a Halloween hazard when a heap grows or an
        // index splits. Materialize only this semantic dependency shape; all
        // other INSERT ... SELECT statements retain bounded streaming.
        let source_references_target = source_references_target(&select, &stmt.table);
        let source_epoch = db.catalog_publication_epoch();
        let source_response =
            super::dispatch::execute_set_operation_branch_response(db, txn, select, registry)?;
        validate_insert_select_width(
            &source_response,
            target_width + source_bindings.extra_columns,
        )?;
        let source_response = if source_references_target {
            source_response.materialize()?
        } else {
            source_response
        };
        let string_sources =
            insert_select_string_sources(db, &source_response, &string_targets, source_epoch)?;
        crate::engine::executor::select::drive_response_chunks(
            source_response,
            INSERT_SELECT_CHUNK_ROWS,
            |mut chunk_rows| {
                encode_insert_select_string_sources(&mut chunk_rows, &string_sources)?;
                if !crate::engine::expr::strict_dml_expression() {
                    crate::engine::api::retain_statement_warnings(|warning| {
                        !(warning.is(crate::error::catalog::ER_TRUNCATED_WRONG_VALUE)
                            && (warning
                                .message()
                                .starts_with("Truncated incorrect DOUBLE value:")
                                || warning
                                    .message()
                                    .starts_with("Truncated incorrect INTEGER value:")))
                    });
                }
                crate::engine::expr::reject_strict_dml_numeric_warnings()?;
                if !source_bindings.expressions.is_empty() {
                    for mut row in chunk_rows {
                        let width = row
                            .len()
                            .checked_sub(source_bindings.extra_columns)
                            .ok_or_else(|| {
                                error(
                                    crate::error::catalog::ER_WRONG_VALUE_COUNT_ON_ROW,
                                    "invalid INSERT SELECT source width",
                                )
                            })?;
                        let source_values: Vec<_> = source_bindings
                            .slots
                            .iter()
                            .map(|slot| {
                                let index = match *slot {
                                    InsertSelectSourceSlot::FromStart(index) => index,
                                    InsertSelectSourceSlot::FromEnd(distance) => width - distance,
                                    InsertSelectSourceSlot::Extra(index) => width + index,
                                };
                                row[index].clone()
                            })
                            .collect();
                        let row_stmt = bind_insert_select_source(
                            stmt,
                            &source_bindings.expressions,
                            &source_values,
                        );
                        row.truncate(width);
                        let mut rows = vec![row];
                        total_records += 1;
                        coerce_legacy_timestamp_nulls(
                            db,
                            &stmt.table,
                            stmt.columns.as_deref(),
                            &mut rows,
                        )?;
                        coerce_ignorable_insert_nulls(
                            db,
                            &stmt.table,
                            stmt.columns.as_deref(),
                            &mut rows,
                            stmt.ignore,
                        )?;
                        match dispatch_insert_chunk(
                            db, session, txn, &row_stmt, &ctx, rows, registry,
                        )? {
                            QueryResponse::OkAffected { affected_rows } => {
                                total_affected += affected_rows
                            }
                            QueryResponse::ResultSet(mut result) if stmt.returning.is_some() => {
                                total_affected += result.rows.len() as u64;
                                if returning_columns.is_none() {
                                    returning_columns = Some(result.columns);
                                }
                                returning_rows.append(&mut result.rows);
                            }
                            _ => {
                                return Err(error(
                                    crate::error::catalog::ER_NOT_SUPPORTED_YET,
                                    "unexpected INSERT SELECT response",
                                ))
                            }
                        }
                    }
                    return Ok(());
                }
                coerce_legacy_timestamp_nulls(
                    db,
                    &stmt.table,
                    stmt.columns.as_deref(),
                    &mut chunk_rows,
                )?;
                coerce_ignorable_insert_nulls(
                    db,
                    &stmt.table,
                    stmt.columns.as_deref(),
                    &mut chunk_rows,
                    stmt.ignore,
                )?;
                total_records = total_records.saturating_add(chunk_rows.len() as u64);
                let response =
                    dispatch_insert_chunk(db, session, txn, stmt, &ctx, chunk_rows, registry)?;
                match response {
                    QueryResponse::OkAffected { affected_rows } => {
                        total_affected = total_affected.saturating_add(affected_rows);
                        Ok(())
                    }
                    QueryResponse::ResultSet(mut result) if stmt.returning.is_some() => {
                        total_affected = total_affected.saturating_add(result.rows.len() as u64);
                        if returning_columns.is_none() {
                            returning_columns = Some(result.columns);
                        }
                        returning_rows.append(&mut result.rows);
                        Ok(())
                    }
                    // dispatch_insert_chunk only emits OkAffected today,
                    // but guard against future changes by surfacing the
                    // mismatch as a clear error rather than silently
                    // dropping the chunk's contribution.
                    _ => Err(error(
                        crate::error::catalog::ER_NOT_SUPPORTED_YET,
                        "INSERT SELECT chunk produced an unexpected response shape",
                    )),
                }
            },
        )?;
    }
    // first_insert_id is propagated through the thread-local set by
    // each chunk's `execute_insert_values` / `execute_insert_with_conflict`
    // — `set_statement_insert_id` keeps the *first* non-zero value,
    // matching MySQL's LAST_INSERT_ID() semantics for a multi-chunk
    // INSERT…SELECT.
    finalize_insert_info(total_records, true);
    if let Some(columns) = returning_columns {
        Ok(QueryResponse::ResultSet(ResultSet {
            columns,
            rows: returning_rows,
        }))
    } else if stmt.returning.is_some() {
        Ok(super::returning::ReturningCollector::new(
            stmt.returning.as_ref(),
            &target,
            super::returning::DefaultImage::New,
            stmt.target_alias.as_deref(),
        )?
        .finish(QueryResponse::OkAffected {
            affected_rows: total_affected,
        }))
    } else {
        Ok(QueryResponse::OkAffected {
            affected_rows: total_affected,
        })
    }
}

/// P2 admission gate: decide whether an INSERT…SELECT can dispatch chunks to
/// a worker pool instead of the serial sink. Every listed condition removes a
/// dependency on per-chunk ordering, side-effect visibility, or the calling
/// thread's local state, so parallel dispatch is provably equivalent to the
/// serial path for the shapes that pass. Returns the parallel degree to use,
/// or `None` for shapes that must stay serial. Any doubt keeps the shape on
/// the serial path — expanding coverage is cheap; a wrong parallel admission
/// is a correctness bug.
///
/// `WB_INSERT_SELECT_PARALLEL=0` is a global kill-switch and differential
/// oracle. `WB_INSERT_SELECT_PARALLEL_MIN_DEGREE=<N>` overrides the default
/// derived from `WB_PARALLEL_DEGREE`.
fn insert_select_parallel_gate(
    db: &Arc<Database>,
    session: &SessionContext,
    stmt: &Insert,
    select: &crate::parser::QueryExpr,
    ctx: &InsertChunkCtx,
) -> Option<usize> {
    // Non-strict INSERT ... SELECT repairs explicit NULLs and emits
    // connection-local warnings in the serial sink.
    if !insert_strict_mode() || !crate::engine::expr::session_explicit_defaults_for_timestamp() {
        return None;
    }
    if crate::util::env::var("WB_INSERT_SELECT_PARALLEL")
        .map(|v| v == "0")
        .unwrap_or(false)
    {
        return None;
    }
    // Any per-row side-effect / trigger / conflict logic falls back — the
    // worker path calls `insert_rows` directly.
    if super::tx::query_has_locking_read(select) {
        return None;
    }
    if ctx.needs_trigger_path {
        return None;
    }
    if stmt.ignore || stmt.replace || stmt.on_duplicate_key_update.is_some() {
        return None;
    }
    if stmt.view_check_predicate.is_some() {
        return None;
    }
    if stmt.returning.is_some() {
        return None;
    }
    if !stmt.partitions.is_empty() {
        return None;
    }
    if stmt.insert_alias.is_some() {
        return None;
    }
    // Explicit txn: the caller expects a single sequence of writes on this
    // txn — reserved for a future round after the concurrency semantics of
    // multiple worker threads sharing an interactive txn are audited.
    if session.explicit_txn || !session.autocommit {
        return None;
    }
    // Column list requires per-row scatter into full-width slots + default
    // fill. `Database::insert_rows` doesn't do that, so restrict to the
    // no-column-list shape where the SELECT already provides every column
    // positionally.
    if stmt.columns.is_some() {
        return None;
    }
    // Non-strict sql_mode coercion (out-of-range → saturate + warning,
    // string truncation → downgrade + warning) is executed by
    // `execute_insert_values`, not by the low-level `insert_rows` used by the
    // worker path — so the parallel path is only sound in strict mode.
    if !insert_strict_mode() {
        return None;
    }
    let Ok(table) = db.table(&stmt.table) else {
        return None;
    };
    // Transaction-owned unique-key locks are reentrant across these workers.
    // A unique precheck and publication must therefore remain ordered.
    if table
        .indexes
        .iter()
        .any(|index| index.enforces_uniqueness())
        || table
            .columns
            .iter()
            .any(|column| column.invisible || column.state != crate::storage::ColumnState::Public)
    {
        return None;
    }
    if table.is_partitioned() {
        return None;
    }
    if !table.foreign_keys.is_empty() {
        return None;
    }
    if table.auto_increment_column_index().is_some() {
        return None;
    }
    // Generated columns are populated by `materialize_generated_columns_for_insert`
    // in the serial path; `insert_rows` alone doesn't run that pass.
    if table.columns.iter().any(|c| c.generated_expr.is_some()) {
        return None;
    }
    // Any CHECK constraint validation runs in the serial validator path.
    if !table.check_constraints.is_empty() {
        return None;
    }
    // Binlog record ordering across chunks is important — punt while the
    // parallel path doesn't stamp a chunk sequence number.
    if crate::binlog::enabled() {
        return None;
    }
    // Source must NOT reference the target table (Halloween). This is a
    // strict "no reference" check — a self-INSERT is safe under the current
    // serial cursor invariants but not audited under concurrent workers.
    if source_references_target(select, &stmt.table) {
        return None;
    }
    // Ceiling on worker count. Default follows the general parallel-query
    // degree; WB_INSERT_SELECT_PARALLEL_MIN_DEGREE overrides if set.
    let base = crate::util::env::var("WB_PARALLEL_DEGREE")
        .ok()
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(2)
        .max(1);
    let cap = crate::util::env::var("WB_INSERT_SELECT_PARALLEL_MIN_DEGREE")
        .ok()
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(base)
        .max(2);
    Some(cap)
}

/// Case-insensitive comparison of a table reference (possibly qualified) to
/// the INSERT target. Both sides are lowercased and the target's bare name
/// is derived by stripping a leading `<db>.` prefix.
fn insert_table_matches(candidate: &str, target: &str) -> bool {
    let cand = candidate.to_ascii_lowercase();
    let tgt = target.to_ascii_lowercase();
    if cand == tgt {
        return true;
    }
    let cand_bare = cand
        .rsplit_once('.')
        .map(|(_, t)| t)
        .unwrap_or(cand.as_str());
    let tgt_bare = tgt.rsplit_once('.').map(|(_, t)| t).unwrap_or(tgt.as_str());
    cand_bare == tgt_bare
}

fn source_references_target(query: &crate::parser::QueryExpr, target: &str) -> bool {
    super::dispatch::collect_statement_table_uses(query)
        .iter()
        .any(|usage| insert_table_matches(&usage.table, target))
}

fn parallel_insert_worker_error(
    first_worker_error: &std::sync::Mutex<Option<QueryError>>,
) -> QueryError {
    first_worker_error
        .lock()
        .unwrap()
        .clone()
        .unwrap_or_else(|| {
            error(
                crate::error::catalog::ER_NOT_SUPPORTED_YET,
                "INSERT SELECT parallel workers terminated early",
            )
        })
}

#[cfg(test)]
thread_local! {
    static PANIC_AFTER_PARALLEL_INSERT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Parallel INSERT…SELECT chunk dispatcher. Consumes chunks from the streaming
/// source on the coordinator thread and hands them to a pool of insert workers
/// over an mpsc channel; each worker calls `Database::insert_rows` with the
/// shared `TxnView`. Aggregated affected / record counts come back over a
/// separate result channel so the coordinator can report totals with the same
/// semantics as the serial sink. The first worker error cancels the run.
fn execute_insert_from_select_parallel(
    db: &Arc<Database>,
    _session: &mut SessionContext,
    txn: TxnView,
    table_name: &str,
    _partition_filter: Option<&[u64]>,
    select: crate::parser::QueryExpr,
    registry: &SessionRegistry,
    degree: usize,
    string_targets: &[(usize, bool, bool)],
    target_width: usize,
) -> Result<(u64, u64), QueryError> {
    use crate::util::thread_spawn as thread;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::mpsc;
    let degree = degree.max(1);
    let (input_tx, input_rx) = mpsc::sync_channel::<Vec<Vec<Value>>>(degree * 2);
    let (result_tx, result_rx) = mpsc::channel::<Result<u64, QueryError>>();
    let input_rx = std::sync::Arc::new(std::sync::Mutex::new(input_rx));
    let stop = std::sync::Arc::new(AtomicBool::new(false));
    // Preserve the exact first storage error independently of the result
    // channel. In particular, if the last input receiver disappears between
    // the worker publishing 1062 and the coordinator retrying a full queue,
    // the caller must still receive 1062 rather than a synthetic 1235.
    let first_worker_error = std::sync::Arc::new(std::sync::Mutex::new(None::<QueryError>));
    let cancellation = crate::engine::cancel::CancellationSnapshot::capture();
    // `Database::insert_rows` performs schema coercion on the worker thread.
    // Carry the caller's owned expression/session snapshot into each worker
    // so TIMESTAMP conversion and sql_mode-sensitive coercion observe the
    // same session settings as the serial INSERT path.
    let warning_sink = crate::engine::api::current_statement_warning_sink();
    let session_info = crate::engine::expr::current_session_expr_info();
    #[cfg(test)]
    let panic_after_insert = PANIC_AFTER_PARALLEL_INSERT.with(|flag| flag.replace(false));
    let mut handles = Vec::with_capacity(degree);
    for _ in 0..degree {
        let db_w = db.clone();
        let table_owned = table_name.to_string();
        let input_rx = input_rx.clone();
        let result_tx = result_tx.clone();
        let warning_sink = warning_sink.clone();
        let session_info = session_info.clone();
        let stop = stop.clone();
        let first_worker_error = first_worker_error.clone();
        let cancellation = cancellation.clone();
        handles.push(thread::spawn(move || {
            let _cancel_scope = cancellation.enter();
            loop {
                if stop.load(Ordering::Acquire) {
                    break;
                }
                let chunk_opt = {
                    let rx = input_rx.lock().unwrap();
                    rx.recv().ok()
                };
                let Some(chunk) = chunk_opt else {
                    break;
                };
                // A peer may have failed while this worker was blocked in
                // recv. Discard queued work instead of extending a statement
                // that is already guaranteed to roll back.
                if stop.load(Ordering::Acquire) {
                    break;
                }
                let count = chunk.len() as u64;
                let inserted = crate::engine::cancel::check_cancelled().and_then(|()| {
                    crate::engine::expr::with_session_expr_info_option(&session_info, || {
                        if let Some(sink) = &warning_sink {
                            crate::engine::api::with_statement_warning_sink(sink.clone(), || {
                                db_w.insert_rows(txn, &table_owned, chunk)
                            })
                        } else {
                            db_w.insert_rows(txn, &table_owned, chunk)
                        }
                    })
                    .map(|_| ())
                });
                match inserted {
                    Ok(()) => {
                        #[cfg(test)]
                        assert!(
                            !panic_after_insert,
                            "injected parallel INSERT SELECT worker panic"
                        );
                        if result_tx.send(Ok(count)).is_err() {
                            break;
                        }
                    }
                    Err(e) => {
                        {
                            let mut first = first_worker_error.lock().unwrap();
                            if first.is_none() {
                                *first = Some(e.clone());
                            }
                        }
                        stop.store(true, Ordering::Release);
                        let _ = result_tx.send(Err(e));
                        break;
                    }
                }
            }
        }));
    }
    drop(result_tx);
    // Only workers may own an input receiver. Retaining this coordinator-side
    // Arc kept the bounded channel logically connected after every worker had
    // returned on 1062, so SyncSender::send parked forever on a full queue.
    drop(input_rx);

    let mut total_records: u64 = 0;
    let mut total_affected: u64 = 0;
    let mut coord_error: Option<QueryError> = None;
    let source_result = (|| {
        let source_epoch = db.catalog_publication_epoch();
        let response = match select {
            crate::parser::QueryExpr::Select(select) => execute_select(db, txn, *select, registry)?,
            query => {
                super::dispatch::execute_set_operation_branch_response(db, txn, query, registry)?
            }
        };
        validate_insert_select_width(&response, target_width)?;
        let string_sources =
            insert_select_string_sources(db, &response, string_targets, source_epoch)?;
        super::select::drive_response_chunks(
            response,
            INSERT_SELECT_CHUNK_ROWS,
            |mut chunk_rows| {
                encode_insert_select_string_sources(&mut chunk_rows, &string_sources)?;
                total_records = total_records.saturating_add(chunk_rows.len() as u64);
                let mut pending = chunk_rows;
                loop {
                    crate::engine::cancel::check_cancelled()?;
                    if stop.load(Ordering::Acquire) {
                        return Err(parallel_insert_worker_error(&first_worker_error));
                    }
                    match input_tx.try_send(pending) {
                        Ok(()) => {
                            // A fast-failing worker may already have published its
                            // result even though this enqueue succeeded. Consume
                            // every ready outcome so the source stops before it
                            // produces another full chunk.
                            loop {
                                match result_rx.try_recv() {
                                    Ok(Ok(n)) => {
                                        total_affected = total_affected.saturating_add(n);
                                    }
                                    Ok(Err(e)) => {
                                        stop.store(true, Ordering::Release);
                                        return Err(e);
                                    }
                                    Err(mpsc::TryRecvError::Empty) => return Ok(()),
                                    Err(mpsc::TryRecvError::Disconnected) => {
                                        stop.store(true, Ordering::Release);
                                        return Err(parallel_insert_worker_error(
                                            &first_worker_error,
                                        ));
                                    }
                                }
                            }
                        }
                        Err(mpsc::TrySendError::Full(chunk)) => {
                            pending = chunk;
                            // Do not park in SyncSender::send: while the queue is
                            // full, wait for either worker progress/error or a
                            // short cancellation polling interval.
                            match result_rx.recv_timeout(std::time::Duration::from_millis(10)) {
                                Ok(Ok(n)) => {
                                    total_affected = total_affected.saturating_add(n);
                                }
                                Ok(Err(e)) => {
                                    stop.store(true, Ordering::Release);
                                    return Err(e);
                                }
                                Err(mpsc::RecvTimeoutError::Timeout) => {}
                                Err(mpsc::RecvTimeoutError::Disconnected) => {
                                    stop.store(true, Ordering::Release);
                                    return Err(parallel_insert_worker_error(&first_worker_error));
                                }
                            }
                        }
                        Err(mpsc::TrySendError::Disconnected(_)) => {
                            stop.store(true, Ordering::Release);
                            return Err(parallel_insert_worker_error(&first_worker_error));
                        }
                    }
                }
            },
        )
    })();
    if let Err(e) = &source_result {
        coord_error.get_or_insert_with(|| e.clone());
        stop.store(true, Ordering::Release);
    }
    drop(input_tx);

    for outcome in result_rx.iter() {
        match outcome {
            Ok(n) => total_affected = total_affected.saturating_add(n),
            Err(e) => {
                if coord_error.is_none() {
                    coord_error = Some(e);
                }
            }
        }
    }
    for handle in handles {
        if handle.join().is_err() {
            coord_error.get_or_insert_with(|| {
                error(
                    crate::error::catalog::ER_INTERNAL_ERROR,
                    "parallel INSERT SELECT worker panicked",
                )
            });
        }
    }
    if let Some(e) = coord_error {
        return Err(e);
    }
    Ok((total_affected, total_records))
}

fn validate_insert_view_check(
    db: &Arc<Database>,
    txn: TxnView,
    table_name: &str,
    columns: Option<&[String]>,
    rows: &[Vec<Value>],
    predicate: &Expr,
) -> Result<(), QueryError> {
    let table = db.table(table_name)?.clone();
    let column_indexes = insert_column_indexes(&table, columns)?;
    for row in rows {
        crate::engine::cancel::check_cancelled()?;
        if row.len() != column_indexes.len() {
            return Err(error(
                crate::error::catalog::ER_WRONG_VALUE_COUNT_ON_ROW,
                "column count does not match value count",
            ));
        }
        let mut values = table
            .columns
            .iter()
            .enumerate()
            .map(|(index, column)| {
                if column.default_expr.is_some() && column_indexes.contains(&index) {
                    Value::Null
                } else {
                    resolve_column_default(column)
                }
            })
            .collect::<Vec<_>>();
        for (idx, value) in column_indexes.iter().copied().zip(row.iter()) {
            values[idx] = value.clone();
        }
        db.materialize_generated_columns_for_insert(&table, &mut values)?;
        if !super::dml::eval_view_check(db, txn, predicate, &table, &values, None)? {
            return Err(error(
                crate::error::catalog::ER_VIEW_CHECK_FAILED,
                "CHECK OPTION failed for view",
            ));
        }
    }
    Ok(())
}

type InsertDefaultInputs = Vec<(String, Expr)>;

// Independent defaults referenced by VALUES must be the same values stored in
// the row. Sequence defaults also become explicit inputs so checks, conflict
// handling and triggers cannot consume the same default a second time.

fn insert_default_inputs(
    db: &Arc<Database>,
    table_name: &str,
    columns: &[String],
    rows: &[Vec<Expr>],
) -> Result<Option<(InsertDefaultInputs, InsertDefaultInputs)>, QueryError> {
    let table = db.table(table_name)?;
    if !table
        .columns
        .iter()
        .any(|column| column.default_expr.is_some())
    {
        return Ok(None);
    }
    let mut referenced = std::collections::HashSet::new();
    for row in rows {
        for expr in row {
            crate::parser::visit::try_for_each_expr(expr, |node| -> Result<bool, QueryError> {
                match node {
                    Expr::Identifier(name) => {
                        referenced.insert(name.to_ascii_lowercase());
                    }
                    Expr::CompoundIdentifier(parts) => {
                        if let Some(name) = parts.last() {
                            referenced.insert(name.to_ascii_lowercase());
                        }
                    }
                    _ => {}
                }
                Ok(true)
            })?;
        }
    }
    let mut before = Vec::new();
    let mut after = Vec::new();
    for column in &table.columns {
        if column.state == crate::storage::ColumnState::Dropped
            || column.generated_expr.is_some()
            || columns
                .iter()
                .any(|name| name.eq_ignore_ascii_case(&column.name))
        {
            continue;
        }
        let Some(sql) = column.default_expr.as_deref() else {
            continue;
        };
        let referenced_column = referenced.contains(&column.name.to_ascii_lowercase());
        if !referenced_column
            && !sql
                .split(|ch: char| !ch.is_ascii_alphanumeric() && ch != '_')
                .any(crate::storage::sequence::is_sequence_function)
        {
            continue;
        }
        let mut parse_charge = crate::engine::executor::mem_budget::ScopedCharge::new(0);
        parse_charge.add(sql.len().saturating_mul(8))?;
        let ast = crate::parser::parse_catalog_expr(sql)
            .map_err(|err| error(crate::error::catalog::ER_PARSE_ERROR, err.to_string()))?;
        let sequence = crate::parser::visit::any_expr(
            &ast,
            |node| matches!(node,Expr::Function{name,..} if crate::storage::sequence::is_sequence_function(name)),
        );
        let dependent = crate::parser::visit::any_expr(&ast, |node| {
            matches!(node, Expr::Identifier(_) | Expr::CompoundIdentifier(_))
        });
        if sequence {
            if dependent {
                after.push((column.name.clone(), ast));
            } else {
                before.push((column.name.clone(), ast));
            }
        } else if !dependent && referenced.contains(&column.name.to_ascii_lowercase()) {
            before.push((
                column.name.clone(),
                Expr::Default(Some(column.name.clone())),
            ));
        }
    }
    Ok((!before.is_empty() || !after.is_empty()).then_some((before, after)))
}

fn apply_insert_default_inputs(
    columns: &mut Option<Vec<String>>,
    rows: &mut [Vec<Expr>],
    before: InsertDefaultInputs,
    after: InsertDefaultInputs,
    alias: Option<&mut crate::parser::InsertAlias>,
) {
    if let Some(alias) = alias.filter(|alias| !alias.column_aliases.is_empty()) {
        let old = std::mem::take(&mut alias.column_aliases);
        alias.column_aliases = (0..before.len())
            .map(|index| format!("\0default_{index}"))
            .chain(old)
            .chain(
                (before.len()..before.len() + after.len())
                    .map(|index| format!("\0default_{index}")),
            )
            .collect();
    }
    let old = columns.take().expect("explicit insert projection");
    *columns = Some(
        before
            .iter()
            .map(|(name, _)| name.clone())
            .chain(old)
            .chain(after.iter().map(|(name, _)| name.clone()))
            .collect(),
    );
    for row in rows {
        let old = std::mem::take(row);
        *row = before
            .iter()
            .map(|(_, expr)| expr.clone())
            .chain(old)
            .chain(after.iter().map(|(_, expr)| expr.clone()))
            .collect();
    }
}

/// Reserve the copied input and default expressions before rewriting a cached plan.
fn insert_default_input_charge<T, R: AsRef<[T]>>(
    rows: &[R],
    before: &InsertDefaultInputs,
    after: &InsertDefaultInputs,
    copied: Option<&Insert>,
) -> Result<crate::engine::executor::mem_budget::ScopedCharge, QueryError> {
    #[derive(Default)]
    struct Bytes(usize);
    impl crate::parser::visit::AstVisitor for Bytes {
        fn enter_expr(&mut self, expr: &Expr) {
            use crate::engine::executor::memory_footprint::AllocatedBytes;
            self.0 = self.0.saturating_add(2 * std::mem::size_of::<Expr>());
            self.0 = self.0.saturating_add(match expr {
                Expr::Literal(Literal::String(value) | Literal::Decimal(value)) => value.capacity(),
                Expr::Literal(Literal::HexBytes(value) | Literal::BitBytes(value)) => {
                    value.capacity()
                }
                Expr::BoundValue(value) => value.allocated_bytes(),
                Expr::Identifier(name) | Expr::UserVariable(name) => name.capacity(),
                Expr::CompoundIdentifier(parts) => parts
                    .iter()
                    .map(|part| part.capacity() + std::mem::size_of::<String>())
                    .sum(),
                Expr::Function { name, .. } | Expr::WindowFunction { name, .. } => name.capacity(),
                _ => 0,
            });
        }
    }
    let mut bytes = Bytes::default();
    if let Some(stmt) = copied {
        crate::parser::visit::visit_insert(&mut bytes, stmt);
        bytes.0 = bytes.0.saturating_add(4096).saturating_add(
            stmt.hint_warnings
                .iter()
                .map(|text| text.capacity())
                .sum::<usize>(),
        );
        if let Some(columns) = &stmt.columns {
            bytes.0 = bytes.0.saturating_add(
                columns
                    .iter()
                    .map(|name| name.capacity() + std::mem::size_of::<String>())
                    .sum::<usize>(),
            );
        }
    }
    let mut defaults = Bytes::default();
    for (name, expr) in before.iter().chain(after) {
        defaults.0 = defaults
            .0
            .saturating_add(name.capacity() + std::mem::size_of::<String>());
        crate::parser::visit::visit_expr(&mut defaults, expr);
    }
    let row_slots = rows.iter().fold(0usize, |total, row| {
        total.saturating_add(
            row.as_ref()
                .len()
                .saturating_add(before.len())
                .saturating_add(after.len())
                .saturating_mul(std::mem::size_of::<Expr>()),
        )
    });
    let mut charge = crate::engine::executor::mem_budget::ScopedCharge::new(0);
    charge.add(
        bytes
            .0
            .saturating_add(row_slots)
            .saturating_add(defaults.0.saturating_mul(rows.len().saturating_add(1))),
    )?;
    Ok(charge)
}

fn bind_insert_default_inputs(
    db: &Arc<Database>,
    table_name: &str,
    columns: &mut Option<Vec<String>>,
    rows: &mut [Vec<Expr>],
    alias: Option<&mut crate::parser::InsertAlias>,
) -> Result<crate::engine::executor::mem_budget::ScopedCharge, QueryError> {
    let mut charge = crate::engine::executor::mem_budget::ScopedCharge::new(0);
    if let Some(names) = columns.as_deref() {
        if let Some((before, after)) = insert_default_inputs(db, table_name, names, rows)? {
            charge = insert_default_input_charge(rows, &before, &after, None)?;
            apply_insert_default_inputs(columns, rows, before, after, alias);
        }
    }
    Ok(charge)
}

fn eval_insert_value_rows(
    db: &Arc<Database>,
    table_name: &str,
    columns: Option<&[String]>,
    expr_rows: Vec<Vec<Expr>>,
) -> Result<Vec<Vec<Value>>, QueryError> {
    eval_insert_value_rows_impl::<false, _>(
        db,
        table_name,
        columns,
        expr_rows,
        |expr, table, column, current, _| match expr {
            Expr::Literal(lit) => Ok(insert_literal_value(lit, &table.columns[column].data_type)),
            Expr::BoundValue(value) => Ok(value),
            other => eval_insert_default_bound(&other, table, column, current),
        },
    )
}

#[cfg(test)]
pub(super) static SIMPLE_INSERT_VALUE_ROWS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Non-simple rows whose values never read the row being built.
#[cfg(test)]
pub(super) static ROW_INDEPENDENT_INSERT_VALUE_ROWS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

fn eval_insert_value_rows_borrowed(
    db: &Arc<Database>,
    table_name: &str,
    columns: Option<&[String]>,
    expr_rows: &[Vec<Expr>],
) -> Result<Vec<Vec<Value>>, QueryError> {
    eval_insert_value_rows_impl::<true, _>(
        db,
        table_name,
        columns,
        expr_rows,
        |expr, table, column, current, simple| match expr {
            Expr::Literal(lit) => Ok(insert_literal_value(
                lit.clone(),
                &table.columns[column].data_type,
            )),
            Expr::BoundValue(value) => Ok(value.clone()),
            Expr::Placeholder(index) if simple => crate::engine::params::current_param(*index)
                .ok_or_else(|| {
                    error(
                        crate::error::catalog::ER_WRONG_ARGUMENTS,
                        "parameter is not bound",
                    )
                }),
            other => eval_insert_default_bound(other, table, column, current),
        },
    )
}

fn eval_insert_default_bound(
    expr: &Expr,
    table: &TableSchema,
    column: usize,
    current: &[Value],
) -> Result<Value, QueryError> {
    // Binding rewrites only DEFAULT nodes; skip copying trees without one.
    let bound = if insert_expr_has_default(expr) {
        std::borrow::Cow::Owned(crate::engine::expr::bind_column_defaults(
            expr,
            table,
            Some(column),
        )?)
    } else {
        std::borrow::Cow::Borrowed(expr)
    };
    crate::engine::expr::binary_assignment_value(
        crate::engine::expr::eval_expr(&bound, table, current)?,
        &bound,
        table,
        &table.columns[column].data_type,
    )
}

fn insert_expr_has_default(expr: &Expr) -> bool {
    crate::parser::visit::try_for_each_expr(expr, |node| {
        if matches!(node, Expr::Default(_) | Expr::DefaultQualified(_)) {
            Err(())
        } else {
            Ok(true)
        }
    })
    .is_err()
}

/// Whether a VALUES expression may read the row being built: MySQL lets a
/// value refer to columns assigned earlier in the same row, DEFAULT reads
/// the column defaults, and a subquery may correlate with either.
fn insert_expr_reads_row(expr: &Expr) -> bool {
    crate::parser::visit::try_for_each_expr(expr, |node| {
        if matches!(
            node,
            Expr::Identifier(_)
                | Expr::CompoundIdentifier(_)
                | Expr::Default(_)
                | Expr::DefaultQualified(_)
                | Expr::Subquery(_)
                | Expr::Exists { .. }
                | Expr::InSubquery { .. }
                | Expr::QuantifiedComparison { .. }
        ) {
            Err(())
        } else {
            Ok(true)
        }
    })
    .is_err()
}

/// One validation/evaluation order for owned and prepared VALUES. The static
/// evaluator moves owned literal payloads and clones only borrowed payloads;
/// complex rows still see defaults and earlier assignments left to right.
fn eval_insert_value_rows_impl<const BORROWED: bool, R>(
    db: &Arc<Database>,
    table_name: &str,
    columns: Option<&[String]>,
    expr_rows: impl IntoIterator<Item = R>,
    mut evaluate: impl FnMut(R::Item, &TableSchema, usize, &[Value], bool) -> Result<Value, QueryError>,
) -> Result<Vec<Vec<Value>>, QueryError>
where
    R: AsRef<[Expr]> + IntoIterator,
    R::Item: std::borrow::Borrow<Expr>,
{
    use std::borrow::Borrow;
    let table = db.table(table_name)?.clone();
    let column_indexes = insert_column_indexes(&table, columns)?;
    let has_binary_target = column_indexes.iter().any(|&column| {
        matches!(
            table.columns[column].data_type,
            DataTypeKind::Binary { .. }
                | DataTypeKind::VarBinary { .. }
                | DataTypeKind::Blob { .. }
        )
    });
    let has_generated_target = column_indexes
        .iter()
        .any(|&column| table.columns[column].generated_expr.is_some());
    let expr_rows = expr_rows.into_iter();
    let mut rows = Vec::with_capacity(expr_rows.size_hint().0);
    for (row_index, row) in expr_rows.enumerate() {
        let _diagnostic_row = crate::engine::api::DiagnosticInputRow::enter(row_index + 1);
        crate::engine::cancel::check_cancelled()?;
        let expressions = row.as_ref();
        if expressions.len() != column_indexes.len() {
            return Err(error(
                crate::error::catalog::ER_WRONG_VALUE_COUNT_ON_ROW,
                format!(
                    "Column count doesn't match value count at row {}",
                    row_index + 1
                ),
            ));
        }
        let simple = !has_generated_target
            && expressions.iter().all(|expr| {
                matches!(expr, Expr::Literal(_) | Expr::BoundValue(_))
                    || (BORROWED && matches!(expr, Expr::Placeholder(_)))
            });
        #[cfg(test)]
        if BORROWED && simple {
            SIMPLE_INSERT_VALUE_ROWS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        // These expressions cannot contain DEFAULT, generated assignments or
        // references to earlier columns. Character literals also need no
        // expression-charset resolution unless the destination is binary.
        if simple && !has_binary_target {
            rows.push(
                row.into_iter()
                    .zip(column_indexes.iter().copied())
                    .map(|(expr, column)| evaluate(expr, &table, column, &[], true))
                    .collect::<Result<Vec<Value>, QueryError>>()?,
            );
            continue;
        }
        // Later values observe earlier assignments only through `current`;
        // a row whose values never read it skips copying each value there.
        let reads_row = !simple && expressions.iter().any(insert_expr_reads_row);
        #[cfg(test)]
        if !simple && !reads_row {
            ROW_INDEPENDENT_INSERT_VALUE_ROWS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        let mut current = if reads_row {
            table
                .columns
                .iter()
                .map(|column| column.default.clone().unwrap_or(Value::Null))
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        // Collect directly from the owned expression iterator. Its allocation
        // can become the value vector, avoiding a second per-row buffer. The
        // borrowed prepared-statement iterator retains ordinary collection.
        let values = row
            .into_iter()
            .zip(column_indexes.iter().copied())
            .map(|(expr, column)| {
                let explicit_default = explicit_lob_default(expr.borrow(), &table.columns[column])?;
                if !simple && table.columns[column].generated_expr.is_some() {
                    if !expr_is_default_for_column(expr.borrow(), &table.columns[column].name) {
                        return Err(generated_column_assignment_error(&table, column));
                    }
                    return Ok(Value::Null);
                }
                let source_charset = matches!(
                    table.columns[column].data_type,
                    DataTypeKind::Binary { .. }
                        | DataTypeKind::VarBinary { .. }
                        | DataTypeKind::Blob { .. }
                        | DataTypeKind::Bit { .. }
                )
                .then(|| {
                    crate::engine::expr::expr_collation(expr.borrow(), &table)
                        .map_or_else(crate::engine::expr::connection_charset, |c| c.charset)
                });
                let mut value = match explicit_default {
                    Some(value) => value,
                    None => evaluate(expr, &table, column, &current, simple)?,
                };
                if let Some(source_charset) = source_charset {
                    value =
                        crate::engine::expr::encode_binary_assignment_value(value, source_charset)?;
                }
                if reads_row {
                    current[column] = value.clone();
                }
                Ok(value)
            })
            .collect::<Result<Vec<Value>, QueryError>>()
            .map_err(|err| err.with_input_row_number(row_index + 1))?;
        rows.push(values);
    }
    Ok(rows)
}

#[cfg(test)]
#[test]
fn owned_literal_row_collection_reuses_compatible_buffer() {
    std::fs::create_dir_all("/tmp/mydb").unwrap();
    let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
    let engine = StorageQueryEngine::open(dir.path()).unwrap();
    engine
        .execute("CREATE TABLE reuse_rows (a BIGINT, b VARCHAR(32), c INT)")
        .unwrap();
    let expr_rows = vec![vec![
        Expr::Literal(crate::parser::Literal::Int(7)),
        Expr::Literal(crate::parser::Literal::String("seven".into())),
        Expr::Literal(crate::parser::Literal::Int(8)),
    ]];
    let original = expr_rows[0].as_ptr() as usize;
    let rows =
        eval_insert_value_rows(engine.database(), "test.reuse_rows", None, expr_rows).unwrap();
    assert_eq!(
        rows,
        vec![vec![
            Value::Int(7),
            Value::String("seven".into()),
            Value::Int(8)
        ]]
    );
    if std::mem::size_of::<Expr>() * 3 % std::mem::size_of::<Value>() == 0
        && std::mem::align_of::<Expr>() == std::mem::align_of::<Value>()
    {
        assert_eq!(original, rows[0].as_ptr() as usize);
    }
}

/// Evaluate a literal in assignment context without erasing the distinction
/// between a contextual hex/bit literal and an ordinary binary value.
///
/// The runtime `Value::Bytes` lane is also used by BINARY/BLOB columns and
/// prepared byte parameters, so storage coercion cannot safely interpret
/// every byte buffer as a big-endian number. At the INSERT AST boundary the
/// provenance is still available: for ordinary numeric destinations MySQL
/// treats a hex/bit literal of at most 64 bits as an unsigned integer;
/// string/binary destinations retain the original bytes. BIT is deliberately
/// excluded from that numeric conversion because an over-width `b'…'` uses
/// the binary-string 1406 diagnostic, unlike an out-of-range integer's 1264.
/// This also keeps prepared `?` bytes and `INSERT ... SELECT binary_column`
/// byte-exact.
pub(super) fn insert_literal_value(lit: crate::parser::Literal, target: &DataTypeKind) -> Value {
    let numeric_target = matches!(
        target,
        DataTypeKind::TinyInt
            | DataTypeKind::SmallInt
            | DataTypeKind::MediumInt
            | DataTypeKind::Int
            | DataTypeKind::BigInt
            | DataTypeKind::Bool
            | DataTypeKind::Float { .. }
            | DataTypeKind::Double { .. }
            | DataTypeKind::Decimal { .. }
            | DataTypeKind::Year
    );
    let value = crate::engine::expr::literal_into_value(lit);
    if numeric_target {
        crate::engine::expr::coerce_hex_bytes_to_uint(value)
    } else {
        value
    }
}

/// MySQL INSERT IGNORE swallows a fixed set of *data* errors and
/// downgrades them to warnings (the affected row is skipped, the
/// statement keeps going). This is the subset of error codes we
/// recognise — picked to match MySQL 8.0's docs:
/// - 1048: column 'x' cannot be null
/// - 1062: duplicate entry for key (handled separately below because
///         it also drives the REPLACE / ON DUP KEY UPDATE branches)
/// - 1264: out-of-range value for column
/// - 1265: data truncated for column
/// - 1366: incorrect value for column
/// - 1452: cannot add or update a child row: FK constraint fails
/// - 3819: check constraint violated
///
/// Constraint errors that *can't* be safely ignored (1064 syntax,
/// 1146 table-missing, 1062's REPLACE handling above, lock-wait
/// timeouts, deadlocks, etc.) still propagate.
fn ignore_data_error(error: &QueryError) -> bool {
    if error.is_from_trigger() {
        return false;
    }
    // E3: partition-routing errors (1526 = no partition for value,
    // 1748 = row doesn't match PARTITION clause) are downgraded to
    // warnings under INSERT IGNORE by MySQL 8.0. Keep in sync with
    // `storage::ignorable_update_error` for the UPDATE IGNORE side.
    error.is_any(&[
        crate::error::catalog::ER_BAD_NULL_ERROR,
        crate::error::catalog::ER_WARN_DATA_OUT_OF_RANGE,
        crate::error::catalog::WARN_DATA_TRUNCATED,
        crate::error::catalog::ER_TRUNCATED_WRONG_VALUE_FOR_FIELD,
        crate::error::catalog::ER_NO_REFERENCED_ROW_2,
        crate::error::catalog::ER_NO_PARTITION_FOR_GIVEN_VALUE,
        crate::error::catalog::ER_ROW_DOES_NOT_MATCH_GIVEN_PARTITION_SET,
        crate::error::catalog::ER_VIEW_CHECK_FAILED,
        crate::error::catalog::ER_CHECK_CONSTRAINT_VIOLATED,
    ])
}

/// Record a swallowed-by-IGNORE error: surface a SQL warning to the
/// client and bump `dml_ignore_warnings` for SHOW ENGINE WB STATUS.
fn record_ignore_warning(db: &Arc<Database>, err: &QueryError) {
    crate::engine::api::push_statement_condition(crate::error::ConditionLevel::Warning, &err);
    db.dml_stats().record_ignore_warning();
}

/// `WB_REPLACE_PROBE_FIRST` (default on). When on, REPLACE probes the
/// unique indexes up-front and deletes conflicts before a single INSERT,
/// instead of speculatively inserting and catching 1062. Probing first avoids
/// burning an AUTO_INCREMENT value and a wasted heap write on every conflicting
/// REPLACE. `=0` restores the pure speculative path as a differential oracle.
pub(super) fn replace_probe_first() -> bool {
    match crate::util::env::var("WB_REPLACE_PROBE_FIRST") {
        Ok(v) => !matches!(v.trim(), "0" | "off" | "false" | "no"),
        Err(_) => true,
    }
}

/// Bound on the probe→delete→insert retry loop. A retry only happens when a
/// concurrent transaction inserts a *new* conflicting row between our probe and
/// our INSERT; the unique-key locks taken while deleting make this rare, so a
/// small bound is ample. Exceeding it surfaces the underlying 1062.
pub(super) const REPLACE_MAX_RETRY: u32 = 8;

const BATCH_ODKU_MIN_ROWS: usize = 64;
// Keep a normal replication batch together. Splitting a 10K-row,
// conflict-free statement at 4096 made storage visit every secondary index
// three times. Under a small buffer pool the first pass's dirty leaves were
// commonly flushed and evicted before the second pass returned to that index,
// turning an executor safety chunk into avoidable read/write amplification.
//
// 16K remains a hard, workload-independent bound for unusually large SQL
// statements. Storage builds one index-entry vector at a time, so raising this
// bound does not multiply the batch by the table's index count.
const BATCH_ODKU_MAX_ROWS: usize = 16 * 1024;
const BATCH_ODKU_MAX_LOW_YIELD_PROBES: usize = 2;

fn batch_odku_enabled() -> bool {
    match crate::util::env::var("WB_BATCH_ODKU") {
        Ok(value) => !matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "0" | "off" | "false" | "no"
        ),
        Err(_) => true,
    }
}

fn validate_on_duplicate_assignments(
    table: &TableSchema,
    on_duplicate: Option<&[crate::parser::Assignment]>,
) -> Result<(), QueryError> {
    let Some(updates) = on_duplicate else {
        return Ok(());
    };
    // A generated column may only be assigned DEFAULT. Validate before the
    // batch fast path: a conflict-free batch must not accidentally bypass the
    // prepare-time MySQL 3105 error.
    for assignment in updates {
        let idx = table.column_index(&assignment.column)?;
        if table.columns[idx].generated_expr.is_some()
            && !expr_is_default_for_column(&assignment.value, &table.columns[idx].name)
        {
            return Err(generated_column_assignment_error(table, idx));
        }
    }
    Ok(())
}

// Do not reserve generated IDs ahead of conflicts: ODKU may update the
// allocator column and later rows must observe that in source order.
fn batch_has_explicit_auto_ids(
    table: &TableSchema,
    columns: Option<&[String]>,
    rows: &[Vec<Value>],
) -> bool {
    table
        .columns
        .iter()
        .enumerate()
        .filter(|(_, c)| c.auto_increment)
        .all(|(index, column)| {
            let pos = columns.map_or(Some(index), |cols| {
                cols.iter()
                    .position(|c| c.eq_ignore_ascii_case(&column.name))
            });
            pos.is_some_and(|pos| {
                rows.iter().all(|row| {
                    row.get(pos).is_some_and(|v| match v {
                        Value::Int(n) => *n > 0,
                        Value::UInt(n) => *n > 0,
                        Value::String(s) => s.parse::<u64>().is_ok_and(|n| n > 0),
                        _ => false,
                    })
                })
            })
        })
}

fn can_use_batch_odku(
    table: &TableSchema,
    row_count: usize,
    ignore: bool,
    replace: bool,
    on_duplicate: Option<&[crate::parser::Assignment]>,
    returning_clause: Option<&crate::parser::ReturningClause>,
) -> bool {
    batch_odku_enabled()
        && row_count >= BATCH_ODKU_MIN_ROWS
        && on_duplicate.is_some()
        && !ignore
        && !replace
        && returning_clause.is_none()
        && table.foreign_keys.is_empty()
}

#[allow(clippy::too_many_arguments)]
fn execute_batch_odku(
    db: &Arc<Database>,
    txn: TxnView,
    table: &TableSchema,
    table_name: &str,
    columns: Option<&[String]>,
    source_rows: Vec<Vec<Value>>,
    updates: &[crate::parser::Assignment],
    insert_alias: Option<&crate::parser::InsertAlias>,
    view_check_predicate: Option<&Expr>,
    target_alias: Option<&str>,
) -> Result<QueryResponse, QueryError> {
    let column_indexes = insert_column_indexes(table, columns)?;
    let missing_required = missing_required_columns(table, &column_indexes);
    let total_rows = source_rows.len();
    let mut full_rows = Vec::with_capacity(source_rows.len());
    let full_width_identity = table.visible_column_count() == table.columns.len()
        && column_indexes.len() == table.columns.len()
        && column_indexes
            .iter()
            .enumerate()
            .all(|(expected, actual)| expected == *actual);
    let row_defaults = row_default_plans(&table, &column_indexes)?;
    for row in source_rows {
        crate::engine::cancel::check_cancelled()?;
        if row.len() != column_indexes.len() {
            return Err(error(
                crate::error::catalog::ER_WRONG_VALUE_COUNT_ON_ROW,
                "column count does not match value count",
            ));
        }
        if full_width_identity {
            full_rows.push(row);
            continue;
        }
        let mut values = table
            .columns
            .iter()
            .enumerate()
            .map(|(index, column)| {
                if column.default_expr.is_some() && column_indexes.contains(&index) {
                    Value::Null
                } else {
                    resolve_column_default(column)
                }
            })
            .collect::<Vec<_>>();
        for (idx, value) in column_indexes.iter().copied().zip(row) {
            values[idx] = value;
        }
        materialize_row_defaults(db, &table, &mut values, &row_defaults)?;
        enforce_missing_required_columns(table, &mut values, &missing_required, false)?;
        full_rows.push(values);
    }

    let prepared = db.prepare_insert_rows_for_batch(txn, table_name, full_rows)?;
    debug_assert_eq!(prepared.table_id, table.id);
    db.dml_stats().record_upsert_batch_attempt();
    crate::engine::api::record_statement_odku_batch_attempt();

    let mut ids = InsertStatementIds::default();
    let mut affected = 0u64;
    let mut batch_inserted = 0u64;
    let mut cursor = 0usize;
    let mut low_yield_probes = 0usize;
    while cursor < total_rows {
        crate::engine::cancel::check_cancelled()?;
        let remaining = total_rows - cursor;
        if remaining < BATCH_ODKU_MIN_ROWS || low_yield_probes >= BATCH_ODKU_MAX_LOW_YIELD_PROBES {
            let fallback = prepared.rows[cursor..].to_vec();
            db.dml_stats()
                .record_upsert_batch_fallback_rows(fallback.len() as u64);
            crate::engine::api::record_statement_odku_legacy_rows(fallback.len() as u64);
            affected += legacy_odku_affected(execute_insert_rows_with_ids::<false>(
                db,
                None,
                txn,
                table_name,
                columns,
                fallback,
                false,
                false,
                Some(updates),
                insert_alias,
                view_check_predicate,
                None,
                None,
                target_alias,
                true,
                &mut ids,
            )?)?;
            break;
        }

        let chunk_end = (cursor + BATCH_ODKU_MAX_ROWS).min(total_rows);
        let conflict =
            db.first_unique_conflict_ordinal(table, txn, &prepared.rows[cursor..chunk_end])?;
        let batch_len = conflict.unwrap_or(chunk_end - cursor);

        if batch_len >= BATCH_ODKU_MIN_ROWS {
            let savepoint = db.statement_savepoint(txn.txn_id)?;
            let batch_rows = prepared.rows[cursor..cursor + batch_len].to_vec();
            match db.insert_prepared_rows_detailed(txn, table_name, batch_rows) {
                Ok(_) => {
                    ids.last_copied = auto_increment_row_id(
                        &prepared.rows[cursor + batch_len - 1],
                        table.auto_increment_column_index(),
                    );
                    affected += batch_len as u64;
                    batch_inserted += batch_len as u64;
                    cursor += batch_len;
                    low_yield_probes = 0;
                    db.dml_stats().record_upsert_batch_rows(batch_len as u64);
                    crate::engine::api::record_statement_odku_batched_rows(batch_len as u64);
                }
                Err(err) if err.is(crate::error::catalog::ER_DUP_ENTRY) => {
                    db.rollback_to_statement_savepoint(txn.txn_id, savepoint)?;
                    db.dml_stats().record_upsert_batch_race_rollback();
                    crate::engine::api::record_statement_odku_race_rollback();
                    let fallback = prepared.rows[cursor..].to_vec();
                    db.dml_stats()
                        .record_upsert_batch_fallback_rows(fallback.len() as u64);
                    crate::engine::api::record_statement_odku_legacy_rows(fallback.len() as u64);
                    affected += legacy_odku_affected(execute_insert_rows_with_ids::<false>(
                        db,
                        None,
                        txn,
                        table_name,
                        columns,
                        fallback,
                        false,
                        false,
                        Some(updates),
                        insert_alias,
                        view_check_predicate,
                        None,
                        None,
                        target_alias,
                        true,
                        &mut ids,
                    )?)?;
                    break;
                }
                Err(err) => return Err(err),
            }
        } else {
            low_yield_probes += 1;
        }

        let Some(conflict_ordinal) = conflict else {
            continue;
        };
        let rows_through_conflict = if batch_len >= BATCH_ODKU_MIN_ROWS {
            1
        } else {
            conflict_ordinal + 1
        };
        let end = (cursor + rows_through_conflict).min(total_rows);
        let fallback = prepared.rows[cursor..end].to_vec();
        db.dml_stats().record_upsert_batch_conflict_row();
        db.dml_stats()
            .record_upsert_batch_fallback_rows(fallback.len() as u64);
        crate::engine::api::record_statement_odku_conflict_row();
        crate::engine::api::record_statement_odku_legacy_rows(fallback.len() as u64);
        affected += legacy_odku_affected(execute_insert_rows_with_ids::<false>(
            db,
            None,
            txn,
            table_name,
            columns,
            fallback,
            false,
            false,
            Some(updates),
            insert_alias,
            view_check_predicate,
            None,
            None,
            target_alias,
            true,
            &mut ids,
        )?)?;
        cursor = end;
    }

    let matched = crate::engine::api::statement_matched_rows().unwrap_or(0);
    crate::engine::api::set_statement_matched_rows(matched + batch_inserted);
    crate::engine::api::set_statement_insert_id(ids.first_generated);
    crate::engine::api::set_statement_ok_insert_id(if ids.last_copied != 0 {
        ids.last_copied
    } else {
        ids.last_updated
    });
    Ok(QueryResponse::OkAffected {
        affected_rows: affected,
    })
}

fn legacy_odku_affected(response: QueryResponse) -> Result<u64, QueryError> {
    match response {
        QueryResponse::OkAffected { affected_rows } => Ok(affected_rows),
        QueryResponse::Ok => Ok(0),
        _ => Err(error(
            crate::error::catalog::ER_UNKNOWN_ERROR,
            "internal batch ODKU fallback returned an unexpected result shape",
        )),
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn execute_insert_with_conflict(
    db: &Arc<Database>,
    txn: TxnView,
    table_name: &str,
    columns: Option<&[String]>,
    source_rows: Vec<Vec<Value>>,
    ignore: bool,
    replace: bool,
    on_duplicate: Option<&[crate::parser::Assignment]>,
    insert_alias: Option<&crate::parser::InsertAlias>,
    view_check_predicate: Option<&Expr>,
    view_replace_predicate: Option<&Expr>,
    returning_clause: Option<&crate::parser::ReturningClause>,
    target_alias: Option<&str>,
) -> Result<QueryResponse, QueryError> {
    let table = db.table(table_name)?.clone();
    if let Some(updates) = on_duplicate {
        for assignment in updates {
            super::dml::validate_assignment_qualifier(assignment, table_name, target_alias)?;
        }
    }
    validate_on_duplicate_assignments(&table, on_duplicate)?;
    if on_duplicate.is_some() {
        crate::engine::api::record_statement_odku_input(source_rows.len() as u64);
    }
    if can_use_batch_odku(
        &table,
        source_rows.len(),
        ignore,
        replace,
        on_duplicate,
        returning_clause,
    ) && batch_has_explicit_auto_ids(&table, columns, &source_rows)
    {
        return execute_batch_odku(
            db,
            txn,
            &table,
            table_name,
            columns,
            source_rows,
            on_duplicate.expect("batch ODKU requires assignments"),
            insert_alias,
            view_check_predicate,
            target_alias,
        );
    }
    if on_duplicate.is_some() && source_rows.len() >= BATCH_ODKU_MIN_ROWS {
        db.dml_stats()
            .record_upsert_batch_fallback_rows(source_rows.len() as u64);
        crate::engine::api::record_statement_odku_legacy_rows(source_rows.len() as u64);
    }
    execute_insert_with_conflict_legacy(
        db,
        txn,
        table_name,
        columns,
        source_rows,
        ignore,
        replace,
        on_duplicate,
        insert_alias,
        view_check_predicate,
        view_replace_predicate,
        returning_clause,
        target_alias,
        false,
    )
}

/// The row-at-a-time fallback is shared by triggered INSERT and batch ODKU.
/// Plain/batch insert and prepared writes retain their specialized entry points.
#[allow(clippy::too_many_arguments)]
fn execute_insert_with_conflict_legacy(
    db: &Arc<Database>,
    txn: TxnView,
    table_name: &str,
    columns: Option<&[String]>,
    source_rows: Vec<Vec<Value>>,
    ignore: bool,
    replace: bool,
    on_duplicate: Option<&[crate::parser::Assignment]>,
    insert_alias: Option<&crate::parser::InsertAlias>,
    view_check_predicate: Option<&Expr>,
    view_replace_predicate: Option<&Expr>,
    returning_clause: Option<&crate::parser::ReturningClause>,
    target_alias: Option<&str>,
    rows_prepared: bool,
) -> Result<QueryResponse, QueryError> {
    execute_insert_rows::<false>(
        db,
        None,
        txn,
        table_name,
        columns,
        source_rows,
        ignore,
        replace,
        on_duplicate,
        insert_alias,
        view_check_predicate,
        view_replace_predicate,
        returning_clause,
        target_alias,
        rows_prepared,
    )
}

pub(super) struct InsertTriggers<'a> {
    pub session: &'a mut SessionContext,
    pub registry: &'a SessionRegistry,
}

#[allow(clippy::too_many_arguments)]
pub(super) fn execute_insert_rows<const TRIGGERS: bool>(
    db: &Arc<Database>,
    hooks: Option<InsertTriggers<'_>>,
    txn: TxnView,
    table_name: &str,
    columns: Option<&[String]>,
    source_rows: Vec<Vec<Value>>,
    ignore: bool,
    replace: bool,
    on_duplicate: Option<&[crate::parser::Assignment]>,
    insert_alias: Option<&crate::parser::InsertAlias>,
    view_check_predicate: Option<&Expr>,
    view_replace_predicate: Option<&Expr>,
    returning_clause: Option<&crate::parser::ReturningClause>,
    target_alias: Option<&str>,
    rows_prepared: bool,
) -> Result<QueryResponse, QueryError> {
    let mut ids = InsertStatementIds::default();
    let result = execute_insert_rows_with_ids::<TRIGGERS>(
        db,
        hooks,
        txn,
        table_name,
        columns,
        source_rows,
        ignore,
        replace,
        on_duplicate,
        insert_alias,
        view_check_predicate,
        view_replace_predicate,
        returning_clause,
        target_alias,
        rows_prepared,
        &mut ids,
    )?;
    crate::engine::api::set_statement_insert_id(ids.first_generated);
    crate::engine::api::set_statement_ok_insert_id(if ids.last_copied != 0 {
        ids.last_copied
    } else {
        ids.last_updated
    });
    Ok(result)
}

#[derive(Default)]
struct InsertStatementIds {
    first_generated: u64,
    last_copied: u64,
    last_updated: u64,
}

#[allow(clippy::too_many_arguments)]
fn execute_insert_rows_with_ids<const TRIGGERS: bool>(
    db: &Arc<Database>,
    mut hooks: Option<InsertTriggers<'_>>,
    txn: TxnView,
    table_name: &str,
    columns: Option<&[String]>,
    source_rows: Vec<Vec<Value>>,
    ignore: bool,
    replace: bool,
    on_duplicate: Option<&[crate::parser::Assignment]>,
    insert_alias: Option<&crate::parser::InsertAlias>,
    view_check_predicate: Option<&Expr>,
    view_replace_predicate: Option<&Expr>,
    returning_clause: Option<&crate::parser::ReturningClause>,
    target_alias: Option<&str>,
    rows_prepared: bool,
    ids: &mut InsertStatementIds,
) -> Result<QueryResponse, QueryError> {
    let table = db.table(table_name)?.clone();
    let mut returning = super::returning::ReturningCollector::new(
        returning_clause,
        &table,
        super::returning::DefaultImage::New,
        target_alias,
    )?;
    let column_indexes = if rows_prepared && insert_alias.is_none() {
        (0..table.columns.len()).collect()
    } else {
        insert_column_indexes(&table, columns)?
    };
    let alias_binding = build_insert_alias_binding(&table, &column_indexes, insert_alias)?;
    let missing = missing_required_columns(&table, &column_indexes);
    let has_before = TRIGGERS
        && !db
            .triggers_for_table_event(
                &table.qualified_name(),
                TriggerEventSchema::Insert,
                TriggerTimingSchema::Before,
            )
            .is_empty();
    let mut affected = 0u64;
    let mut unchanged_duplicates = 0u64;
    // Nested trigger statements replace these TLS counters. Accumulate locally,
    // including previous INSERT SELECT chunks, and publish only the outer totals.
    let mut duplicates = crate::engine::api::take_insert_duplicates();
    let previous_matched = crate::engine::api::statement_matched_rows().unwrap_or(0);
    let probe_first = replace && replace_probe_first();
    let needs_image = TRIGGERS || returning_clause.is_some();
    let row_defaults = row_default_plans(&table, &column_indexes)?;
    'source: for (row_index, row) in source_rows.into_iter().enumerate() {
        let _diagnostic_row = crate::engine::api::DiagnosticInputRow::enter(row_index + 1);
        crate::engine::cancel::check_cancelled()?;
        let expected = if rows_prepared {
            table.columns.len()
        } else {
            column_indexes.len()
        };
        if row.len() != expected {
            return Err(error(
                crate::error::catalog::ER_WRONG_VALUE_COUNT_ON_ROW,
                "column count does not match value count",
            ));
        }
        let mut values = if rows_prepared {
            row
        } else {
            let mut values = table
                .columns
                .iter()
                .enumerate()
                .map(|(index, column)| {
                    if column.state == crate::storage::ColumnState::Dropped
                        || (column.default_expr.is_some() && column_indexes.contains(&index))
                    {
                        Value::Null
                    } else {
                        resolve_column_default(column)
                    }
                })
                .collect::<Vec<_>>();
            for (idx, value) in column_indexes.iter().zip(row) {
                values[*idx] = value;
            }
            materialize_row_defaults(db, &table, &mut values, &row_defaults)?;
            values
        };
        if ignore {
            for &index in &column_indexes {
                coerce_insert_null(db, &table.columns[index], &mut values[index], true)?;
            }
        }
        if TRIGGERS {
            let hook = hooks.as_mut().expect("trigger context");
            let defer_missing = has_before && hook.session.is_strict_sql_mode() && !ignore;
            if !defer_missing {
                enforce_missing_required_columns(&table, &mut values, &missing, ignore)?;
            }
            values = fire_before_insert(db, hook.session, &table, values, hook.registry)?;
            if defer_missing {
                let unresolved = missing
                    .iter()
                    .copied()
                    .filter(|&i| matches!(values[i], Value::Null))
                    .collect::<Vec<_>>();
                enforce_missing_required_columns(&table, &mut values, &unresolved, ignore)?;
            }
        } else if !rows_prepared {
            enforce_missing_required_columns(&table, &mut values, &missing, ignore)?;
            db.materialize_generated_columns_for_insert(&table, &mut values)?;
        }
        // LOAD general rows carry a full-width layout but can still contain
        // strings. Conflict probes must see the same typed keys as storage,
        // including when only DELETE triggers activated this path.
        if on_duplicate.is_some() || replace {
            db.coerce_row_for_load(&table, &mut values)?;
            db.materialize_generated_columns_for_insert(&table, &mut values)?;
        }
        if TRIGGERS {
            if let Some(predicate) = view_check_predicate {
                db.coerce_row_for_load(&table, &mut values)?;
                db.materialize_generated_columns_for_insert(&table, &mut values)?;
                if !super::dml::eval_view_check(db, txn, predicate, &table, &values, None)? {
                    let err = error(
                        crate::error::catalog::ER_VIEW_CHECK_FAILED,
                        "CHECK OPTION failed",
                    );
                    if ignore {
                        record_ignore_warning(db, &err);
                        continue 'source;
                    }
                    return Err(err);
                }
            }
        }
        // Keep the speculative INSERT on triggered ODKU: it participates in
        // AUTO_INCREMENT allocation. The ordinary probe-first optimization stays.
        if !TRIGGERS && on_duplicate.is_some() && !replace && !ignore {
            if let Some(row) = find_insert_conflicts(db, txn, &table, &values, true)?.pop() {
                // A duplicate INSERT consumes the same candidate as a
                // speculative insert, independently of trigger routing.
                db.assign_auto_increment_candidate(&table, &mut values)?;
                db.dml_stats().record_upsert_fast_path_hit();
                let (changed, updated_id) = apply_insert_duplicate::<TRIGGERS>(
                    db,
                    &mut hooks,
                    txn,
                    &table,
                    row,
                    &values,
                    on_duplicate.unwrap(),
                    alias_binding.as_ref(),
                    view_check_predicate,
                    needs_image,
                    &mut returning,
                )?;
                if changed {
                    ids.last_updated = updated_id;
                }
                duplicates += 1;
                affected += if changed { 2 } else { 0 };
                unchanged_duplicates += u64::from(!changed);
                continue;
            }
        }
        let candidate_id = if TRIGGERS
            && on_duplicate.is_some_and(|updates| {
                table.auto_increment_column_index().is_some_and(|idx| {
                    duplicate_reads_auto_candidate(updates, &table, idx, alias_binding.as_ref())
                })
            }) {
            db.assign_auto_increment_candidate(&table, &mut values)?
        } else {
            0
        };
        let mut deleted = 0u64;
        let mut inserted = loop {
            // Preserve the existing IGNORE boundary: BEFORE INSERT failures propagate.
            let row_savepoint = if (ignore || replace || on_duplicate.is_some()) && txn.txn_id != 0
            {
                Some(db.statement_savepoint(txn.txn_id)?)
            } else {
                None
            };
            let insertion = if probe_first {
                replace_insert_row::<TRIGGERS>(
                    db,
                    &mut hooks,
                    txn,
                    &table,
                    table_name,
                    &values,
                    true,
                    view_replace_predicate,
                )
                .map(|(inserted, count)| {
                    deleted = count;
                    inserted
                })
            } else {
                db.insert_rows_detailed(txn, table_name, vec![values.clone()])
            };
            let inserted = match insertion {
                Ok(inserted) => inserted,
                Err(err) if err.is(crate::error::catalog::ER_DUP_ENTRY) && !probe_first => {
                    // A failed speculative insert may own unique reservations.
                    // Release its changes before locking the conflicting row.
                    if let Some(savepoint) = row_savepoint {
                        db.rollback_to_statement_savepoint(txn.txn_id, savepoint)?;
                    }
                    if let Some(updates) = on_duplicate {
                        let Some(row) =
                            find_insert_conflicts(db, txn, &table, &values, true)?.pop()
                        else {
                            // The conflict vanished while waiting; retry INSERT.
                            continue;
                        };
                        let update_savepoint = db.statement_savepoint(txn.txn_id)?;
                        let result = apply_insert_duplicate::<TRIGGERS>(
                            db,
                            &mut hooks,
                            txn,
                            &table,
                            row,
                            &values,
                            updates,
                            alias_binding.as_ref(),
                            view_check_predicate,
                            needs_image,
                            &mut returning,
                        );
                        let (changed, updated_id) = match result {
                            Ok(result) => result,
                            Err(err)
                                if ignore
                                    && !err.is_from_trigger()
                                    && err.is_any(&[
                                        crate::error::catalog::ER_VIEW_CHECK_FAILED,
                                        crate::error::catalog::ER_DUP_ENTRY,
                                    ]) =>
                            {
                                db.rollback_to_statement_savepoint(txn.txn_id, update_savepoint)?;
                                record_ignore_warning(db, &err);
                                unchanged_duplicates += 1;
                                continue 'source;
                            }
                            Err(err) => return Err(err),
                        };
                        if changed {
                            ids.last_updated = updated_id;
                        }
                        duplicates += 1;
                        affected += if changed { 2 } else { 0 };
                        unchanged_duplicates += u64::from(!changed);
                        continue 'source;
                    } else if replace {
                        let (inserted, count) = replace_insert_row::<TRIGGERS>(
                            db,
                            &mut hooks,
                            txn,
                            &table,
                            table_name,
                            &values,
                            false,
                            view_replace_predicate,
                        )?;
                        deleted = count;
                        inserted
                    } else if ignore {
                        record_ignore_warning(db, &err);
                        duplicates += 1;
                        continue 'source;
                    } else {
                        return Err(err);
                    }
                }
                Err(err) if ignore && !probe_first && ignore_data_error(&err) => {
                    if let Some(savepoint) = row_savepoint {
                        db.rollback_to_statement_savepoint(txn.txn_id, savepoint)?;
                    }
                    record_ignore_warning(db, &err);
                    continue 'source;
                }
                Err(err) => return Err(err),
            };
            break inserted;
        };
        if candidate_id != 0 {
            inserted.first_insert_id = candidate_id;
        }
        if ids.first_generated == 0 {
            ids.first_generated = inserted.first_insert_id;
        }
        ids.last_copied = inserted.last_copied_insert_id;
        if needs_image {
            if inserted.first_insert_id != 0 {
                if let Some(idx) = table.columns.iter().position(|c| c.auto_increment) {
                    values[idx] = Value::UInt(inserted.first_insert_id);
                }
            }
            let row_id = inserted.row_ids.first().copied().ok_or_else(|| {
                error(
                    crate::error::catalog::ER_UNKNOWN_ERROR,
                    "INSERT did not return a row identity",
                )
            })?;
            let identity = inserted_row_ref(&table, &inserted.storage_ids, 0, row_id)?;
            let after = db
                .dml_candidate_row_at_for_write(&table, identity, txn)?
                .ok_or_else(|| {
                    error(
                        crate::error::catalog::ER_UNKNOWN_ERROR,
                        "inserted row disappeared before AFTER/RETURNING",
                    )
                })?;
            if TRIGGERS {
                let hook = hooks.as_mut().expect("trigger context");
                fire_after_insert(
                    db,
                    hook.session,
                    &table,
                    after.values.clone(),
                    hook.registry,
                )?;
            }
            returning.push_with_refs(None, Some(&after.values), None, Some(identity))?;
        }
        affected += 1 + deleted;
        duplicates += deleted;
    }
    if on_duplicate.is_some() {
        crate::engine::api::set_statement_matched_rows(
            previous_matched + affected + unchanged_duplicates,
        );
    }
    crate::engine::api::take_insert_duplicates();
    crate::engine::api::add_insert_duplicates(duplicates);
    crate::engine::api::set_statement_insert_id(ids.first_generated);
    Ok(returning.finish(QueryResponse::OkAffected {
        affected_rows: affected,
    }))
}

fn duplicate_reads_auto_candidate(
    updates: &[crate::parser::Assignment],
    table: &TableSchema,
    idx: usize,
    alias: Option<&InsertAliasBinding>,
) -> bool {
    let auto_name = &table.columns[idx].name;
    updates.iter().any(|assignment| {
        crate::parser::visit::any_expr(&assignment.value, |node| match node {
            Expr::Function { name, args, .. } if name.eq_ignore_ascii_case("VALUES") => args
                .first()
                .and_then(expr_column_name)
                .is_some_and(|name| name.eq_ignore_ascii_case(auto_name)),
            Expr::CompoundIdentifier(parts) if parts.len() >= 2 => alias.is_some_and(|a| {
                parts[parts.len() - 2].eq_ignore_ascii_case(&a.row_alias)
                    && a.columns.get(&parts[parts.len() - 1].to_ascii_lowercase()) == Some(&idx)
            }),
            Expr::Identifier(name) => {
                alias.is_some_and(|a| a.columns.get(&name.to_ascii_lowercase()) == Some(&idx))
                    && table.column_index(name).is_err()
            }
            _ => false,
        })
    })
}

#[allow(clippy::too_many_arguments)]
fn apply_insert_duplicate<const TRIGGERS: bool>(
    db: &Arc<Database>,
    hooks: &mut Option<InsertTriggers<'_>>,
    txn: TxnView,
    table: &TableSchema,
    row: crate::storage::DmlRowRef,
    proposed: &[Value],
    updates: &[crate::parser::Assignment],
    alias: Option<&InsertAliasBinding>,
    view_check: Option<&Expr>,
    needs_image: bool,
    returning: &mut super::returning::ReturningCollector,
) -> Result<(bool, u64), QueryError> {
    // Preserve probe-first allocation for ordinary upserts. A VALUES(id) or
    // row-alias reference needs an actual candidate, not the NULL input slot.
    let mut candidate = None;
    if let Some(idx) = table.auto_increment_column_index() {
        let reads_candidate = duplicate_reads_auto_candidate(updates, table, idx, alias);
        if reads_candidate && matches!(proposed[idx], Value::Null | Value::Int(0) | Value::UInt(0))
        {
            let mut values = proposed.to_vec();
            db.assign_auto_increment_candidate(table, &mut values)?;
            candidate = Some(values);
        }
    }
    let proposed = candidate.as_deref().unwrap_or(proposed);
    let _security = crate::engine::rls::StrictOldScope::enter();
    crate::engine::rls::check_row(
        db,
        txn,
        table,
        crate::parser::rls::Command::Insert,
        true,
        proposed,
    )?;
    let changed_columns = odku_changed_columns(table, updates)?;
    let on_update = super::dml::on_update_timestamp_columns(table, &changed_columns);
    let mut write_columns = changed_columns.clone();
    write_columns.extend_from_slice(&on_update);
    let all_columns = if TRIGGERS {
        (0..table.columns.len()).collect::<Vec<_>>()
    } else {
        Vec::new()
    };
    let compare = if TRIGGERS {
        &all_columns
    } else {
        &changed_columns
    };
    let auto_idx = table.auto_increment_column_index();
    let needs_image = needs_image || auto_idx.is_some_and(|idx| changed_columns.contains(&idx));
    let mut updated_id = 0;
    let apply = |existing: &[Value]| {
        crate::engine::rls::check_row(
            db,
            txn,
            table,
            crate::parser::rls::Command::Select,
            false,
            existing,
        )?;
        updated_id = auto_increment_row_id(existing, auto_idx);
        let mut new_values = existing.to_vec();
        for assignment in updates {
            let idx = table.column_index(&assignment.column)?;
            let mut expr =
                bind_on_duplicate_expr(&assignment.value, table, Some(idx), proposed, alias)?;
            if super::prepared_dml::expr_contains_subquery(&expr) {
                super::dml::materialize_subqueries(db, txn, &mut expr)?;
            }
            new_values[idx] = crate::engine::expr::binary_assignment_value(
                eval_expr(&expr, table, &new_values)?,
                &expr,
                table,
                &table.columns[idx].data_type,
            )?;
        }
        if TRIGGERS {
            // Match UPDATE: BEFORE observes typed SET values and automatic
            // timestamps. Trigger-only changes do not activate ON UPDATE,
            // and explicit trigger assignments may override its value.
            crate::storage::coerce_updated_row(table, &mut new_values, Some(&changed_columns))?;
            if changed_columns
                .iter()
                .any(|&index| !new_values[index].storage_eq(&existing[index]))
            {
                super::dml::apply_on_update_timestamps(table, &mut new_values, &on_update);
            }
            let hook = hooks.as_mut().expect("trigger context");
            new_values = fire_before_update(
                db,
                hook.session,
                table,
                existing.to_vec(),
                new_values,
                hook.registry,
            )?;
        } else {
            super::dml::apply_on_update_timestamps(table, &mut new_values, &on_update);
        }
        if let Some(predicate) = view_check {
            db.coerce_row_for_load(table, &mut new_values)?;
            db.materialize_generated_columns_for_insert(table, &mut new_values)?;
            if !super::dml::eval_view_check(db, txn, predicate, table, &new_values, None)? {
                return Err(error(
                    crate::error::catalog::ER_VIEW_CHECK_FAILED,
                    "CHECK OPTION failed for view",
                ));
            }
        }
        Ok(new_values)
    };
    let writes = if TRIGGERS {
        None
    } else {
        Some(write_columns.as_slice())
    };
    if needs_image {
        let (changed, images) = db.update_row_with_images_at(
            txn,
            table,
            Some(row.storage_id),
            row.row_id,
            writes,
            Some(compare),
            apply,
        )?;
        if let Some(crate::storage::DmlRowImages {
            old_values: old,
            new_values: new,
            old_ref,
            new_ref,
        }) = images
        {
            updated_id = auto_increment_row_id(&new, auto_idx);
            if TRIGGERS {
                let hook = hooks.as_mut().expect("trigger context");
                // A matched no-op ODKU still fires AFTER UPDATE.
                fire_after_update(
                    db,
                    hook.session,
                    table,
                    old.clone(),
                    new.clone(),
                    hook.registry,
                )?;
            }
            returning.push_with_refs(Some(&old), Some(&new), Some(old_ref), Some(new_ref))?;
        }
        Ok((changed, if changed { updated_id } else { 0 }))
    } else {
        let changed = db.update_row_by_id_with_changed_columns_noop_at(
            txn,
            table,
            Some(row.storage_id),
            row.row_id,
            writes,
            Some(compare),
            apply,
        )?;
        Ok((changed, if changed { updated_id } else { 0 }))
    }
}

fn auto_increment_row_id(values: &[Value], index: Option<usize>) -> u64 {
    match index.and_then(|idx| values.get(idx)) {
        Some(Value::UInt(value)) => *value,
        // The OK packet carries unsigned 64-bit bits even for explicit signed keys.
        Some(Value::Int(value)) => *value as u64,
        _ => 0,
    }
}

fn replace_insert_row<const TRIGGERS: bool>(
    db: &Arc<Database>,
    hooks: &mut Option<InsertTriggers<'_>>,
    txn: TxnView,
    table: &TableSchema,
    table_name: &str,
    values: &[Value],
    retry: bool,
    view_replace_predicate: Option<&Expr>,
) -> Result<(crate::storage::InsertRowsResult, u64), QueryError> {
    let _security = crate::engine::rls::StrictOldScope::enter();
    let mut deleted = 0u64;
    let mut attempt = 0;
    loop {
        for row in find_insert_conflicts(db, txn, table, values, false)? {
            crate::engine::cancel::check_cancelled()?;
            let mut old = None;
            let removed = if TRIGGERS || view_replace_predicate.is_some() {
                // Validate the locked current image before exposing it to triggers.
                db.delete_row_by_id_at_if(txn, table, row.storage_id, row.row_id, |current| {
                    if let Some(predicate) = view_replace_predicate {
                        if !super::dml::eval_view_check(db, txn, predicate, table, current, None)? {
                            return Err(error(crate::error::catalog::ER_REPLACE_INACCESSIBLE_ROWS,
                                "REPLACE cannot be executed as it requires deleting rows that are not in the view"));
                        }
                    }
                    if TRIGGERS {
                        let hook = hooks.as_mut().expect("trigger context");
                        let values = current.to_vec();
                        fire_before_delete(db, hook.session, table, values.clone(), hook.registry)?;
                        old = Some(values);
                    }
                    Ok(true)
                })?
            } else {
                db.delete_row_by_id_at(txn, table, row.storage_id, row.row_id)?
            };
            if removed {
                if TRIGGERS {
                    let hook = hooks.as_mut().expect("trigger context");
                    fire_after_delete(db, hook.session, table, old.unwrap(), hook.registry)?;
                }
                deleted += 1;
            }
        }
        let insert_savepoint = db.statement_savepoint(txn.txn_id)?;
        match db.insert_rows_detailed(txn, table_name, vec![values.to_vec()]) {
            Ok(inserted) => return Ok((inserted, deleted)),
            Err(err)
                if retry
                    && err.is(crate::error::catalog::ER_DUP_ENTRY)
                    && attempt < REPLACE_MAX_RETRY =>
            {
                db.rollback_to_statement_savepoint(txn.txn_id, insert_savepoint)?;
                attempt += 1;
            }
            Err(err) => return Err(err),
        }
    }
}

/// B8 — the distinct column indices an `ON DUPLICATE KEY UPDATE` clause
/// assigns. Used as both the write set and the no-op-comparison set so a
/// dup-key UPDATE that changes nothing reports 0 affected rows.
pub(super) fn odku_changed_columns(
    table: &TableSchema,
    updates: &[crate::parser::Assignment],
) -> Result<Vec<usize>, QueryError> {
    let mut cols = Vec::with_capacity(updates.len());
    for assignment in updates {
        let idx = table.column_index(&assignment.column)?;
        if !cols.contains(&idx) {
            cols.push(idx);
        }
    }
    Ok(cols)
}

pub(super) fn bind_on_duplicate_expr(
    expr: &Expr,
    table: &TableSchema,
    target_idx: Option<usize>,
    proposed: &[Value],
    insert_alias: Option<&InsertAliasBinding>,
) -> Result<Expr, QueryError> {
    let expr = bind_proposed_row_expr(expr, table, proposed, insert_alias)?;
    crate::engine::expr::bind_column_defaults(&expr, table, target_idx)
}

pub(super) struct InsertAliasBinding {
    row_alias: String,
    columns: HashMap<String, usize>,
    explicit_columns: bool,
}

pub(super) fn build_insert_alias_binding(
    table: &TableSchema,
    column_indexes: &[usize],
    insert_alias: Option<&crate::parser::InsertAlias>,
) -> Result<Option<InsertAliasBinding>, QueryError> {
    let Some(alias) = insert_alias else {
        return Ok(None);
    };
    if alias.row_alias.eq_ignore_ascii_case(&table.name) {
        return Err(crate::error::catalog::ER_NONUNIQ_TABLE
            .error(format!("Not unique table/alias: '{}'", alias.row_alias)));
    }
    let mut columns = HashMap::new();
    if alias.column_aliases.is_empty() {
        for &idx in column_indexes {
            columns.insert(table.columns[idx].name.to_ascii_lowercase(), idx);
        }
    } else {
        if alias.column_aliases.len() != column_indexes.len() {
            return Err(error(
                crate::error::catalog::ER_WRONG_VALUE_COUNT_ON_ROW,
                "column count does not match value alias count",
            ));
        }
        for (alias_name, idx) in alias
            .column_aliases
            .iter()
            .zip(column_indexes.iter().copied())
        {
            if columns
                .insert(alias_name.to_ascii_lowercase(), idx)
                .is_some()
            {
                return Err(error(
                    crate::error::catalog::ER_DUP_FIELDNAME,
                    format!("duplicate column name '{}'", alias_name),
                ));
            }
        }
    }
    Ok(Some(InsertAliasBinding {
        row_alias: alias.row_alias.to_ascii_lowercase(),
        explicit_columns: !alias.column_aliases.is_empty(),
        columns,
    }))
}

fn bind_proposed_row_expr(
    expr: &Expr,
    table: &TableSchema,
    proposed: &[Value],
    insert_alias: Option<&InsertAliasBinding>,
) -> Result<Expr, QueryError> {
    crate::parser::visit::try_map_value_expr(expr, &mut |expr| {
        Ok(Some(match expr {
            Expr::Function { name, args, .. } if name.eq_ignore_ascii_case("VALUES") => {
                crate::engine::expr::with_expression_warning_dedup(0x5641_4c55_4553_u64, || {
                    crate::engine::api::push_statement_warning(
                        crate::error::ConditionLevel::Warning,
                        crate::error::catalog::ER_WARN_DEPRECATED_SYNTAX,
                        "'VALUES function' is deprecated and will be removed in a future release. \
                         Please use an alias (INSERT INTO ... VALUES (...) AS alias) and replace \
                         VALUES(col) in the ON DUPLICATE KEY UPDATE clause with alias.col instead",
                    );
                });
                if args.len() != 1 {
                    return Err(error(
                        crate::error::catalog::ER_WRONG_PARAMCOUNT_TO_NATIVE_FCT,
                        "VALUES() requires one column argument",
                    ));
                }
                let column = expr_column_name(&args[0]).ok_or_else(|| {
                    error(
                        crate::error::catalog::ER_BAD_FIELD_ERROR,
                        "VALUES() requires a column name argument",
                    )
                })?;
                let idx = table.column_index(column)?;
                Expr::BoundValue(proposed.get(idx).cloned().unwrap_or(Value::Null))
            }
            Expr::Identifier(column) => {
                let Some(idx) = insert_alias
                    .filter(|alias| alias.explicit_columns)
                    .and_then(|alias| alias.columns.get(&column.to_ascii_lowercase()))
                else {
                    return Ok(None);
                };
                if table.column_index(column).is_ok() {
                    return Err(error(
                        crate::error::catalog::ER_NON_UNIQ_ERROR,
                        format!("Column '{}' in field list is ambiguous", column),
                    ));
                }
                Expr::BoundValue(proposed.get(*idx).cloned().unwrap_or(Value::Null))
            }
            Expr::CompoundIdentifier(parts) if parts.len() >= 2 => {
                let qualifier = parts[parts.len() - 2].to_ascii_lowercase();
                let column = &parts[parts.len() - 1];
                if let Some(alias) = insert_alias {
                    if qualifier == alias.row_alias {
                        let idx =
                            alias
                                .columns
                                .get(&column.to_ascii_lowercase())
                                .ok_or_else(|| {
                                    error(
                                        crate::error::catalog::ER_BAD_FIELD_ERROR,
                                        format!("unknown column '{}'", column),
                                    )
                                })?;
                        Expr::BoundValue(proposed.get(*idx).cloned().unwrap_or(Value::Null))
                    } else {
                        expr.clone()
                    }
                } else {
                    expr.clone()
                }
            }
            _ => return Ok(None),
        }))
    })
}

fn find_insert_conflicts(
    db: &Arc<Database>,
    txn: TxnView,
    table: &TableSchema,
    values: &[Value],
    first_only: bool,
) -> Result<smallvec::SmallVec<[crate::storage::DmlRowRef; 1]>, QueryError> {
    // A local unique key includes the partitioning columns. Route once and
    // carry the leaf identity out of the probe for ODKU and REPLACE.
    let (storage_id, _partition) = if table.is_partitioned() {
        let storage_id = table.route_row_to_partition(values)?.storage_id;
        let scope = super::partition_router::push_pruned_partitions(vec![storage_id]);
        (storage_id, Some(scope))
    } else {
        (table.id, None)
    };
    let mut conflicts = smallvec::SmallVec::new();
    for index in table.indexes.iter().filter(|i| i.enforces_uniqueness()) {
        if !table.index_contains_row(index, values)? {
            continue;
        }
        let key = table.index_key(index, values)?;
        if key.0.iter().any(|p| matches!(p, KeyPart::Null)) && !index.primary {
            continue;
        }
        let conflict = if index.is_global() {
            db.lock_global_index_conflict(txn, table, index, &key)?
        } else {
            db.lock_unique_index_row_for_write_at(txn, table, index, key, Some(storage_id))?
        };
        if let Some(row) = conflict {
            super::partition_clause::check_partition_write(table.id, row.storage_id)?;
            if !conflicts.contains(&row) {
                conflicts.push(row);
            }
            if first_only {
                break;
            }
        }
    }
    Ok(conflicts)
}

/// Scatter an ordered projection backwards in the row's existing allocation.
/// Callers have validated width and excluded expression defaults.
fn expand_ordered_insert_row(
    table: &TableSchema,
    columns: &[usize],
    missing: &[usize],
    row: &mut Vec<Value>,
) {
    if let [column] = missing {
        let value = if table.columns[*column].state == crate::storage::ColumnState::Dropped {
            Value::Null
        } else {
            resolve_column_default(&table.columns[*column])
        };
        // One gap needs a single overlap-safe move, rather than swapping each
        // source value through a temporary. This preserves every owned payload.
        row.insert(*column, value);
        return;
    }
    row.resize_with(table.columns.len(), || Value::Null);
    for (source, &destination) in columns.iter().enumerate().rev() {
        row.swap(source, destination);
    }
    for &column in missing {
        row[column] = if table.columns[column].state == crate::storage::ColumnState::Dropped {
            Value::Null
        } else {
            resolve_column_default(&table.columns[column])
        };
    }
}

#[cfg(test)]
#[test]
fn ordered_insert_projection_reuses_rows_and_matches_default_scatter() {
    std::fs::create_dir_all("/tmp/mydb").unwrap();
    let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
    let engine = StorageQueryEngine::open(dir.path()).unwrap();
    engine.execute("CREATE TABLE projected_rows(a BIGINT DEFAULT 9,b VARCHAR(8) DEFAULT 'text',c BLOB,d INT DEFAULT 7)").unwrap();
    let table = engine.database().table("test.projected_rows").unwrap();
    for mask in 0..16 {
        let columns: Vec<_> = (0..4).filter(|n| mask & (1 << n) != 0).collect();
        let missing: Vec<_> = (0..4).filter(|n| !columns.contains(n)).collect();
        let inputs = [
            Value::Int(13),
            Value::String("中".into()),
            Value::Bytes(vec![0, 255]),
            Value::Null,
        ];
        let mut row = Vec::with_capacity(4);
        row.extend(columns.iter().map(|&column| inputs[column].clone()));
        let original = row.as_ptr();
        let mut expected: Vec<_> = table.columns.iter().map(resolve_column_default).collect();
        for &column in &columns {
            expected[column] = inputs[column].clone();
        }
        expand_ordered_insert_row(&table, &columns, &missing, &mut row);
        assert_eq!(row, expected, "projection {columns:?}");
        assert_eq!(row.as_ptr(), original);
    }
}

pub(super) fn execute_insert_values(
    db: &Arc<Database>,
    txn: TxnView,
    table_name: &str,
    columns: Option<&[String]>,
    source_rows: Vec<Vec<Value>>,
    autoinc_fast: bool,
    returning: Option<&crate::parser::ReturningClause>,
    target_alias: Option<&str>,
) -> Result<QueryResponse, QueryError> {
    let table = db.table(table_name)?.clone();
    let column_indexes = insert_column_indexes(&table, columns)?;
    let missing_required = missing_required_columns(&table, &column_indexes);
    let mut rows = source_rows;
    // Fast-path detection: when the user listed every visible column
    // in physical-position order, the supplied row already matches the
    // heap layout slot-for-slot (modulo Dropped tombstones, which need
    // a NULL placeholder slot — handled below).
    let visible_count = table.visible_column_count();
    let no_tombstones = visible_count == table.columns.len();
    let full_width_identity = no_tombstones
        && column_indexes.len() == table.columns.len()
        && column_indexes
            .iter()
            .enumerate()
            .all(|(expected, actual)| expected == *actual);
    let row_defaults = row_default_plans(&table, &column_indexes)?;
    // A sorted projection can be expanded backwards without overwriting any
    // source value. Defaults with expressions retain the canonical builder's
    // evaluation order, including expressions on explicitly supplied columns.
    let expand_in_place = column_indexes.windows(2).all(|pair| pair[0] < pair[1])
        && table
            .columns
            .iter()
            .all(|column| column.default_expr.is_none());
    let missing_positions: Vec<_> = if expand_in_place && !full_width_identity {
        let mut supplied = column_indexes.iter().peekable();
        (0..table.columns.len())
            .filter(|column| {
                if supplied.peek().is_some_and(|&&index| index == *column) {
                    supplied.next();
                    false
                } else {
                    true
                }
            })
            .collect()
    } else {
        Vec::new()
    };
    let has_generated = table
        .columns
        .iter()
        .any(|column| column.generated_expr.is_some());
    for (row_index, row) in rows.iter_mut().enumerate() {
        crate::engine::cancel::check_cancelled()?;
        if row.len() != column_indexes.len() {
            return Err(error(
                crate::error::catalog::ER_WRONG_VALUE_COUNT_ON_ROW,
                "column count does not match value count",
            ));
        }
        if full_width_identity {
            if has_generated {
                db.materialize_generated_columns_for_insert(&table, row)
                    .map_err(|err| err.with_input_row_number(row_index + 1))?;
            }
            continue;
        }
        if expand_in_place {
            expand_ordered_insert_row(&table, &column_indexes, &missing_positions, row);
            enforce_missing_required_columns(&table, row, &missing_required, false)?;
            if has_generated {
                db.materialize_generated_columns_for_insert(&table, row)
                    .map_err(|err| err.with_input_row_number(row_index + 1))?;
            }
            continue;
        }
        let supplied = std::mem::take(row);
        // Build a full-width row indexed by physical_pos. Dropped
        // tombstones get NULL — the read path filters them out, but
        // the heap row codec is positional so we must still emit a
        // value for the slot to keep later columns at the correct
        // index. Public/WriteOnly columns get their declared default
        // unless overridden by the user-supplied value below.
        let mut values: Vec<Value> = table
            .columns
            .iter()
            .enumerate()
            .map(|(index, column)| {
                if column.state == crate::storage::ColumnState::Dropped
                    || (column.default_expr.is_some() && column_indexes.contains(&index))
                {
                    Value::Null
                } else {
                    resolve_column_default(column)
                }
            })
            .collect();
        for (idx, value) in column_indexes.iter().zip(supplied) {
            values[*idx] = value;
        }
        materialize_row_defaults(db, &table, &mut values, &row_defaults)?;
        // The plain (non-IGNORE) VALUES path: IGNORE/REPLACE/ODKU are routed to
        // `execute_insert_with_conflict`, so `ignore` is always false here.
        enforce_missing_required_columns(&table, &mut values, &missing_required, false)?;
        db.materialize_generated_columns_for_insert(&table, &mut values)
            .map_err(|err| err.with_input_row_number(row_index + 1))?;
        *row = values;
    }
    let inserted = if autoinc_fast {
        db.insert_rows_autoinc_fast_detailed(txn, table_name, rows)?
    } else {
        db.insert_rows_detailed(txn, table_name, rows)?
    };
    crate::engine::api::set_statement_insert_id(inserted.first_insert_id);
    if inserted.first_insert_id == 0 {
        crate::engine::api::set_statement_ok_insert_id(inserted.last_copied_insert_id);
    }
    let affected_rows = inserted.row_ids.len() as u64;
    if returning.is_none() {
        return Ok(QueryResponse::OkAffected { affected_rows });
    }
    let mut collector = super::returning::ReturningCollector::new(
        returning,
        &table,
        super::returning::DefaultImage::New,
        target_alias,
    )?;
    for (ordinal, row_id) in inserted.row_ids.iter().copied().enumerate() {
        let _partition = inserted
            .storage_ids
            .get(ordinal)
            .map(|storage_id| super::partition_router::push_pruned_partitions(vec![*storage_id]));
        let identity = inserted_row_ref(&table, &inserted.storage_ids, ordinal, row_id)?;
        let row = db
            .read_row_at(&table, identity.storage_id, row_id, txn)?
            .ok_or_else(|| {
                error(
                    crate::error::catalog::ER_UNKNOWN_ERROR,
                    "inserted row disappeared before RETURNING",
                )
            })?;
        collector.push_with_refs(None, Some(&row.values), None, Some(identity))?;
    }
    Ok(collector.finish(QueryResponse::OkAffected { affected_rows }))
}

pub(super) fn insert_column_indexes(
    table: &TableSchema,
    columns: Option<&[String]>,
) -> Result<Vec<usize>, QueryError> {
    let insert_columns = match columns {
        Some(columns) => columns,
        None => {
            // INSERT without an explicit column list expects values
            // for every logically-visible column — Dropped tombstones
            // get filled with NULL by the row-build path. Indices are
            // returned in `iter_visible_columns` (declaration) order
            // so that user-supplied positional values land in the
            // matching physical slot.
            return Ok(table.iter_select_columns().map(|(idx, _)| idx).collect());
        }
    };
    let mut column_indexes = Vec::with_capacity(insert_columns.len());
    let mut seen = 0u128;
    let mut wide = (table.columns.len() > u128::BITS as usize)
        .then(|| HashSet::with_capacity(insert_columns.len()));
    for column in insert_columns {
        let idx = table.column_index(column)?;
        let new = if let Some(wide) = &mut wide {
            wide.insert(idx)
        } else {
            let bit = 1u128 << idx;
            let new = seen & bit == 0;
            seen |= bit;
            new
        };
        if !new {
            return Err(error(
                crate::error::catalog::ER_FIELD_SPECIFIED_TWICE,
                format!("column '{}' specified twice", column),
            ));
        }
        column_indexes.push(idx);
    }
    Ok(column_indexes)
}

pub(super) fn insert_targets_generated(
    table: &TableSchema,
    columns: Option<&[String]>,
) -> Result<Option<usize>, QueryError> {
    let column_indexes = insert_column_indexes(table, columns)?;
    Ok(column_indexes
        .into_iter()
        .find(|idx| table.columns[*idx].generated_expr.is_some()))
}

fn expr_is_default_for_column(expr: &Expr, column: &str) -> bool {
    match expr {
        Expr::Default(None) => true,
        Expr::Default(Some(name)) => name.eq_ignore_ascii_case(column),
        _ => false,
    }
}

fn generated_column_assignment_error(table: &TableSchema, column: usize) -> QueryError {
    error(
        crate::error::catalog::ER_NON_DEFAULT_VALUE_FOR_GENERATED_COLUMN,
        format!(
            "The value specified for generated column '{}' in table '{}' is not allowed.",
            table.columns[column].name, table.name
        ),
    )
}

/// Nonpartitioned detailed inserts intentionally omit the redundant storage vector.
fn inserted_row_ref(
    table: &TableSchema,
    storage_ids: &[u64],
    ordinal: usize,
    row_id: crate::storage::RowId,
) -> Result<crate::storage::DmlRowRef, QueryError> {
    let storage_id = if table.is_partitioned() {
        *storage_ids.get(ordinal).ok_or_else(|| {
            error(
                crate::error::catalog::ER_UNKNOWN_ERROR,
                "INSERT lost partition storage identity",
            )
        })?
    } else {
        table.id
    };
    Ok(crate::storage::DmlRowRef { storage_id, row_id })
}

#[cfg(test)]
mod panic_tests {
    use super::*;

    #[test]
    fn parallel_insert_worker_panic_aborts_the_statement() {
        let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
        let engine = StorageQueryEngine::open(dir.path()).unwrap();
        engine.execute("CREATE TABLE panic_src (id INT)").unwrap();
        engine.execute("INSERT INTO panic_src VALUES (42)").unwrap();
        engine.execute("CREATE TABLE panic_dst (id INT)").unwrap();

        PANIC_AFTER_PARALLEL_INSERT.with(|flag| flag.set(true));
        let result = engine.execute("INSERT INTO panic_dst SELECT id FROM panic_src");
        let pending = PANIC_AFTER_PARALLEL_INSERT.with(|flag| flag.replace(false));
        assert!(!pending, "statement did not enter the parallel insert path");
        assert!(result.unwrap_err().message().contains("worker panicked"));
        let QueryResponse::ResultSet(result) = engine.execute("SELECT id FROM panic_dst").unwrap()
        else {
            panic!("expected result set");
        };
        assert!(result.rows.is_empty());
    }
}
