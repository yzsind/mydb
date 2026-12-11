//! Conservative flattening of an aggregate over a grouped derived table.
//!
//! Recognised shape:
//!
//! ```sql
//! SELECT <exprs over d.k / SUM(d.s) ...>
//! FROM (SELECT <group key expression> AS k, SUM(<arg>) AS s, ...
//!       FROM <source> [WHERE ...] GROUP BY <inner keys>) d
//! GROUP BY d.k [WITH ROLLUP]
//! ```
//!
//! is rewritten into a single aggregation over `<source>`: the outer
//! aggregate over the inner aggregate alias collapses (`SUM(SUM(x))` ->
//! `SUM(x)`), references to the inner group-key output are replaced by the
//! inner group-key expression, and the derived table disappears. Grouping and
//! `WITH ROLLUP` are preserved.
//!
//! Every unsupported shape keeps the original query: HAVING, DISTINCT, LIMIT,
//! grouping sets, window functions, outer joins/filters, any aggregate other
//! than a plain `SUM` over an inner plain `SUM`, and any projection expression
//! whose grouping dependency cannot be proven from the inner group keys.

use super::build_column_scope;
use crate::parser::{Expr, GroupByModifier, Select, SelectItem, SubQuery};
use crate::storage::Database;
use std::collections::HashMap;

/// Flatten matching aggregate-over-grouped-derived-table blocks in `select`.
///
/// Returns how many query blocks were collapsed. The rewrite is attempted
/// repeatedly at one level so a chain of grouped derived tables collapses in
/// one planning pass, then descends into the remaining derived/join sources.
pub(crate) fn flatten_grouped_derived(db: &Database, select: &mut Select) -> usize {
    let mut applied = 0usize;
    while let Some(merged) = build_merged_select(db, select) {
        *select = merged;
        applied += 1;
    }
    if let Some(inner) = select.derived.as_mut().and_then(SubQuery::as_select_mut) {
        applied += flatten_grouped_derived(db, inner);
    }
    for join in &mut select.joins {
        if let Some(inner) = join.derived.as_mut().and_then(SubQuery::as_select_mut) {
            applied += flatten_grouped_derived(db, inner);
        }
    }
    applied
}

/// One inner projection column exposed by the derived table.
struct DerivedColumn {
    /// Expression the derived table computes for this output column.
    expr: Expr,
    /// `SUM(arg)` argument when this output is an aggregate the outer query
    /// may collapse; `None` for a plain (group-key-derived) value or for an
    /// aggregate expression that the outer query must not reference.
    sum_arg: Option<Expr>,
    /// True when the output is a scalar expression without aggregate state,
    /// so it may be substituted directly into the merged group/projection.
    plain: bool,
}

impl DerivedColumn {
    fn as_plain(&self) -> Option<&Expr> {
        self.plain.then_some(&self.expr)
    }
}

struct Translation<'a> {
    derived_alias: &'a str,
    columns: &'a HashMap<String, DerivedColumn>,
    /// Inner output names whose value is a deterministic function of the inner
    /// group keys. Referencing one of these in the outer projection is safe.
    group_values: &'a HashMap<String, Expr>,
}

fn build_merged_select(db: &Database, outer: &Select) -> Option<Select> {
    if !outer_is_candidate(outer) {
        return None;
    }
    let source = outer.from.first()?;
    let derived_alias = source.alias.as_deref().unwrap_or(source.name.as_str());
    let inner = outer.derived.as_ref()?.as_select()?;
    if !inner_is_candidate(inner) {
        return None;
    }
    let scope = build_column_scope(db, inner, None).ok()?;
    let columns = derived_columns(inner, source)?;
    let inner_group_keys = normalized_group_keys(inner, &scope, &columns)?;

    // Every outer group expression must be a direct reference to a derived
    // column that is provably constant within one inner group. This proves the
    // outer partition refines/coarsens the inner one, so summing inner group
    // results is equivalent to summing the flattened input rows.
    let mut group_values = HashMap::new();
    for (name, column) in &columns {
        if column.sum_arg.is_some() {
            continue;
        }
        if expr_is_function_of(&column.expr, &inner_group_keys) {
            group_values.insert(name.clone(), column.expr.clone());
        }
    }
    let mut merged_group_by = Vec::with_capacity(outer.group_by.len());
    for key in &outer.group_by {
        let name = derived_reference(key, derived_alias)?;
        if !group_values.contains_key(&name) {
            return None;
        }
        merged_group_by.push(group_values[&name].clone());
    }

    let translation = Translation {
        derived_alias,
        columns: &columns,
        group_values: &group_values,
    };
    let mut collapsed = false;
    let mut projection = Vec::with_capacity(outer.projection.len());
    for item in &outer.projection {
        let SelectItem::Expr { expr, alias } = item else {
            return None;
        };
        projection.push(SelectItem::Expr {
            expr: translate_outer_expr(expr, &translation, &mut collapsed)?,
            alias: alias.clone(),
        });
    }
    if !collapsed {
        return None;
    }
    // ORDER BY is carried over unchanged; only output aliases keep the same
    // meaning once the derived boundary is gone.
    for order in &outer.order_by {
        let Expr::Identifier(name) = &order.expr else {
            return None;
        };
        let preserved = projection.iter().any(|item| {
            matches!(item, SelectItem::Expr { alias: Some(alias), .. }
                if alias.eq_ignore_ascii_case(name))
        });
        if !preserved {
            return None;
        }
    }

    let mut merged = inner.clone();
    merged.projection = projection;
    merged.group_by = merged_group_by;
    merged.group_by_modifier = outer.group_by_modifier;
    merged.grouping_sets = outer.grouping_sets.clone();
    merged.having = None;
    merged.order_by = outer.order_by.clone();
    merged.limit = None;
    merged.offset = None;
    merged.distinct = false;
    merged.no_merge = false;
    merged.for_update = false;
    merged.lock_clause = None;
    merged.sql_calc_found_rows = false;
    merged.named_windows.clear();
    merged.rls_security_context = None;
    merged.rls_expression_settings = None;
    merged
        .hint_warnings
        .extend(outer.hint_warnings.iter().cloned());
    Some(merged)
}

/// Outer block shape that may lose its single derived source.
fn outer_is_candidate(select: &Select) -> bool {
    select.rls_security_context.is_none()
        && select.rls_expression_settings.is_none()
        && !select.no_merge
        && !select.straight_join
        && select.values.is_none()
        && select.json_table.is_none()
        && select.from.len() == 1
        && select
            .derived
            .as_ref()
            .and_then(SubQuery::as_select)
            .is_some()
        && select.joins.is_empty()
        && select.selection.is_none()
        && !select.group_by.is_empty()
        && match select.group_by_modifier {
            GroupByModifier::None => select.grouping_sets.is_empty(),
            GroupByModifier::Rollup => is_plain_rollup_sets(select),
            GroupByModifier::Cube | GroupByModifier::GroupingSets => false,
        }
        && select.having.is_none()
        && select.limit.is_none()
        && select.offset.is_none()
        && !select.distinct
        && !select.for_update
        && select.lock_clause.is_none()
        && !select.sql_calc_found_rows
        && select.named_windows.is_empty()
        && select.query_hints.is_empty()
        && select.projection.iter().all(|item| {
            matches!(
                item,
                SelectItem::Expr { expr, .. } if !expr_contains_window_or_subquery(expr)
            )
        })
        && select
            .order_by
            .iter()
            .all(|order| !expr_contains_window_or_subquery(&order.expr))
        && select
            .group_by
            .iter()
            .all(|key| !expr_contains_window_or_subquery(key))
}

/// `WITH ROLLUP` is expanded by the parser into the prefix grouping sets for
/// its keys (`[[0], [0,1], ..., []]`). Accept only that canonical expansion so
/// a user-written `GROUPING SETS` list is never mistaken for ROLLUP.
fn is_plain_rollup_sets(select: &Select) -> bool {
    let width = select.group_by.len();
    if select.grouping_sets.is_empty() {
        return true;
    }
    if select.grouping_sets.len() != width + 1 {
        return false;
    }
    select
        .grouping_sets
        .iter()
        .enumerate()
        .all(|(position, set)| {
            let len = width - position;
            set.len() == len && set.iter().copied().eq(0..len)
        })
}

/// Inner derived block shape whose grouped output can be re-aggregated.
fn inner_is_candidate(select: &Select) -> bool {
    select.rls_security_context.is_none()
        && select.rls_expression_settings.is_none()
        && !select.no_merge
        && !select.distinct
        && !select.group_by.is_empty()
        && select.group_by_modifier == GroupByModifier::None
        && select.grouping_sets.is_empty()
        && select.having.is_none()
        && select.limit.is_none()
        && select.offset.is_none()
        && select.order_by.is_empty()
        && !select.for_update
        && select.lock_clause.is_none()
        && !select.sql_calc_found_rows
        && select.named_windows.is_empty()
        && !select.projection.is_empty()
        && select
            .projection
            .iter()
            .all(|item| matches!(item, SelectItem::Expr { .. }))
        && select
            .projection
            .iter()
            .all(|item| matches!(item, SelectItem::Expr { expr, .. } if !expr_contains_window_or_subquery(expr)))
        && select
            .group_by
            .iter()
            .all(|key| plain_scalar_expr(key))
        && select
            .selection
            .as_ref()
            .is_none_or(|filter| !expr_contains_subquery(filter))
}

/// Map each derived output name to the expression the inner block computes.
fn derived_columns(
    inner: &Select,
    source: &crate::parser::TableRef,
) -> Option<HashMap<String, DerivedColumn>> {
    let exprs: Vec<&Expr> = inner
        .projection
        .iter()
        .map(|item| match item {
            SelectItem::Expr { expr, .. } => Some(expr),
            SelectItem::Wildcard | SelectItem::QualifiedWildcard(_) => None,
        })
        .collect::<Option<_>>()?;
    let names: Vec<String> = if source.column_aliases.is_empty() {
        inner
            .projection
            .iter()
            .map(|item| match item {
                SelectItem::Expr { expr, alias } => alias
                    .clone()
                    .or_else(|| super::expr_column_name(expr).map(str::to_string)),
                _ => None,
            })
            .collect::<Option<_>>()?
    } else {
        if source.column_aliases.len() != exprs.len() {
            return None;
        }
        source.column_aliases.clone()
    };
    let mut columns = HashMap::with_capacity(names.len());
    for (name, expr) in names.into_iter().zip(exprs) {
        let key = name.to_ascii_lowercase();
        if columns.contains_key(&key) {
            return None;
        }
        let sum_arg = match sum_argument(expr) {
            Some(Ok(arg)) => Some(arg),
            Some(Err(())) => return None,
            None => None,
        };
        // Expressions such as a ratio CASE contain aggregate calls and are
        // not themselves a group value.  They are harmless when the outer
        // query does not reference them; keep the column with plain=false so
        // outer translation refuses a reference instead of rejecting the
        // whole block up front.
        let plain = !contains_aggregate(expr);
        columns.insert(
            key,
            DerivedColumn {
                expr: expr.clone(),
                sum_arg,
                plain,
            },
        );
    }
    Some(columns)
}

/// `Some(Ok(arg))` for a plain `SUM(arg)`, `Some(Err(()))` for a SUM shape we
/// refuse (DISTINCT / wrong arity), `None` for a non-aggregate expression.
fn sum_argument(expr: &Expr) -> Option<Result<Expr, ()>> {
    let Expr::Function {
        name,
        args,
        distinct,
    } = expr
    else {
        return None;
    };
    if !name.eq_ignore_ascii_case("SUM") {
        return None;
    }
    if *distinct || args.len() != 1 || !plain_scalar_expr(&args[0]) {
        return Some(Err(()));
    }
    Some(Ok(args[0].clone()))
}

/// Inner group keys with `GROUP BY <select alias>` resolved the way MySQL
/// does: a visible FROM column wins, otherwise the alias expression is used.
fn normalized_group_keys(
    inner: &Select,
    scope: &super::ColumnScope<'_>,
    columns: &HashMap<String, DerivedColumn>,
) -> Option<Vec<Expr>> {
    let mut keys = Vec::with_capacity(inner.group_by.len());
    for key in &inner.group_by {
        let resolved = match key {
            Expr::Identifier(name) => {
                let lower = name.to_ascii_lowercase();
                if let Some(column) = columns.get(&lower) {
                    // The grouped derived output is what the outer query
                    // re-aggregates.  When the group key names that output,
                    // group by the derived expression rather than a source
                    // column that happens to share its name.
                    if let Some(candidate) = column.as_plain() {
                        if plain_scalar_expr(candidate) && !contains_nondeterministic(candidate) {
                            candidate.clone()
                        } else if scope.column_matches(None, name, true) == 0 {
                            return None;
                        } else {
                            key.clone()
                        }
                    } else if scope.column_matches(None, name, true) == 0 {
                        return None;
                    } else {
                        key.clone()
                    }
                } else if scope.column_matches(None, name, true) == 0 {
                    return None;
                } else {
                    key.clone()
                }
            }
            _ => key.clone(),
        };
        if !plain_scalar_expr(&resolved) || contains_nondeterministic(&resolved) {
            return None;
        }
        keys.push(resolved);
    }
    Some(keys)
}

/// Resolve a bare or derived-qualified column reference to its lowercase
/// derived output name.
fn derived_reference(expr: &Expr, derived_alias: &str) -> Option<String> {
    match expr {
        Expr::Identifier(name) => Some(name.to_ascii_lowercase()),
        Expr::CompoundIdentifier(parts)
            if parts.len() == 2 && parts[0].eq_ignore_ascii_case(derived_alias) =>
        {
            Some(parts[1].to_ascii_lowercase())
        }
        _ => None,
    }
}

/// Rewrite an outer projection expression onto the derived table's own FROM
/// clause. `collapsed` is set when an outer `SUM` over an inner `SUM` alias
/// folds into the inner argument.
fn translate_outer_expr(
    expr: &Expr,
    translation: &Translation<'_>,
    collapsed: &mut bool,
) -> Option<Expr> {
    match expr {
        Expr::Identifier(_) | Expr::CompoundIdentifier(_) => {
            let name = derived_reference(expr, translation.derived_alias)?;
            Some(translation.group_values.get(&name)?.clone())
        }
        Expr::Function {
            name,
            args,
            distinct,
        } if name.eq_ignore_ascii_case("SUM") => {
            if *distinct || args.len() != 1 {
                return None;
            }
            let output = derived_reference(&args[0], translation.derived_alias)?;
            let arg = translation.columns.get(&output)?.sum_arg.as_ref()?;
            *collapsed = true;
            Some(Expr::Function {
                name: name.clone(),
                args: vec![arg.clone()],
                distinct: false,
            })
        }
        Expr::Function {
            name,
            args,
            distinct,
        } => {
            if super::is_aggregate_function(name)
                || name.eq_ignore_ascii_case("GROUPING")
                || *distinct
            {
                return None;
            }
            let mut rewritten = Vec::with_capacity(args.len());
            for arg in args {
                rewritten.push(translate_outer_expr(arg, translation, collapsed)?);
            }
            Some(Expr::Function {
                name: name.clone(),
                args: rewritten,
                distinct: false,
            })
        }
        Expr::Unary { op, expr } => Some(Expr::Unary {
            op: *op,
            expr: Box::new(translate_outer_expr(expr, translation, collapsed)?),
        }),
        Expr::Binary { left, op, right } => Some(Expr::Binary {
            left: Box::new(translate_outer_expr(left, translation, collapsed)?),
            op: *op,
            right: Box::new(translate_outer_expr(right, translation, collapsed)?),
        }),
        Expr::IsNull(expr) => Some(Expr::IsNull(Box::new(translate_outer_expr(
            expr,
            translation,
            collapsed,
        )?))),
        Expr::IsNotNull(expr) => Some(Expr::IsNotNull(Box::new(translate_outer_expr(
            expr,
            translation,
            collapsed,
        )?))),
        Expr::InList {
            expr,
            list,
            negated,
        } => {
            let expr = Box::new(translate_outer_expr(expr, translation, collapsed)?);
            let mut rewritten = Vec::with_capacity(list.len());
            for item in list {
                rewritten.push(translate_outer_expr(item, translation, collapsed)?);
            }
            Some(Expr::InList {
                expr,
                list: rewritten,
                negated: *negated,
            })
        }
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => Some(Expr::Between {
            expr: Box::new(translate_outer_expr(expr, translation, collapsed)?),
            low: Box::new(translate_outer_expr(low, translation, collapsed)?),
            high: Box::new(translate_outer_expr(high, translation, collapsed)?),
            negated: *negated,
        }),
        Expr::Like {
            expr,
            pattern,
            negated,
            escape_char,
        } => Some(Expr::Like {
            expr: Box::new(translate_outer_expr(expr, translation, collapsed)?),
            pattern: Box::new(translate_outer_expr(pattern, translation, collapsed)?),
            negated: *negated,
            escape_char: *escape_char,
        }),
        Expr::Case {
            operand,
            conditions,
            results,
            else_result,
        } => {
            let operand = match operand {
                Some(operand) => Some(Box::new(translate_outer_expr(
                    operand,
                    translation,
                    collapsed,
                )?)),
                None => None,
            };
            let mut rewritten_conditions = Vec::with_capacity(conditions.len());
            for condition in conditions.iter() {
                rewritten_conditions.push(translate_outer_expr(condition, translation, collapsed)?);
            }
            let mut rewritten_results = Vec::with_capacity(results.len());
            for result in results {
                rewritten_results.push(translate_outer_expr(result, translation, collapsed)?);
            }
            let else_result = match else_result {
                Some(expr) => Some(Box::new(translate_outer_expr(
                    expr,
                    translation,
                    collapsed,
                )?)),
                None => None,
            };
            Some(Expr::Case {
                operand,
                conditions: rewritten_conditions.into_boxed_slice(),
                results: rewritten_results,
                else_result,
            })
        }
        Expr::Tuple(items) => {
            let mut rewritten = Vec::with_capacity(items.len());
            for item in items {
                rewritten.push(translate_outer_expr(item, translation, collapsed)?);
            }
            Some(Expr::Tuple(rewritten))
        }
        Expr::Literal(_)
        | Expr::BoundValue(_)
        | Expr::Placeholder(_)
        | Expr::UserVariable(_)
        | Expr::SystemVariable { .. }
        | Expr::Grouping(_) => Some(expr.clone()),
        // Subqueries, window functions, grouping-column references, DEFAULTs
        // and any other aggregate are not rewritten.
        Expr::Wildcard
        | Expr::Default(_)
        | Expr::DefaultQualified(_)
        | Expr::GroupKeyRef { .. }
        | Expr::Subquery(_)
        | Expr::Exists { .. }
        | Expr::InSubquery { .. }
        | Expr::QuantifiedComparison { .. }
        | Expr::WindowFunction { .. } => None,
    }
}

/// True when `expr` is built exclusively from the inner group-key expressions,
/// literals, session-invariant values and deterministic scalar functions.
/// This is what makes an inner output column constant within an inner group.
fn expr_is_function_of(expr: &Expr, keys: &[Expr]) -> bool {
    if keys.iter().any(|key| key == expr) {
        return true;
    }
    match expr {
        Expr::Literal(_)
        | Expr::BoundValue(_)
        | Expr::Placeholder(_)
        | Expr::UserVariable(_)
        | Expr::SystemVariable { .. } => true,
        Expr::Unary { expr, .. } | Expr::IsNull(expr) | Expr::IsNotNull(expr) => {
            expr_is_function_of(expr, keys)
        }
        Expr::Binary { left, right, .. } => {
            expr_is_function_of(left, keys) && expr_is_function_of(right, keys)
        }
        Expr::InList { expr, list, .. } => {
            expr_is_function_of(expr, keys)
                && list.iter().all(|item| expr_is_function_of(item, keys))
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            expr_is_function_of(expr, keys)
                && expr_is_function_of(low, keys)
                && expr_is_function_of(high, keys)
        }
        Expr::Like { expr, pattern, .. } => {
            expr_is_function_of(expr, keys) && expr_is_function_of(pattern, keys)
        }
        Expr::Case {
            operand,
            conditions,
            results,
            else_result,
        } => {
            operand
                .as_ref()
                .is_none_or(|expr| expr_is_function_of(expr, keys))
                && conditions
                    .iter()
                    .all(|condition| expr_is_function_of(condition, keys))
                && results
                    .iter()
                    .all(|result| expr_is_function_of(result, keys))
                && else_result
                    .as_ref()
                    .is_none_or(|expr| expr_is_function_of(expr, keys))
        }
        Expr::Function {
            name,
            args,
            distinct,
        } => {
            !*distinct
                && !super::is_aggregate_function(name)
                && !name.eq_ignore_ascii_case("GROUPING")
                && !crate::storage::schema::is_nondeterministic_function(name)
                && args.iter().all(|arg| expr_is_function_of(arg, keys))
        }
        Expr::GroupKeyRef { expr, .. } => expr_is_function_of(expr, keys),
        Expr::Tuple(items) => items.iter().all(|item| expr_is_function_of(item, keys)),
        Expr::Identifier(_)
        | Expr::CompoundIdentifier(_)
        | Expr::Wildcard
        | Expr::Default(_)
        | Expr::DefaultQualified(_)
        | Expr::Grouping(_)
        | Expr::Subquery(_)
        | Expr::Exists { .. }
        | Expr::InSubquery { .. }
        | Expr::QuantifiedComparison { .. }
        | Expr::WindowFunction { .. } => false,
    }
}

/// Scalar expression without aggregates, windows, subqueries or GROUPING.
fn plain_scalar_expr(expr: &Expr) -> bool {
    match expr {
        Expr::Identifier(_)
        | Expr::CompoundIdentifier(_)
        | Expr::UserVariable(_)
        | Expr::SystemVariable { .. }
        | Expr::Literal(_)
        | Expr::BoundValue(_)
        | Expr::Placeholder(_) => true,
        Expr::Unary { expr, .. } | Expr::IsNull(expr) | Expr::IsNotNull(expr) => {
            plain_scalar_expr(expr)
        }
        Expr::Binary { left, right, .. } => plain_scalar_expr(left) && plain_scalar_expr(right),
        Expr::InList { expr, list, .. } => {
            plain_scalar_expr(expr) && list.iter().all(plain_scalar_expr)
        }
        Expr::Between {
            expr, low, high, ..
        } => plain_scalar_expr(expr) && plain_scalar_expr(low) && plain_scalar_expr(high),
        Expr::Like { expr, pattern, .. } => plain_scalar_expr(expr) && plain_scalar_expr(pattern),
        Expr::Case {
            operand,
            conditions,
            results,
            else_result,
        } => {
            operand.as_ref().is_none_or(|expr| plain_scalar_expr(expr))
                && conditions.iter().all(plain_scalar_expr)
                && results.iter().all(plain_scalar_expr)
                && else_result
                    .as_ref()
                    .is_none_or(|expr| plain_scalar_expr(expr))
        }
        Expr::Function { name, args, .. } => {
            !super::is_aggregate_function(name)
                && !name.eq_ignore_ascii_case("GROUPING")
                && args.iter().all(plain_scalar_expr)
        }
        Expr::GroupKeyRef { expr, .. } => plain_scalar_expr(expr),
        Expr::Tuple(items) => items.iter().all(plain_scalar_expr),
        Expr::Wildcard
        | Expr::Default(_)
        | Expr::DefaultQualified(_)
        | Expr::Grouping(_)
        | Expr::Subquery(_)
        | Expr::Exists { .. }
        | Expr::InSubquery { .. }
        | Expr::QuantifiedComparison { .. }
        | Expr::WindowFunction { .. } => false,
    }
}

/// Volatile function calls anywhere in `expr`. Group keys built from them do
/// not denote a stable partition, so the rewrite must not use them.
fn contains_nondeterministic(expr: &Expr) -> bool {
    match expr {
        Expr::Function { name, args, .. } => {
            crate::storage::schema::is_nondeterministic_function(name)
                || args.iter().any(contains_nondeterministic)
        }
        Expr::Unary { expr, .. } | Expr::IsNull(expr) | Expr::IsNotNull(expr) => {
            contains_nondeterministic(expr)
        }
        Expr::Binary { left, right, .. } => {
            contains_nondeterministic(left) || contains_nondeterministic(right)
        }
        Expr::InList { expr, list, .. } => {
            contains_nondeterministic(expr) || list.iter().any(contains_nondeterministic)
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            contains_nondeterministic(expr)
                || contains_nondeterministic(low)
                || contains_nondeterministic(high)
        }
        Expr::Like { expr, pattern, .. } => {
            contains_nondeterministic(expr) || contains_nondeterministic(pattern)
        }
        Expr::Case {
            operand,
            conditions,
            results,
            else_result,
        } => {
            operand
                .as_ref()
                .is_some_and(|expr| contains_nondeterministic(expr))
                || conditions.iter().any(contains_nondeterministic)
                || results.iter().any(contains_nondeterministic)
                || else_result
                    .as_ref()
                    .is_some_and(|expr| contains_nondeterministic(expr))
        }
        Expr::GroupKeyRef { expr, .. } => contains_nondeterministic(expr),
        Expr::Tuple(items) => items.iter().any(contains_nondeterministic),
        Expr::Subquery(_)
        | Expr::Exists { .. }
        | Expr::InSubquery { .. }
        | Expr::QuantifiedComparison { .. }
        | Expr::WindowFunction { .. } => true,
        _ => false,
    }
}

fn contains_aggregate(expr: &Expr) -> bool {
    match expr {
        Expr::Function { name, args, .. } => {
            super::is_aggregate_function(name) || args.iter().any(contains_aggregate)
        }
        Expr::Unary { expr, .. } | Expr::IsNull(expr) | Expr::IsNotNull(expr) => {
            contains_aggregate(expr)
        }
        Expr::Binary { left, right, .. } => contains_aggregate(left) || contains_aggregate(right),
        Expr::InList { expr, list, .. } => {
            contains_aggregate(expr) || list.iter().any(contains_aggregate)
        }
        Expr::Between {
            expr, low, high, ..
        } => contains_aggregate(expr) || contains_aggregate(low) || contains_aggregate(high),
        Expr::Like { expr, pattern, .. } => contains_aggregate(expr) || contains_aggregate(pattern),
        Expr::Case {
            operand,
            conditions,
            results,
            else_result,
        } => {
            operand
                .as_ref()
                .is_some_and(|expr| contains_aggregate(expr))
                || conditions.iter().any(contains_aggregate)
                || results.iter().any(contains_aggregate)
                || else_result
                    .as_ref()
                    .is_some_and(|expr| contains_aggregate(expr))
        }
        Expr::GroupKeyRef { expr, .. } => contains_aggregate(expr),
        Expr::Tuple(items) => items.iter().any(contains_aggregate),
        Expr::Subquery(_)
        | Expr::Exists { .. }
        | Expr::InSubquery { .. }
        | Expr::QuantifiedComparison { .. }
        | Expr::WindowFunction { .. } => true,
        _ => false,
    }
}

fn expr_contains_subquery(expr: &Expr) -> bool {
    match expr {
        Expr::Subquery(_)
        | Expr::Exists { .. }
        | Expr::InSubquery { .. }
        | Expr::QuantifiedComparison { .. } => true,
        Expr::Unary { expr, .. } | Expr::IsNull(expr) | Expr::IsNotNull(expr) => {
            expr_contains_subquery(expr)
        }
        Expr::Binary { left, right, .. } => {
            expr_contains_subquery(left) || expr_contains_subquery(right)
        }
        Expr::InList { expr, list, .. } => {
            expr_contains_subquery(expr) || list.iter().any(expr_contains_subquery)
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            expr_contains_subquery(expr)
                || expr_contains_subquery(low)
                || expr_contains_subquery(high)
        }
        Expr::Like { expr, pattern, .. } => {
            expr_contains_subquery(expr) || expr_contains_subquery(pattern)
        }
        Expr::Case {
            operand,
            conditions,
            results,
            else_result,
        } => {
            operand
                .as_ref()
                .is_some_and(|expr| expr_contains_subquery(expr))
                || conditions.iter().any(expr_contains_subquery)
                || results.iter().any(expr_contains_subquery)
                || else_result
                    .as_ref()
                    .is_some_and(|expr| expr_contains_subquery(expr))
        }
        Expr::Function { args, .. } => args.iter().any(expr_contains_subquery),
        Expr::GroupKeyRef { expr, .. } => expr_contains_subquery(expr),
        Expr::Tuple(items) => items.iter().any(expr_contains_subquery),
        _ => false,
    }
}

fn expr_contains_window_or_subquery(expr: &Expr) -> bool {
    match expr {
        Expr::WindowFunction { .. } => true,
        Expr::Subquery(_)
        | Expr::Exists { .. }
        | Expr::InSubquery { .. }
        | Expr::QuantifiedComparison { .. } => true,
        Expr::Unary { expr, .. } | Expr::IsNull(expr) | Expr::IsNotNull(expr) => {
            expr_contains_window_or_subquery(expr)
        }
        Expr::Binary { left, right, .. } => {
            expr_contains_window_or_subquery(left) || expr_contains_window_or_subquery(right)
        }
        Expr::InList { expr, list, .. } => {
            expr_contains_window_or_subquery(expr)
                || list.iter().any(expr_contains_window_or_subquery)
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            expr_contains_window_or_subquery(expr)
                || expr_contains_window_or_subquery(low)
                || expr_contains_window_or_subquery(high)
        }
        Expr::Like { expr, pattern, .. } => {
            expr_contains_window_or_subquery(expr) || expr_contains_window_or_subquery(pattern)
        }
        Expr::Case {
            operand,
            conditions,
            results,
            else_result,
        } => {
            operand
                .as_ref()
                .is_some_and(|expr| expr_contains_window_or_subquery(expr))
                || conditions.iter().any(expr_contains_window_or_subquery)
                || results.iter().any(expr_contains_window_or_subquery)
                || else_result
                    .as_ref()
                    .is_some_and(|expr| expr_contains_window_or_subquery(expr))
        }
        Expr::Function { args, .. } => args.iter().any(expr_contains_window_or_subquery),
        Expr::GroupKeyRef { expr, .. } => expr_contains_window_or_subquery(expr),
        Expr::Tuple(items) => items.iter().any(expr_contains_window_or_subquery),
        _ => false,
    }
}
