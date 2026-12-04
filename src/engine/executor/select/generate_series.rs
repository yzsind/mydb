//! Schema-only planning and execution-local binding of table-function arguments.

use super::*;
use crate::parser::GenerateSeriesSpec;
use crate::planner::SeriesKind;
use std::borrow::Cow;

pub(crate) fn output_type(
    db: &Database,
    spec: &GenerateSeriesSpec,
) -> Result<ColumnType, QueryError> {
    if matches!(&spec.step, Some(Expr::Function { name, .. }) if name.eq_ignore_ascii_case("__INTERVAL"))
    {
        return Ok(ColumnType::DateTime);
    }
    use crate::engine::expr_type::{self, ExprTypeKind, TypeContext};
    let no_column = |_: &Expr| None;
    let no_parameter = |_: usize| None;
    let parameter = |index: usize| {
        Some(
            if let Some(domain) = crate::planner::planning_parameter_domain(index) {
                domain
            } else if let Some(value) = crate::engine::params::current_param(index) {
                expr_type::infer_expr_type(
                    &Expr::BoundValue(value),
                    &TypeContext::context_free(&no_column, &no_parameter),
                )
            } else {
                expr_type::ExprType::new(
                    ExprTypeKind::Integer {
                        width: expr_type::IntegerWidth::Big,
                        unsigned: false,
                    },
                    true,
                )
            },
        )
    };
    let subquery = |select: &Select, outer: &TypeContext<'_>| {
        eval::scalar_subquery_type_with_db(db, select, outer)
    };
    let mut context = TypeContext::context_free(&no_column, &parameter);
    context.resolve_subquery = &subquery;
    let mut decimal = false;
    let mut scale = 0;
    for expr in [&spec.start, &spec.stop]
        .into_iter()
        .chain(spec.step.iter())
    {
        match expr_type::infer_expr_type(expr, &context).kind {
            ExprTypeKind::Decimal { scale: s, .. } => {
                decimal = true;
                scale = scale.max(s);
            }
            ExprTypeKind::Integer { unsigned, .. } => {
                decimal |= unsigned;
            }
            ExprTypeKind::Null | ExprTypeKind::Unknown => {}
            _ => {
                // A preliminary lateral description has no owning row yet.
                // The scope-preserving binder replaces these names with typed
                // fields before publishing metadata or opening the generator.
                let mut outer_column = false;
                crate::parser::visit::inspect_value_expr(
                    expr,
                    |node| {
                        outer_column |=
                            matches!(node, Expr::Identifier(_) | Expr::CompoundIdentifier(_));
                        true
                    },
                    |_| {},
                );
                if !outer_column {
                    return Err(crate::error::catalog::ER_NOT_SUPPORTED_YET.error(
                        "generate_series requires integer or exact DECIMAL arguments, or datetime bounds with an INTERVAL step"));
                }
            }
        }
    }
    Ok(if decimal {
        ColumnType::Decimal {
            precision: 65,
            scale,
        }
    } else {
        ColumnType::LongLong
    })
}

/// Never mutate a reusable plan: every invocation owns its evaluated bounds.
pub(super) fn bind<'a>(
    db: &Arc<Database>,
    txn: TxnView,
    series: &'a SeriesKind,
) -> Result<Cow<'a, SeriesKind>, QueryError> {
    let SeriesKind::Deferred { spec } = series else {
        return Ok(Cow::Borrowed(series));
    };
    crate::engine::cancel::check_cancelled()?;
    let mut context = eval::EvalQueryContext::default();
    context.materialize_independent_arguments = true;
    Ok(Cow::Owned(bind_spec(
        db,
        txn,
        spec,
        &PlanRow::default(),
        &mut context,
    )?))
}

fn bind_spec(
    db: &Arc<Database>,
    txn: TxnView,
    spec: &GenerateSeriesSpec,
    row: &PlanRow,
    context: &mut eval::EvalQueryContext,
) -> Result<SeriesKind, QueryError> {
    let mut evaluate = |expr: &Expr| {
        eval::eval_plan_expr_with_db(db, txn, expr, row, context).map(Expr::BoundValue)
    };
    let start = evaluate(&spec.start)?;
    let stop = evaluate(&spec.stop)?;
    let step = if let Some(step) = &spec.step {
        Some(
            if let Expr::Function {
                name,
                args,
                distinct,
            } = step
            {
                if name.eq_ignore_ascii_case("__INTERVAL") {
                    Expr::Function {
                        name: name.clone(),
                        args: args.iter().map(&mut evaluate).collect::<Result<_, _>>()?,
                        distinct: *distinct,
                    }
                } else {
                    evaluate(step)?
                }
            } else {
                evaluate(step)?
            },
        )
    } else {
        None
    };
    let bound = GenerateSeriesSpec {
        start,
        stop,
        step,
        with_ordinality: spec.with_ordinality,
        column_aliases: Vec::new(),
    };
    let (bound, _) = crate::planner::evaluated_series(&bound)?;
    Ok(bound)
}

/// Session variables have mutable SQL domains. Re-describe those sources on
/// each execution rather than reusing a schema inferred from an older value.
pub(in crate::engine::executor) fn needs_runtime_description(select: &Select) -> bool {
    select
        .from
        .iter()
        .chain(select.joins.iter().map(|join| &join.table))
        .filter_map(|table| table.generate_series.as_deref())
        .any(|spec| {
            [&spec.start, &spec.stop]
                .into_iter()
                .chain(spec.step.iter())
                .any(|expr| {
                    crate::parser::visit::any_expr(expr, |node| {
                        matches!(node, Expr::UserVariable(_))
                    })
                })
        })
}

pub(super) fn source(query: &SubQuery) -> Option<(&Select, &GenerateSeriesSpec)> {
    let query = query.as_select()?;
    if query.from.len() != 1
        || !query.joins.is_empty()
        || query.derived.is_some()
        || query.projection != [SelectItem::Wildcard]
    {
        return None;
    }
    Some((query, query.from[0].generate_series.as_deref()?))
}

/// A correlated function is evaluated in lexical FROM order. Each invocation
/// streams its RHS batches; only joined rows are retained, with a query charge.
/// One evaluator survives all invocations so independent scalar SQL is memoized
/// once while correlated scalar SQL keeps its ordinary outer-binding keys.
pub(super) fn lateral_join(
    db: &Arc<Database>,
    txn: TxnView,
    left_rows: Vec<PlanRow>,
    table: &TableRef,
    derived: &SubQuery,
    join_type: crate::parser::JoinType,
    condition: Option<&Expr>,
    left_sources: &[MaterializedSource],
    charge: &mut super::super::mem_budget::ScopedCharge,
) -> Result<(Vec<PlanRow>, MaterializedSource), QueryError> {
    use crate::parser::JoinType;
    let (query, spec) = source(derived).expect("series lateral source");
    let null_left = null_plan_row_for_sources(left_sources);
    let (described, bindings) = eval::bind_correlated_subquery(db, query, &null_left);
    let columns = describe_select_columns(db, &described)?;
    let alias = table.alias.clone().unwrap_or_else(|| table.name.clone());
    let metadata = MaterializedSource {
        alias: alias.clone(),
        table_name: alias,
        columns: columns.clone(),
        rows: SourceRows::Owned(Vec::new()),
    };
    if !bindings.is_empty() && matches!(join_type, JoinType::Right | JoinType::Full) {
        return Err(crate::error::catalog::ER_NOT_SUPPORTED_YET.error(
            "RIGHT/FULL JOIN cannot preserve a generate_series source that depends on its left side"));
    }
    if left_rows.is_empty() && !matches!(join_type, JoinType::Right | JoinType::Full) {
        return Ok((Vec::new(), metadata));
    }
    let mut context = eval::EvalQueryContext::default();
    context.materialize_independent_arguments = true;
    let independent = if bindings.is_empty() {
        Some(bind_spec(db, txn, spec, &null_left, &mut context)?)
    } else {
        None
    };
    let make_plan = |series| PhysicalPlan::GenerateSeries {
        series,
        relation: metadata.alias.clone(),
        output_name: columns[0].name.clone(),
        with_ordinality: spec.with_ordinality,
        ordinality_name: columns.get(1).map(|c| c.name.clone()).unwrap_or_default(),
        columns: columns.clone(),
        filter: None,
        estimated_rows: 1000.0,
        cost: crate::engine::cbo::Cost::scalar(10.0),
    };
    if matches!(join_type, JoinType::Right | JoinType::Full) {
        let plan = make_plan(independent.expect("independent preserving join"));
        let mut input =
            vec_bridge::try_build_generate_series_batch(db, txn, &plan)?.expect("native series");
        let mut values = Vec::new();
        while let Some(batch) = input.stream.next_batch()? {
            for index in batch.visible_indices() {
                let row: Vec<_> = batch
                    .columns()
                    .iter()
                    .map(|column| column.value_at(index))
                    .collect();
                charge.add(super::super::mem_budget::estimate_row_bytes(&row))?;
                values.push(row);
            }
        }
        let source = MaterializedSource {
            rows: SourceRows::Owned(values),
            ..metadata
        };
        // This compatibility path materializes a Cartesian upper bound. Refuse
        // before allocating it if there is no governed work area for the join.
        let width = left_rows
            .first()
            .map_or(64, |row| plan::estimate_row_bytes(row) as usize)
            .saturating_add(columns.len().saturating_mul(64));
        charge.add(
            left_rows
                .len()
                .saturating_add(1)
                .saturating_mul(source.rows.len().saturating_add(1))
                .saturating_mul(width),
        )?;
        let joined = nested_loop_join(left_rows, left_sources, &source, join_type, condition)?;
        return Ok((joined, source));
    }
    let mut out = Vec::new();
    for left in left_rows {
        crate::engine::cancel::check_cancelled()?;
        let series = match &independent {
            Some(series) => series.clone(),
            None => bind_spec(db, txn, spec, &left, &mut context)?,
        };
        let plan = make_plan(series);
        let mut input =
            vec_bridge::try_build_generate_series_batch(db, txn, &plan)?.expect("native series");
        let mut matched = false;
        'batches: while let Some(batch) = input.stream.next_batch()? {
            for index in batch.visible_indices() {
                let mut fields = left.fields.clone();
                fields.extend(
                    input
                        .template
                        .iter()
                        .zip(batch.columns())
                        .map(|(field, column)| PlanField {
                            meta: field.meta.clone(),
                            value: column.value_at(index),
                        }),
                );
                let joined = PlanRow {
                    fields,
                    ..PlanRow::default()
                };
                if condition
                    .map(|expr| eval::eval_plan_bool(expr, &joined))
                    .transpose()?
                    .unwrap_or(true)
                {
                    matched = true;
                    if matches!(join_type, JoinType::Semi | JoinType::Anti) {
                        break 'batches;
                    }
                    charge.add(plan::estimate_row_bytes(&joined) as usize)?;
                    out.push(joined);
                }
            }
        }
        if (join_type == JoinType::Left && !matched)
            || (join_type == JoinType::Semi && matched)
            || (join_type == JoinType::Anti && !matched)
        {
            let mut row = left;
            if join_type == JoinType::Left {
                row.fields.extend(null_right_fields(&metadata));
            }
            charge.add(plan::estimate_row_bytes(&row) as usize)?;
            out.push(row);
        }
    }
    Ok((out, metadata))
}
