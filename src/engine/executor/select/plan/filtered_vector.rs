//! Filter scalar columns before touching vectors; materialize only ranked rows.
use super::*;
use crate::engine::vector::hnsw_core::Scored;
use crate::engine::vector::workspace::VectorQueryCharge;
use std::collections::BinaryHeap;

mod adaptive;
mod fused;

struct FilteredPredicate {
    columns: Vec<usize>,
    compiled: Option<CompiledPredicate>,
    eval_ctx: EvalQueryContext,
}
impl FilteredPredicate {
    fn new(table: &PlanTable, filter: &Option<Expr>) -> Result<Self, QueryError> {
        let columns = predicate_column_indices(filter, &table.schema)?;
        let schema = projected_schema_view(&table.schema, &columns);
        let compiled = filter
            .as_ref()
            .and_then(|expr| CompiledPredicate::compile(expr, &schema));
        Ok(Self {
            columns,
            compiled,
            eval_ctx: EvalQueryContext::default(),
        })
    }
}

#[cfg(test)]
thread_local! {
    pub(super) static AFTER_SNAPSHOT_CHECK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        std::cell::RefCell::new(None);
}

pub(super) fn execute_filtered_vector_topk(
    db: &Arc<Database>,
    txn: TxnView,
    plan: &PhysicalPlan,
) -> Result<Vec<PlanRow>, QueryError> {
    use crate::planner::FilteredVectorStrategy;
    let PhysicalPlan::FilteredVectorTopK {
        table,
        column_index,
        scalar_access,
        query_vector,
        query_vector_expr,
        metric,
        k,
        baked_offset,
        binding,
        strategy,
        index,
        projected_columns,
        filter,
        ef_hint,
        parallel_degree,
        exact_cost,
        predicate_cost,
        order_by,
        ..
    } = plan
    else {
        unreachable!()
    };
    let txn = crate::engine::executor::temporal::txn_for_table(txn, table);
    let (k, _) = binding.resolve_k_offset(*k, *baked_offset);
    let Some(query) =
        resolve_knn_query_vector(table, *column_index, query_vector, query_vector_expr)?
    else {
        return super::scan::execute_ordered_vector_fallback(
            db,
            txn,
            table,
            filter,
            order_by,
            k,
            projected_columns
                .as_deref()
                .map(|columns| columns.as_slice()),
        );
    };
    let metric = crate::engine::vector::Metric::parse(metric).unwrap_or_default();
    validate_knn_query_vector(&query, metric)?;
    let null_score = if order_by[0].nulls_first_effective() {
        f64::NEG_INFINITY
    } else {
        f64::INFINITY
    };
    if k == 0 {
        return Ok(Vec::new());
    }
    let parallel_degree = (*parallel_degree)
        .min(crate::engine::executor::tuning::current_or_capture().scheduler_parallelism)
        .max(1);
    let mut stats = super::super::analyze_stats::FilteredVectorStats::default();
    let mut charge = VectorQueryCharge::try_new(0)?;
    let mut best: BinaryHeap<Scored<(u64, RowId)>> = BinaryHeap::new();
    let mut selection = None;
    let heap_required = db.vector_snapshot_requires_exact(&table.schema, txn)
        || db.vector_table_has_prepared_writes(&table.schema)
        || db.scan_storage_ids(&table.schema).iter().any(|sid| {
            !db.pending_vector_upsert_row_ids(txn.txn_id, table.schema.id, *sid)
                .is_empty()
        });
    #[cfg(test)]
    AFTER_SNAPSHOT_CHECK.with(|hook| {
        let callback = hook.borrow_mut().take();
        if let Some(callback) = callback {
            callback();
        }
    });
    // A current scalar index need not enumerate old scalar keys either.
    // Historical/XA/private-vector completion uses the same heap oracle as
    // the existing ANN executor, with narrow predicate decoding retained.
    let heap_access = super::scan::ordered_vector_fallback_input(table, filter, None);
    let mut scalar_access = if heap_required {
        &heap_access
    } else {
        scalar_access.as_ref()
    };
    let mut force_exact = *strategy == FilteredVectorStrategy::Exact || heap_required;
    let mut predicate = FilteredPredicate::new(table, filter)?;
    let fused = !heap_required
        && *strategy == FilteredVectorStrategy::Exact
        && fused::try_score(
            db,
            txn,
            plan,
            table,
            scalar_access,
            filter,
            &predicate,
            *column_index,
            &query,
            metric,
            null_score,
            k,
            parallel_degree,
            &mut best,
            &mut charge,
            &mut stats,
        )?;
    if !fused
        && ((!force_exact && *strategy == FilteredVectorStrategy::PrefilterAnn)
            || (*strategy == FilteredVectorStrategy::Exact && parallel_degree > 1))
    {
        let attempt = (|| {
            if !force_exact {
                if let Some(rows) = try_covering_selection(db, txn, table, scalar_access, filter)? {
                    return Ok(Arc::new(rows));
                }
            }
            let mut rows = crate::engine::vector::selection::RowSelection::new()?;
            visit_filtered_row_ids(
                db,
                txn,
                table,
                scalar_access,
                filter,
                &mut predicate,
                &mut stats,
                |sid, ids| rows.append(sid, ids),
            )?;
            rows.seal()?;
            Ok::<_, QueryError>(Arc::new(rows))
        })();
        match attempt {
            Ok(rows) => selection = Some(rows),
            Err(err) if err.is(crate::error::catalog::ER_OUTOFMEMORY) => {
                // Optional materialization must not turn a bounded streaming
                // exact query into an out-of-memory failure.
                force_exact = true;
                scalar_access = &heap_access;
                stats.fallbacks = 1;
            }
            Err(err) => return Err(err),
        }
    }
    let mut exact = force_exact;
    if !exact {
        let index = index.as_ref().expect("ANN strategy requires an index");
        let cfg = crate::engine::vector::session::current_config();
        let is_ivf = index.vector_algo() == crate::storage::schema::VectorAlgo::Ivf;
        let effort = if is_ivf {
            crate::engine::vector::session::effective_nprobe(
                &cfg,
                *ef_hint,
                index.vector_meta().default_nprobe.map(u64::from),
            )
        } else {
            crate::engine::vector::session::effective_ef_search(
                &cfg,
                *ef_hint,
                index.vector_meta().default_ef_search.map(u64::from),
                k,
            )
        };
        // Scalar work is already paid. Reprice the remaining heap, index,
        // distance and reranking work using the actual survivor count.
        if let Some(rows) = &selection {
            let (exact_work, ann_work) = crate::planner::filtered_vector_remaining_cost(
                db,
                table,
                index,
                query.dimension,
                rows.len(),
                k,
                effort,
            )?;
            exact = rows.len() == 0
                || (ef_hint.is_none() && cfg.brute_threshold != 0 && exact_work <= ann_work);
        }
        if !exact {
            exact = !search_filtered_ann(
                db,
                txn,
                table,
                index,
                *column_index,
                &query,
                metric,
                null_score,
                k,
                effort,
                filter,
                &mut predicate,
                *exact_cost,
                *predicate_cost,
                selection.clone(),
                &mut best,
                &mut charge,
                &mut stats,
            )
            .or_else(|err| {
                if err.is(crate::error::catalog::ER_OUTOFMEMORY)
                    || crate::engine::vector::persistence::is_maintenance_pending(&err)
                {
                    Ok(false)
                } else {
                    Err(err)
                }
            })?;
        }
    }
    if exact && !fused {
        if *strategy != FilteredVectorStrategy::Exact {
            stats.fallbacks = stats.fallbacks.max(1);
        }
        best.clear();
        let mut score = |sid, ids: &[RowId]| {
            score_filtered_ids(
                db,
                txn,
                table,
                sid,
                ids,
                *column_index,
                &query,
                metric,
                null_score,
                k,
                &mut best,
                &mut charge,
            )
        };
        if let Some(rows) = selection.as_ref() {
            if parallel_degree > 1 && rows.len() > k {
                super::super::analyze_stats::add_vector_runtime(
                    plan,
                    0,
                    0,
                    (parallel_degree).min(rows.len().div_ceil(256)).max(1) as u32,
                );
                stats.reranks += rows.len() as u64;
                best = score_selection_parallel(
                    db,
                    txn,
                    table,
                    rows,
                    *column_index,
                    &query,
                    metric,
                    null_score,
                    k,
                    parallel_degree,
                    &mut charge,
                )?;
            } else {
                rows.visit(|sid, ids| {
                    stats.reranks += ids.len() as u64;
                    score(sid, ids).map(|_| ())
                })?;
            }
        } else {
            // Source counters are collected separately to avoid aliasing the
            // scoring closure with the predicate evaluator's statistics.
            let mut source_stats = super::super::analyze_stats::FilteredVectorStats::default();
            let attempt = visit_filtered_row_ids(
                db,
                txn,
                table,
                scalar_access,
                filter,
                &mut predicate,
                &mut source_stats,
                |sid, ids| {
                    stats.reranks += ids.len() as u64;
                    score(sid, ids).map(|_| ())
                },
            );
            match attempt {
                Err(err)
                    if err.is(crate::error::catalog::ER_OUTOFMEMORY)
                        && !std::ptr::eq(scalar_access, &heap_access) =>
                {
                    best.clear();
                    stats.fallbacks = stats.fallbacks.max(1);
                    visit_filtered_row_ids(
                        db,
                        txn,
                        table,
                        &heap_access,
                        filter,
                        &mut predicate,
                        &mut source_stats,
                        |sid, ids| {
                            stats.reranks += ids.len() as u64;
                            score_filtered_ids(
                                db,
                                txn,
                                table,
                                sid,
                                ids,
                                *column_index,
                                &query,
                                metric,
                                null_score,
                                k,
                                &mut best,
                                &mut charge,
                            )
                            .map(|_| ())
                        },
                    )?;
                }
                other => other?,
            }
            stats.predicate_evaluations += source_stats.predicate_evaluations;
        }
    }
    // A commit or cold rebuild can advance the index coverage floor after
    // the initial snapshot check. Its new ordering cannot rank an older
    // visible vector version, even if the cursor opened the new graph cleanly.
    if !heap_required
        && (db.vector_snapshot_requires_exact(&table.schema, txn)
            || db.vector_table_has_prepared_writes(&table.schema))
    {
        drop(selection.take());
        best.clear();
        stats.fallbacks = stats.fallbacks.max(1);
        let mut fallback_stats = super::super::analyze_stats::FilteredVectorStats::default();
        visit_filtered_row_ids(
            db,
            txn,
            table,
            &heap_access,
            filter,
            &mut predicate,
            &mut fallback_stats,
            |sid, ids| {
                stats.reranks += ids.len() as u64;
                score_filtered_ids(
                    db,
                    txn,
                    table,
                    sid,
                    ids,
                    *column_index,
                    &query,
                    metric,
                    null_score,
                    k,
                    &mut best,
                    &mut charge,
                )
                .map(|_| ())
            },
        )?;
        stats.predicate_evaluations += fallback_stats.predicate_evaluations;
    }
    let output_columns = projected_columns
        .as_deref()
        .cloned()
        .unwrap_or_else(|| logical_visible_column_indices(&table.schema));
    let winners = best.into_sorted_vec();
    let mut out = Vec::new();
    let mut values = crate::util::fast_hash::AhHashMap::default();
    for sid in db.scan_storage_ids(&table.schema) {
        let ids: Vec<_> = winners
            .iter()
            .filter_map(|s| (s.id.0 == sid).then_some(s.id.1))
            .collect();
        if ids.is_empty() {
            continue;
        }
        let heap = db.cached_heap_handle(sid)?;
        for (row, v) in
            db.read_row_columns_many_with_handle(&heap, &table.schema, &ids, txn, &output_columns)?
        {
            charge.try_grow(crate::engine::executor::mem_budget::estimate_row_bytes(&v) + 128)?;
            values.insert((sid, row), v);
        }
    }
    for winner in winners {
        if let Some(values) = values.remove(&winner.id) {
            out.push(projected_values_to_plan_row(
                table,
                &output_columns,
                values,
            )?);
        }
    }
    stats.materialized += out.len() as u64;
    super::super::analyze_stats::add_vector_runtime(plan, 0, 0, 1);
    super::super::analyze_stats::add_filtered_vector_stats(plan, stats);
    Ok(out)
}

fn score_key(distance: f64, null_score: f64) -> f64 {
    // Native cosine scoring returns NaN for zero operands, which SQL exposes
    // as NULL. Represent that rank explicitly before comparing heap keys.
    if distance.is_nan() {
        null_score
    } else {
        distance
    }
}

#[allow(clippy::too_many_arguments)]
fn score_filtered_ids(
    db: &Arc<Database>,
    txn: TxnView,
    table: &PlanTable,
    sid: u64,
    ids: &[RowId],
    column: usize,
    query: &crate::vector::VectorValue,
    metric: crate::engine::vector::Metric,
    null_score: f64,
    k: usize,
    best: &mut BinaryHeap<Scored<(u64, RowId)>>,
    charge: &mut VectorQueryCharge,
) -> Result<usize, QueryError> {
    score_filtered_ids_progress(
        db, txn, table, sid, ids, column, query, metric, null_score, k, best, charge,
    )
    .map(|(count, _)| count)
}

#[allow(clippy::too_many_arguments)]
fn score_filtered_ids_progress(
    db: &Arc<Database>,
    txn: TxnView,
    table: &PlanTable,
    sid: u64,
    ids: &[RowId],
    column: usize,
    query: &crate::vector::VectorValue,
    metric: crate::engine::vector::Metric,
    null_score: f64,
    k: usize,
    best: &mut BinaryHeap<Scored<(u64, RowId)>>,
    charge: &mut VectorQueryCharge,
) -> Result<(usize, usize), QueryError> {
    let heap = db.cached_heap_handle(sid)?;
    let scores = db.score_vector_rows_many_with_handle(
        &heap,
        &table.schema,
        ids,
        txn,
        column,
        query,
        metric,
        None,
    )?;
    offer_filtered_scores(
        sid,
        scores.into_iter().map(|(row, score, _)| (row, score)),
        null_score,
        k,
        best,
        charge,
    )
}

fn offer_filtered_scores(
    sid: u64,
    scores: impl IntoIterator<Item = (RowId, f64)>,
    null_score: f64,
    k: usize,
    best: &mut BinaryHeap<Scored<(u64, RowId)>>,
    charge: &mut VectorQueryCharge,
) -> Result<(usize, usize), QueryError> {
    let mut count = 0;
    let mut changes = 0;
    for (row, distance) in scores {
        count += 1;
        let item = Scored {
            dist: score_key(distance, null_score),
            id: (sid, row),
        };
        if best.len() < k {
            if best.len() == best.capacity() {
                let extra = (k - best.len()).min(best.capacity().max(8));
                charge.try_grow(extra.saturating_mul(std::mem::size_of_val(&item)))?;
                best.try_reserve_exact(extra).map_err(|_| {
                    error(
                        crate::error::catalog::ER_OUTOFMEMORY,
                        "filtered vector Top-K allocation failed",
                    )
                })?;
            }
            best.push(item);
        } else if best.peek().is_some_and(|worst| item < *worst) {
            *best.peek_mut().unwrap() = item;
            changes += 1;
        }
    }
    Ok((count, changes))
}

#[allow(clippy::too_many_arguments)]
fn search_filtered_ann(
    db: &Arc<Database>,
    txn: TxnView,
    table: &PlanTable,
    index: &IndexSchema,
    column: usize,
    query: &crate::vector::VectorValue,
    metric: crate::engine::vector::Metric,
    null_score: f64,
    k: usize,
    base_effort: usize,
    filter: &Option<Expr>,
    predicate: &mut FilteredPredicate,
    exact_cost: f64,
    predicate_cost: f64,
    selection: Option<Arc<crate::engine::vector::selection::RowSelection>>,
    best: &mut BinaryHeap<Scored<(u64, RowId)>>,
    charge: &mut VectorQueryCharge,
    stats: &mut super::super::analyze_stats::FilteredVectorStats,
) -> Result<bool, QueryError> {
    use crate::engine::vector::session::{current_config, effective_rerank_mult, IterativeScan};
    let cfg = current_config();
    let is_ivf = index.vector_algo() == crate::storage::schema::VectorAlgo::Ivf;
    let mode = if is_ivf {
        cfg.ivf_iterative_scan
    } else {
        cfg.iterative_scan
    };
    let max_scan = if is_ivf {
        cfg.ivf_max_scan_tuples
    } else {
        cfg.max_scan_tuples
    };
    let max_scan = if max_scan == 0 {
        usize::MAX
    } else {
        (max_scan as usize).max(k)
    };
    let multiplier = effective_rerank_mult(&cfg, index) as usize;
    let explicit_pool = multiplier != 4
        || if is_ivf {
            cfg.ivf_rerank_mult_explicit
        } else {
            cfg.hnsw_rerank_mult_explicit
        };
    let mut seen = std::collections::HashSet::new();
    let mut seen_charge = VectorQueryCharge::try_new_recoverable(0)?;
    let predicate_columns = if selection.is_none() {
        predicate.columns.as_slice()
    } else {
        &[]
    };
    let compiled = &predicate.compiled;
    let fused_predicate = if !is_ivf && selection.is_none() {
        compiled
            .as_ref()
            .filter(|predicate| predicate.page_latch_safe())
            .filter(|_| {
                crate::storage::rowid::query_column_index(&table.schema)
                    .is_none_or(|rowid| !predicate_columns.contains(&rowid))
            })
            .and_then(|compiled| fused::row_bound(&table.schema).map(|bound| (compiled, bound)))
    } else {
        None
    };
    let decoded_predicate = fused_predicate.and_then(|_| {
        let filter = filter.as_ref()?;
        if predicate_columns.iter().any(|&column| {
            matches!(
                table.schema.columns[column].data_type,
                DataTypeKind::Char { .. }
            )
        }) {
            // CHAR comparison uses the normalized projected value.
            return None;
        }
        let schema = projected_schema_view(&table.schema, predicate_columns);
        DecodedPredicateProgram::compile_for_payload(filter, &schema)
            .filter(DecodedPredicateProgram::has_borrowed_string_predicate)
    });
    let eval_ctx = &mut predicate.eval_ctx;
    let mut all_complete = true;
    for sid in db.scan_storage_ids(&table.schema) {
        let mut budget = adaptive::CandidateBudget::new(
            k,
            multiplier,
            mode == IterativeScan::Off || explicit_pool,
            selection.as_ref().map(|rows| rows.partition_len(sid)),
        );
        if budget.done() {
            continue;
        }
        let mut cursor =
            db.vector_index_open_cursor(&table.schema, index, sid, query, selection.clone())?;
        cursor.max_navigation = max_scan;
        cursor.allow_predicate_navigation = mode != IterativeScan::Off && selection.is_some();
        let mut effort = base_effort;
        loop {
            crate::engine::cancel::check_cancelled()?;
            let remaining = max_scan.saturating_sub(seen.len());
            if remaining == 0 {
                all_complete = false;
                break;
            }
            let Some(batch) = db.vector_index_cursor_next(
                &table.schema,
                index,
                &mut cursor,
                effort.min(max_scan),
                budget.next_batch(remaining, mode == IterativeScan::Off),
                budget.nearing_completion(),
            )?
            else {
                // Invalidation or a backend's request for heap completion is
                // a safety fallback even when iterative widening is disabled.
                stats.navigation_visits += cursor.work.visited;
                stats.navigation_distances += cursor.work.distances;
                stats.navigation_predicate_skips += cursor.work.predicate_skips;
                stats.navigation_connectors += cursor.work.connectors;
                return Ok(false);
            };
            stats.batches += 1;
            let examined = batch.len();
            let mut ids = Vec::with_capacity(batch.len());
            for (id, _) in batch {
                if !seen.contains(&(sid, id)) {
                    seen_charge.try_grow_recoverable(64)?;
                    seen.insert((sid, id));
                    ids.push(id);
                }
            }
            stats.ann_candidates += ids.len() as u64;
            let fused_progress = if let Some((compiled, row_bound)) = fused_predicate {
                fused::try_score_ann_batch(
                    db,
                    txn,
                    table,
                    sid,
                    &mut ids,
                    column,
                    query,
                    metric,
                    predicate_columns,
                    compiled,
                    decoded_predicate.as_ref(),
                    row_bound,
                    null_score,
                    k,
                    best,
                    charge,
                    stats,
                )?
            } else {
                None
            };
            let (accepted, changes) = if let Some(progress) = fused_progress {
                progress
            } else {
                let ids = if selection.is_some() {
                    ids
                } else {
                    let heap = db.cached_heap_handle(sid)?;
                    let rows = db.read_row_columns_many_with_handle(
                        &heap,
                        &table.schema,
                        &ids,
                        txn,
                        &predicate_columns,
                    )?;
                    let _batch_charge = charge_predicate_rows(&rows)?;
                    let mut kept = Vec::with_capacity(rows.len());
                    for (id, values) in rows {
                        stats.predicate_evaluations += 1;
                        let keep = match (filter, compiled.as_ref()) {
                            (None, _) => true,
                            (_, Some(p)) => p.eval(&values)?,
                            (Some(expr), None) => {
                                let row = projected_values_to_plan_row(
                                    table,
                                    &predicate_columns,
                                    values,
                                )?;
                                eval_plan_bool_with_db(db, txn, expr, &row, eval_ctx)?
                            }
                        };
                        if keep {
                            kept.push(id);
                        }
                    }
                    kept
                };
                stats.reranks += ids.len() as u64;
                score_filtered_ids_progress(
                    db, txn, table, sid, &ids, column, query, metric, null_score, k, best, charge,
                )?
            };
            let checks = budget.checks();
            budget.observe(examined, accepted, changes);
            stats.quality_rounds += budget.checks() - checks;
            stats.topk_updates += changes as u64;
            if cursor.navigation_incomplete {
                all_complete = false;
                break;
            }
            if budget.done() {
                break;
            }
            if mode == IterativeScan::Off {
                break;
            }
            if cursor.exhausted() {
                // Graph/list exhaustion cannot establish that every visible
                // relational row was considered or replace the rerank target.
                all_complete = false;
                break;
            }
            // Let the HNSW cursor refine its retained frontier incrementally
            // when the next validation batch can end candidate collection.
            if (is_ivf || !budget.nearing_completion()) && cursor.hnsw.pending_len() == 0 {
                if effort >= max_scan {
                    all_complete = false;
                    break;
                }
                effort = effort.saturating_mul(2).max(1);
            }
            if selection.is_none() && seen.len() >= 64 {
                let remaining = budget.next_batch(remaining, false) as f64;
                let constants = crate::engine::cbo::cbo_consts();
                let distance =
                    (query.dimension as f64 / 8.0).max(1.0) * constants.cpu_operator_cost();
                let decode = crate::engine::cbo::operator_cost::per_row_decode_cost(16.0);
                let navigation = if cursor.hnsw.pending_len() as f64 >= remaining {
                    0.0
                } else {
                    remaining * cursor.work.distances as f64 / seen.len().max(1) as f64
                        * (distance + constants.cpu_tuple_cost())
                };
                let continuation = remaining * (predicate_cost + decode)
                    + navigation
                    + budget.remaining_qualified() as f64 * (distance + decode);
                if continuation > exact_cost {
                    all_complete = false;
                    break;
                }
            }
        }
        stats.navigation_visits += cursor.work.visited;
        stats.navigation_distances += cursor.work.distances;
        stats.navigation_predicate_skips += cursor.work.predicate_skips;
        stats.navigation_connectors += cursor.work.connectors;
        if !all_complete {
            break;
        }
    }
    Ok(all_complete || mode == IterativeScan::Off)
}

fn try_covering_selection(
    db: &Arc<Database>,
    txn: TxnView,
    table: &PlanTable,
    access: &PhysicalPlan,
    filter: &Option<Expr>,
) -> Result<Option<crate::engine::vector::selection::RowSelection>, QueryError> {
    let Some((index, low, high)) = filter
        .as_ref()
        .and_then(|expr| crate::planner::covered_scalar_bounds(access, expr))
    else {
        return Ok(None);
    };
    if index.is_global()
        || txn.dirty_read
        || txn.historical
        || db.has_pending_index_repairs_for(table.schema.id, &index.name)
    {
        return Ok(None);
    }
    db.check_index_read_view(&table.schema, index, txn)?;
    let rollback_epoch = db.index_repair_rollback_epoch(table.schema.id, &index.name);
    let mut cursor = db.range_index_snapshot_cursor(&table.schema, index, low, high, txn)?;
    let mut rows = crate::engine::vector::selection::RowSelection::new()?;
    let _scratch = VectorQueryCharge::try_new_recoverable(256 * 2 * std::mem::size_of::<RowId>())?;
    loop {
        crate::engine::cancel::check_cancelled()?;
        let (ids, page_bound) = cursor.next_leaf_chunk_row_ids(256)?;
        if ids.is_empty() {
            break;
        }
        // A repaired chunk reports an unprovable bound. Any inconclusive
        // leaf restarts through the repair-aware heap predicate path.
        if db.has_pending_index_repairs_for(table.schema.id, &index.name)
            || !db.index_page_all_visible(page_bound, txn)
        {
            return Ok(None);
        }
        rows.append(table.schema.id, &ids)?;
    }
    if db.index_repair_rollback_epoch(table.schema.id, &index.name) != rollback_epoch {
        return Ok(None);
    }
    rows.seal()?;
    Ok(Some(rows))
}

/// The internal scalar plan supplies identity, never a vector/LOB projection.
/// Index cursors are bounded; heap scans release latches before SQL evaluation.
fn visit_filtered_row_ids(
    db: &Arc<Database>,
    txn: TxnView,
    table: &PlanTable,
    access: &PhysicalPlan,
    filter: &Option<Expr>,
    predicate: &mut FilteredPredicate,
    stats: &mut super::super::analyze_stats::FilteredVectorStats,
    visit: impl FnMut(u64, &[RowId]) -> Result<(), QueryError>,
) -> Result<(), QueryError> {
    let columns = &predicate.columns;
    let compiled = &predicate.compiled;
    let eval_ctx = &mut predicate.eval_ctx;
    let storage_compiled = compiled
        .as_ref()
        .filter(|predicate| predicate.page_latch_safe());
    let visit = std::cell::RefCell::new(visit);
    let evaluated = std::cell::Cell::new(0u64);
    let result = run_plan_scan_with_partition_pruning(table, filter, || {
        for sid in db.scan_storage_ids(&table.schema) {
            crate::engine::executor::partition_router::with_pruned_partitions(vec![sid], || {
                let heap = db.cached_heap_handle(sid)?;
                let mut filter_rows = |rows: Vec<(RowId, Vec<Value>)>| -> Result<(), QueryError> {
                    let batch_charge = charge_predicate_rows(&rows)?;
                    let _ids_charge = VectorQueryCharge::try_new_recoverable(
                        rows.len().saturating_mul(std::mem::size_of::<RowId>()),
                    )?;
                    let mut admitted = Vec::with_capacity(rows.len());
                    for (row, values) in rows {
                        if filter.is_some() {
                            evaluated.set(evaluated.get().saturating_add(1));
                        }
                        let keep = match (filter, compiled.as_ref()) {
                            (None, _) => true,
                            (_, Some(compiled)) => compiled.eval(&values)?,
                            (Some(expr), None) => {
                                let row = projected_values_to_plan_row(table, &columns, values)?;
                                eval_plan_bool_with_db(db, txn, expr, &row, eval_ctx)?
                            }
                        };
                        if keep {
                            admitted.push(row);
                        }
                    }
                    drop(batch_charge);
                    (visit.borrow_mut())(sid, &admitted)
                };
                let mut seen = std::collections::HashSet::new();
                let mut seen_charge = VectorQueryCharge::try_new_recoverable(0)?;
                let mut candidates = |ids: &[RowId]| -> Result<(), QueryError> {
                    let Some(first) = ids.iter().position(|id| !seen.contains(id)) else {
                        return Ok(());
                    };
                    let ids = &ids[first..];
                    let _scratch_charge = VectorQueryCharge::try_new_recoverable(
                        ids.len().saturating_mul(std::mem::size_of::<RowId>()),
                    )?;
                    let mut fresh = Vec::with_capacity(ids.len());
                    for &id in ids {
                        if !seen.contains(&id) {
                            fresh.push(id);
                        }
                    }
                    // Charge once per bounded batch, before growing the set.
                    // Physical ordering also keeps heap page probes together.
                    fresh.sort_unstable();
                    fresh.dedup();
                    seen_charge.try_grow_recoverable(fresh.len().saturating_mul(64))?;
                    seen.extend(fresh.iter().copied());
                    let rows = db.read_row_columns_many_with_handle(
                        &heap,
                        &table.schema,
                        &fresh,
                        txn,
                        &columns,
                    )?;
                    filter_rows(rows)
                };
                match access {
                    access if scalar_index_access(access) => {
                        visit_scalar_access_ids(db, txn, table, access, filter, &mut candidates)?;
                    }
                    _ => {
                        let ranges = if matches!(access, PhysicalPlan::ZoneMapScan { .. }) {
                            filter.as_ref().and_then(|e| {
                                db.zone_map_candidate_ranges_for_storage_for_plan(
                                    txn,
                                    &table.schema,
                                    sid,
                                    e,
                                )
                            })
                        } else {
                            None
                        };
                        let ranges: Vec<_> = match ranges {
                            Some(ranges) => ranges.into_iter().collect(),
                            None => vec![(0, db.heap_page_count_for_storage(sid)?)],
                        };
                        let _ranges_charge = VectorQueryCharge::try_new_recoverable(
                            ranges
                                .capacity()
                                .saturating_mul(std::mem::size_of::<(u64, u64)>()),
                        )?;
                        if let Some(predicate) = storage_compiled {
                            // Keep one visibility and decode context per
                            // bounded morsel and publish only identities.
                            const PAGES: usize = 64;
                            const ROW_CHUNK: usize = 256;
                            let mut scratch = VectorQueryCharge::try_new_recoverable(0)?;
                            let mut ids = Vec::new();
                            for (lo, hi) in ranges {
                                for start in (lo..hi).step_by(PAGES) {
                                    crate::engine::cancel::check_cancelled()?;
                                    ids.clear();
                                    db.scan_rows_columns_storage_streaming_range_with_ids(
                                        &table.schema,
                                        sid,
                                        txn,
                                        columns,
                                        start,
                                        start.saturating_add(PAGES as u64).min(hi),
                                        |id, values| {
                                            evaluated.set(evaluated.get().saturating_add(1));
                                            if predicate.eval(values)? {
                                                if ids.len() == ids.capacity() {
                                                    scratch.try_grow_recoverable(
                                                        ROW_CHUNK * std::mem::size_of::<RowId>(),
                                                    )?;
                                                    ids.try_reserve_exact(ROW_CHUNK).map_err(|_| {
                                                        error(crate::error::catalog::ER_OUTOFMEMORY, "filtered vector selection allocation failed")
                                                    })?;
                                                }
                                                ids.push(id);
                                            }
                                            Ok(())
                                        },
                                    )?;
                                    (visit.borrow_mut())(sid, &ids)?;
                                }
                            }
                        } else {
                            for (lo, hi) in ranges {
                                for page in lo..hi {
                                    crate::engine::cancel::check_cancelled()?;
                                    let mut ids = Vec::new();
                                    let mut scratch = VectorQueryCharge::try_new_recoverable(0)?;
                                    db.scan_rows_columns_storage_streaming_range_with_ids(
                                        &table.schema,
                                        sid,
                                        txn,
                                        &[],
                                        page,
                                        page + 1,
                                        |id, _| {
                                            scratch.try_grow_recoverable(
                                                2 * std::mem::size_of::<RowId>(),
                                            )?;
                                            ids.push(id);
                                            Ok(())
                                        },
                                    )?;
                                    for window in ids.chunks(64) {
                                        filter_rows(db.read_row_columns_many_with_handle(
                                            &heap,
                                            &table.schema,
                                            window,
                                            txn,
                                            &columns,
                                        )?)?;
                                    }
                                }
                            }
                        }
                    }
                }
                Ok(())
            })?;
        }
        Ok(())
    });
    stats.predicate_evaluations = stats.predicate_evaluations.saturating_add(evaluated.get());
    result
}
#[allow(clippy::too_many_arguments)]
fn score_selection_parallel(
    db: &Arc<Database>,
    txn: TxnView,
    table: &PlanTable,
    selection: &crate::engine::vector::selection::RowSelection,
    column: usize,
    query: &crate::vector::VectorValue,
    metric: crate::engine::vector::Metric,
    null_score: f64,
    k: usize,
    degree: usize,
    charge: &mut VectorQueryCharge,
) -> Result<BinaryHeap<Scored<(u64, RowId)>>, QueryError> {
    let degree = degree.min(selection.len().div_ceil(256)).max(1);
    let context = super::super::execution_context::ExecutionContext::capture(txn);
    let mut best: BinaryHeap<Scored<(u64, RowId)>> = BinaryHeap::new();
    crate::util::thread_spawn::scope(|scope| -> Result<(), QueryError> {
        let mut handles = Vec::new();
        for worker in 0..degree {
            let context = context.clone();
            handles.push(scope.spawn(move || {
                context.run(db, || {
                    let mut local = BinaryHeap::new();
                    let mut local_charge = VectorQueryCharge::try_new(0)?;
                    let mut batch = 0;
                    selection.visit(|sid, ids| {
                        let owns = batch % degree == worker;
                        batch += 1;
                        if owns {
                            score_filtered_ids(
                                db,
                                txn,
                                table,
                                sid,
                                ids,
                                column,
                                query,
                                metric,
                                null_score,
                                k,
                                &mut local,
                                &mut local_charge,
                            )?;
                        }
                        Ok(())
                    })?;
                    Ok::<_, QueryError>((local, local_charge))
                })
            }));
        }
        let mut failure = None;
        for handle in handles {
            let result = handle
                .join()
                .map_err(|_| {
                    error(
                        crate::error::catalog::ER_QUERY_INTERRUPTED,
                        "filtered vector scoring worker failed",
                    )
                })
                .and_then(|r| r);
            match result {
                Ok((local, mut local_charge)) => {
                    charge.absorb(&mut local_charge)?;
                    for item in local {
                        if best.len() < k {
                            best.push(item);
                        } else if best.peek().is_some_and(|worst| item < *worst) {
                            *best.peek_mut().unwrap() = item;
                        }
                    }
                }
                Err(err) => {
                    if failure.is_none() {
                        failure = Some(err);
                    }
                }
            }
        }
        failure.map_or(Ok(()), Err)
    })?;
    Ok(best)
}

fn predicate_column_indices(
    filter: &Option<Expr>,
    schema: &TableSchema,
) -> Result<Vec<usize>, QueryError> {
    let mut indices = std::collections::BTreeSet::new();
    if let Some(expr) = filter {
        crate::parser::visit::try_inspect_value_expr(expr, |node| {
            match node {
                Expr::Identifier(name) => {
                    indices.insert(schema.column_index(name)?);
                }
                Expr::CompoundIdentifier(names) => {
                    if let Some(name) = names.last() {
                        indices.insert(schema.column_index(name)?);
                    }
                }
                _ => {}
            }
            Ok::<_, QueryError>(true)
        })?;
    }
    Ok(indices.into_iter().collect())
}

fn charge_predicate_rows(rows: &[(RowId, Vec<Value>)]) -> Result<VectorQueryCharge, QueryError> {
    VectorQueryCharge::try_new_recoverable(
        rows.iter()
            .map(|(_, values)| crate::engine::executor::mem_budget::estimate_row_bytes(values) + 64)
            .sum(),
    )
}

fn scalar_index_access(access: &PhysicalPlan) -> bool {
    match access {
        PhysicalPlan::IndexLookup { index, .. }
        | PhysicalPlan::IndexMultiLookup { index, .. }
        | PhysicalPlan::IndexRangeScan { index, .. }
        | PhysicalPlan::IndexFastScan { index, .. } => !index.is_global(),
        PhysicalPlan::IndexMerge { root, .. } => !root.has_global_index(),
        _ => false,
    }
}

fn visit_scalar_access_ids(
    db: &Arc<Database>,
    txn: TxnView,
    table: &PlanTable,
    access: &PhysicalPlan,
    filter: &Option<Expr>,
    visit: &mut dyn FnMut(&[RowId]) -> Result<(), QueryError>,
) -> Result<(), QueryError> {
    match access {
        PhysicalPlan::IndexLookup { index, key, .. } => {
            let bound = Some(IndexBound {
                key: key.clone(),
                inclusive: true,
            });
            visit_scalar_index_cursor(db, txn, table, index, bound.clone(), bound, visit)
        }
        PhysicalPlan::IndexMultiLookup { index, keys, .. } => {
            for key in super::scan::runtime_ordered_multi_lookup_keys(keys)?.as_ref() {
                let bound = Some(IndexBound {
                    key: key.clone(),
                    inclusive: true,
                });
                visit_scalar_index_cursor(
                    db,
                    txn,
                    table,
                    index,
                    bound.clone(),
                    bound,
                    &mut *visit,
                )?;
            }
            Ok(())
        }
        PhysicalPlan::IndexRangeScan {
            index, low, high, ..
        }
        | PhysicalPlan::IndexFastScan {
            index, low, high, ..
        } => {
            let (mut low, mut high) = (low.clone(), high.clone());
            crate::planner::boolean_range::refine_runtime(
                &table.schema,
                index,
                filter.as_ref(),
                &mut low,
                &mut high,
            );
            visit_scalar_index_cursor(db, txn, table, index, low, high, visit)
        }
        PhysicalPlan::IndexMerge { root, .. } => {
            visit_scalar_merge_candidates(db, txn, table, root, visit)
        }
        _ => unreachable!("scalar identity access checked by caller"),
    }
}

#[allow(clippy::too_many_arguments)]
fn visit_scalar_index_cursor(
    db: &Arc<Database>,
    txn: TxnView,
    table: &PlanTable,
    index: &IndexSchema,
    low: Option<IndexBound>,
    high: Option<IndexBound>,
    mut visit: impl FnMut(&[RowId]) -> Result<(), QueryError>,
) -> Result<(), QueryError> {
    let mut cursor = db.range_index_snapshot_cursor(&table.schema, index, low, high, txn)?;
    loop {
        crate::engine::cancel::check_cancelled()?;
        let ids = cursor.next_chunk_row_ids(256)?;
        if ids.is_empty() {
            break;
        }
        visit(&ids)?;
    }
    Ok(())
}

/// The original predicate is reapplied by the caller. Union needs every
/// branch, while any intersection input is a safe superset of its result.
/// This avoids constructing unbudgeted intermediate merge vectors.
fn visit_scalar_merge_candidates(
    db: &Arc<Database>,
    txn: TxnView,
    table: &PlanTable,
    node: &crate::planner::IndexMergeNode,
    visit: &mut dyn FnMut(&[RowId]) -> Result<(), QueryError>,
) -> Result<(), QueryError> {
    use crate::planner::{IndexAccessKind, IndexMergeNode};
    crate::engine::cancel::check_cancelled()?;
    match node {
        IndexMergeNode::Leaf(leaf) => match &leaf.access {
            IndexAccessKind::Lookup { key, .. } => {
                let bound = Some(IndexBound {
                    key: key.clone(),
                    inclusive: true,
                });
                visit_scalar_index_cursor(db, txn, table, &leaf.index, bound.clone(), bound, visit)
            }
            IndexAccessKind::MultiLookup { keys, .. } => {
                for key in super::scan::runtime_ordered_multi_lookup_keys(keys)?.as_ref() {
                    let bound = Some(IndexBound {
                        key: key.clone(),
                        inclusive: true,
                    });
                    visit_scalar_index_cursor(
                        db,
                        txn,
                        table,
                        &leaf.index,
                        bound.clone(),
                        bound,
                        &mut *visit,
                    )?;
                }
                Ok(())
            }
            IndexAccessKind::Range { low, high } => visit_scalar_index_cursor(
                db,
                txn,
                table,
                &leaf.index,
                low.clone(),
                high.clone(),
                visit,
            ),
        },
        IndexMergeNode::Union { children, .. } => {
            for child in children {
                visit_scalar_merge_candidates(db, txn, table, child, visit)?;
            }
            Ok(())
        }
        IndexMergeNode::Intersection { children } => {
            if let Some(child) = children.first() {
                visit_scalar_merge_candidates(db, txn, table, child, visit)?;
            }
            Ok(())
        }
    }
}
