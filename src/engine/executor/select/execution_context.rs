//! Immutable query execution context inherited by every operator worker.

use std::collections::HashMap;
use std::sync::Arc;

use super::analyze_stats::CollectorHandle;
use crate::engine::api::CteResult;
use crate::engine::cancel::CancellationSnapshot;
use crate::engine::executor::mem_budget::MemBudget;
use crate::engine::expr::SessionExprInfo;
use crate::storage::{Database, TxnView};

#[derive(Clone)]
pub(in crate::engine::executor) struct ExecutionContext {
    txn: TxnView,
    workload: Option<Arc<crate::util::workload::Ticket>>,
    fulltext_scoring: Option<super::fulltext_context::Context>,
    #[cfg(test)]
    rrf_branch_hook: Option<super::hybrid::BranchHook>,
    temporal: Option<Arc<crate::engine::executor::temporal::TemporalReadContext>>,
    sampling: Option<super::sampling::Bindings>,
    cancellation: CancellationSnapshot,
    params: Option<crate::engine::params::ParamContextSnapshot>,
    budget: Arc<MemBudget>,
    session_expr_info: Option<SessionExprInfo>,
    rls_evaluation: Option<crate::engine::rls::EvaluationSnapshot>,
    statement_now_micros: i64,
    http_context: Option<crate::engine::http::Context>,
    // Owned per-context clone: SessionContext is Send but intentionally not
    // Sync (it contains connection-local RefCells). ExecutionContext clones
    // give each worker an independent immutable view instead of sharing it.
    session_context: Option<crate::engine::api::SessionContext>,
    zone_map_optimizer_enabled: bool,
    dml_expression: bool,
    dml_ignore: bool,
    field_numeric_materialization: bool,
    optimizer_trace_context: Option<(u32, bool)>,
    ctes: HashMap<String, Arc<CteResult>>,
    materialized_ctes: HashMap<String, Arc<CteResult>>,
    cte_materialization_active: bool,
    session_registry: Option<crate::engine::session_registry::SessionRegistry>,
    pruned_partitions: Option<Vec<u64>>,
    partition_visit_collector: Option<Arc<std::sync::atomic::AtomicU64>>,
    stats_collector: Option<CollectorHandle>,
    env_snapshot: crate::util::env::OverrideSnapshot,
    tuning: crate::engine::executor::tuning::ExecutorTuningSnapshot,
    kernel_mode: crate::engine::executor::vec::config::VecMode,
    rollup_window_topk_hint: Option<super::plan::RollupWindowTopKHint>,
    group_concat_max_len: usize,
    warning_sink: crate::engine::api::StatementWarningSink,
    rows_examined: Option<Arc<crate::engine::perf_events::RowsExaminedCounters>>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn statement_clocks_follow_contexts_across_reused_workers_and_restore_nested_scopes() {
        use crate::engine::{api, expr};
        std::fs::create_dir_all("/tmp/mydb").unwrap();
        let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
        let db = Arc::new(Database::open(dir.path()).unwrap());
        let capture = |seconds: i64| {
            api::clear_statement_now_freeze();
            let mut session = api::SessionContext::default();
            session.sysvars.timestamp_override = seconds as f64;
            expr::with_session_expr_info(&session, || {
                (
                    ExecutionContext::capture(TxnView::read_only(
                        0,
                        crate::storage::IsolationLevel::ReadCommitted,
                    )),
                    expr::current_session_expr_info().unwrap(),
                )
            })
        };
        let (first, first_info) = capture(1_600_000_000);
        let (second, second_info) = capture(1_700_000_000);
        api::clear_statement_now_freeze();
        crate::util::thread_spawn::spawn(move || {
            let micros = || expr::session_utc_now().and_utc().timestamp_micros();
            assert_eq!(api::stmt_frozen_utc_now_micros(|| 123), 123);
            for _ in 0..3 {
                first.run(&db, || {
                    assert_eq!(micros(), 1_600_000_000_000_000);
                    second.run(&db, || assert_eq!(micros(), 1_700_000_000_000_000));
                    assert_eq!(micros(), 1_600_000_000_000_000);
                });
                assert_eq!(micros(), 123);
                expr::with_session_expr_info_snapshot(second_info.clone(), || {
                    assert_eq!(micros(), 1_700_000_000_000_000);
                    expr::with_session_expr_info_snapshot(first_info.clone(), || {
                        assert_eq!(micros(), 1_600_000_000_000_000)
                    });
                    assert_eq!(micros(), 1_700_000_000_000_000);
                });
                assert_eq!(micros(), 123);
            }
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                first.run(&db, || panic!("unwind clock scope"))
            }));
            assert!(result.is_err());
            assert_eq!(micros(), 123);
        })
        .join()
        .unwrap();
    }

    #[test]
    fn zone_map_audit_worker_restores_optimizer_switch() {
        std::fs::create_dir_all("/tmp/mydb").unwrap();
        let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
        let db = Arc::new(Database::open(dir.path()).unwrap());
        for enabled in [false, true] {
            let context = {
                let _scope = crate::storage::schema::ZoneMapOptimizerScope::install(enabled);
                ExecutionContext::capture(TxnView::read_only(
                    0,
                    crate::storage::IsolationLevel::ReadCommitted,
                ))
            };
            let db = db.clone();
            crate::util::thread_spawn::spawn(move || {
                let _scope = crate::storage::schema::ZoneMapOptimizerScope::install(!enabled);
                context.run(&db, || {
                    assert_eq!(
                        crate::storage::schema::zone_map_optimizer_enabled(),
                        enabled
                    )
                });
                assert_eq!(
                    crate::storage::schema::zone_map_optimizer_enabled(),
                    !enabled
                );
            })
            .join()
            .unwrap();
        }
    }

    #[test]
    fn parallel_read_admission_uses_captured_cancellation_and_oom_without_tls() {
        let budget = Arc::new(MemBudget::new(1024));
        let context = ExecutionContext::capture_with_budget(
            TxnView::read_only(0, crate::storage::IsolationLevel::ReadCommitted),
            budget.clone(),
        )
        .fork_worker_cancellation();
        context.cancellation().cancel_local();
        let cancelled = context.clone();
        let code = crate::util::thread_spawn::spawn(move || {
            assert!(crate::engine::cancel::current_token().is_none());
            cancelled
                .enter_parallel_read_pressure()
                .err()
                .unwrap()
                .code()
        })
        .join()
        .unwrap();
        assert_eq!(code, 1317);
        budget.latch_terminal_oom(crate::error::catalog::ER_OUTOFMEMORY.error("test OOM"));
        let code = crate::util::thread_spawn::spawn(move || {
            context.enter_parallel_read_pressure().err().unwrap().code()
        })
        .join()
        .unwrap();
        assert_eq!(
            code, 1037,
            "terminal OOM must retain precedence over cancellation"
        );
    }

    #[test]
    fn deferred_cursor_warnings_survive_coordinator_diagnostics_finalization() {
        use crate::engine::api;
        use crate::error::{catalog, ConditionLevel};

        api::clear_statement_warnings();
        let _statement = api::StatementWarningSinkScope::enter();
        api::push_statement_warning(
            ConditionLevel::Warning,
            catalog::ER_WARN_TOO_MANY_RECORDS,
            "coordinator warning",
        );
        let context = ExecutionContext::capture(TxnView::read_only(
            0,
            crate::storage::IsolationLevel::ReadCommitted,
        ))
        .fork_cursor_warnings();
        let sink = context.warning_sink().clone();
        let ready = std::sync::Barrier::new(2);
        let finalized = std::sync::Barrier::new(2);
        let synchronous = crate::util::thread_spawn::scope(|scope| {
            let worker = scope.spawn(|| {
                api::with_statement_warning_sink(sink.clone(), || {
                    for _ in 0..5 {
                        api::push_statement_warning(
                            ConditionLevel::Warning,
                            catalog::ER_CUT_VALUE_GROUP_CONCAT,
                            "Row was cut by GROUP_CONCAT()",
                        );
                    }
                    ready.wait();
                    finalized.wait();
                    api::cap_statement_warnings_since(
                        0,
                        catalog::ER_CUT_VALUE_GROUP_CONCAT.code().get(),
                        3,
                    );
                });
            });
            ready.wait();
            let synchronous = api::take_statement_warnings();
            finalized.wait();
            worker.join().unwrap();
            synchronous
        });
        assert_eq!(
            synchronous.len(),
            1,
            "cursor diagnostics must remain deferred"
        );
        assert_eq!(synchronous[0].message(), "coordinator warning");
        let deferred = std::mem::take(&mut *sink.lock());
        assert_eq!(
            deferred.len(),
            3,
            "LIMIT must cap before cursor warnings drain"
        );
        assert!(deferred
            .iter()
            .all(|warning| { warning.code() == catalog::ER_CUT_VALUE_GROUP_CONCAT.code().get() }));
        assert!(api::take_statement_warnings().is_empty());
    }
}

impl ExecutionContext {
    pub(in crate::engine::executor) fn capture(txn: TxnView) -> Self {
        let budget = crate::engine::executor::mem_budget::current_budget()
            .unwrap_or_else(|| Arc::new(MemBudget::from_env()));
        Self::capture_with_budget(txn, budget)
    }

    pub(in crate::engine::executor) fn capture_with_budget(
        txn: TxnView,
        budget: Arc<MemBudget>,
    ) -> Self {
        Self {
            txn,
            workload: crate::util::workload::current(),
            fulltext_scoring: super::fulltext_context::capture(),
            #[cfg(test)]
            rrf_branch_hook: super::hybrid::branch_hook(),
            temporal: crate::engine::executor::temporal::capture(),
            sampling: super::sampling::capture(),
            cancellation: CancellationSnapshot::capture(),
            params: crate::engine::params::snapshot_current_context(),
            budget,
            session_expr_info: crate::engine::expr::current_session_expr_info(),
            rls_evaluation: crate::engine::rls::evaluation_snapshot(),
            statement_now_micros: crate::engine::expr::session_utc_now()
                .and_utc()
                .timestamp_micros(),
            http_context: crate::engine::http::capture(),
            session_context: crate::engine::expr::current_session_context_snapshot(),
            zone_map_optimizer_enabled: crate::storage::schema::zone_map_optimizer_enabled(),
            dml_expression: crate::engine::expr::strict_dml_expression(),
            dml_ignore: crate::storage::DmlIgnoreCoercionGuard::is_active(),
            field_numeric_materialization:
                crate::engine::expr::field_numeric_materialization_active(),
            optimizer_trace_context: crate::engine::expr::current_optimizer_trace_context(),
            ctes: super::eval::capture_subquery_ctes(),
            materialized_ctes: crate::engine::executor::cte::current_cte_registry(),
            cte_materialization_active: crate::engine::executor::cte::cte_materialization_active(),
            session_registry: super::current_session_registry(),
            pruned_partitions: crate::engine::executor::partition_router::current_pruned_partitions(
            ),
            partition_visit_collector:
                crate::engine::executor::partition_router::current_partition_visit_collector(),
            stats_collector: super::analyze_stats::current_collector_handle(),
            env_snapshot: crate::util::env::override_snapshot(),
            tuning: crate::engine::executor::tuning::current_or_capture(),
            kernel_mode: crate::engine::executor::vec::config::effective_mode(),
            rollup_window_topk_hint: super::plan::current_rollup_window_topk_hint(),
            group_concat_max_len: super::aggregate::group_concat_max_len(),
            warning_sink: crate::engine::api::current_statement_warning_sink().unwrap_or_default(),
            rows_examined: crate::engine::perf_events::current_rows_examined_counter(),
        }
    }

    pub(super) fn with_pruned_partitions(mut self, partitions: Option<Vec<u64>>) -> Self {
        self.pruned_partitions = partitions;
        self
    }

    /// Cap nested executor workers when the caller already supplies an outer
    /// worker pool. This keeps total statement parallelism within the captured
    /// scheduler degree instead of multiplying two independent pools.
    pub(super) fn with_scheduler_parallelism(mut self, parallelism: usize) -> Self {
        self.tuning.scheduler_parallelism = parallelism.max(1);
        self
    }

    /// Give a channel-backed stream its own cancellation branch. Early
    /// consumer Drop stops that producer tree but leaves the owning statement
    /// token usable for normal LIMIT/TopN completion and sibling operators.
    pub(super) fn fork_worker_cancellation(mut self) -> Self {
        self.cancellation = self.cancellation.fork_local();
        self
    }

    /// Deferred result diagnostics belong to the cursor until its producer
    /// finishes applying LIMIT and other output semantics. The dispatcher
    /// finalizes synchronous diagnostics while that producer can still run.
    pub(super) fn fork_cursor_warnings(mut self) -> Self {
        self.warning_sink = Default::default();
        self
    }

    pub(super) fn budget(&self) -> &Arc<MemBudget> {
        &self.budget
    }

    pub(super) fn cancellation(&self) -> &CancellationSnapshot {
        &self.cancellation
    }

    pub(super) fn terminal_error(
        &self,
        error: crate::types::QueryError,
    ) -> crate::types::QueryError {
        if error.is(crate::error::catalog::ER_OUTOFMEMORY) {
            let error = self.budget.latch_terminal_oom(error);
            self.cancellation.cancel_local();
            error
        } else {
            error
        }
    }

    pub(super) fn txn(&self) -> TxnView {
        self.txn
    }

    pub(super) fn warning_sink(&self) -> &crate::engine::api::StatementWarningSink {
        &self.warning_sink
    }

    /// Whether a parallel read opened by this statement should shape writers
    /// in other sessions. The complete SessionContext snapshot was captured at
    /// statement start, so this remains fixed for every worker and cannot make
    /// plan topology depend on runtime pressure.
    pub(super) fn parallel_read_pressure_eligible(&self) -> bool {
        self.session_context.as_ref().map_or(true, |session| {
            crate::util::exec_permit::parallel_read_pressure_eligible(
                session.read_only_txn,
                session.write_intent_seen,
            )
        })
    }

    pub(super) fn enter_parallel_read_pressure(
        &self,
    ) -> Result<Option<crate::util::exec_permit::ParallelReadPressureGuard>, crate::types::QueryError>
    {
        crate::util::exec_permit::enter_parallel_read_pressure(
            self.budget.query_id(),
            self.parallel_read_pressure_eligible(),
            || {
                // Use the captured context: a cursor can be opened on a
                // different thread or after its caller's TLS scope ended.
                if let Some(error) = self.budget.terminal_oom() {
                    return Err(error);
                }
                self.cancellation.check()
            },
        )
    }

    /// Only fresh native helper threads may apply an irreversible OS hint.
    pub(in crate::engine::executor) fn run_native<R>(
        &self,
        db: &Arc<Database>,
        f: impl FnOnce() -> R,
    ) -> R {
        if let Some(ticket) = &self.workload {
            crate::util::thread_priority::set_native_query_priority(ticket.priority);
        }
        self.run(db, f)
    }

    pub(in crate::engine::executor) fn run<R>(
        &self,
        db: &Arc<Database>,
        f: impl FnOnce() -> R,
    ) -> R {
        let txn = self.txn;
        let _workload = crate::util::workload::enter(self.workload.clone());
        let permit = self.workload.as_ref().and_then(|ticket| {
            match ticket.acquire_sync(|| self.cancellation.check()) {
                Ok(permit) => permit,
                Err(error) => {
                    if error.is(crate::error::catalog::ER_OUTOFMEMORY) {
                        self.budget.latch_terminal_oom(error);
                    }
                    self.cancellation.cancel_local();
                    None
                }
            }
        });
        let _workload_activity = crate::util::workload::enter_activity(permit);
        let _security =
            crate::engine::rls::EvaluationScope::enter_snapshot(self.rls_evaluation.as_ref());
        let _statement_now =
            crate::engine::api::StatementNowScope::enter(self.statement_now_micros);
        let _http_scope = crate::engine::http::enter_context(self.http_context.as_ref());
        let _http_serial = self
            .http_context
            .as_ref()
            .map(|_| crate::planner::force_serial_scope());
        let _fulltext_scoring = super::fulltext_context::enter(self.fulltext_scoring.clone());
        #[cfg(test)]
        let _rrf_branch_hook = super::hybrid::enter_branch_hook(self.rrf_branch_hook.clone());
        let _read_schema = crate::storage::read_schema::ReadSchemaScope::enter(
            (!txn.dirty_read).then_some(txn.snapshot_scn),
        );
        let _zone_map_scope =
            crate::storage::schema::ZoneMapOptimizerScope::install(self.zone_map_optimizer_enabled);
        let _temporal_scope = crate::engine::executor::temporal::enter(self.temporal.clone());
        let _sample_scope = super::sampling::enter(self.sampling.clone());
        let _cancel_scope = self.cancellation.enter();
        let _rows_examined_scope =
            crate::engine::perf_events::enter_rows_examined_counter(self.rows_examined.clone());
        let _tuning_scope = crate::engine::executor::tuning::enter(self.tuning.clone());
        let _kernel_scope = crate::engine::executor::vec::config::enter_mode(self.kernel_mode);
        // The physical SELECT may move to a channel-backed streaming worker.
        // Preserve the surrounding window-to-ROLLUP Top-K contract across
        // that boundary just like the budget, CTE registry, and cancellation
        // context. Without this, wide ROLLUP executes with no hint and
        // materializes every group before the window discards almost all of
        // them.
        let _rollup_topk_scope =
            super::plan::set_rollup_window_topk_hint(self.rollup_window_topk_hint.clone());
        let _dml_expression_scope = self
            .dml_expression
            .then(crate::engine::expr::DmlExpressionGuard::new);
        let _dml_ignore_scope = crate::storage::DmlIgnoreCoercionGuard::new(self.dml_ignore);
        let _optimizer_trace_scope =
            self.optimizer_trace_context
                .map(|(connection_id, enabled)| {
                    crate::engine::cbo::trace::activate(connection_id, enabled)
                });
        let mut operation = Some(f);
        let mut run = || {
            crate::engine::executor::cte::with_cte_registry(self.materialized_ctes.clone(), || {
                crate::engine::executor::cte::with_cte_materialization_active(
                    self.cte_materialization_active,
                    || {
                        super::aggregate::with_group_concat_max_len(
                            self.group_concat_max_len as u64,
                            || {
                                crate::engine::api::with_statement_warning_sink(
                                    self.warning_sink.clone(),
                                    || {
                                        crate::util::env::with_override_snapshot(
                                            self.env_snapshot.clone(),
                                            || {
                                                super::analyze_stats::with_collector_handle_if_present(
                                                self.stats_collector.clone(),
                                                || {
                                                    crate::engine::executor::partition_router::with_partition_visit_collector(
                            self.partition_visit_collector.clone(),
                            || {
                                crate::engine::executor::mem_budget::with_query_budget(
                                    Arc::clone(&self.budget),
                                    || {
                                        let run_with_session = || {
                                                let mut run_with_ctes = || {
                                                    super::eval::with_subquery_context_ctes(
                                                        db,
                                                        txn,
                                                        self.ctes.clone(),
                                                        operation
                                                            .take()
                                                            .expect("statement context runs once"),
                                                    )
                                                };
                                                let run_with_params = || match self.params.as_ref() {
                                                    Some(params) => params.run(run_with_ctes),
                                                    None => run_with_ctes(),
                                                };
                                                match self.pruned_partitions.as_ref() {
                                                Some(partitions) => crate::engine::executor::partition_router::with_pruned_partitions(
                                                    partitions.clone(),
                                                    run_with_params,
                                                ),
                                                None => run_with_params(),
                                            }
                                        };
                                        match self.session_context.as_ref() {
                                            Some(session) => crate::engine::expr::with_session_expr_info(
                                                session,
                                                run_with_session,
                                            ),
                                            None => crate::engine::expr::with_session_expr_info_option(
                                                &self.session_expr_info,
                                                run_with_session,
                                            ),
                                        }
                                    },
                                )
                            },
                        )
                                                },
                                            )
                                            },
                                        )
                                    },
                                )
                            },
                        )
                    },
                )
            })
        };
        let run_with_registry = || match self.session_registry.clone() {
            Some(registry) => super::with_session_registry(registry, run),
            None => run(),
        };
        let result = if self.field_numeric_materialization {
            crate::engine::expr::with_strict_numeric_materialization(true, run_with_registry)
        } else {
            run_with_registry()
        };
        crate::engine::memory_reclaimer::reclaim_worker_memory_after_phase();
        result
    }
}
