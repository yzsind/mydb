//! Async batch coordination: every SQL and cursor pull obtains admission
//! before a blocking worker is submitted. Session ownership moves through jobs.
use super::*;
use crate::parser::Statement;
use crate::types::Value;

pub(super) struct Batch<E: QueryEngine> {
    pub owned: ContextGuard<E>,
    pub output: Output<E>,
    initial: Vec<(Statement, Vec<Value>)>,
    pub failed_at: usize,
    pub started: bool,
    pub owns_atomic_transaction: bool,
    pub result: Result<()>,
}

fn validate<E: QueryEngine>(
    state: &State<E>,
    session: &Session<E>,
    ctx: &mut SessionContext,
    items: &[SqlItem],
    atomic: bool,
    temporary: bool,
    output: &Output<E>,
    failed_at: &mut usize,
) -> Result<Vec<(Statement, Vec<Value>)>> {
    if session.closed.load(Ordering::Acquire)
        || !state
            .engine
            .api_key_is_valid(&session.key_id, &session.owner)
    {
        return Err(Failure::new(
            StatusCode::UNAUTHORIZED,
            "INVALID_API_KEY",
            "API key or session unavailable",
        ));
    }
    if atomic && (ctx.in_transaction() || !ctx.autocommit) {
        return Err(Failure::new(
            StatusCode::CONFLICT,
            "TRANSACTION_ACTIVE",
            "Atomic batch requires autocommit and no transaction",
        ));
    }
    // Decode all parameter values before the first side effect.
    let mut prepared = Vec::new();
    for (index, item) in items.iter().enumerate() {
        *failed_at = index;
        if index > 0 && !atomic {
            for param in &item.params {
                codec::validate_param(param, ctx)?;
            }
            continue;
        }
        let parsed = parse_item(item, ctx)?;
        if matches!(
            output.format,
            OutputFormat::Structured {
                explain_only: true,
                ..
            }
        ) {
            use crate::parser::Statement as S;
            if !matches!(&parsed.0, S::Explain { analyze: false, target, .. }
                if matches!(target.as_ref(), S::Select(_) | S::WithCte(_) | S::SetOperation(_)
                    | S::Insert(_) | S::Update(_) | S::Delete(_)))
            {
                return Err(Failure::bad(
                    "explain_sql accepts an explainable SQL statement, without EXPLAIN or ANALYZE",
                ));
            }
        }
        if atomic && !atomic_allowed(&parsed.0) {
            return Err(Failure::bad(
                "Atomic batch accepts transactional query and DML statements only",
            ));
        }
        if temporary && temporary_forbidden(&parsed.0) {
            return Err(Failure::bad(
                "Explicit transactions require a persistent session",
            ));
        }
        prepared.push(parsed);
    }
    Ok(prepared)
}

async fn job<E: QueryEngine, T: Send + 'static>(
    mut batch: Batch<E>,
    session: &Arc<Session<E>>,
    operation: impl FnOnce(&mut Batch<E>) -> Result<T> + Send + 'static,
) -> Result<(Batch<E>, Result<T>)> {
    let runtime = tokio::runtime::Handle::current();
    crate::util::blocking_pool::spawn_affine_observed(None, Some(&session.handle), move || {
        let _runtime = runtime.enter();
        let ctx = batch.owned.ctx.as_mut().unwrap();
        let _cancel = crate::engine::cancel::install_session_cancel_context(ctx);
        let _deadline = crate::engine::cancel::install_statement_deadline(
            batch
                .output
                .deadline
                .saturating_duration_since(Instant::now())
                .max(Duration::from_nanos(1)),
        );
        let result = operation(&mut batch);
        (batch, result)
    })
    .await
    .map_err(|_| Failure::internal("SQL stage worker failed"))
}

pub(super) async fn run<E: QueryEngine>(
    state: Arc<State<E>>,
    session: Arc<Session<E>>,
    owned: ContextGuard<E>,
    output: Output<E>,
    items: Arc<Vec<SqlItem>>,
    atomic: bool,
    temporary: bool,
    request: Arc<RequestState<E>>,
) -> Result<Batch<E>> {
    let batch = Batch {
        owned,
        output,
        initial: Vec::new(),
        failed_at: 0,
        started: false,
        owns_atomic_transaction: false,
        result: Ok(()),
    };
    let stage_state = state.clone();
    let stage_session = session.clone();
    let stage_items = items.clone();
    let (mut batch, result) = job(batch, &session, move |batch| {
        batch.initial = validate(
            &stage_state,
            &stage_session,
            batch.owned.ctx.as_mut().unwrap(),
            &stage_items,
            atomic,
            temporary,
            &batch.output,
            &mut batch.failed_at,
        )?;
        Ok(())
    })
    .await?;
    if let Err(error) = result {
        batch.result = Err(error);
        return Ok(batch);
    }
    if let Err(error) = batch.output.event_async(json!({"type":"request_start","request_id":request.id,"session_id":if temporary{None}else{Some(&session.id)}})).await {
        batch.result = Err(error); return Ok(batch);
    }
    if atomic {
        let stage_state = state.clone();
        let (next, result) = job(batch, &session, move |batch| {
            batch.owns_atomic_transaction = true;
            stage_state
                .engine
                .execute(batch.owned.ctx.as_mut().unwrap(), "BEGIN")?;
            Ok(())
        })
        .await?;
        batch = next;
        if let Err(error) = result {
            batch.result = Err(error);
            return Ok(batch);
        }
    }
    for index in 0..items.len() {
        batch.failed_at = index;
        let (statement, params, prepared) = loop {
            let stage_state = state.clone();
            let stage_session = session.clone();
            let stage_items = items.clone();
            session
                .handle
                .set_workload_priority(crate::util::workload::Priority::High);
            let (next, result) = job(batch, &session, move |batch| {
                let ctx = batch.owned.ctx.as_mut().unwrap();
                crate::engine::cancel::check_cancelled()?;
                if !stage_state
                    .engine
                    .api_key_is_valid(&stage_session.key_id, &stage_session.owner)
                {
                    return Err(Failure::new(
                        StatusCode::UNAUTHORIZED,
                        "INVALID_API_KEY",
                        "API key expired or revoked",
                    ));
                }
                if index != 0 {
                    stage_session.handle.mark_busy(
                        "Query",
                        Some(crate::engine::logging::redact_sql_for_log(
                            &stage_items[index].sql,
                        )),
                        &ctx.current_database,
                    );
                }
                let (statement, params) = if index == 0 || atomic {
                    batch.initial[index].clone()
                } else {
                    parse_item(&stage_items[index], ctx)?
                };
                if temporary && temporary_forbidden(&statement) {
                    return Err(Failure::bad(
                        "Explicit transactions require a persistent session",
                    ));
                }
                let statement = Arc::new(statement);
                let prepared = match stage_state.engine.try_prepare_execution(
                    ctx,
                    &stage_items[index].sql,
                    Some(&statement),
                    &params,
                )? {
                    Some(prepared) => Some(prepared),
                    None => stage_state.engine.prepare_execution(
                        ctx,
                        &stage_items[index].sql,
                        Some(&statement),
                        &params,
                    )?,
                };
                Ok((statement, params, prepared))
            })
            .await?;
            batch = next;
            let (statement, params, prepared) = match result {
                Ok(value) => value,
                Err(error) => {
                    batch.result = Err(error);
                    return Ok(batch);
                }
            };
            let permit = if let Some(prepared) = &prepared {
                let cancel = batch.output.cancel.clone();
                let deadline = batch.output.deadline;
                let query_deadline = prepared
                    .timeout_ms
                    .filter(|ms| *ms > 0)
                    .map(|ms| prepared.admission_started + Duration::from_millis(ms));
                match prepared
                    .ticket
                    .acquire_observed(Some(&session.handle), move || {
                        cancel.check()?;
                        if Instant::now() >= deadline
                            || query_deadline.is_some_and(|deadline| Instant::now() >= deadline)
                        {
                            return Err(crate::engine::cancel::execution_time_exceeded_error());
                        }
                        Ok(())
                    })
                    .await
                {
                    Ok(permit) => permit,
                    Err(error) => {
                        batch.result = Err(error.into());
                        return Ok(batch);
                    }
                }
            } else {
                None
            };
            if prepared
                .as_ref()
                .is_some_and(|prepared| !state.engine.prepared_execution_is_current(prepared))
            {
                drop(permit);
                continue;
            }
            break (statement, params, (prepared, permit));
        };
        let (prepared, permit) = prepared;
        if let Some(prepared) = &prepared {
            session
                .handle
                .set_workload_priority(prepared.ticket.priority);
        }
        let stage_state = state.clone();
        let stage_items = items.clone();
        let (next, result) = job(batch, &session, move |batch| {
            let ctx = batch.owned.ctx.as_mut().unwrap();
            ctx.workload_external = prepared.is_some(); ctx.workload = prepared;
            crate::mysql::connection_manager::record_statement();
            stage_state.executed.fetch_add(1, Ordering::Relaxed); batch.started = true;
            let response = stage_state.engine.execute_parsed_with_params(ctx, &stage_items[index].sql, statement, params, Arc::from(stage_items[index].sql.as_str()))?;
            drop(permit); ctx.workload_spare = ctx.workload.take(); ctx.workload_external = false;
            let insert = api::take_statement_ok_insert_id().unwrap_or(ctx.statement_insert_id);
            let meta = json!({"last_insert_id":insert.to_string(),"matched_rows":api::take_statement_matched_rows().map(|v|v.to_string()),"info":api::take_statement_info()});
            Ok((response, meta))
        }).await?;
        batch = next;
        let (response, meta) = match result {
            Ok(value) => value,
            Err(error) => {
                batch.result = Err(error);
                return Ok(batch);
            }
        };
        if let Err(error) = emit_async(
            &session,
            &mut batch.output,
            batch.owned.ctx.as_mut().unwrap(),
            response,
            index,
            &meta,
        )
        .await
        {
            batch.result = Err(error);
            return Ok(batch);
        }
        let ctx = batch.owned.ctx.as_ref().unwrap();
        if temporary && !atomic && (!ctx.autocommit || ctx.in_transaction()) {
            batch.result = Err(Failure::bad(
                "SQL left an open transaction; use a persistent session",
            ));
            return Ok(batch);
        }
    }
    if atomic {
        batch.failed_at = items.len();
        let stage_state = state.clone();
        let stage_session = session.clone();
        let (next, result) = job(batch, &session, move |batch| {
            let ctx = batch.owned.ctx.as_mut().unwrap();
            stage_session
                .handle
                .mark_busy("Query", Some("COMMIT".into()), &ctx.current_database);
            stage_session
                .handle
                .set_workload_priority(crate::util::workload::Priority::High);
            stage_session
                .handle
                .set_diagnostic_stage(stage_session.handle.process_statement(), "commit");
            stage_state.engine.execute(ctx, "COMMIT")?;
            Ok(())
        })
        .await?;
        batch = next;
        batch.result = result;
    }
    Ok(batch)
}

async fn emit_async<E: QueryEngine>(
    session: &Arc<Session<E>>,
    output: &mut Output<E>,
    ctx: &mut SessionContext,
    response: QueryResponse,
    statement: usize,
    meta: &J,
) -> Result<()> {
    let mut pending = vec![response];
    let mut index = 0;
    while let Some(response) = pending.pop() {
        if let QueryResponse::MultiResult(results) = response {
            pending.extend(results.into_iter().rev());
            continue;
        }
        let current = index;
        index += 1;
        let (columns, mut cursor): (Vec<crate::types::Column>, Box<dyn ResultCursor>) =
            match response {
                QueryResponse::ResultSet(result) => {
                    (result.columns, Box::new(VecResultCursor::new(result.rows)))
                }
                QueryResponse::SharedResultSet(result) => (
                    result.columns.to_vec(),
                    Box::new(VecResultCursor::new(result.rows)),
                ),
                QueryResponse::StreamingResultSet(result) => (result.columns, result.cursor),
                QueryResponse::Ok | QueryResponse::OkAffected { .. } => {
                    let affected = if let QueryResponse::OkAffected { affected_rows } = response {
                        affected_rows
                    } else {
                        0
                    };
                    let result = json!({"statement_index":statement,"result_index":current,"kind":"ok","affected_rows":affected.to_string(),"matched_rows":meta["matched_rows"],"last_insert_id":meta["last_insert_id"],"info":meta["info"],"diagnostics":diagnostics(ctx)});
                    output
                        .event_async(json!({"type":"result_end","result":result}))
                        .await?;
                    output.push_result(result, 0)?;
                    continue;
                }
                QueryResponse::MultiResult(_) => unreachable!(),
            };
        let metadata: Vec<_> = columns.iter().map(codec::column).collect();
        output.event_async(json!({"type":"result_start","statement_index":statement,"result_index":current,"columns":metadata})).await?;
        let mut rows = Vec::new();
        let mut row_count = 0u64;
        let mut batch_bytes = 0;
        let mut batch_memory = output.state.memory(0)?;
        let mut progress = output
            .stream
            .then(|| {
                session.handle.enter_process_work(
                    session.handle.process_statement(),
                    "send_result",
                    "rows_sent",
                    None,
                )
            })
            .flatten();
        loop {
            output.cancel.check()?;
            let cancel = output.cancel.clone();
            let deadline = output.deadline;
            let permit = if let Some(ticket) = cursor.workload_ticket() {
                ticket
                    .acquire_observed(Some(&session.handle), move || {
                        cancel.check()?;
                        if Instant::now() >= deadline {
                            return Err(crate::engine::cancel::execution_time_exceeded_error());
                        }
                        Ok(())
                    })
                    .await?
            } else {
                None
            };
            let runtime = tokio::runtime::Handle::current();
            let state = output.state.clone();
            let cancel = output.cancel.clone();
            let stream = output.stream;
            let discard = !stream && output.results_omitted;
            let job = crate::util::blocking_pool::spawn_affine_observed(
                None,
                Some(&session.handle),
                move || {
                    let _runtime = runtime.enter();
                    let _permit = permit;
                    let _command = crate::engine::cancel::enter_cursor_command(
                        cancel,
                        deadline
                            .saturating_duration_since(Instant::now())
                            .max(Duration::from_nanos(1)),
                    );
                    let mut chunk = Vec::new();
                    let mut bytes = 0usize;
                    let mut memory = state.memory(0)?;
                    let mut pulled = 0u64;
                    let mut omitted = discard;
                    let mut collection_error = None;
                    let mut exhausted = false;
                    let mut error = None;
                    while pulled < 128 && bytes < 32768 {
                        match cursor.next_row() {
                            Ok(Some(row)) => {
                                pulled += 1;
                                if omitted {
                                    continue;
                                }
                                let size =
                                    crate::engine::executor::mem_budget::estimate_row_bytes(&row);
                                if let Err(error) = state.grow_memory(
                                    &mut memory,
                                    size.saturating_add(2 * std::mem::size_of::<Vec<Value>>()),
                                ) {
                                    if stream {
                                        return Err(error);
                                    }
                                    collection_error = Some(error);
                                    omitted = true;
                                    chunk = Vec::new();
                                    memory = state.memory(0)?;
                                    continue;
                                }
                                bytes = bytes.saturating_add(size);
                                chunk.push(row);
                            }
                            Ok(None) => {
                                exhausted = true;
                                break;
                            }
                            Err(failure) => {
                                error = Some(failure);
                                break;
                            }
                        }
                    }
                    Ok::<_, Failure>((
                        cursor,
                        chunk,
                        memory,
                        exhausted,
                        error,
                        pulled,
                        collection_error,
                    ))
                },
            );
            let (returned, chunk, _chunk_memory, exhausted, error, pulled, collection_error) = job
                .await
                .map_err(|_| Failure::internal("Result cursor worker failed"))??;
            cursor = returned;
            if let Some(error) = collection_error {
                output.omit_results(error);
                rows.clear();
            }
            row_count += pulled.saturating_sub(chunk.len() as u64);
            for row in chunk {
                if !output.stream && output.results_omitted {
                    row_count += 1;
                    continue;
                }
                let row = codec::row(row, &columns)?;
                let size = codec::encoded_len(&row)?;
                if output.stream {
                    output.state.grow_memory(
                        &mut batch_memory,
                        size * 2 + columns.len() * std::mem::size_of::<J>() + 64,
                    )?;
                }
                output.row(row, &mut rows, size)?;
                batch_bytes += size;
                row_count += 1;
                if output.stream && batch_bytes >= 32768 {
                    let count = rows.len() as u64;
                    output.event_async(json!({"type":"rows","statement_index":statement,"result_index":current,"rows":std::mem::take(&mut rows)})).await?;
                    if let Some(progress) = progress.as_mut() {
                        progress.advance(count);
                    }
                    batch_memory = output.state.memory(0)?;
                    batch_bytes = 0;
                }
            }
            if let Some(error) = error {
                return Err(error.into());
            }
            if exhausted {
                break;
            }
        }
        ctx.warnings.extend(cursor.take_warnings());
        if output.stream && !rows.is_empty() {
            let count = rows.len() as u64;
            output.event_async(json!({"type":"rows","statement_index":statement,"result_index":current,"rows":std::mem::take(&mut rows)})).await?;
            if let Some(progress) = progress.as_mut() {
                progress.advance(count);
            }
        }
        let end = json!({"statement_index":statement,"result_index":current,"row_count":row_count.to_string(),"diagnostics":diagnostics(ctx)});
        output
            .event_async(json!({"type":"result_end","result":end}))
            .await?;
        if !output.stream && !output.results_omitted {
            output.push_result(json!({"statement_index":statement,"result_index":current,"kind":"result_set","columns":metadata,"rows":rows,"row_count":row_count.to_string(),"diagnostics":diagnostics(ctx)}),batch_bytes)?;
        }
    }
    Ok(())
}
