use super::*;
use crate::engine::api::QueryEngine;
use crate::util::workload::{self, Priority};

#[test]
fn workload_embedded_batch_admits_each_child_and_preserves_write_prefix() {
    let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
    let engine = open_test_engine(dir.path());
    engine
        .execute("CREATE TABLE wl(id INT PRIMARY KEY,v TINYINT)")
        .unwrap();
    engine.execute("INSERT INTO wl VALUES(1,0),(2,0)").unwrap();
    let before = workload::global().status(Priority::High);
    assert_eq!(
        rows_of(engine.execute("SELECT 1; SELECT 2").unwrap()),
        vec![vec![Value::Int(2)]]
    );
    assert_eq!(
        workload::global().status(Priority::High).classified,
        before.classified + 2
    );
    let before = workload::global().status(Priority::High);
    engine
        .execute("UPDATE wl SET v=v+1 WHERE id=1; UPDATE wl SET v=v+2 WHERE id=2")
        .unwrap();
    assert_eq!(
        workload::global().status(Priority::High).classified,
        before.classified + 2
    );
    assert_eq!(
        rows_of(engine.execute("SELECT v FROM wl ORDER BY id").unwrap()),
        vec![vec![Value::Int(1)], vec![Value::Int(2)]]
    );
    let result = engine.execute("UPDATE wl SET v=v+3 WHERE id=1; UPDATE wl SET v=128 WHERE id=2");
    assert!(result.is_err());
    assert_eq!(
        rows_of(engine.execute("SELECT v FROM wl WHERE id=1").unwrap()),
        vec![vec![Value::Int(4)]]
    );
    for priority in Priority::ALL {
        assert_eq!(workload::global().status(priority).active, 0);
        assert_eq!(workload::global().status(priority).queued, 0);
    }
}

#[test]
fn workload_completed_unique_metadata_is_reused_but_shared_metadata_is_immutable() {
    let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
    let engine = open_test_engine(dir.path());
    engine
        .execute("CREATE TABLE wl(id INT PRIMARY KEY, v INT)")
        .unwrap();
    let mut session = SessionContext::default();
    let sql = "SELECT v FROM wl WHERE id=?";
    let parsed = engine.prepare_cached(&mut session, sql, 1).unwrap();
    let first = engine
        .prepare_execution(&mut session, sql, Some(&parsed), &[Value::Int(1)])
        .unwrap()
        .unwrap();
    first.ticket.finish(false);
    let address = Arc::as_ptr(&first);
    session.workload_spare = Some(first);
    let second = engine
        .try_prepare_execution(&mut session, sql, Some(&parsed), &[Value::Int(2)])
        .unwrap()
        .unwrap();
    assert_eq!(
        Arc::as_ptr(&second),
        address,
        "completed private metadata should not allocate again"
    );
    second.ticket.finish(false);
    session.workload_spare = Some(Arc::clone(&second));
    let third = engine
        .try_prepare_execution(&mut session, sql, Some(&parsed), &[Value::Int(3)])
        .unwrap()
        .unwrap();
    assert!(
        !Arc::ptr_eq(&second, &third),
        "an outstanding consumer must retain immutable metadata"
    );
    assert_eq!(second.ticket.priority, Priority::High);
}

#[test]
fn workload_preparation_reuses_executable_cost_and_revalidates_catalog() {
    let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
    let engine = open_test_engine(dir.path());
    engine
        .execute("CREATE TABLE wl(id INT PRIMARY KEY, v INT)")
        .unwrap();
    engine
        .execute("INSERT INTO wl VALUES (1,10),(2,NULL),(3,30)")
        .unwrap();
    let mut session = SessionContext::default();
    let sql = "SELECT v FROM wl WHERE id=?";
    let parsed = engine.prepare_cached(&mut session, sql, 1).unwrap();
    let prepared = engine
        .prepare_execution(&mut session, sql, Some(&parsed), &[Value::Int(1)])
        .unwrap()
        .unwrap();
    let memo = prepared.select.as_ref().expect("physical SELECT artifact");
    assert_eq!(
        prepared.cost,
        Some(crate::planner::plan_cost(&memo.compiled.physical).total)
    );
    assert_eq!(prepared.ticket.priority, Priority::High);
    let next = engine
        .try_prepare_execution(&mut session, sql, Some(&parsed), &[Value::Int(2)])
        .unwrap()
        .unwrap();
    assert!(Arc::ptr_eq(
        &memo.compiled,
        &next.select.as_ref().unwrap().compiled
    ));
    assert!(engine.prepared_execution_is_current(&next));
    engine
        .execute("ALTER TABLE wl ADD COLUMN extra INT")
        .unwrap();
    assert!(!engine.prepared_execution_is_current(&next));
    assert!(engine
        .try_prepare_execution(&mut session, sql, Some(&parsed), &[Value::Int(2)])
        .unwrap()
        .is_none());
}

#[test]
fn workload_costs_only_proven_locking_points_on_the_inline_path() {
    let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
    let engine = open_test_engine(dir.path());
    engine
        .execute("CREATE TABLE wl(id INT PRIMARY KEY, k VARCHAR(8) UNIQUE, v INT, KEY(v))")
        .unwrap();
    engine
        .execute("INSERT INTO wl VALUES (1,'1',10),(2,'01',10)")
        .unwrap();
    let mut session = SessionContext::default();
    let sql = "SELECT v FROM wl WHERE id=? FOR UPDATE";
    let parsed = engine.prepare_cached(&mut session, sql, 1).unwrap();
    let execution = engine
        .try_prepare_execution(&mut session, sql, Some(&parsed), &[Value::Int(1)])
        .unwrap()
        .expect("a proven point read should not require a planning worker");
    assert_eq!(execution.ticket.priority, Priority::High);
    assert!(execution.cost.unwrap() > 0.0);
    assert!(session.current_txn.is_none());
    assert!(execution.select.is_none());
    let rows = rows_of(
        engine
            .execute("EXPLAIN FORMAT=JSON SELECT v FROM wl WHERE id=1 FOR UPDATE")
            .unwrap(),
    );
    let Value::String(json) = &rows[0][0] else {
        panic!("expected JSON EXPLAIN");
    };
    let json: serde_json::Value = serde_json::from_str(json).unwrap();
    assert_eq!(json["query_block"]["workload"]["priority"], "HIGH");

    for sql in [
        "SELECT id FROM wl WHERE v=? FOR UPDATE",
        "SELECT v FROM wl WHERE id>? FOR UPDATE",
        "SELECT v FROM wl WHERE k=? FOR UPDATE",
        "SELECT v FROM wl WHERE id=? FOR UPDATE SKIP LOCKED",
    ] {
        let parsed = engine.prepare_cached(&mut session, sql, 1).unwrap();
        assert!(
            engine
                .try_prepare_execution(&mut session, sql, Some(&parsed), &[Value::Int(1)])
                .unwrap()
                .is_none(),
            "{sql}"
        );
    }
}

#[test]
fn workload_reuses_active_prepared_select_memo_until_its_dependencies_change() {
    let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
    let engine = open_test_engine(dir.path());
    engine
        .execute("CREATE TABLE wl(id INT PRIMARY KEY, v INT)")
        .unwrap();
    engine
        .execute("INSERT INTO wl VALUES (1,10),(2,20)")
        .unwrap();
    let mut session = SessionContext::default();
    let sql = "SELECT v FROM wl WHERE id=?";
    let parsed = engine.prepare_cached(&mut session, sql, 1).unwrap();
    let mut state = crate::engine::api::PreparedSelectMemoState::default();
    let response = engine
        .execute_prepared_select(&mut session, &mut state, &parsed, sql, &[Value::Int(1)])
        .unwrap()
        .unwrap();
    assert_eq!(rows_of(response), vec![vec![Value::Int(10)]]);
    let crate::engine::api::PreparedSelectMemoState::Ready(memo) = state else {
        panic!("prepared SELECT should retain a compiled plan");
    };
    let execution = engine
        .try_prepare_execution_from_select_memo(&mut session, sql, &[Value::Int(2)], &memo)
        .unwrap()
        .unwrap();
    assert!(Arc::ptr_eq(execution.select.as_ref().unwrap(), &memo));
    engine.execute("ANALYZE TABLE wl").unwrap();
    assert!(engine
        .try_prepare_execution_from_select_memo(&mut session, sql, &[Value::Int(2)], &memo)
        .unwrap()
        .is_none());
}

#[test]
fn workload_simple_session_assignments_are_high_without_planning() {
    let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();
    for sql in [
        "SET SESSION sql_select_limit=1",
        "SET sql_select_limit=DEFAULT",
        "SET @v=1",
    ] {
        let prepared = engine
            .try_prepare_execution(&mut session, sql, None, &[])
            .unwrap()
            .unwrap();
        assert_eq!(prepared.ticket.priority, Priority::High);
        assert_eq!(prepared.cost, Some(0.0));
    }
    for sql in [
        "SET GLOBAL sql_select_limit=1",
        "SET @v=(SELECT 1)",
        "SET @v=ABS(1)",
    ] {
        assert!(engine
            .try_prepare_execution(&mut session, sql, None, &[])
            .unwrap()
            .is_none());
    }
}

#[test]
fn workload_literal_select_rebinds_after_parameterized_admission() {
    let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
    let engine = open_test_engine(dir.path());
    engine
        .execute("CREATE TABLE wl(id INT PRIMARY KEY, v INT)")
        .unwrap();
    engine
        .execute("INSERT INTO wl VALUES (1,10),(2,20)")
        .unwrap();
    let mut session = SessionContext::default();
    let sql = "SELECT v FROM wl WHERE id=2 ORDER BY id";
    let parameterized = engine
        .prepare_cached(&mut session, "SELECT v FROM wl WHERE id=? ORDER BY id", 1)
        .unwrap();
    let admission = engine
        .prepare_execution(&mut session, sql, Some(&parameterized), &[Value::Int(2)])
        .unwrap()
        .unwrap();
    assert!(admission.select.is_some());
    let _permit = admission.ticket.acquire_sync(|| Ok(())).unwrap();
    session.workload = Some(admission);
    session.workload_external = true;
    let literal = engine.prepare_cached(&mut session, sql, 0).unwrap();
    let mut state = crate::engine::api::PreparedSelectMemoState::default();
    let response = engine
        .execute_prepared_select(&mut session, &mut state, &literal, sql, &[])
        .unwrap()
        .unwrap();
    assert_eq!(rows_of(response), vec![vec![Value::Int(20)]]);
}

#[test]
fn workload_statistics_refresh_rebinds_admitted_statements_before_execution() {
    let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
    let engine = open_test_engine(dir.path());
    engine
        .execute("CREATE TABLE wl(id INT PRIMARY KEY, v INT)")
        .unwrap();
    engine
        .execute("INSERT INTO wl VALUES (1,10),(2,20)")
        .unwrap();
    let mut session = SessionContext::default();
    let sql = "UPDATE wl SET v=v+? WHERE id=?";
    let params = [Value::Int(5), Value::Int(2)];
    let parsed = engine
        .prepare_cached(&mut session, sql, params.len())
        .unwrap();
    let mut state = crate::engine::api::PreparedDmlState::default();
    assert!(matches!(
        engine.execute_prepared_dml(&mut session, &mut state, &parsed, sql, &params),
        Some(Ok(QueryResponse::OkAffected { affected_rows: 1 }))
    ));
    let prepared = engine
        .try_prepare_execution(&mut session, sql, Some(&parsed), &params)
        .unwrap()
        .unwrap();
    let permit = prepared.ticket.acquire_sync(|| Ok(())).unwrap();
    session.workload = Some(Arc::clone(&prepared));
    session.workload_external = true;
    engine.execute("ANALYZE TABLE wl").unwrap();
    assert!(!prepared.is_current(&engine));
    assert!(matches!(
        engine.execute_prepared_dml(&mut session, &mut state, &parsed, sql, &params),
        Some(Ok(QueryResponse::OkAffected { affected_rows: 1 }))
    ));
    drop(permit);

    let sql = "SELECT v FROM wl ORDER BY id";
    let prepared = engine
        .prepare_execution(&mut session, sql, None, &[])
        .unwrap()
        .unwrap();
    assert!(prepared.select.is_some());
    let permit = prepared.ticket.acquire_sync(|| Ok(())).unwrap();
    session.workload = Some(Arc::clone(&prepared));
    session.workload_external = true;
    engine.execute("ANALYZE TABLE wl").unwrap();
    assert!(!prepared.is_current(&engine));
    assert_eq!(
        rows_of(engine.execute_with_session(&mut session, sql).unwrap()),
        vec![vec![Value::Int(10)], vec![Value::Int(30)]]
    );
    drop(permit);
}

#[test]
fn workload_dml_cost_tracks_points_ranges_batches_and_hidden_queries() {
    let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
    let engine = open_test_engine(dir.path());
    engine
        .execute("CREATE TABLE wl(id INT PRIMARY KEY, v INT, KEY(v))")
        .unwrap();
    engine
        .execute("INSERT INTO wl SELECT n,n FROM generate_series(1,1000) g(n)")
        .unwrap();
    engine.execute("ANALYZE TABLE wl").unwrap();
    let mut session = SessionContext::default();
    let mut prepare = |sql: &str| {
        engine
            .prepare_execution(&mut session, sql, None, &[])
            .unwrap()
            .unwrap()
    };
    let point = prepare("UPDATE wl SET v=20 WHERE id=1");
    let range = prepare("UPDATE wl SET v=20 WHERE id BETWEEN 1 AND 900");
    assert!(point.cost.unwrap() < range.cost.unwrap());
    let single = prepare("INSERT INTO wl VALUES(1001,1)");
    let batch = prepare("INSERT INTO wl VALUES(1001,1),(1002,2),(1003,NULL)");
    assert!(single.cost.unwrap() < batch.cost.unwrap());
    let hidden = prepare("SELECT (SELECT SUM(v) FROM wl)");
    assert!(
        hidden.cost.is_none(),
        "incomplete scalar cost must never grant HIGH"
    );
    assert_eq!(hidden.ticket.priority, Priority::Low);
    assert!(hidden.fallback.is_some());
    let hidden = prepare("SELECT id,(SELECT SUM(v) FROM wl) FROM wl WHERE id=1");
    assert_eq!(
        hidden.cost, None,
        "a small outer lookup cannot hide an uncosted scalar producer"
    );
    assert_eq!(hidden.ticket.priority, Priority::Low);
}

#[test]
fn workload_admitted_execution_preserves_nulls_warnings_and_cursor_release() {
    let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
    let engine = open_test_engine(dir.path());
    engine
        .execute("CREATE TABLE wl(id INT PRIMARY KEY, v INT)")
        .unwrap();
    engine
        .execute("INSERT INTO wl VALUES(1,NULL),(2,20),(3,-1)")
        .unwrap();
    let mut session = SessionContext::default();
    let sql = "SELECT id,v FROM wl ORDER BY id";
    let prepared = engine
        .prepare_execution(&mut session, sql, None, &[])
        .unwrap()
        .unwrap();
    let permit = prepared.ticket.acquire_sync(|| Ok(())).unwrap();
    session.workload = Some(Arc::clone(&prepared));
    session.workload_external = true;
    let response = engine.execute_with_session(&mut session, sql).unwrap();
    drop(permit);
    let actual = rows_of(response);
    assert_eq!(
        actual,
        vec![
            vec![Value::Int(1), Value::Null],
            vec![Value::Int(2), Value::Int(20)],
            vec![Value::Int(3), Value::Int(-1)]
        ]
    );
    assert_eq!(
        workload::global().status(prepared.ticket.priority).active,
        0
    );
}

#[test]
fn workload_existing_writer_and_transaction_completion_never_wait_for_analytics() {
    let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
    let engine = open_test_engine(dir.path());
    engine
        .execute("CREATE TABLE wl(id INT PRIMARY KEY, v INT)")
        .unwrap();
    engine.execute("INSERT INTO wl VALUES(1,10)").unwrap();
    let mut session = SessionContext::default();
    engine.execute_with_session(&mut session, "BEGIN").unwrap();
    engine
        .execute_with_session(&mut session, "UPDATE wl SET v=20 WHERE id=1")
        .unwrap();
    let query = engine
        .prepare_execution(&mut session, "SELECT SUM(v) FROM wl", None, &[])
        .unwrap()
        .unwrap();
    assert_eq!(query.ticket.priority, Priority::High);
    assert!(query.ticket.bypass);
    let sql = "SELECT /*+ MAX_EXECUTION_TIME(75) */ SUM(v) FROM wl";
    let parsed = engine.prepare_cached(&mut session, sql, 0).unwrap();
    session.workload.take();
    assert!(engine
        .try_admit_prepared_transaction_progress(&mut session, sql, &parsed)
        .unwrap());
    let admitted = session.workload.take().unwrap();
    assert!(admitted.ticket.bypass);
    assert_eq!(admitted.timeout_ms, Some(75));
    session.workload_external = false;
    for sql in ["COMMIT", "ROLLBACK", "XA ROLLBACK 'missing'"] {
        let prepared = engine
            .prepare_execution(&mut session, sql, None, &[])
            .unwrap()
            .unwrap();
        assert_eq!(prepared.ticket.priority, Priority::High);
        assert!(prepared.ticket.bypass);
    }
    engine
        .execute_with_session(&mut session, "ROLLBACK")
        .unwrap();
    assert_eq!(
        rows_of(engine.execute("SELECT v FROM wl").unwrap()),
        vec![vec![Value::Int(10)]]
    );
}

#[test]
fn workload_json_explain_reports_the_same_cost_classification() {
    let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
    let engine = open_test_engine(dir.path());
    engine
        .execute("CREATE TABLE wl(id INT PRIMARY KEY, v INT)")
        .unwrap();
    let rows = rows_of(
        engine
            .execute("EXPLAIN FORMAT=JSON SELECT v FROM wl WHERE id=1")
            .unwrap(),
    );
    let Value::String(json) = &rows[0][0] else {
        panic!("JSON EXPLAIN")
    };
    let json: serde_json::Value = serde_json::from_str(&json).unwrap();
    let cost = json["query_block"]["workload"]["estimated_cost"]
        .as_f64()
        .unwrap();
    assert_eq!(
        json["query_block"]["workload"]["priority"],
        workload::config().classify(Some(cost)).name()
    );
}

fn rows_of(response: QueryResponse) -> Vec<Vec<Value>> {
    match response.materialize().unwrap() {
        QueryResponse::ResultSet(result) => result.rows,
        QueryResponse::SharedResultSet(result) => result.rows,
        other => panic!("expected rows: {other:?}"),
    }
}
