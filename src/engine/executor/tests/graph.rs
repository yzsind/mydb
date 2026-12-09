use super::*;

fn query(engine: &StorageQueryEngine, session: &mut SessionContext, sql: &str) -> QueryResponse {
    engine
        .execute_with_session(session, sql)
        .unwrap_or_else(|err| panic!("{sql}: {err}"))
}

fn rows(engine: &StorageQueryEngine, session: &mut SessionContext, sql: &str) -> Vec<Vec<Value>> {
    let QueryResponse::ResultSet(result) = query(engine, session, sql) else {
        panic!("expected rows from {sql}");
    };
    result.rows
}

fn open_graph(engine: &StorageQueryEngine, session: &mut SessionContext) {
    query(engine, session, "CREATE GRAPH kg ANY PROPERTY GRAPH");
    query(engine, session, "SESSION SET GRAPH kg");
}

fn graph_online_tempdir() -> tempfile::TempDir {
    let path = std::path::Path::new("/tmp/mydb/graph-online-ddl/tests");
    std::fs::create_dir_all(path).unwrap();
    tempfile::tempdir_in(path).unwrap()
}

#[test]
fn graph_create_access_paths_allow_writers_during_backfill() {
    use std::time::Duration;
    for ddl in [
        "CREATE UNIQUE GRAPH INDEX keys ON kg NODE LABEL N (k INT64)",
        "CREATE GRAPH PROJECTION fields ON kg NODE LABEL N (k)",
    ] {
        let tmp = graph_online_tempdir();
        let engine = Arc::new(open_strict_test_engine(tmp.path()));
        let mut session = SessionContext::default();
        open_graph(&engine, &mut session);
        query(&engine, &mut session, "INSERT (:N {k:1})");
        let hook = engine.database().install_ddl_backfill_test_hook();
        let other = engine.clone();
        let build = std::thread::spawn(move || {
            let mut session = SessionContext::default();
            session.connection_id = 81;
            other.execute_with_session(&mut session, ddl)
        });
        let reached = hook.wait_until_reached(Duration::from_secs(5));
        if !reached {
            hook.release();
            build.join().unwrap().unwrap();
            panic!("graph DDL never entered online backfill: {ddl}");
        }
        let jobs = rows(&engine, &mut session,
            "SELECT OBJECT_KIND, TABLE_NAME FROM information_schema.WB_DDL_JOBS WHERE TABLE_NAME='kg' AND STATE='INDEX_BUILD'");
        assert_eq!(
            jobs,
            vec![vec![
                Value::String(if ddl.contains(" PROJECTION ") {
                    "GRAPH_PROJECTION".into()
                } else {
                    "GRAPH_INDEX".into()
                }),
                Value::String("kg".into())
            ]]
        );
        let (sent, received) = std::sync::mpsc::channel();
        let writer_engine = engine.clone();
        let writer = std::thread::spawn(move || {
            let mut session = SessionContext::default();
            session.connection_id = 82;
            query(&writer_engine, &mut session, "SESSION SET GRAPH kg");
            let result = writer_engine.execute_with_session(&mut session, "INSERT (:N {k:2})");
            sent.send(result.is_ok()).unwrap();
            result
        });
        let progressed = received.recv_timeout(Duration::from_secs(3));
        hook.release();
        build.join().unwrap().unwrap();
        writer.join().unwrap().unwrap();
        assert_eq!(progressed.unwrap(), true, "{ddl}");
        assert_eq!(
            rows(&engine, &mut session, "MATCH (n:N) RETURN COUNT(*)"),
            vec![vec![Value::Int(2)]]
        );
    }
}

#[test]
fn graph_projection_changes_keep_materialized_coverage() {
    let tmp = graph_online_tempdir();
    let engine = open_strict_test_engine(tmp.path());
    let mut session = SessionContext::default();
    open_graph(&engine, &mut session);
    query(
        &engine,
        &mut session,
        "FOR k IN [0,1,2,3,4,5,6,7,8,9] INSERT (:N {k:k})",
    );
    query(
        &engine,
        &mut session,
        "CREATE GRAPH PROJECTION fields ON kg NODE LABEL N (k)",
    );
    query(
        &engine,
        &mut session,
        "MATCH (a:N {k:0}), (b:N) INSERT (a)-[:R {w:0}]->(b)",
    );
    query(
        &engine,
        &mut session,
        "CREATE GRAPH PROJECTION edge_fields ON kg EDGE LABEL R (w)",
    );
    query(
        &engine,
        &mut session,
        "MATCH (n:N) SET n.other=9,n:Unrelated",
    );
    query(
        &engine,
        &mut session,
        "MATCH ()-[e:R]->() SET e.other=9,e:Unrelated",
    );
    let db = engine.database();
    let snapshot = db.begin_read_only_txn().unwrap();
    let untouched = db
        .scan_rows_with_storage("test.__wb_graph_kg", snapshot)
        .unwrap()
        .into_iter()
        .filter(|(_, row)| row.values[1] == Value::UInt(10))
        .count();
    db.rollback_txn(snapshot.txn_id).unwrap();
    assert_eq!(
        untouched, 0,
        "unprojected fields and unrelated labels must not write overlays"
    );
    query(&engine, &mut session, "MATCH (n:N) SET n.k=11");
    query(&engine, &mut session, "MATCH ()-[e:R]->() SET e.w=11");
    let snapshot = db.begin_read_only_txn().unwrap();
    let records = db
        .scan_rows_with_storage("test.__wb_graph_kg", snapshot)
        .unwrap()
        .into_iter()
        .map(|(_, row)| row)
        .collect::<Vec<_>>();
    db.rollback_txn(snapshot.txn_id).unwrap();
    assert_eq!(
        records
            .iter()
            .filter(|r| r.values[1] == Value::UInt(10))
            .count(),
        20,
        "updated elements need current projection deltas, not a heap-read fallback"
    );
    assert_eq!(
        rows(
            &engine,
            &mut session,
            "MATCH (n:N) WHERE n.k >= 10 RETURN COUNT(*)"
        ),
        vec![vec![Value::Int(10)]]
    );
}

#[test]
fn graph_property_entries_recheck_snapshot_visible_keys() {
    let tmp = graph_online_tempdir();
    let engine = open_strict_test_engine(tmp.path());
    let mut reader = SessionContext::default();
    let mut writer = SessionContext::default();
    writer.connection_id = 86;
    open_graph(&engine, &mut reader);
    query(&engine, &mut writer, "SESSION SET GRAPH kg");
    query(
        &engine,
        &mut reader,
        "CREATE UNIQUE GRAPH INDEX keys ON kg NODE LABEL N (k INT64)",
    );
    query(
        &engine,
        &mut reader,
        "CREATE GRAPH INDEX groups ON kg NODE LABEL N (g INT64)",
    );
    query(&engine, &mut reader, "INSERT (:N {k:1,g:1})");
    query(&engine, &mut writer, "BEGIN");
    query(&engine, &mut writer, "MATCH (n:N {k:1}) SET n.k=2, n.g=2");
    for property in ["k", "g"] {
        assert_eq!(
            rows(
                &engine,
                &mut reader,
                &format!("MATCH (n:N {{{property}:2}}) RETURN COUNT(*)")
            ),
            vec![vec![Value::Int(0)]]
        );
        assert_eq!(
            rows(
                &engine,
                &mut reader,
                &format!("MATCH (n:N {{{property}:1}}) RETURN COUNT(*)")
            ),
            vec![vec![Value::Int(1)]]
        );
        assert_eq!(
            rows(
                &engine,
                &mut writer,
                &format!("MATCH (n:N {{{property}:2}}) RETURN COUNT(*)")
            ),
            vec![vec![Value::Int(1)]]
        );
    }
    query(&engine, &mut writer, "ROLLBACK");
    query(&engine, &mut reader, "MATCH (n:N {k:1}) SET n.k=2, n.g=2");
    assert!(rows(&engine, &mut reader, "MATCH (n:N {k:1}) RETURN n").is_empty());
}

#[test]
fn graph_online_candidates_validate_final_committed_data() {
    use std::time::Duration;
    for (value, should_fix) in [("1", false), ("'bad'", false), ("1", true), ("'bad'", true)] {
        let tmp = graph_online_tempdir();
        let engine = Arc::new(open_strict_test_engine(tmp.path()));
        let mut session = SessionContext::default();
        open_graph(&engine, &mut session);
        query(&engine, &mut session, "INSERT (:N {k:1})");
        let hook = engine
            .database()
            .install_online_index_validation_test_hook();
        let other = engine.clone();
        let build = std::thread::spawn(move || {
            let mut session = SessionContext::default();
            session.connection_id = 83;
            other.execute_with_session(
                &mut session,
                "CREATE UNIQUE GRAPH INDEX keys ON kg NODE LABEL N (k INT64)",
            )
        });
        assert!(hook.wait_until_reached(Duration::from_secs(10)));
        query(
            &engine,
            &mut session,
            &format!("INSERT (:N {{k:{value}, marker:7}})"),
        );
        query(&engine, &mut session, "BEGIN");
        query(&engine, &mut session, "SAVEPOINT mark");
        query(&engine, &mut session, "INSERT (:N {k:1})");
        query(&engine, &mut session, "ROLLBACK TO mark");
        query(&engine, &mut session, "COMMIT");
        if should_fix {
            query(&engine, &mut session, "MATCH (n:N {marker:7}) SET n.k=2");
        }
        hook.release();
        let result = build.join().unwrap();
        assert_eq!(
            result.is_ok(),
            should_fix,
            "{value}/{should_fix}: {result:?}"
        );
        assert_eq!(
            rows(&engine, &mut session, "MATCH (n:N) RETURN COUNT(*)"),
            vec![vec![Value::Int(2)]]
        );
        if !should_fix {
            let error = result.unwrap_err();
            assert!(
                error.message().contains("Graph test.kg object 'keys'"),
                "{error}"
            );
            let job = engine
                .database()
                .alter_copy_job_snapshots()
                .into_iter()
                .find(|job| job.operation == "GRAPH_INDEX")
                .unwrap();
            assert!(job
                .error_message
                .unwrap()
                .contains("Graph test.kg object 'keys'"));
            query(&engine, &mut session, "MATCH (n:N {marker:7}) SET n.k=2");
            query(
                &engine,
                &mut session,
                "CREATE UNIQUE GRAPH INDEX keys ON kg NODE LABEL N (k INT64)",
            );
        }
        assert!(engine
            .execute_with_session(&mut session, "INSERT (:N {k:2})")
            .unwrap_err()
            .is(crate::error::catalog::ER_DUP_ENTRY));
        assert_eq!(engine.database().active_snapshot_count(), 0);
    }
}

#[test]
fn graph_online_cancellation_and_capture_failure_preserve_writes() {
    use std::time::Duration;
    for fail_capture in [false, true] {
        let tmp = graph_online_tempdir();
        let engine = Arc::new(open_strict_test_engine(tmp.path()));
        let mut session = SessionContext::default();
        open_graph(&engine, &mut session);
        query(&engine, &mut session, "INSERT (:N {k:1})");
        let hook = engine
            .database()
            .install_online_index_validation_test_hook();
        let other = engine.clone();
        let build = std::thread::spawn(move || {
            let mut session = SessionContext::default();
            session.connection_id = 84;
            other.execute_with_session(
                &mut session,
                "CREATE GRAPH PROJECTION fields ON kg NODE LABEL N (k)",
            )
        });
        assert!(hook.wait_until_reached(Duration::from_secs(10)));
        let job = engine
            .database()
            .alter_copy_job_snapshots()
            .into_iter()
            .find(|job| job.operation == "GRAPH_PROJECTION")
            .unwrap();
        if fail_capture {
            engine
                .database()
                .invalidate_graph_capture_for_test(job.table_id);
        } else {
            engine.database().cancel_ddl_job(job.job_id).unwrap();
        }
        query(&engine, &mut session, "INSERT (:N {k:2})");
        hook.release();
        assert!(build.join().unwrap().is_err());
        assert_eq!(
            rows(&engine, &mut session, "MATCH (n:N) RETURN COUNT(*)"),
            vec![vec![Value::Int(2)]]
        );
        assert_eq!(engine.database().active_snapshot_count(), 0);
        query(
            &engine,
            &mut session,
            "CREATE GRAPH PROJECTION fields ON kg NODE LABEL N (k)",
        );
    }
}

#[test]
fn graph_capture_disk_quota_failure_is_candidate_local() {
    const CHILD: &str = "WB_GRAPH_SPILL_TEST_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "engine::executor::tests::graph::graph_capture_disk_quota_failure_is_candidate_local"])
            .env(CHILD, "1").env("WB_TEMP_FILE_LIMIT_PER_QUERY", "1").output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    use std::time::Duration;
    let tmp = graph_online_tempdir();
    let engine = Arc::new(open_strict_test_engine(tmp.path()));
    let mut session = SessionContext::default();
    open_graph(&engine, &mut session);
    let hook = engine.database().install_ddl_backfill_test_hook();
    let worker = engine.clone();
    let build = std::thread::spawn(move || {
        let mut session = SessionContext::default();
        session.connection_id = 87;
        worker.execute_with_session(
            &mut session,
            "CREATE GRAPH PROJECTION fields ON kg NODE LABEL N (k)",
        )
    });
    assert!(hook.wait_until_reached(Duration::from_secs(10)));
    let values = (0..1000)
        .map(|i| i.to_string())
        .collect::<Vec<_>>()
        .join(",");
    query(
        &engine,
        &mut session,
        &format!("FOR k IN [{values}] INSERT (:N {{k:k}})"),
    );
    hook.release();
    assert!(build.join().unwrap().is_err());
    assert_eq!(
        rows(&engine, &mut session, "MATCH (n:N) RETURN COUNT(*)"),
        vec![vec![Value::Int(1000)]]
    );
    assert_eq!(engine.database().active_snapshot_count(), 0);
    query(
        &engine,
        &mut session,
        "CREATE GRAPH PROJECTION fields ON kg NODE LABEL N (k)",
    );
}

#[test]
fn graph_online_ddl_preserves_session_access_mode() {
    let tmp = graph_online_tempdir();
    let engine = open_strict_test_engine(tmp.path());
    let mut session = SessionContext::default();
    open_graph(&engine, &mut session);
    query(&engine, &mut session, "SET TRANSACTION READ ONLY");
    assert!(engine
        .execute_with_session(
            &mut session,
            "CREATE GRAPH INDEX keys ON kg NODE LABEL N (k INT64)"
        )
        .unwrap_err()
        .is(crate::error::catalog::ER_CANT_EXECUTE_IN_READ_ONLY_TRANSACTION));
    // A statement rejected by the session guard has not started a transaction;
    // replace its pending one-shot access mode explicitly before checking RU.
    query(&engine, &mut session, "SET TRANSACTION READ WRITE");
    query(
        &engine,
        &mut session,
        "SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED",
    );
    assert!(engine
        .execute_with_session(
            &mut session,
            "CREATE GRAPH INDEX keys ON kg NODE LABEL N (k INT64)"
        )
        .is_err());
    query(
        &engine,
        &mut session,
        "CREATE GRAPH INDEX keys ON kg NODE LABEL N (k INT64)",
    );
}

#[test]
fn graph_online_index_replays_label_changes_without_payload_changes() {
    use std::time::Duration;
    let tmp = graph_online_tempdir();
    let engine = Arc::new(open_strict_test_engine(tmp.path()));
    let mut session = SessionContext::default();
    open_graph(&engine, &mut session);
    query(
        &engine,
        &mut session,
        "INSERT (:N & Keep {k:1}), (:Keep {k:2})",
    );
    let hook = engine.database().install_ddl_backfill_test_hook();
    let worker = engine.clone();
    let build = std::thread::spawn(move || {
        let mut session = SessionContext::default();
        session.connection_id = 88;
        worker.execute_with_session(
            &mut session,
            "CREATE UNIQUE GRAPH INDEX keys ON kg NODE LABEL N (k INT64)",
        )
    });
    assert!(hook.wait_until_reached(Duration::from_secs(10)));
    query(&engine, &mut session, "MATCH (n:Keep {k:1}) REMOVE n:N");
    query(&engine, &mut session, "MATCH (n:Keep {k:2}) SET n:N");
    hook.release();
    build.join().unwrap().unwrap();
    assert!(rows(&engine, &mut session, "MATCH (n:N {k:1}) RETURN n").is_empty());
    assert_eq!(
        rows(&engine, &mut session, "MATCH (n:N {k:2}) RETURN COUNT(*)"),
        vec![vec![Value::Int(1)]]
    );
}

#[test]
fn graph_online_crash_recovers_candidates_and_public_objects() {
    const DIRECTORY: &str = "WB_GRAPH_ONLINE_CRASH_DIR";
    if let Some(path) = std::env::var_os(DIRECTORY) {
        use std::time::Duration;
        let engine = Arc::new(open_strict_test_engine(std::path::Path::new(&path)));
        let mut session = SessionContext::default();
        open_graph(&engine, &mut session);
        query(&engine, &mut session, "INSERT (:N {k:1})");
        let scan = engine.database().install_ddl_backfill_test_hook();
        let tail = engine
            .database()
            .install_online_index_validation_test_hook();
        let other = engine.clone();
        let build = std::thread::spawn(move || {
            let mut session = SessionContext::default();
            session.connection_id = 85;
            other
                .execute_with_session(
                    &mut session,
                    &std::env::var("WB_GRAPH_ONLINE_CRASH_SQL").unwrap(),
                )
                .unwrap();
        });
        assert!(scan.wait_until_reached(Duration::from_secs(10)));
        query(&engine, &mut session, "INSERT (:N {k:2})");
        scan.release();
        assert!(tail.wait_until_reached(Duration::from_secs(10)));
        query(&engine, &mut session, "MATCH (n:N {k:1}) SET n.k=3");
        query(&engine, &mut session, "MATCH (n:N {k:2}) DELETE n");
        tail.release();
        build.join().unwrap();
        panic!("graph crash point was not reached");
    }
    for ddl in [
        "CREATE UNIQUE GRAPH INDEX keys ON kg NODE LABEL N (k INT64)",
        "CREATE GRAPH PROJECTION fields ON kg NODE LABEL N (k)",
    ] {
        for phase in 1..=4 {
            let tmp = graph_online_tempdir();
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "engine::executor::tests::graph::graph_online_crash_recovers_candidates_and_public_objects"])
                .env(DIRECTORY, tmp.path()).env("WB_GRAPH_ONLINE_CRASH_SQL", ddl)
                .env("WB_GRAPH_ONLINE_CRASH_PHASE", phase.to_string()).output().unwrap();
            assert_eq!(
                output.status.code(),
                Some(86),
                "{ddl}/{phase}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            let engine = open_strict_test_engine(tmp.path());
            let mut session = SessionContext::default();
            query(&engine, &mut session, "SESSION SET GRAPH kg");
            let expected = if phase == 2 {
                vec![vec![Value::Int(1)], vec![Value::Int(2)]]
            } else {
                vec![vec![Value::Int(if phase == 1 { 1 } else { 3 })]]
            };
            assert_eq!(
                rows(
                    &engine,
                    &mut session,
                    "MATCH (n:N) RETURN CAST(n.k AS INT64) AS k ORDER BY k"
                ),
                expected
            );
            if phase < 4 {
                query(&engine, &mut session, ddl);
            } else {
                assert!(engine.execute_with_session(&mut session, ddl).is_err());
            }
        }
    }
}

#[test]
fn property_graph_double_quoted_strings_and_delimited_names() {
    let tmp = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_strict_test_engine(tmp.path());
    let session = &mut SessionContext::default();
    query(
        &engine,
        session,
        r#"CREATE GRAPH "quoted_graph" ANY PROPERTY GRAPH"#,
    );
    query(&engine, session, r#"SESSION SET GRAPH "quoted_graph""#);
    query(
        &engine,
        session,
        r#"INSERT (:"Label Name" {"prop name": "x""y", empty: ""})"#,
    );
    assert_eq!(
        rows(
            &engine,
            session,
            r#"MATCH ("n":`Label Name` {`prop name`: "x""y", empty: ""})
               WHERE "n"."prop name" = 'x"y'
               RETURN CAST("n" AS STRING), CAST("x""y" AS STRING), CAST("" AS STRING)"#,
        ),
        vec![vec![
            Value::String("n".into()),
            Value::String("x\"y".into()),
            Value::String(String::new()),
        ]],
    );
    assert_eq!(
        rows(
            &engine,
            session,
            r#"MATCH (`a b`:"Label Name") WHERE `a b`."prop name" = "x""y" RETURN COUNT(*)"#,
        ),
        vec![vec![Value::Int(1)]],
    );
}

#[test]
fn property_graph_leading_dot_numbers_use_float_semantics() {
    let tmp = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_strict_test_engine(tmp.path());
    let session = &mut SessionContext::default();
    open_graph(&engine, session);
    query(
        &engine,
        session,
        "INSERT (:N {ratio: .5}), (:N {ratio: -.25e1})",
    );
    assert_eq!(
        rows(
            &engine,
            session,
            "MATCH (n:N {ratio: +.5}) WHERE n.ratio = 0.5 \
             RETURN CAST(-.5 AS FLOAT64), CAST(.25E+1 AS FLOAT64), CAST(1. AS FLOAT64)",
        ),
        vec![vec![
            Value::Double(-0.5),
            Value::Double(2.5),
            Value::Double(1.0)
        ]],
    );
    assert_eq!(
        rows(
            &engine,
            session,
            "MATCH (n:N) WHERE n.ratio = -.25e1 RETURN COUNT(*)"
        ),
        vec![vec![Value::Int(1)]],
    );
    let err = engine
        .execute_with_session(session, "MATCH (n:N) RETURN 1 LIMIT .5")
        .unwrap_err();
    assert!(err.is(crate::error::catalog::ER_WRONG_ARGUMENTS));
    assert_eq!(err.message(), "GQL LIMIT requires a nonnegative integer");
    for sql in [
        "MATCH (n:N)-[]->{.5}() RETURN 1",
        "MATCH (n:N) RETURN .5e+",
        "MATCH (n:N) RETURN .",
    ] {
        let err = engine.execute_with_session(session, sql).unwrap_err();
        assert_eq!(err.code(), 1064, "{sql}: {err}");
    }
}

#[test]
fn property_graph_reserved_table_ddl_reports_the_target_name() {
    let tmp = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_strict_test_engine(tmp.path());
    let session = &mut SessionContext::default();
    open_graph(&engine, session);
    query(
        &engine,
        session,
        "CREATE TABLE ddl_src (id INT PRIMARY KEY)",
    );
    query(&engine, session, "INSERT INTO ddl_src VALUES (7)");
    for sql in [
        "CREATE TABLE __wb_graph_spoof (id INT)",
        "CREATE TABLE IF NOT EXISTS test.`__WB_GRAPH_kg` (id INT)",
        "CREATE TEMPORARY TABLE __wb_graph_spoof (id INT)",
        "CREATE TABLE __wb_graph_spoof LIKE ddl_src",
        "CREATE TABLE __wb_graph_spoof AS SELECT 1 AS id",
        "ALTER TABLE ddl_src RENAME TO __wb_graph_spoof",
        "RENAME TABLE ddl_src TO __wb_graph_spoof",
        "RENAME TABLE ddl_src TO ddl_moved, ddl_moved TO __wb_graph_spoof",
    ] {
        let err = engine.execute_with_session(session, sql).unwrap_err();
        assert!(
            err.is(crate::error::catalog::ER_WRONG_TABLE_NAME),
            "{sql}: {err}"
        );
        assert!(err.message().contains("uses reserved prefix '__wb_graph_'"));
    }
    for sql in [
        "SELECT * FROM __wb_graph_kg",
        "DROP TABLE __wb_graph_kg",
        "CREATE TABLE ddl_copy LIKE __wb_graph_kg",
        "RENAME TABLE __wb_graph_kg TO ddl_moved",
    ] {
        let err = engine.execute_with_session(session, sql).unwrap_err();
        assert!(
            err.is(crate::error::catalog::ER_NO_SUCH_TABLE),
            "{sql}: {err}"
        );
    }
    query(&engine, session, "RENAME TABLE ddl_src TO ddl_moved");
    assert_eq!(
        rows(&engine, session, "SELECT id FROM ddl_moved"),
        vec![vec![Value::Int(7)]]
    );
    assert!(rows(&engine, session, "MATCH (n) RETURN n").is_empty());
}

#[test]
fn property_graph_paths_match_small_multigraph_oracle() {
    let tmp = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_strict_test_engine(tmp.path());
    let session = &mut SessionContext::default();
    open_graph(&engine, session);
    query(&engine, session, "INSERT (a:N {k: 0}), (b:N {k: 1}), (c:N {k: 2}), (a)-[:E]->(a), (a)-[:E]->(b), (a)-[:E]->(b), (b)-[:E]->(a), (b)-[:E]->(c), (a)~[:U]~(c)");

    let edges = [(0, 0), (0, 1), (0, 1), (1, 0), (1, 2)];
    for mode in ["WALK", "TRAIL", "ACYCLIC"] {
        let mut expected = Vec::new();
        let mut frontier = vec![(0, vec![0], Vec::<usize>::new())];
        for hops in 0..=3 {
            let mut next = Vec::new();
            for (node, path, used) in frontier {
                expected.push(vec![Value::Int(node), Value::Int(hops)]);
                for (index, (from, to)) in edges.iter().copied().enumerate() {
                    if from != node
                        || mode == "TRAIL" && used.contains(&index)
                        || mode == "ACYCLIC" && path.contains(&to)
                    {
                        continue;
                    }
                    let mut used = used.clone();
                    let mut path = path.clone();
                    used.push(index);
                    path.push(to);
                    next.push((to, path, used));
                }
            }
            frontier = next;
        }
        expected.sort_by_key(|r| (r[1].to_display_string(), r[0].to_display_string()));
        let sql = format!("MATCH p = {mode} (a:N {{k: 0}})-[:E]->{{0,3}}(b) RETURN CAST(b.k AS INT64) AS k, PATH_LENGTH(p) AS h ORDER BY h, k");
        assert_eq!(rows(&engine, session, &sql), expected);
    }
    assert_eq!(
        rows(
            &engine,
            session,
            "MATCH p = ANY SHORTEST (a:N {k: 0})-[:E]->{1,3}(b:N {k: 1}) RETURN PATH_LENGTH(p)"
        ),
        vec![vec![Value::Int(1)]]
    );
    assert!(rows(&engine, session, "MATCH p = ANY SHORTEST (a:N {k: 0})-[:E]->{1,3}(b:N {k: 1}) WHERE PATH_LENGTH(p) > 1 RETURN PATH_LENGTH(p)").is_empty());
    assert_eq!(
        rows(
            &engine,
            session,
            "MATCH (:N {k: 2})~[:U]~(b) RETURN CAST(b.k AS INT64)"
        ),
        vec![vec![Value::Int(0)]]
    );
    assert_eq!(
        rows(
            &engine,
            session,
            "MATCH (:N {k: 2})<-[:E]-(b) RETURN CAST(b.k AS INT64)"
        ),
        vec![vec![Value::Int(1)]]
    );
    assert_eq!(
        rows(
            &engine,
            session,
            "MATCH (a:N {k: 2}) OPTIONAL MATCH (a)-[:E]->(b) RETURN b"
        ),
        vec![vec![Value::Null]]
    );
    assert!(engine
        .execute_with_session(session, "MATCH ()-[]->{1,17}() RETURN 1")
        .is_err());
}

#[test]
fn property_graph_indexes_follow_updates_and_statement_rollback() {
    let tmp = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_strict_test_engine(tmp.path());
    let session = &mut SessionContext::default();
    open_graph(&engine, session);
    query(
        &engine,
        session,
        "INSERT (:Entity {k: 'a'}), (:Entity {k: 'b'})",
    );
    query(
        &engine,
        session,
        "CREATE UNIQUE GRAPH INDEX keys ON kg NODE LABEL Entity (k STRING)",
    );
    assert!(rows(
        &engine,
        session,
        "MATCH (n:Entity {k: 'a'}) WHERE n.k = 'b' RETURN n"
    )
    .is_empty());
    query(&engine, session, "BEGIN");
    let err = engine
        .execute_with_session(session, "INSERT (:Entity {k: 'c'}), (:Entity {k: 'a'})")
        .unwrap_err();
    assert!(err.is(crate::error::catalog::ER_DUP_ENTRY));
    assert_eq!(
        err.message(),
        "Duplicate value for unique graph index 'keys'"
    );
    assert!(rows(&engine, session, "MATCH (n:Entity {k: 'c'}) RETURN n").is_empty());
    query(&engine, session, "INSERT (:Unindexed {k: 'b'})");
    for sql in [
        "MATCH (n:Entity {k: 'a'}) SET n.k = 'b'",
        "MATCH (n:Unindexed) SET n:Entity",
    ] {
        let err = engine.execute_with_session(session, sql).unwrap_err();
        assert!(err.is(crate::error::catalog::ER_DUP_ENTRY), "{sql}: {err}");
        assert_eq!(
            err.message(),
            "Duplicate value for unique graph index 'keys'"
        );
    }
    assert!(rows(&engine, session, "MATCH (n:Unindexed & Entity) RETURN n").is_empty());
    assert_eq!(
        rows(&engine, session, "MATCH (n:Entity {k: 'a'}) RETURN n").len(),
        1
    );
    query(&engine, session, "SAVEPOINT s");
    query(
        &engine,
        session,
        "MATCH (n:Entity {k: 'a'}) SET n.k = 'z', n:Temp",
    );
    assert_eq!(
        rows(
            &engine,
            session,
            "MATCH (n:Entity & Temp {k: 'z'}) RETURN CAST(n.k AS STRING)"
        )
        .len(),
        1
    );
    query(&engine, session, "ROLLBACK TO s");
    assert_eq!(
        rows(&engine, session, "MATCH (n:Entity {k: 'a'}) RETURN n").len(),
        1
    );
    assert!(rows(&engine, session, "MATCH (n:Entity {k: 'z'}) RETURN n").is_empty());
    query(&engine, session, "COMMIT");
    query(
        &engine,
        session,
        "MATCH (n:Entity {k: 'b'}) REMOVE n:Entity, n.k",
    );
    query(&engine, session, "INSERT (:Entity {k: 'b'})");
    assert_eq!(
        rows(&engine, session, "MATCH (n:Entity {k: 'b'}) RETURN n").len(),
        1
    );
    query(&engine, session, "DROP GRAPH INDEX keys ON kg");
    query(
        &engine,
        session,
        "INSERT (:Entity {k: 'b'}), (:Numeric {k: 3}), (:Numeric {k: 3})",
    );
    let err = engine
        .execute_with_session(
            session,
            "CREATE UNIQUE GRAPH INDEX keys ON kg NODE LABEL Numeric (k INT64)",
        )
        .unwrap_err();
    assert!(err.is(crate::error::catalog::ER_DUP_ENTRY));
    assert_eq!(
        err.message(),
        "Graph test.kg object 'keys': Duplicate value for unique graph index 'keys'"
    );
    assert_eq!(
        rows(&engine, session, "MATCH (n:Entity {k: 'b'}) RETURN n").len(),
        2
    );
    query(
        &engine,
        session,
        "CREATE GRAPH INDEX keys ON kg NODE LABEL Entity (k STRING)",
    );
    let err = engine
        .execute_with_session(
            session,
            "CREATE GRAPH INDEX keys ON kg NODE LABEL Entity (k STRING)",
        )
        .unwrap_err();
    assert!(err.is(crate::error::catalog::ER_DUP_ENTRY));
    assert_eq!(
        err.message(),
        "Graph test.kg object 'keys': Graph index 'keys' already exists"
    );
}

#[test]
fn property_graph_direct_keys_keep_multiple_definitions_and_old_snapshots() {
    let tmp = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_strict_test_engine(tmp.path());
    let writer = &mut SessionContext::default();
    let reader = &mut SessionContext::default();
    reader.connection_id = 2;
    open_graph(&engine, writer);
    query(&engine, reader, "SESSION SET GRAPH kg");
    query(
        &engine,
        writer,
        "CREATE UNIQUE GRAPH INDEX ids ON kg NODE LABEL N (k INT64)",
    );
    query(
        &engine,
        writer,
        "CREATE UNIQUE GRAPH INDEX names ON kg NODE LABEL N (name STRING)",
    );
    query(
        &engine,
        writer,
        "CREATE GRAPH INDEX groups ON kg NODE LABEL N (group_id INT64)",
    );
    query(
        &engine,
        writer,
        "INSERT (:N {k:1, name:'Ada', group_id:7}), (:N {k:2, name:'Grace', group_id:7})",
    );
    let err = engine
        .execute_with_session(writer, "INSERT (:N {k:3, name:'Ada'})")
        .unwrap_err();
    assert_eq!(
        err.message(),
        "Duplicate value for unique graph index 'names'"
    );
    let group = "MATCH (n:N {group_id:7}) RETURN CAST(n.k AS INT64) ORDER BY n.k";
    let old_name = "MATCH (n:N {name:'Ada'}) RETURN CAST(n.k AS INT64)";
    query(
        &engine,
        reader,
        "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ",
    );
    query(&engine, reader, "START TRANSACTION READ ONLY");
    let both = vec![vec![Value::Int(1)], vec![Value::Int(2)]];
    assert_eq!(rows(&engine, reader, group), both);
    query(
        &engine,
        writer,
        "MATCH (n:N {k:1}) SET n.name = 'Lin', n.group_id = 8",
    );
    assert_eq!(rows(&engine, reader, old_name), vec![vec![Value::Int(1)]]);
    assert_eq!(rows(&engine, reader, group), both);
    query(&engine, reader, "COMMIT");
    assert!(rows(&engine, reader, old_name).is_empty());
    assert_eq!(rows(&engine, reader, group), vec![vec![Value::Int(2)]]);
    query(&engine, writer, "DROP GRAPH INDEX groups ON kg");
    query(&engine, writer, "DROP GRAPH INDEX names ON kg");
    query(
        &engine,
        writer,
        "INSERT (:N {k:3, name:'Grace', group_id:7})",
    );
    query(
        &engine,
        writer,
        "CREATE GRAPH INDEX groups ON kg NODE LABEL N (group_id INT64)",
    );
    assert_eq!(
        rows(&engine, reader, group),
        vec![vec![Value::Int(2)], vec![Value::Int(3)]]
    );
}

#[test]
fn property_graph_shares_transactions_and_durable_storage() {
    let tmp = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    {
        let engine = open_strict_test_engine(tmp.path());
        let first = &mut SessionContext::default();
        let second = &mut SessionContext::default();
        second.connection_id = 2;
        open_graph(&engine, first);
        query(&engine, second, "SESSION SET GRAPH kg");
        query(
            &engine,
            first,
            "CREATE TABLE documents (id INT PRIMARY KEY)",
        );
        query(
            &engine,
            first,
            "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ",
        );
        query(&engine, first, "START TRANSACTION READ ONLY");
        assert!(rows(&engine, first, "SELECT id FROM documents").is_empty());
        query(&engine, second, "BEGIN");
        query(&engine, second, "INSERT INTO documents VALUES (5)");
        query(&engine, second, "INSERT (:Doc {key: 5})");
        query(&engine, second, "COMMIT");
        assert!(rows(&engine, first, "MATCH (n:Doc) RETURN n").is_empty());
        query(&engine, first, "COMMIT");
        assert_eq!(
            rows(&engine, first, "MATCH (n:Doc) RETURN CAST(n.key AS INT64)"),
            vec![vec![Value::Int(5)]]
        );
        query(&engine, first, "BEGIN");
        query(&engine, first, "INSERT INTO documents VALUES (6)");
        query(&engine, first, "INSERT (:Doc {key: 6})");
        assert!(engine.execute_with_session(first, "DROP GRAPH kg").is_err());
        query(&engine, first, "ROLLBACK");
        for sql in [
            "SELECT * FROM __wb_graph_kg",
            "DROP TABLE __wb_graph_kg",
            "CREATE TABLE __wb_graph_spoof (id INT)",
            "DROP DATABASE test",
        ] {
            assert!(engine.execute_with_session(first, sql).is_err(), "{sql}");
        }
        assert!(!rows(&engine, first, "SHOW TABLES")
            .iter()
            .any(|row| row[0].to_display_string().contains("__wb_graph_")));
    }
    let engine = open_strict_test_engine(tmp.path());
    let first = &mut SessionContext::default();
    query(&engine, first, "SESSION SET GRAPH kg");
    assert_eq!(
        rows(&engine, first, "MATCH (n:Doc) RETURN CAST(n.key AS INT64)"),
        vec![vec![Value::Int(5)]]
    );
    assert_eq!(
        rows(&engine, first, "SELECT id FROM documents"),
        vec![vec![Value::Int(5)]]
    );
    query(&engine, first, "DROP GRAPH kg");
    query(&engine, first, "CREATE GRAPH kg ANY PROPERTY GRAPH");
    assert!(engine
        .execute_with_session(first, "MATCH (n) RETURN n")
        .is_err());
}

#[test]
fn property_graph_numbered_parameters_and_detach_delete() {
    let tmp = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_strict_test_engine(tmp.path());
    let session = &mut SessionContext::default();
    open_graph(&engine, session);
    query(
        &engine,
        session,
        "INSERT (a:N {k: 'a'})-[:E]->(b:N {k: 'b'})-[:E]->(c:N {k: 'c'})",
    );
    let sourced =
        "FOR key IN [?, ?] MATCH (n:N {k: key}) RETURN CAST(n.k AS STRING) AS key ORDER BY key";
    let response = crate::engine::params::with_params(
        vec![Value::String("c".into()), Value::String("a".into())],
        || {
            engine
                .execute_prepared_statement(session, sourced, parse_statement(sourced).unwrap())
                .unwrap()
                .unwrap()
        },
    );
    let QueryResponse::ResultSet(result) = response else {
        panic!("expected prepared rows");
    };
    assert_eq!(
        result.rows,
        vec![
            vec![Value::String("a".into())],
            vec![Value::String("c".into())]
        ]
    );
    assert!(engine
        .execute_with_session(session, "MATCH (b:N {k: 'b'}) DELETE b")
        .is_err());
    query(&engine, session, "MATCH (b:N {k: 'b'}) DETACH DELETE b");
    assert!(rows(&engine, session, "MATCH ()-[:E]->() RETURN 1").is_empty());
    assert_eq!(rows(&engine, session, "MATCH (n:N) RETURN n").len(), 2);
}

#[test]
fn property_graph_failed_catalog_publication_leaves_no_partial_graph() {
    let tmp = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    {
        let engine = open_strict_test_engine(tmp.path());
        engine.database().fail_next_catalog_commit_for_test();
        let result = engine.execute("CREATE GRAPH kg ANY PROPERTY GRAPH");
        assert!(result.is_err());
    }
    let engine = open_strict_test_engine(tmp.path());
    let session = &mut SessionContext::default();
    assert!(engine
        .execute_with_session(session, "SESSION SET GRAPH kg")
        .is_err());
    open_graph(&engine, session);
    assert_eq!(
        rows(&engine, session, "MATCH (n) RETURN n"),
        Vec::<Vec<Value>>::new()
    );
}

#[test]
fn property_graph_handles_numeric_equality_without_integer_rounding() {
    let tmp = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_strict_test_engine(tmp.path());
    let session = &mut SessionContext::default();
    open_graph(&engine, session);
    query(
        &engine,
        session,
        "INSERT (:N {k: 9007199254740992}), (:N {k: 9007199254740993})",
    );
    query(
        &engine,
        session,
        "CREATE UNIQUE GRAPH INDEX key_lookup ON kg NODE LABEL N (k INT64)",
    );
    assert_eq!(
        rows(
            &engine,
            session,
            "MATCH (n:N) WHERE n.k = 9007199254740992.0 RETURN CAST(n.k AS INT64)"
        ),
        vec![vec![Value::Int(9007199254740992)]],
    );
    assert_eq!(
        rows(&engine, session, "FOR x IN [1, 1.0, 2] RETURN DISTINCT x").len(),
        2
    );
    assert_eq!(
        rows(
            &engine,
            session,
            "FOR x IN [1, NULL, 2] RETURN CAST(x AS INT64) AS k ORDER BY k"
        ),
        vec![vec![Value::Int(1)], vec![Value::Int(2)], vec![Value::Null]],
    );
    assert_eq!(
        rows(
            &engine,
            session,
            "FOR x IN [1, NULL, 2] RETURN CAST(x AS INT64) AS k ORDER BY k DESC"
        ),
        vec![vec![Value::Null], vec![Value::Int(2)], vec![Value::Int(1)]],
    );
}

#[test]
fn property_graph_batched_walk_keeps_multiplicity_and_snapshot_payloads() {
    let tmp = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_strict_test_engine(tmp.path());
    let reader = &mut SessionContext::default();
    let writer = &mut SessionContext::default();
    writer.connection_id = 2;
    open_graph(&engine, reader);
    query(&engine, writer, "SESSION SET GRAPH kg");
    query(&engine, writer, "INSERT (:Seed {key: 0, name: 'start'})");
    let edges = ", (a)-[:E]->(b)".repeat(24);
    let loops = ", (b)-[:E]->(b)".repeat(8);
    for key in 1..=24 {
        query(
            &engine,
            writer,
            &format!(
                "MATCH (a:Seed) INSERT (b:Leaf {{key: {key}, name: 'node{key}'}}){edges}{loops}"
            ),
        );
    }
    let compact = "MATCH (a:Seed)-[:E]->{0,2}(b)                    RETURN CAST(b.key AS INT64) AS k, CAST(b.name AS STRING) ORDER BY k";
    let named = "MATCH p = WALK (a:Seed)-[:E]->{0,2}(b)                  RETURN CAST(b.key AS INT64) AS k, CAST(b.name AS STRING) ORDER BY k";
    query(
        &engine,
        reader,
        "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ",
    );
    let scalar = "MATCH (a:Seed)-[:E]->{0,2}(b) RETURN CAST(b.name AS STRING) AS n ORDER BY n";
    let old_names = rows(&engine, reader, scalar);
    assert_eq!(old_names.len(), 5185);
    assert_eq!(rows(&engine, reader, scalar), old_names);
    query(&engine, reader, "START TRANSACTION READ ONLY");
    let expected = rows(&engine, reader, named);
    assert_eq!(expected.len(), 5185);
    assert_eq!(rows(&engine, reader, compact), expected);

    query(
        &engine,
        writer,
        "MATCH (n:Leaf {key: 1}) SET n.name = 'new'",
    );
    query(&engine, writer, "MATCH (n:Leaf {key: 2}) DETACH DELETE n");
    assert_eq!(rows(&engine, reader, compact), expected);
    assert_eq!(rows(&engine, reader, scalar), old_names);
    query(&engine, reader, "COMMIT");
    let changed = rows(&engine, reader, compact);
    assert_eq!(changed.len(), 4969);
    let new_names = rows(&engine, reader, scalar);
    assert_eq!(new_names.len(), 4969);
    assert!(new_names.contains(&vec![Value::String("new".into())]));
    assert!(!new_names.contains(&vec![Value::String("node2".into())]));

    assert_eq!(changed[1], vec![Value::Int(1), Value::String("new".into())]);
    assert_eq!(changed[1], changed[2]);
    query(
        &engine,
        writer,
        "MATCH (a:Seed) INSERT (b:Leaf {key: 25, name: 'fresh'}), (a)-[:E]->(b)",
    );
    let expanded = rows(&engine, reader, compact);
    assert_eq!(expanded.len(), 4970);
    assert_eq!(
        expanded.last(),
        Some(&vec![Value::Int(25), Value::String("fresh".into())])
    );
}

#[test]
fn property_graph_fixed_walk_batches_labels_with_snapshot_visibility() {
    let tmp = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_strict_test_engine(tmp.path());
    let reader = &mut SessionContext::default();
    let writer = &mut SessionContext::default();
    writer.connection_id = 2;
    open_graph(&engine, reader);
    query(&engine, writer, "SESSION SET GRAPH kg");
    query(
        &engine,
        writer,
        "CREATE UNIQUE GRAPH INDEX anchors ON kg NODE LABEL Anchor (key INT64)",
    );
    let keys = (0..24)
        .map(|key| key.to_string())
        .collect::<Vec<_>>()
        .join(",");
    query(
        &engine,
        writer,
        &format!(
            "FOR k IN [{keys}] INSERT (a:Anchor {{key:k}}), (b:Leaf & Active {{key:k}}), \
         (a)-[:Link & Keep {{weight:1}}]->(b), (a)~[:Link & Keep {{weight:2}}]~(b), \
         (a)-[:Link {{weight:3}}]->(b)"
        ),
    );
    let pattern = "(a:Anchor {key:k})-[:Link & Keep]-(b:Leaf & Active WHERE b.key >= 2)";
    let projection = "RETURN CAST(b.key AS INT64) AS key ORDER BY key";
    let batched = format!("FOR k IN [{keys},{keys}] MATCH {pattern} {projection}");
    let reference = format!("FOR k IN [{keys},{keys}] MATCH p = WALK {pattern} {projection}");
    let expected = rows(&engine, reader, &reference);
    assert_eq!(expected.len(), 88);
    let edge_pattern =
        "(a:Anchor {key:k})-[e:Link & Keep WHERE e.weight >= 2]-(b:Leaf & Active WHERE b.key >= 2)";
    let edge_projection =
        "RETURN CAST(b.key AS INT64) AS key, CAST(e.weight AS INT64) AS weight ORDER BY key";
    let batched_edges = format!("FOR k IN [{keys},{keys}] MATCH {edge_pattern} {edge_projection}");
    let reference_edges =
        format!("FOR k IN [{keys},{keys}] MATCH p = WALK {edge_pattern} {edge_projection}");
    let expected_edges = rows(&engine, reader, &reference_edges);
    assert_eq!(expected_edges.len(), 44);
    query(
        &engine,
        writer,
        &format!(
            "FOR k IN [{keys}] MATCH (a:Anchor {{key:k}}) \
             INSERT (a)-[:Link {{weight:2}}]->(:Other {{key:k}})"
        ),
    );
    query(
        &engine,
        reader,
        "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ",
    );
    query(&engine, reader, "START TRANSACTION READ ONLY");
    assert_eq!(rows(&engine, reader, &batched), expected);
    assert_eq!(rows(&engine, reader, &batched_edges), expected_edges);
    let broader = format!(
        "FOR k IN [{keys},{keys}] MATCH (a:Anchor {{key:k}})-[:Link]-(b) \
         RETURN CAST(b.key AS INT64) AS key ORDER BY key"
    );
    assert_eq!(rows(&engine, reader, &broader).len(), 192);

    let remove = "MATCH (:Anchor)-[e:Keep]-(:Leaf) REMOVE e:Link";
    query(&engine, writer, "BEGIN");
    query(&engine, writer, remove);
    assert!(rows(&engine, writer, &batched).is_empty());
    query(&engine, writer, "ROLLBACK");
    assert_eq!(rows(&engine, writer, &batched), expected);

    query(&engine, writer, remove);
    assert_eq!(rows(&engine, reader, &batched), expected);
    assert_eq!(rows(&engine, reader, &batched_edges), expected_edges);
    query(&engine, reader, "COMMIT");
    assert!(rows(&engine, reader, &batched).is_empty());
    assert!(rows(&engine, reader, &batched_edges).is_empty());
    query(
        &engine,
        writer,
        "MATCH (:Anchor)-[e:Keep]-(:Leaf) SET e:Link",
    );
    assert_eq!(rows(&engine, reader, &batched_edges), expected_edges);
}

fn labeled_graph_fixture(engine: &StorageQueryEngine, session: &mut SessionContext) {
    open_graph(engine, session);
    query(
        engine,
        session,
        "INSERT (a:N {k:0}), (b:N {k:1}), (c:N {k:2}), (d:N {k:3}), \
         (a)-[:Blue & Red]->(b), (a)-[:Red]->(b), (a)-[:Blue]->(c), \
         (b)-[:Blue]->(a), (a)-[:Blue]->(a), (a)~[:Blue & Red]~(d), (a)~[:Blue]~(a)",
    );
}

fn labeled_endpoints(
    engine: &StorageQueryEngine,
    session: &mut SessionContext,
    pattern: &str,
) -> Vec<Value> {
    rows(
        engine,
        session,
        &format!("MATCH {pattern} RETURN CAST(b.k AS INT64) AS k ORDER BY k"),
    )
    .into_iter()
    .map(|mut row| row.remove(0))
    .collect()
}

#[test]
fn property_graph_labeled_adjacency_directions_and_snapshot_visibility() {
    let tmp = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_strict_test_engine(tmp.path());
    let reader = &mut SessionContext::default();
    let writer = &mut SessionContext::default();
    writer.connection_id = 2;
    labeled_graph_fixture(&engine, reader);
    query(&engine, writer, "SESSION SET GRAPH kg");
    let schema = engine
        .database_for_replication()
        .table_in_database("test", "__wb_graph_kg")
        .unwrap();
    assert!(schema.indexes.iter().any(|i| i.name == "g_adj_out"));
    assert!(schema.indexes.iter().any(|i| i.name == "g_adj_in"));
    for (pattern, expected) in [
        ("(:N {k:0})-[:Blue]->(b)", vec![0, 1, 2]),
        ("(:N {k:0})<-[:Blue]-(b)", vec![0, 1]),
        ("(:N {k:0})-[:Blue]-(b)", vec![0, 0, 1, 1, 2, 3]),
        ("(:N {k:0})~[:Blue]~(b)", vec![0, 3]),
        ("(:N {k:3})~[:Blue & Red]~(b)", vec![0]),
        ("(:N {k:0})-[:Blue & Red]->(b)", vec![1]),
        ("(:N {k:0})-[:Red]->(b)", vec![1, 1]),
        ("(:N {k:0})-[]->(b)", vec![0, 1, 1, 2]),
        ("(:N {k:0})~[]~(b)", vec![0, 3]),
    ] {
        assert_eq!(
            labeled_endpoints(&engine, reader, pattern),
            expected.into_iter().map(Value::Int).collect::<Vec<_>>(),
            "{pattern}"
        );
    }
    let both = "(:N {k:0})-[:Blue & Red]->(b)";
    query(
        &engine,
        reader,
        "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ",
    );
    query(&engine, reader, "START TRANSACTION READ ONLY");
    assert_eq!(
        labeled_endpoints(&engine, reader, both),
        vec![Value::Int(1)]
    );
    let remove = "MATCH (:N {k:0})-[e:Blue & Red]->(:N {k:1}) REMOVE e:Blue";
    query(&engine, writer, "BEGIN");
    query(&engine, writer, "SAVEPOINT s");
    query(&engine, writer, remove);
    assert!(labeled_endpoints(&engine, writer, both).is_empty());
    query(&engine, writer, "ROLLBACK TO s");
    assert_eq!(
        labeled_endpoints(&engine, writer, both),
        vec![Value::Int(1)]
    );
    query(&engine, writer, remove);
    query(&engine, writer, "COMMIT");
    assert_eq!(
        labeled_endpoints(&engine, reader, both),
        vec![Value::Int(1)]
    );
    query(&engine, reader, "COMMIT");
    assert!(labeled_endpoints(&engine, reader, both).is_empty());

    query(
        &engine,
        writer,
        "MATCH (:N {k:0})-[e:Red]->(:N {k:1}) SET e:Blue",
    );
    assert_eq!(
        labeled_endpoints(&engine, reader, both),
        vec![Value::Int(1), Value::Int(1)]
    );
    query(&engine, writer, "MATCH (b:N {k:1}) DETACH DELETE b");
    assert!(labeled_endpoints(&engine, reader, both).is_empty());
    assert_eq!(
        labeled_endpoints(&engine, reader, "(:N {k:0})-[:Blue]-(b)"),
        vec![Value::Int(0), Value::Int(0), Value::Int(2), Value::Int(3)]
    );
    query(
        &engine,
        writer,
        "MATCH (:N {k:0})-[e:Blue]->(:N {k:2}) REMOVE e:Blue",
    );
    assert_eq!(
        labeled_endpoints(&engine, reader, "(:N {k:0})-[]->(b)"),
        vec![Value::Int(0), Value::Int(2)],
    );
    query(
        &engine,
        writer,
        "MATCH (:N {k:0})-[e]->(:N {k:2}) SET e:`青 `",
    );
    assert_eq!(
        labeled_endpoints(&engine, reader, "(:N {k:0})-[:`青 `]->(b)"),
        vec![Value::Int(2)],
    );
    assert!(labeled_endpoints(&engine, reader, "(:N {k:0})-[:青]->(b)").is_empty());
}

#[test]
fn property_graph_labeled_adjacency_replays_committed_wal() {
    const CHILD_DIR: &str = "WB_LABELED_GRAPH_CRASH_DIR";
    if let Some(path) = std::env::var_os(CHILD_DIR) {
        let engine = open_strict_test_engine(std::path::Path::new(&path));
        let session = &mut SessionContext::default();
        labeled_graph_fixture(&engine, session);
        query(
            &engine,
            session,
            "CREATE GRAPH PROJECTION crash_nodes ON kg NODE LABEL N (k,v)",
        );
        engine.database_for_replication().checkpoint().unwrap();
        query(&engine, session, "BEGIN");
        query(
            &engine,
            session,
            "MATCH (:N {k:0})-[e:Blue & Red]->(:N {k:1}) REMOVE e:Blue",
        );
        query(
            &engine,
            session,
            "MATCH (a:N {k:0}), (c:N {k:2}) INSERT (a)~[:Red & Blue]~(c)",
        );
        query(&engine, session, "MATCH (n:N {k:2}) SET n.v=7");
        query(&engine, session, "COMMIT");
        query(&engine, session, "BEGIN");
        query(
            &engine,
            session,
            "MATCH (a:N {k:0}), (b:N {k:1}) INSERT (a)-[:Red & Blue]->(b)",
        );
        query(&engine, session, "MATCH (n:N {k:2}) SET n.v=9");
        std::process::exit(86);
    }

    let tmp = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "engine::executor::tests::graph::property_graph_labeled_adjacency_replays_committed_wal",
        ])
        .env(CHILD_DIR, tmp.path())
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(86), "{output:?}");
    let engine = open_strict_test_engine(tmp.path());
    let session = &mut SessionContext::default();
    query(&engine, session, "SESSION SET GRAPH kg");
    assert_eq!(rows(&engine,session,"FOR k IN [0,0,0,0,0,0,0,0] MATCH (:N {k:k})~[:Blue & Red]~(n:N WHERE n.v = 7) RETURN COUNT(n)"),vec![vec![Value::Int(8)]]);
    assert!(labeled_endpoints(&engine, session, "(:N {k:0})-[:Blue & Red]->(b)").is_empty());
    assert_eq!(
        labeled_endpoints(&engine, session, "(:N {k:0})~[:Blue & Red]~(b)"),
        vec![Value::Int(2), Value::Int(3)]
    );
    assert_eq!(
        labeled_endpoints(&engine, session, "(:N {k:2})~[:Blue & Red]~(b)"),
        vec![Value::Int(0)]
    );
}

#[test]
fn property_graph_covering_fields_count_and_late_projection() {
    let tmp = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_strict_test_engine(tmp.path());
    let session = &mut SessionContext::default();
    let writer = &mut SessionContext::default();
    writer.connection_id = 72;
    open_graph(&engine, session);
    query(&engine, writer, "SESSION SET GRAPH kg");
    query(&engine, session, "INSERT (:Root {k:1})");
    for id in 0..32 {
        let group = id % 3;
        query(&engine, session, &format!("MATCH (a:Root) INSERT (b:N {{k:{id}, g:{group}, text:'v{id}'}}), (a)-[:E {{w:{id}}}]->(b)"));
    }
    let read = "MATCH (:Root)-[e:E WHERE e.w >= 1]->(b:N WHERE b.k < 31) RETURN CAST(b.g AS INT64) AS g, COUNT(e) AS c ORDER BY c DESC, g";
    let top = "MATCH (:Root)-[e:E]->(b:N) RETURN CAST(b.text AS STRING) AS txt, CAST(b.k AS INT64) AS k ORDER BY b.g DESC, k LIMIT 4";
    let expected = rows(&engine, session, read);
    assert_eq!(
        expected,
        vec![
            vec![Value::Int(0), Value::Int(10)],
            vec![Value::Int(1), Value::Int(10)],
            vec![Value::Int(2), Value::Int(10)]
        ]
    );
    let expected_top = rows(&engine, session, top);
    assert_eq!(
        expected_top
            .iter()
            .map(|r| r[1].clone())
            .collect::<Vec<_>>(),
        vec![Value::Int(2), Value::Int(5), Value::Int(8), Value::Int(11)]
    );
    query(
        &engine,
        session,
        "CREATE GRAPH PROJECTION nums ON kg NODE LABEL N (k,g,text)",
    );
    query(
        &engine,
        session,
        "CREATE GRAPH PROJECTION weights ON kg EDGE LABEL E (w)",
    );
    assert_eq!(rows(&engine, session, read), expected);
    assert_eq!(rows(&engine, session, top), expected_top);
    assert_eq!(
        rows(&engine, session, "MATCH (b:Missing) RETURN COUNT(*)"),
        vec![vec![Value::Int(0)]]
    );
    assert_eq!(
        rows(
            &engine,
            session,
            "MATCH (a:Root) OPTIONAL MATCH (a)-[e:Absent]->(b) RETURN COUNT(*), COUNT(e)"
        ),
        vec![vec![Value::Int(1), Value::Int(0)]]
    );
    query(
        &engine,
        session,
        "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ",
    );
    query(&engine, session, "START TRANSACTION READ ONLY");
    assert_eq!(rows(&engine, session, read), expected);
    query(&engine, writer, "BEGIN");
    query(&engine, writer, "SAVEPOINT mark");
    query(&engine, writer, "MATCH (b:N {k:2}) REMOVE b:N");
    query(&engine, writer, "ROLLBACK TO mark");
    query(&engine, writer, "MATCH (b:N {k:2}) SET b.g=8");
    assert_ne!(rows(&engine, writer, read), expected);
    assert_eq!(rows(&engine, session, read), expected);
    query(&engine, writer, "COMMIT");
    assert_eq!(rows(&engine, session, read), expected);
    query(&engine, session, "COMMIT");
    let updated = rows(&engine, session, read);
    assert_ne!(updated, expected);
    query(&engine, session, "DROP GRAPH PROJECTION nums ON kg");
    query(&engine, session, "DROP GRAPH PROJECTION weights ON kg");
    assert_eq!(rows(&engine, session, read), updated);
    query(&engine, session, "MATCH (b:N) SET b.text=b.k");
    query(&engine, session, "MATCH (b:N {k:31}) SET b.text='bad'");
    assert!(engine
        .execute_with_session(
            session,
            "MATCH (:Root)-[:E]->(b:N) RETURN CAST(b.text AS INT64) ORDER BY b.k LIMIT 1"
        )
        .is_err());
}

#[test]
fn property_graph_projected_multigraph_matches_unpacked_after_restart() {
    let tmp = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let reads = [
        "MATCH (a:N)-[e:R WHERE e.w >= 2]->(b:N) RETURN CAST(a.k AS INT64) AS a, CAST(b.k AS INT64) AS b, CAST(e.w AS INT64) AS w ORDER BY a,b,w",
        "MATCH (a:N)<-[e:R]-(b:N WHERE b.k < 12) RETURN CAST(a.k AS INT64) AS a, COUNT(e) AS n ORDER BY n DESC,a",
        "MATCH (a:N)-[e:R]-(b:N) RETURN CAST(e.w AS INT64) AS w, CAST(b.k AS INT64) AS k ORDER BY w DESC,k LIMIT 7",
    ];
    let expected = {
        let engine = open_strict_test_engine(tmp.path());
        let session = &mut SessionContext::default();
        open_graph(&engine, session);
        query(
            &engine,
            session,
            "CREATE UNIQUE GRAPH INDEX nk ON kg NODE LABEL N (k INT64)",
        );
        for i in 0..20 {
            query(&engine, session, &format!("INSERT (:N {{k:{i}}})"));
        }
        let mut seed = 7u64;
        for i in 0..120 {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            let a = (seed >> 32) % 20;
            let b = if i % 9 == 0 { a } else { (seed >> 18) % 20 };
            let w = i % 5;
            query(
                &engine,
                session,
                &format!("MATCH (a:N {{k:{a}}}), (b:N {{k:{b}}}) INSERT (a)-[:R {{w:{w}}}]->(b)"),
            );
        }
        let before = reads.map(|sql| rows(&engine, session, sql));
        query(
            &engine,
            session,
            "CREATE GRAPH PROJECTION pn ON kg NODE LABEL N (k)",
        );
        query(
            &engine,
            session,
            "CREATE GRAPH PROJECTION pr ON kg EDGE LABEL R (w)",
        );
        assert_eq!(reads.map(|sql| rows(&engine, session, sql)), before);
        before
    };
    let engine = open_strict_test_engine(tmp.path());
    let session = &mut SessionContext::default();
    query(&engine, session, "SESSION SET GRAPH kg");
    assert_eq!(reads.map(|sql| rows(&engine, session, sql)), expected);
    query(&engine, session, "MATCH (n:N {k:3}) DETACH DELETE n");
    let changed = reads.map(|sql| rows(&engine, session, sql));
    assert_ne!(changed, expected);
    query(&engine, session, "DROP GRAPH PROJECTION pn ON kg");
    query(&engine, session, "DROP GRAPH PROJECTION pr ON kg");
    assert_eq!(reads.map(|sql| rows(&engine, session, sql)), changed);
}

#[test]
fn property_graph_optional_join_counts_zero_and_parallel_paths() {
    let tmp = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_strict_test_engine(tmp.path());
    let session = &mut SessionContext::default();
    open_graph(&engine, session);
    query(&engine,session,"INSERT (p:Member), (a:Club {k:1}), (b:Club {k:2}), (x:Article), (y:Article),
        (p)-[:JOINS]->(a), (p)-[:JOINS]->(b), (p)-[:WRITES]->(x), (p)-[:WRITES]->(x), (p)-[:WRITES]->(y),
        (x)-[:IN]->(a), (y)-[:IN]->(a)");
    let pattern =
        "MATCH (p:Member)-[:JOINS]->(f:Club) OPTIONAL MATCH (p)-[:WRITES]->(m:Article)-[:IN]->(f)
        RETURN CAST(f.k AS INT64) AS k, COUNT(m), COUNT(*) ORDER BY k";
    for n in [1i64, 24] {
        let input = (0..n).map(|i| i.to_string()).collect::<Vec<_>>().join(",");
        assert_eq!(
            rows(
                &engine,
                session,
                &format!("FOR seed IN [{input}] {pattern}")
            ),
            vec![
                vec![Value::Int(1), Value::Int(3 * n), Value::Int(3 * n)],
                vec![Value::Int(2), Value::Int(0), Value::Int(n)]
            ]
        );
    }
}

#[test]
fn graph_ordered_range_join_preserves_boundary_ties_and_duplicate_inputs() {
    let tmp = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_strict_test_engine(tmp.path());
    let session = &mut SessionContext::default();
    open_graph(&engine, session);
    query(
        &engine,
        session,
        "CREATE UNIQUE GRAPH INDEX keys ON kg NODE LABEL Root (k INT64)",
    );
    query(&engine, session, "INSERT (a:Root {k:1}), (b:Root {k:2}), (x:Item {t:-3}), (y:Item {t:4}), (z:Item {t:4}), (a)-[:R]->(x), (a)-[:R]->(y), (a)-[:R]->(y), (b)-[:R]->(z)");
    let sql = |op, dir| {
        format!("FOR v IN [2,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15] MATCH (r:Root {{k:v}})-[:R]->(i:Item WHERE i.t {op} 4) RETURN CAST(r.k AS INT64), CAST(i.t AS INT64) ORDER BY i.t {dir}, r.k LIMIT 3")
    };
    let samples = [("<=", "DESC"), (">=", "ASC"), ("<", "ASC"), (">", "DESC")];
    let reference: Vec<_> = samples
        .iter()
        .map(|&(op, dir)| rows(&engine, session, &sql(op, dir)))
        .collect();
    query(
        &engine,
        session,
        "CREATE GRAPH INDEX times ON kg NODE LABEL Item (t INT64)",
    );
    for ((op, dir), expected) in samples.into_iter().zip(reference) {
        assert_eq!(rows(&engine, session, &sql(op, dir)), expected);
    }
    query(&engine, session, "START TRANSACTION");
    query(&engine, session, "MATCH (i:Item {t:-3}) SET i.t = 6");
    assert_eq!(
        rows(&engine, session, &sql(">", "DESC")),
        vec![vec![Value::Int(1), Value::Int(6)]]
    );
    query(&engine, session, "ROLLBACK");
    assert!(rows(&engine, session, &sql(">", "DESC")).is_empty());
}

#[test]
fn graph_one_hop_count_matches_visible_neighbor_bindings() {
    let tmp = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_strict_test_engine(tmp.path());
    let session = &mut SessionContext::default();
    open_graph(&engine, session);
    query(&engine, session, "INSERT (a:N {k:1}), (b:N {k:2}), (a)-[:R & S]->(b), (a)-[:R]->(b), (a)-[:R]->(a), (a)~[:S]~(b)");
    for direction in ["-[]->", "<-[]-", "-[]-", "~[]~"] {
        let prefix = format!("FOR key IN [1,2,1,9] MATCH (:N {{k:key}}){direction}(n)");
        let reference = rows(&engine, session, &format!("{prefix} RETURN COUNT(n.k)"));
        for expr in ["COUNT(*)", "COUNT(n)"] {
            assert_eq!(
                rows(&engine, session, &format!("{prefix} RETURN {expr}")),
                reference
            );
        }
    }
}

#[test]
fn graph_endpoint_set_and_bound_shortest_are_snapshot_correct() {
    let tmp = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_strict_test_engine(tmp.path());
    let session = &mut SessionContext::default();
    open_graph(&engine, session);
    query(
        &engine,
        session,
        "CREATE UNIQUE GRAPH INDEX keys ON kg NODE LABEL N (k INT64)",
    );
    query(&engine, session, "INSERT (a:N {k:1}), (b:N {k:2}), (c:N {k:3}), (d:N {k:4}), (a)-[:R]->(b), (a)-[:R]->(b), (b)-[:R]->(c)");
    assert_eq!(
        rows(
            &engine,
            session,
            "MATCH (:N {k:1})-[:R]->(n:N WHERE n.k IN [2,2,NULL]) RETURN COUNT(n)"
        ),
        vec![vec![Value::Int(2)]]
    );
    assert_eq!(
        rows(
            &engine,
            session,
            "MATCH (:N {k:1})-[:R]->(n:N WHERE n.k IN []) RETURN COUNT(n)"
        ),
        vec![vec![Value::Int(0)]]
    );
    let sql = |to, bound| {
        format!("MATCH (a:N {{k:1}}), (b:N {{k:{to}}}) MATCH p = ANY SHORTEST (a)-[:R]->{{0,{bound}}}(b) RETURN PATH_LENGTH(p)")
    };
    assert_eq!(
        rows(&engine, session, &sql(3, 4)),
        vec![vec![Value::Int(2)]]
    );
    assert!(rows(&engine, session, &sql(3, 1)).is_empty());
    assert!(rows(&engine, session, &sql(4, 4)).is_empty());
    assert_eq!(
        rows(&engine, session, &sql(1, 4)),
        vec![vec![Value::Int(0)]]
    );
    query(&engine, session, "START TRANSACTION");
    query(
        &engine,
        session,
        "MATCH (a:N {k:1}), (b:N {k:3}) INSERT (a)-[:R]->(b)",
    );
    assert_eq!(
        rows(&engine, session, &sql(3, 4)),
        vec![vec![Value::Int(1)]]
    );
    query(&engine, session, "ROLLBACK");
    assert_eq!(
        rows(&engine, session, &sql(3, 4)),
        vec![vec![Value::Int(2)]]
    );
}

#[test]
fn graph_weighted_group_matches_expanded_rows_with_duplicate_roots_and_labels() {
    let tmp = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_strict_test_engine(tmp.path());
    let session = &mut SessionContext::default();
    open_graph(&engine, session);
    query(&engine, session, "INSERT (a:N {k:1,g:'x'}),(b:N {k:2,g:'x'}),(c:T {k:3}), (a)-[:R]->(c),(a)-[:R & S]->(c),(a)-[:R]->(b),(b)-[:R]->(c)");
    let prefix = "FOR k IN [1,2,1] MATCH (n:N {k:k})-[:R]->(t:T) RETURN CAST(n.g AS STRING), ";
    assert_eq!(
        rows(&engine, session, &format!("{prefix}COUNT(t)")),
        vec![vec![Value::String("x".into()), Value::Int(5)]]
    );
    assert_eq!(
        rows(&engine, session, &format!("{prefix}COUNT(t.k)")),
        rows(&engine, session, &format!("{prefix}COUNT(*)"))
    );
    let result = rows(
        &engine,
        session,
        "MATCH (a:N {k:1}) RETURN a IS LABELED N, a IS NOT LABELED T, a.k IN [NULL,2], a.k IN []",
    );
    assert_eq!(
        result,
        vec![vec![
            Value::Int(1),
            Value::Int(1),
            Value::Null,
            Value::Int(0)
        ]]
    );
}

#[test]
fn graph_bound_tail_keeps_disordered_targets_and_parallel_edges() {
    let tmp = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_strict_test_engine(tmp.path());
    let session = &mut SessionContext::default();
    open_graph(&engine, session);
    query(&engine,session,"INSERT (s:N {k:0}), (m:M), (a:N {k:1}), (b:N {k:2}), (s)-[:X]->(m), (s)-[:X]->(m), (m)-[:Y]->(a), (m)-[:Y]->(a), (m)-[:Y]->(b)");
    let keys = (0..48)
        .map(|i| if i % 2 == 0 { "2" } else { "1" })
        .collect::<Vec<_>>()
        .join(",");
    let prefix =
        format!("FOR k IN [{keys}] MATCH (b:N {{k:k}}) MATCH (s:N {{k:0}})-[:X]->(:M)-[:Y]->");
    let reference = rows(
        &engine,
        session,
        &format!("{prefix}(b WHERE b.k=k) RETURN CAST(b.k AS INT64) AS k, COUNT(*) ORDER BY k"),
    );
    assert_eq!(
        reference,
        vec![
            vec![Value::Int(1), Value::Int(96)],
            vec![Value::Int(2), Value::Int(48)]
        ]
    );
    assert_eq!(
        rows(
            &engine,
            session,
            &format!("{prefix}(b) RETURN CAST(b.k AS INT64) AS k, COUNT(*) ORDER BY k")
        ),
        reference
    );
}

#[test]
fn graph_distinct_walk_and_optional_counts_preserve_bags_and_nulls() {
    let tmp = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_strict_test_engine(tmp.path());
    let session = &mut SessionContext::default();
    open_graph(&engine, session);
    query(&engine,session,"INSERT (a:N {k:1}),(b:N {k:2}),(z:Z {k:9}),(m:M {k:7}), (a)-[:X]->(m),(a)-[:X]->(m),(m)-[:Y]->(z),(m)-[:Y]->(z),(a)-[:R]->(b),(b)-[:R]->(a)");
    let q="FOR k IN [1,2,1,2,1,2,1,2] MATCH (a:N {k:k}), (z:Z {k:9}) OPTIONAL MATCH (a)-[:X]->(m:M)-[:Y]->(z) RETURN CAST(z.k AS INT64), COUNT(m), COUNT(*)";
    assert_eq!(
        rows(&engine, session, q),
        vec![vec![Value::Int(9), Value::Int(16), Value::Int(20)]]
    );
    let q="FOR k IN [1,2,1,2,1,2,1,2] MATCH (a:N {k:k}), (z:Z {k:9}) OPTIONAL MATCH (a)-[:X]->(m:M)-[:Y]->(z) RETURN COUNT(DISTINCT m), COUNT(DISTINCT m.k), COUNT(DISTINCT a)";
    assert_eq!(
        rows(&engine, session, q),
        vec![vec![Value::Int(1), Value::Int(1), Value::Int(2)]]
    );
    let q = "MATCH (:N {k:1})-[:R]->{2,2}(n:N) RETURN DISTINCT CAST(n.k AS INT64)";
    assert_eq!(rows(&engine, session, q), vec![vec![Value::Int(1)]]);
}

fn sql_graph_rows(
    engine: &StorageQueryEngine,
    session: &mut SessionContext,
    sql: &str,
) -> ResultSet {
    let QueryResponse::ResultSet(result) = query(engine, session, sql)
        .materialize()
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
    else {
        panic!("expected rows from {sql}");
    };
    result
}

#[test]
fn graph_table_matches_gql_and_exposes_a_sql_relation() {
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_strict_test_engine(dir.path());
    let mut session = SessionContext::default();
    open_graph(&engine, &mut session);
    query(
        &engine,
        &mut session,
        "INSERT (a:N {id:1}), (b:N {id:2}), (c:N {id:3}),
         (a)-[:E]->(b), (a)-[:E]->(b), (b)-[:E]->(b), (b)-[:E]->(c)",
    );
    let gql = "MATCH p = TRAIL (a IS N {id:1})-[IS E]->{1,3}(b IS N)
               RETURN CAST(b.id AS INT64) AS id, PATH_LENGTH(p) AS hops ORDER BY hops, id";
    let expected = sql_graph_rows(&engine, &mut session, gql);
    query(&engine, &mut session, "SESSION RESET GRAPH");
    let source = "GRAPH_TABLE (test.kg
                   MATCH p = TRAIL (a IS N {id:1})-[IS E]->{1,3}(b IS N)
                   COLUMNS (CAST(b.id AS INT64) AS id, PATH_LENGTH(p) AS hops))";
    let answer = sql_graph_rows(
        &engine,
        &mut session,
        &format!("SELECT g.* FROM {source} g ORDER BY hops,id"),
    );
    assert_eq!(answer.rows, expected.rows);
    assert_eq!(
        answer
            .columns
            .iter()
            .map(|col| (&col.name, &col.column_type))
            .collect::<Vec<_>>(),
        expected
            .columns
            .iter()
            .map(|col| (&col.name, &col.column_type))
            .collect::<Vec<_>>(),
    );

    query(
        &engine,
        &mut session,
        "CREATE TABLE doc (id BIGINT PRIMARY KEY)",
    );
    query(&engine, &mut session, "INSERT INTO doc VALUES (2),(3),(4)");
    for join in [
        format!("doc d LEFT JOIN {source} g ON g.id=d.id"),
        format!("{source} g RIGHT JOIN doc d ON g.id=d.id"),
    ] {
        assert_eq!(
            sql_graph_rows(
                &engine,
                &mut session,
                &format!(
                    "SELECT d.id, MIN(g.hops) AS hops FROM {join} GROUP BY d.id ORDER BY d.id"
                )
            )
            .rows,
            vec![
                vec![Value::Int(2), Value::Int(1)],
                vec![Value::Int(3), Value::Int(2)],
                vec![Value::Int(4), Value::Null],
            ],
        );
    }
    let ids = vec![vec![Value::Int(2)], vec![Value::Int(3)]];
    for sql in [
        format!("WITH hits AS (SELECT DISTINCT id FROM {source}) SELECT id FROM hits ORDER BY id"),
        format!("SELECT id FROM (SELECT DISTINCT id FROM {source}) hits ORDER BY id"),
        format!("SELECT DISTINCT g.doc_id AS id FROM {source} AS g(doc_id, depth) ORDER BY id"),
    ] {
        assert_eq!(
            sql_graph_rows(&engine, &mut session, &sql).rows,
            ids,
            "{sql}"
        );
    }
    query(
        &engine,
        &mut session,
        &format!("CREATE TABLE graph_copy AS SELECT DISTINCT id FROM {source}"),
    );
    query(
        &engine,
        &mut session,
        "CREATE TABLE graph_copy2 (id BIGINT)",
    );
    query(
        &engine,
        &mut session,
        &format!("INSERT INTO graph_copy2 SELECT DISTINCT id FROM {source}"),
    );
    for table in ["graph_copy", "graph_copy2"] {
        assert_eq!(
            sql_graph_rows(
                &engine,
                &mut session,
                &format!("SELECT id FROM {table} ORDER BY id")
            )
            .rows,
            ids
        );
    }
    assert_eq!(
        sql_graph_rows(
            &engine,
            &mut session,
            "SELECT * FROM GRAPH_TABLE (kg MATCH (n:N {id:3})
             OPTIONAL MATCH (n)-[:E]->(o)
             RETURN CAST(o.id AS INT64) AS id, COUNT(o) AS edges)"
        )
        .rows,
        vec![vec![Value::Null, Value::Int(0)]],
    );
    let write_target =
        format!("UPDATE {source} doc JOIN graph_copy2 d ON d.id=doc.id SET doc.id=9");
    assert!(engine
        .execute_with_session(&mut session, &write_target)
        .is_err());
    assert_eq!(
        sql_graph_rows(&engine, &mut session, "SELECT id FROM doc ORDER BY id").rows,
        vec![
            vec![Value::Int(2)],
            vec![Value::Int(3)],
            vec![Value::Int(4)]
        ]
    );
    for sql in [
        "SELECT * FROM GRAPH_TABLE (kg INSERT (:N {id:9}) RETURN 1)",
        "SELECT * FROM GRAPH_TABLE (kg MATCH (n where n.id = outside.id) RETURN n)",
        "SELECT * FROM LATERAL GRAPH_TABLE (kg MATCH (n) RETURN n) g",
        "SELECT * FROM GRAPH_TABLE (kg MATCH (n) COLUMNS (n.id AS x,n.id AS X))",
        "SELECT * FROM GRAPH_TABLE (kg MATCH (n) COLUMNS (CAST(n.id AS INT64)))",
    ] {
        assert!(
            engine
                .execute_with_session(&mut session, sql)
                .and_then(QueryResponse::materialize)
                .is_err(),
            "{sql}"
        );
    }
    let locking = engine.execute_with_session(
        &mut session,
        "SELECT * FROM GRAPH_TABLE (kg MATCH (n) RETURN n) FOR UPDATE",
    );
    assert!(
        matches!(locking, Err(error) if error.is(crate::error::catalog::ER_NOT_SUPPORTED_YET)
        && error.message().contains("GRAPH_TABLE"))
    );
}

#[test]
fn graph_table_fusion_matches_materialized_gql_and_prepares_mixed_parameters() {
    use crate::engine::api::QueryEngine;
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_strict_test_engine(dir.path());
    let mut session = SessionContext::default();
    open_graph(&engine, &mut session);
    query(
        &engine,
        &mut session,
        "INSERT (r:Root {k:'seed',bad:'text'}),
                (a:Passage {tenant:7,id:2}), (b:Passage {tenant:7,id:3}),
                (d:Passage {tenant:7,id:4}), (x:Passage {tenant:8,id:2}),
                (r)-[:E]->(a), (r)-[:E]->(a), (a)-[:E]->(b),
                (r)-[:E]->(d), (r)-[:E]->(x)",
    );
    query(&engine, &mut session,
        "CREATE TABLE graph_docs(tenant BIGINT, id BIGINT, body TEXT, embedding VECTOR(2) NOT NULL,
          deleted INT NOT NULL, priority INT NOT NULL, PRIMARY KEY(tenant,id), FULLTEXT KEY ft(body))");
    query(
        &engine,
        &mut session,
        "INSERT INTO graph_docs VALUES
           (7,1,'database query planner','[0,1]',0,10),
           (7,2,'database execution','[1,0]',0,5),
           (7,3,'snapshot visibility','[0,1]',0,50),
           (7,4,'database database','[1,0]',1,100),
           (8,2,'database database','[1,0]',0,100)",
    );
    let pattern = "MATCH p = TRAIL (r:Root {k:'seed'})-[:E]->{1,3}(n:Passage)
                   RETURN CAST(n.tenant AS INT64) AS tenant, CAST(n.id AS INT64) AS id,
                          PATH_LENGTH(p) AS hops";
    let hits = sql_graph_rows(&engine, &mut session, pattern);
    let json: Vec<_> = hits
        .rows
        .iter()
        .map(|values| {
            let [Value::Int(tenant), Value::Int(id), Value::Int(hops)] = values.as_slice() else {
                panic!("expected integer graph projection: {values:?}");
            };
            serde_json::json!({"tenant":tenant,"id":id,"hops":hops})
        })
        .collect();
    let literal = format!("GRAPH_TABLE (kg {pattern})");
    let materialized = format!("JSON_TABLE('{}', '$[*]' COLUMNS (
                                  tenant BIGINT PATH '$.tenant', id BIGINT PATH '$.id', hops INT PATH '$.hops'))",
                               serde_json::to_string(&json).unwrap());
    let fusion = |source: &str| {
        format!("SELECT h.tenant,h.id,rrf_score,best_rank,match_count,rrf_details FROM (
      (SELECT tenant,id FROM graph_docs WHERE tenant=7 AND deleted=0 AND MATCH(body) AGAINST('database')
       ORDER BY MATCH(body) AGAINST('database') DESC,id LIMIT 10) AS bm25 RRF
      (SELECT /*+ NO_VECTOR_INDEX */ tenant,id FROM graph_docs WHERE tenant=7 AND deleted=0
       ORDER BY L2_DISTANCE(embedding,TO_VECTOR('[1,0]')),id LIMIT 10) AS dense RRF
      (SELECT d.tenant,d.id FROM {source} AS g JOIN graph_docs d ON d.tenant=g.tenant AND d.id=g.id
       WHERE d.tenant=7 AND d.deleted=0 GROUP BY d.tenant,d.id ORDER BY MIN(g.hops),d.id LIMIT 2) AS graph_hits RRF
      (SELECT tenant,id FROM graph_docs WHERE tenant=7 AND deleted=0 ORDER BY priority DESC,id LIMIT 3) AS scalar_rank
      WITH (WEIGHTS=(1,1,0.8,0.3), SCORE_DETAILS=TRUE)
      ) h ORDER BY rrf_score DESC,best_rank,tenant,id LIMIT 10")
    };
    let expected = sql_graph_rows(&engine, &mut session, &fusion(&materialized));
    let sql = fusion(&literal);
    let actual = sql_graph_rows(&engine, &mut session, &sql);
    assert_eq!(actual.rows, expected.rows);
    assert_eq!(actual.rows[0][1], Value::Int(2));
    assert_eq!(actual.rows[0][4], Value::UInt(4));
    let explain = format!("EXPLAIN ANALYZE FORMAT=TREE {sql}");
    let tree = sql_graph_rows(&engine, &mut session, &explain).rows[0][0].to_display_string();
    assert!(
        tree.contains("GraphTableScan") && tree.contains("RRF"),
        "{tree}"
    );
    let json_explain = sql_graph_rows(&engine, &mut session, &format!("EXPLAIN FORMAT=JSON {sql}"));
    assert!(json_explain.rows[0][0]
        .to_display_string()
        .contains("graph_table_scan"));

    let mixed = "SELECT ?, h.id FROM (
      (SELECT id FROM graph_docs WHERE tenant=? AND deleted=0 ORDER BY id LIMIT ?) RRF
      (SELECT g.id FROM GRAPH_TABLE (kg FOR seed IN [?] MATCH (:Root {k:seed})-[:E]->(n:Passage)
        // comment ? ; ) with Unicode 字
        RETURN DISTINCT CAST(n.id AS INT64) AS id ORDER BY id LIMIT ?) AS g ORDER BY id LIMIT ?)
      WITH (WEIGHTS=(?,?))) h ORDER BY rrf_score DESC, best_rank, id LIMIT ?";
    let handle = engine.prepare_cached(&mut session, mixed, 9).unwrap();
    for (seed, expected) in [("seed", Some(2)), ("missing", None)] {
        let args = vec![
            Value::Int(99),
            Value::Int(7),
            Value::Int(2),
            Value::String(seed.into()),
            Value::Int(3),
            Value::Int(2),
            Value::Int(0),
            Value::Int(1),
            Value::Int(1),
        ];
        let response = crate::engine::params::with_params(args, || {
            engine
                .execute_prepared_statement(&mut session, mixed, (*handle).clone())
                .unwrap()
                .unwrap()
                .materialize()
                .unwrap()
        });
        let QueryResponse::ResultSet(result) = response else {
            panic!("expected fused rows");
        };
        assert_eq!(
            result.rows,
            expected
                .map(|id| vec![vec![Value::Int(99), Value::Int(id)]])
                .unwrap_or_default()
        );
    }
    let invalid_graph = "SELECT id FROM (
      (SELECT id FROM graph_docs WHERE tenant=7 AND deleted=0 ORDER BY id LIMIT 1) RRF
      (SELECT g.id FROM GRAPH_TABLE (kg MATCH (r:Root)
       COLUMNS (CAST(r.bad AS INT64) AS id)) g ORDER BY id LIMIT 1)
      WITH (WEIGHTS=(1,0))) h";
    assert_eq!(
        sql_graph_rows(&engine, &mut session, invalid_graph).rows,
        vec![vec![Value::Int(1)]]
    );
    assert!(engine
        .execute_with_session(&mut session, &invalid_graph.replace("(1,0)", "(1,1)"))
        .and_then(QueryResponse::materialize)
        .is_err());
}

#[test]
fn graph_table_authorization_and_view_dependencies_are_graph_scoped() {
    use crate::engine::auth::AccountKey;
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_strict_test_engine(dir.path());
    let mut admin = SessionContext::default();
    query(&engine, &mut admin, "CREATE DATABASE graph_private");
    query(&engine, &mut admin, "USE graph_private");
    open_graph(&engine, &mut admin);
    query(&engine, &mut admin, "INSERT (:N {id:1})");
    query(&engine, &mut admin, "USE test");
    query(
        &engine,
        &mut admin,
        "CREATE TABLE permitted(id BIGINT PRIMARY KEY)",
    );
    query(&engine, &mut admin, "INSERT INTO permitted VALUES(1)");
    let graph_sql = "GRAPH_TABLE (graph_private.kg MATCH (n:N)
                     COLUMNS (CAST(n.id AS INT64) AS id))";
    query(
        &engine,
        &mut admin,
        &format!("CREATE SQL SECURITY DEFINER VIEW graph_def AS SELECT * FROM {graph_sql}"),
    );
    query(
        &engine,
        &mut admin,
        &format!("CREATE SQL SECURITY INVOKER VIEW graph_inv AS SELECT * FROM {graph_sql}"),
    );
    let show = sql_graph_rows(&engine, &mut admin, "SHOW CREATE VIEW graph_def");
    let text = show.rows[0][1].to_display_string().to_ascii_lowercase();
    assert!(
        text.contains("graph_table") && text.contains("graph_private"),
        "{text}"
    );
    query(
        &engine,
        &mut admin,
        "CREATE USER 'graph_reader'@'%' IDENTIFIED BY 'pw'",
    );
    for table in ["permitted", "graph_def", "graph_inv"] {
        query(
            &engine,
            &mut admin,
            &format!("GRANT SELECT ON test.{table} TO 'graph_reader'@'%'"),
        );
    }
    let mut reader = SessionContext::default();
    reader.user = "graph_reader".into();
    reader.login_user = "graph_reader".into();
    reader.authenticated_as = AccountKey::new("graph_reader", "%");
    reader.auth_epoch = engine.db.auth_catalog().epoch;
    let expected = vec![vec![Value::Int(1)]];
    assert_eq!(
        sql_graph_rows(&engine, &mut reader, "SELECT id FROM graph_def").rows,
        expected
    );
    for sql in [
        format!("SELECT g.id FROM permitted p JOIN {graph_sql} g ON p.id=g.id"),
        format!("SELECT v.id FROM graph_def v JOIN {graph_sql} g ON v.id=g.id"),
        "SELECT id FROM graph_inv".to_owned(),
        format!(
            "SELECT id FROM (
           (SELECT id FROM permitted ORDER BY id LIMIT 1) RRF
           (SELECT id FROM {graph_sql} ORDER BY id LIMIT 1) WITH (WEIGHTS=(1,0))) h"
        ),
    ] {
        assert!(
            engine
                .execute_with_session(&mut reader, &sql)
                .and_then(QueryResponse::materialize)
                .is_err(),
            "{sql}"
        );
    }
    query(
        &engine,
        &mut admin,
        "GRANT SELECT ON graph_private.* TO 'graph_reader'@'%'",
    );
    assert_eq!(
        sql_graph_rows(&engine, &mut reader, "SELECT id FROM graph_inv").rows,
        expected
    );
    query(
        &engine,
        &mut admin,
        "REVOKE SELECT ON graph_private.* FROM 'graph_reader'@'%'",
    );
    assert!(engine
        .execute_with_session(&mut reader, "SELECT id FROM graph_inv")
        .is_err());
    query(&engine, &mut admin, "USE graph_private");
    query(&engine, &mut admin, "DROP GRAPH kg");
    query(&engine, &mut admin, "CREATE GRAPH kg ANY PROPERTY GRAPH");
    query(&engine, &mut admin, "USE test");
    let result = engine.execute_with_session(&mut admin, "SELECT id FROM graph_def");
    assert!(matches!(result, Err(error) if error.is(crate::error::catalog::ER_VIEW_INVALID)));
}

#[test]
fn graph_table_fusion_shares_read_committed_and_transaction_snapshots() {
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_strict_test_engine(dir.path());
    let mut reader = SessionContext::default();
    let mut writer = SessionContext::default();
    open_graph(&engine, &mut writer);
    query(
        &engine,
        &mut writer,
        "INSERT (a:Root {id:0})-[:E]->(:N {id:1})",
    );
    query(
        &engine,
        &mut reader,
        "CREATE TABLE graph_snapshot(id BIGINT PRIMARY KEY)",
    );
    query(
        &engine,
        &mut reader,
        "INSERT INTO graph_snapshot VALUES(1),(2),(3),(4)",
    );
    let sql = "SELECT id,match_count FROM (
        (SELECT id FROM graph_snapshot ORDER BY id LIMIT 10) RRF
        (SELECT id FROM GRAPH_TABLE(kg MATCH (:Root {id:0})-[:E]->(n:N)
          COLUMNS(CAST(n.id AS INT64) AS id)) ORDER BY id LIMIT 10)
        ) h ORDER BY id";

    let (ready_tx, ready_rx) = std::sync::mpsc::channel();
    let (resume_tx, resume_rx) = std::sync::mpsc::channel();
    let resume = std::sync::Mutex::new(resume_rx);
    let hook: crate::engine::executor::select::hybrid::BranchHook = Arc::new(move |branch| {
        if branch == 0 {
            ready_tx.send(()).unwrap();
            resume
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(10))
                .unwrap();
        }
    });
    std::thread::scope(|scope| {
        let writer_engine = &engine;
        let writer_session = &mut writer;
        let pending = scope.spawn(move || {
            ready_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            query(
                writer_engine,
                writer_session,
                "MATCH (a:Root {id:0}) INSERT (a)-[:E]->(:N {id:2})",
            );
            resume_tx.send(()).unwrap();
        });
        let _hook = crate::engine::executor::select::hybrid::enter_branch_hook(Some(hook));
        let rows = sql_graph_rows(&engine, &mut reader, sql).rows;
        assert_eq!(rows[0][1], Value::UInt(2));
        assert_eq!(rows[1][1], Value::UInt(1));
        pending.join().unwrap();
    });
    assert_eq!(
        sql_graph_rows(&engine, &mut reader, sql).rows[1][1],
        Value::UInt(2)
    );

    query(&engine, &mut reader, "SESSION SET GRAPH kg");
    query(
        &engine,
        &mut reader,
        "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ",
    );
    query(&engine, &mut reader, "BEGIN");
    let before = sql_graph_rows(&engine, &mut reader, sql).rows;
    query(
        &engine,
        &mut writer,
        "MATCH (a:Root {id:0}) INSERT (a)-[:E]->(:N {id:3})",
    );
    query(
        &engine,
        &mut reader,
        "MATCH (a:Root {id:0}) INSERT (a)-[:E]->(:N {id:4})",
    );
    let during = sql_graph_rows(&engine, &mut reader, sql).rows;
    assert_eq!(during[2][1], before[2][1]);
    assert_eq!(during[3][1], Value::UInt(2));
    query(&engine, &mut reader, "ROLLBACK");
    let after = sql_graph_rows(&engine, &mut reader, sql).rows;
    assert_eq!(after[2][1], Value::UInt(2));
    assert_eq!(after[3][1], before[3][1]);
}

#[test]
fn graph_table_memory_failure_releases_shared_query_budget() {
    use crate::engine::executor::mem_budget::{with_query_budget, MemBudget};
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_strict_test_engine(dir.path());
    let mut session = SessionContext::default();
    open_graph(&engine, &mut session);
    let values = (1..=256)
        .map(|id| id.to_string())
        .collect::<Vec<_>>()
        .join(",");
    query(
        &engine,
        &mut session,
        &format!("FOR id IN [{values}] INSERT (:N {{id:id}})"),
    );
    let sql = format!(
        "SELECT id FROM GRAPH_TABLE (kg FOR n IN [{values}]
                       MATCH (p:N) COLUMNS (CAST(p.id AS INT64) AS id))"
    );
    let budget = Arc::new(MemBudget::new(128 * 1024));
    let result = with_query_budget(budget.clone(), || {
        engine
            .execute_with_session(&mut session, &sql)
            .and_then(QueryResponse::materialize)
    });
    assert!(
        matches!(result, Err(ref error) if error.code() == 1037),
        "{result:?}"
    );
    assert_eq!(budget.used(), 0);
    assert_eq!(
        sql_graph_rows(&engine, &mut session, "SELECT 1").rows,
        vec![vec![Value::Int(1)]]
    );
}

#[test]
fn graph_table_zero_rrf_window_keeps_branch_inactive_until_rebound() {
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_strict_test_engine(dir.path());
    let mut session = SessionContext::default();
    open_graph(&engine, &mut session);
    query(
        &engine,
        &mut session,
        "INSERT (:Node {bad:'not an integer'})",
    );
    let graph = "SELECT id FROM GRAPH_TABLE (kg MATCH (n:Node)
                  COLUMNS (CAST(n.bad AS INT64) AS id)) g";
    let expected = vec![vec![Value::Int(1), Value::UInt(1)]];
    for branch in [
        graph.to_owned(),
        format!("SELECT id FROM ({graph}) g"),
        format!("WITH hits AS ({graph}) SELECT id FROM hits"),
    ] {
        let fusion = format!(
            "SELECT id,match_count FROM (
           (SELECT CAST(1 AS SIGNED) AS id ORDER BY id LIMIT 1)
           RRF ({branch} ORDER BY id LIMIT ?)) h"
        );
        query(&engine, &mut session, &format!("PREPARE q FROM '{fusion}'"));
        query(&engine, &mut session, "SET @limit = 0");
        assert_eq!(
            sql_graph_rows(&engine, &mut session, "EXECUTE q USING @limit").rows,
            expected,
        );
        let explain = format!("EXPLAIN ANALYZE FORMAT=TREE {}", fusion.replace('?', "0"));
        let tree = sql_graph_rows(&engine, &mut session, &explain).rows[0][0].to_display_string();
        assert!(tree.contains("never executed"), "{tree}");
        query(&engine, &mut session, "SET @limit = 1");
        let result = engine
            .execute_with_session(&mut session, "EXECUTE q USING @limit")
            .and_then(QueryResponse::materialize);
        assert!(
            matches!(result, Err(ref err) if err.message().contains("Cannot cast GQL value")),
            "{result:?}"
        );
        query(&engine, &mut session, "DEALLOCATE PREPARE q");
    }
}
