use super::*;
use crate::engine::api::{PreparedSelectMemoState, QueryEngine};

fn fixture() -> (tempfile::TempDir, StorageQueryEngine, SessionContext) {
    std::fs::create_dir_all("/tmp/mydb/pre-release-fixes/tests").unwrap();
    let dir = tempfile::tempdir_in("/tmp/mydb/pre-release-fixes/tests").unwrap();
    let engine = open_test_engine(dir.path());
    (dir, engine, SessionContext::default())
}
fn run(e: &StorageQueryEngine, s: &mut SessionContext, sql: &str) -> QueryResponse {
    e.execute_with_session(s, sql)
        .unwrap_or_else(|err| panic!("{sql}: {err:?}"))
        .materialize()
        .unwrap()
}
fn rows(e: &StorageQueryEngine, s: &mut SessionContext, sql: &str) -> Vec<Vec<String>> {
    let QueryResponse::ResultSet(result) = run(e, s, sql) else {
        panic!("{sql}")
    };
    result
        .rows
        .iter()
        .map(|r| r.iter().map(Value::to_display_string).collect())
        .collect()
}
fn low() -> SessionContext {
    SessionContext {
        user: "low".into(),
        login_user: "low".into(),
        authenticated_as: AccountKey::new("low", "%"),
        connection_id: 60802,
        ..SessionContext::default()
    }
}

#[test]
fn audit1208_temp_admission_validates_and_all_dml_complete() {
    let (_dir, e, mut s) = fixture();
    run(
        &e,
        &mut s,
        "CREATE TEMPORARY TABLE tt(id INT PRIMARY KEY,v INT)",
    );
    for sql in [
        "INSERT INTO tt VALUES(1,10)",
        "UPDATE tt SET v=v+1",
        "REPLACE INTO tt VALUES(1,20)",
        "DELETE FROM tt",
    ] {
        let execution = e
            .prepare_execution(&mut s, sql, None, &[])
            .unwrap()
            .unwrap();
        assert!(e.prepared_execution_is_current(&execution), "{sql}");
        execution.ticket.finish(false);
        run(&e, &mut s, sql);
    }
    assert!(rows(&e, &mut s, "SELECT * FROM tt").is_empty());
}

#[test]
fn audit1208_historical_reads_use_guards_in_prepared_and_subquery_paths() {
    let (_dir, e, mut s) = fixture();
    run(&e, &mut s, "CREATE TABLE t(id INT PRIMARY KEY,v INT)");
    run(&e, &mut s, "INSERT INTO t VALUES(1,100),(2,200)");
    let t = rows(&e, &mut s, "SELECT NOW(6)")[0][0].clone();
    std::thread::sleep(Duration::from_millis(2));
    run(&e, &mut s, "UPDATE t SET v=999");
    let sql = "SELECT v FROM t FOR SYSTEM_TIME AS OF ? WHERE id=1";
    let parsed = e.prepare_cached(&mut s, sql, 1).unwrap();
    let mut memo = PreparedSelectMemoState::default();
    let params = vec![Value::String(t.clone())];
    let response = e
        .execute_prepared_select(&mut s, &mut memo, &parsed, sql, &params)
        .unwrap_or_else(|| {
            crate::engine::params::with_params(params, || {
                e.execute_prepared_statement(&mut s, sql, (*parsed).clone())
            })
            .unwrap()
        });
    let QueryResponse::ResultSet(result) = response.unwrap().materialize().unwrap() else {
        panic!()
    };
    assert_eq!(result.rows[0][0].to_display_string(), "100");
    for _ in 0..2 {
        assert_eq!(
            rows(
                &e,
                &mut s,
                &format!("SELECT (SELECT v FROM t FOR SYSTEM_TIME AS OF '{t}' WHERE id=1)")
            ),
            vec![vec!["100"]]
        );
        assert_eq!(rows(&e,&mut s,&format!("SELECT x.id,(SELECT v FROM t FOR SYSTEM_TIME AS OF '{t}' WHERE id=x.id) FROM t x ORDER BY x.id")),vec![vec!["1","100"],vec!["2","200"]]);
    }
}

#[test]
fn audit1208_idle_xa_table_free_selects_do_not_allocate_orphans() {
    let (_dir, e, mut s) = fixture();
    let before = rows(
        &e,
        &mut s,
        "SELECT COUNT(*) FROM information_schema.innodb_trx",
    );
    for (i, end) in ["COMMIT 'x' ONE PHASE", "ROLLBACK 'x'", "PREPARE 'x'"]
        .iter()
        .enumerate()
    {
        run(&e, &mut s, "XA START 'x'");
        run(&e, &mut s, "XA END 'x'");
        for sql in ["SELECT (SELECT 1)", "SELECT 1 ORDER BY 1 LIMIT 1"] {
            run(&e, &mut s, sql);
        }
        run(&e, &mut s, &format!("XA {end}"));
        if i == 2 {
            run(&e, &mut s, "XA COMMIT 'x'");
        }
        assert_eq!(
            rows(
                &e,
                &mut s,
                "SELECT COUNT(*) FROM information_schema.innodb_trx"
            ),
            before
        );
    }
    assert_eq!(
        e.execute_with_session(&mut s, "XA END 'unknown'")
            .unwrap_err()
            .code(),
        1399
    );
    run(&e, &mut s, "XA START 'known'");
    assert_eq!(
        e.execute_with_session(&mut s, "XA END 'unknown'")
            .unwrap_err()
            .code(),
        1397
    );
    run(&e, &mut s, "XA END 'known'");
    run(&e, &mut s, "XA ROLLBACK 'known'");
}

#[test]
fn audit1208_view_odku_checks_post_update_generated_values_atomically() {
    for trigger in [false, true] {
        let (_dir, e, mut s) = fixture();
        for sql in [
            "CREATE TABLE t(id INT PRIMARY KEY,v INT,g INT AS(v*2) STORED)",
            "INSERT INTO t(id,v) VALUES(1,10)",
            "CREATE VIEW v AS SELECT id,v,g FROM t WHERE g>0 WITH CHECK OPTION",
        ] {
            run(&e, &mut s, sql);
        }
        if trigger {
            run(
                &e,
                &mut s,
                "CREATE TRIGGER tr BEFORE UPDATE ON t FOR EACH ROW BEGIN END",
            );
        }
        for value in ["-10", "NULL"] {
            let err = e
                .execute_with_session(
                    &mut s,
                    &format!("INSERT INTO v(id,v) VALUES(1,5) ON DUPLICATE KEY UPDATE v={value}"),
                )
                .unwrap_err();
            assert_eq!(err.code(), 1369);
            assert_eq!(
                rows(&e, &mut s, "SELECT * FROM t"),
                vec![vec!["1", "10", "20"]]
            );
        }
        run(
            &e,
            &mut s,
            "INSERT INTO v(id,v) VALUES(1,5) ON DUPLICATE KEY UPDATE v=3",
        );
        assert_eq!(rows(&e, &mut s, "SELECT g FROM t"), vec![vec!["6"]]);
    }
}

#[test]
fn audit1208_trigger_bindings_ignore_reused_dropped_names() {
    let (_dir, e, mut s) = fixture();
    for sql in [
        "CREATE TABLE t(id INT PRIMARY KEY,x INT,y INT)",
        "ALTER TABLE t DROP y",
        "ALTER TABLE t RENAME COLUMN x TO y",
        "CREATE TABLE log(v INT)",
        "CREATE TRIGGER bi BEFORE INSERT ON t FOR EACH ROW BEGIN END",
        "CREATE TRIGGER bu BEFORE UPDATE ON t FOR EACH ROW SET NEW.y=OLD.y+1",
        "CREATE TRIGGER ad AFTER DELETE ON t FOR EACH ROW INSERT INTO log VALUES(OLD.y)",
        "INSERT INTO t(id,y) VALUES(1,42),(2,NULL)",
    ] {
        run(&e, &mut s, sql);
    }
    assert_eq!(
        rows(&e, &mut s, "SELECT id,y FROM t ORDER BY id"),
        vec![vec!["1", "42"], vec!["2", "NULL"]]
    );
    run(&e, &mut s, "UPDATE t SET y=0 WHERE id=1");
    assert_eq!(
        rows(&e, &mut s, "SELECT y FROM t WHERE id=1"),
        vec![vec!["43"]]
    );
    run(&e, &mut s, "DELETE FROM t WHERE id=1");
    assert_eq!(rows(&e, &mut s, "SELECT v FROM log"), vec![vec!["43"]]);
}

#[test]
fn audit1208_dropped_generated_definitions_do_not_run_after_restart() {
    std::fs::create_dir_all("/tmp/mydb/pre-release-fixes/tests").unwrap();
    let dir = tempfile::tempdir_in("/tmp/mydb/pre-release-fixes/tests").unwrap();
    {
        let e = open_strict_test_engine(dir.path());
        let mut s = SessionContext::default();
        for sql in [
            "CREATE TABLE t(id INT PRIMARY KEY,a VARCHAR(20),g VARCHAR(3) AS(a) STORED)",
            "ALTER TABLE t DROP g",
            "INSERT INTO t(id,a) VALUES(1,'hello_world')",
            "UPDATE t SET a='longer_value'",
            "ALTER TABLE t DROP a",
            "INSERT INTO t(id) VALUES(2)",
        ] {
            run(&e, &mut s, sql);
        }
        e.shutdown().unwrap();
    }
    let e = open_strict_test_engine(dir.path());
    let mut s = SessionContext::default();
    run(&e, &mut s, "INSERT INTO t(id) VALUES(3)");
    assert_eq!(
        rows(&e, &mut s, "SELECT id FROM t ORDER BY id"),
        vec![vec!["1"], vec!["2"], vec!["3"]]
    );
    e.shutdown().unwrap();
}

#[test]
fn audit1208_temp_alter_rejects_duplicates_before_changing_rows_or_schema() {
    let (_dir, e, mut s) = fixture();
    for sql in [
        "CREATE TEMPORARY TABLE tt(a INT,b INT,PRIMARY KEY(a,b))",
        "INSERT INTO tt VALUES(1,10),(1,20)",
    ] {
        run(&e, &mut s, sql);
    }
    assert_eq!(
        e.execute_with_session(&mut s, "ALTER TABLE tt DROP b")
            .unwrap_err()
            .code(),
        1062
    );
    assert_eq!(
        rows(&e, &mut s, "SELECT * FROM tt ORDER BY b"),
        vec![vec!["1", "10"], vec!["1", "20"]]
    );
    for sql in [
        "SET sql_mode=''",
        "CREATE TEMPORARY TABLE st(id INT PRIMARY KEY,s VARCHAR(10),UNIQUE KEY uq(s))",
        "INSERT INTO st VALUES(1,'abcdef'),(2,'abcxyz'),(3,NULL),(4,NULL)",
    ] {
        run(&e, &mut s, sql);
    }
    assert_eq!(
        e.execute_with_session(&mut s, "ALTER TABLE st MODIFY s VARCHAR(3)")
            .unwrap_err()
            .code(),
        1062
    );
    assert_eq!(
        rows(&e, &mut s, "SELECT s FROM st WHERE id=1"),
        vec![vec!["abcdef"]]
    );
    run(&e, &mut s, "DELETE FROM st WHERE id=2");
    run(&e, &mut s, "ALTER TABLE st MODIFY s VARCHAR(3)");
    assert_eq!(
        rows(&e, &mut s, "SELECT s FROM st ORDER BY id"),
        vec![vec!["abc"], vec!["NULL"], vec!["NULL"]]
    );
}

#[test]
fn audit1208_temp_column_order_defaults_and_auto_increment_match_contract() {
    let (_dir, e, mut s) = fixture();
    for sql in [
        "CREATE TEMPORARY TABLE tt(a INT,b INT,c INT)",
        "ALTER TABLE tt DROP a",
        "ALTER TABLE tt DROP b",
        "ALTER TABLE tt ADD d INT",
        "INSERT INTO tt VALUES(10,20)",
    ] {
        run(&e, &mut s, sql);
    }
    assert_eq!(
        rows(&e, &mut s, "SELECT c,d FROM tt"),
        vec![vec!["10", "20"]]
    );
    for sql in [
        "CREATE TEMPORARY TABLE def(id INT PRIMARY KEY)",
        "INSERT INTO def VALUES(1)",
        "ALTER TABLE def ADD c INT DEFAULT 10",
        "ALTER TABLE def ALTER c SET DEFAULT 99",
        "INSERT INTO def(id) VALUES(2)",
        "ALTER TABLE def ALTER c DROP DEFAULT",
        "INSERT INTO def(id) VALUES(3)",
    ] {
        run(&e, &mut s, sql);
    }
    assert_eq!(
        rows(&e, &mut s, "SELECT c FROM def ORDER BY id"),
        vec![vec!["10"], vec!["99"], vec!["NULL"]]
    );
    assert_eq!(
        e.execute_with_session(&mut s, "ALTER TABLE tt MODIFY d VARCHAR(10) AUTO_INCREMENT")
            .unwrap_err()
            .code(),
        1063
    );
    assert_eq!(rows(&e, &mut s, "SELECT d FROM tt"), vec![vec!["20"]]);
}

#[test]
fn audit1208_view_revalidation_ignores_session_temp_shadows() {
    let (_dir, e, mut s) = fixture();
    for sql in [
        "CREATE TABLE a(id INT PRIMARY KEY,v INT)",
        "CREATE TABLE b(id INT PRIMARY KEY,v INT)",
        "INSERT INTO a VALUES(1,10)",
        "INSERT INTO b VALUES(1,20)",
        "CREATE VIEW v AS SELECT a.id,a.v va,b.v vb FROM a JOIN b ON a.id=b.id",
        "CREATE TEMPORARY TABLE a(id INT PRIMARY KEY)",
        "ALTER TABLE b ADD c INT",
        "DROP TEMPORARY TABLE a",
    ] {
        run(&e, &mut s, sql);
    }
    let expected = vec![vec!["1", "10", "20"]];
    assert_eq!(rows(&e, &mut s, "SELECT * FROM v"), expected);
    assert_eq!(
        rows(&e, &mut SessionContext::default(), "SELECT * FROM v"),
        expected
    );
}

#[test]
fn audit1208_batch_odku_checks_actual_insert_or_update_and_rolls_back_failure() {
    for n in [1, 63, 64, 128] {
        let (_dir, e, mut s) = fixture();
        for sql in [
            "CREATE TABLE t(id INT PRIMARY KEY,v INT NOT NULL CHECK(v>0))",
            "INSERT INTO t VALUES(1,10)",
        ] {
            run(&e, &mut s, sql);
        }
        let values = std::iter::once("(1,-5)".to_owned())
            .chain((2..=n).map(|i| format!("({i},1)")))
            .collect::<Vec<_>>()
            .join(",");
        run(
            &e,
            &mut s,
            &format!("INSERT INTO t VALUES {values} ON DUPLICATE KEY UPDATE v=99"),
        );
        assert_eq!(
            rows(&e, &mut s, "SELECT v FROM t WHERE id=1"),
            vec![vec!["99"]]
        );
        let values = (1000..1000 + n)
            .map(|i| format!("({i},{})", if i == 999 + n { -1 } else { 1 }))
            .collect::<Vec<_>>()
            .join(",");
        assert_eq!(
            e.execute_with_session(
                &mut s,
                &format!("INSERT INTO t VALUES {values} ON DUPLICATE KEY UPDATE v=99")
            )
            .unwrap_err()
            .code(),
            3819
        );
        assert_eq!(
            rows(&e, &mut s, "SELECT COUNT(*) FROM t"),
            vec![vec![n.to_string()]]
        );
    }
}

#[test]
fn audit1208_compound_rename_preserves_partial_index_predicate_on_restart() {
    std::fs::create_dir_all("/tmp/mydb/pre-release-fixes/tests").unwrap();
    let dir = tempfile::tempdir_in("/tmp/mydb/pre-release-fixes/tests").unwrap();
    {
        let e = open_strict_test_engine(dir.path());
        let mut s = SessionContext::default();
        for sql in [
            "CREATE TABLE t(id INT PRIMARY KEY,a INT,status INT)",
            "CREATE INDEX active_idx ON t(a) WHERE status>0",
            "INSERT INTO t VALUES(1,10,1),(2,20,0)",
            "ALTER TABLE t RENAME COLUMN status TO state,ADD CHECK(id>0)",
        ] {
            run(&e, &mut s, sql);
        }
        let ddl = rows(&e, &mut s, "SHOW CREATE TABLE t")[0][1].clone();
        assert!(ddl.contains("`state` > 0"), "{ddl}");
        assert!(!ddl.contains("`status`"));
        assert!(e
            .execute_with_session(&mut s, "ALTER TABLE t DROP state")
            .is_err());
        e.shutdown().unwrap();
    }
    let e = open_strict_test_engine(dir.path());
    let mut s = SessionContext::default();
    assert_eq!(
        rows(
            &e,
            &mut s,
            "SELECT id FROM t FORCE INDEX(active_idx) WHERE a=10 AND state>0"
        ),
        vec![vec!["1"]]
    );
    run(&e, &mut s, "UPDATE t SET state=1 WHERE id=2");
    assert_eq!(
        rows(
            &e,
            &mut s,
            "SELECT id FROM t FORCE INDEX(active_idx) WHERE a=20 AND state>0"
        ),
        vec![vec!["2"]]
    );
    e.shutdown().unwrap();
}

#[test]
fn audit1208_mvi_decimal_default_scale_and_timestamp_boundaries() {
    let (_dir, e, mut s) = fixture();
    for sql in ["CREATE TABLE t(id INT PRIMARY KEY,doc JSON,INDEX idx((CAST(doc->'$.vals' AS DECIMAL(10) ARRAY))))","INSERT INTO t VALUES(1,'{\"vals\":[1,2,3]}'),(2,'{\"vals\":[0,-2]}')"] {run(&e,&mut s,sql);}
    assert_eq!(rows(&e, &mut s, "SELECT COUNT(*) FROM t"), vec![vec!["2"]]);
    for mode in [vec::config::VecMode::Off, vec::config::VecMode::On] {
        let _mode = vec::config::enter_mode(mode);
        for (start, stop, step, count) in [
            ("9999-12-31", "9999-12-31", "1 DAY", 1),
            ("9999-12-31", "9999-12-31", "9223372036854775807 DAY", 1),
            ("0001-01-01", "0001-01-01", "-9223372036854775808 DAY", 1),
            ("9999-12-30", "9999-12-31", "2 DAY", 1),
            ("0001-01-01", "0001-01-01", "-1 YEAR", 1),
            ("9999-12-31", "9999-12-30", "1 DAY", 0),
        ] {
            assert_eq!(rows(&e,&mut s,&format!("SELECT COUNT(*) FROM generate_series('{start}','{stop}',INTERVAL {step}) g(dt)")),vec![vec![count.to_string()]]);
        }
    }
}

#[test]
fn audit1208_rls_drop_database_and_stats_require_bypass() {
    let (_dir, e, mut s) = fixture();
    for sql in [
        "CREATE USER low",
        "CREATE DATABASE protected",
        "CREATE TABLE protected.t(id INT)",
        "INSERT INTO protected.t VALUES(1),(2)",
        "GRANT DROP,SELECT ON protected.* TO low",
        "ALTER TABLE protected.t ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY p ON protected.t FOR SELECT USING(id=1)",
        "ANALYZE TABLE protected.t",
    ] {
        run(&e, &mut s, sql);
    }
    assert!(e
        .execute_with_session(&mut low(), "DROP DATABASE protected")
        .is_err());
    assert_eq!(
        rows(&e, &mut s, "SELECT COUNT(*) FROM protected.t"),
        vec![vec!["2"]]
    );
    assert!(rows(
        &e,
        &mut low(),
        "SELECT * FROM information_schema.WB_STATS_HEALTH WHERE TABLE_SCHEMA='protected'"
    )
    .is_empty());
    assert_eq!(rows(&e,&mut s,"SELECT TABLE_ROWS FROM information_schema.WB_STATS_HEALTH WHERE TABLE_SCHEMA='protected'"),vec![vec!["2"]]);
    run(&e, &mut s, "GRANT BYPASS_RLS ON *.* TO low");
    assert!(!rows(
        &e,
        &mut low(),
        "SELECT * FROM information_schema.WB_STATS_HEALTH WHERE TABLE_SCHEMA='protected'"
    )
    .is_empty());
    run(&e, &mut low(), "DROP DATABASE protected");
}

#[test]
fn audit1208_event_rename_checks_target_privilege_before_mutation() {
    let (_dir, e, mut s) = fixture();
    for sql in [
        "CREATE USER low",
        "CREATE DATABASE a",
        "CREATE DATABASE b",
        "GRANT EVENT ON a.* TO low",
        "CREATE EVENT a.ev ON SCHEDULE AT CURRENT_TIMESTAMP + INTERVAL 1 DAY DO SELECT 1",
    ] {
        run(&e, &mut s, sql);
    }
    assert_eq!(
        e.execute_with_session(&mut low(), "ALTER EVENT a.ev RENAME TO b.ev")
            .unwrap_err()
            .code(),
        1142
    );
    assert_eq!(rows(&e, &mut s, "SHOW EVENTS FROM a").len(), 1);
    run(&e, &mut s, "GRANT EVENT ON b.* TO low");
    run(&e, &mut low(), "ALTER EVENT a.ev RENAME TO b.ev");
    assert_eq!(rows(&e, &mut s, "SHOW EVENTS FROM b").len(), 1);
}

#[test]
fn audit1208_grouping_metadata_cast_warnings_xml_and_returning() {
    let (_dir, e, mut s) = fixture();
    for (sql, expected) in [
        ("SELECT 1 GROUP BY 1", vec![vec!["1"]]),
        ("SELECT 1,2 GROUP BY 2", vec![vec!["1", "2"]]),
        ("SELECT 'a',COUNT(*) GROUP BY 'a'", vec![vec!["a", "1"]]),
        ("SELECT COUNT(*) WHERE FALSE", vec![vec!["0"]]),
    ] {
        assert_eq!(rows(&e, &mut s, sql), expected);
    }
    assert!(rows(&e, &mut s, "SELECT 1 WHERE FALSE GROUP BY 1").is_empty());
    assert_eq!(
        rows(
            &e,
            &mut s,
            "SELECT CAST(2025.7 AS YEAR),CAST(2025.5 AS YEAR),CAST(2025.4 AS YEAR)"
        ),
        vec![vec!["2026", "2026", "2025"]]
    );
    assert_eq!(
        rows(
            &e,
            &mut s,
            "SELECT TIMEDIFF('2024/01/02 12:00:00','2024-01-01 12:00:00')"
        ),
        vec![vec!["24:00:00"]]
    );
    for sql in [
        "SELECT MAKETIME(900,0,0)",
        "SELECT TIMEDIFF('2024-01-01','2020-01-01')",
    ] {
        assert_eq!(rows(&e, &mut s, sql), vec![vec!["838:59:59"]]);
        assert!(rows(&e, &mut s, "SHOW WARNINGS")
            .iter()
            .any(|r| r[1] == "1292"));
    }
    for (sql, ty) in [
        ("SELECT ABS('-3')", ColumnType::Double),
        ("SELECT GTID_SUBSET('','')", ColumnType::LongLong),
        ("SELECT IS_FREE_LOCK('audit1208')", ColumnType::LongLong),
    ] {
        let QueryResponse::ResultSet(rs) = run(&e, &mut s, sql) else {
            panic!()
        };
        assert_eq!(rs.columns[0].column_type, ty);
    }
    assert_eq!(
        rows(&e, &mut s, "SELECT UPDATEXML('< a>1</a>','/a','<b/>')"),
        vec![vec!["<b/>"]]
    );
    assert_eq!(
        rows(
            &e,
            &mut s,
            "SELECT UPDATEXML('<a foo bar=\"1\"/>','/a/@foo','x')"
        ),
        vec![vec!["NULL"]]
    );
    for sql in [
        "CREATE TABLE dst(id INT,v INT)",
        "CREATE TABLE src(id INT,v INT)",
    ] {
        run(&e, &mut s, sql);
    }
    let QueryResponse::ResultSet(rs) = run(
        &e,
        &mut s,
        "INSERT INTO dst SELECT * FROM src RETURNING id,v",
    ) else {
        panic!()
    };
    assert_eq!(rs.columns.len(), 2);
    assert!(rs.rows.is_empty());
    run(&e, &mut s, "SET sql_mode=''");
    assert!(rows(&e, &mut s, "SELECT DISTINCT id FROM dst ORDER BY v").is_empty());
    run(&e, &mut s, "SET sql_mode='ONLY_FULL_GROUP_BY'");
    assert_eq!(
        e.execute_with_session(&mut s, "SELECT DISTINCT id FROM dst ORDER BY v")
            .unwrap_err()
            .code(),
        3065
    );
}

#[test]
fn audit1208_graph_nested_numeric_equality_and_knn_metadata() {
    let (_dir, e, mut s) = fixture();
    run(&e, &mut s, "CREATE GRAPH kg ANY PROPERTY GRAPH");
    run(&e, &mut s, "SESSION SET GRAPH kg");
    run(&e, &mut s, "INSERT (:N {k:1})");
    assert_eq!(
        rows(
            &e,
            &mut s,
            "MATCH (n:N) RETURN {a:1}={a:1.0},{a:{b:2}}={a:{b:2.0}},{a:1}={a:2},{a:NULL}={a:NULL}"
        ),
        vec![vec!["1", "1", "0", "1"]]
    );
    run(&e, &mut s, "SESSION RESET GRAPH");
    for sql in [
        "CREATE TABLE t(id INT PRIMARY KEY,active INT,v VECTOR(2) NOT NULL)",
        "CREATE INDEX vp ON t(v) USING HNSW WHERE active=1",
    ] {
        run(&e, &mut s, sql);
    }
    let text = rows(
        &e,
        &mut s,
        "EXPLAIN SELECT id FROM t ORDER BY DISTANCE(v,'[0,0]') LIMIT 1",
    )
    .into_iter()
    .flatten()
    .collect::<Vec<_>>()
    .join(" ");
    assert!(!text.contains("vp"), "{text}");
}

#[test]
fn audit1208_nonbinary_numeric_ngram_prefilter_matches_scan_oracle() {
    for collation in ["utf8mb4_0900_ai_ci", "utf8mb4_general_ci"] {
        let (_dir, e, mut s) = fixture();
        run(&e,&mut s,&format!("CREATE TABLE t(id INT PRIMARY KEY,body VARCHAR(128) COLLATE {collation},FULLTEXT KEY ft(body) WITH PARSER ngram)"));
        run(&e,&mut s,"INSERT INTO t VALUES(1,'abc123'),(2,'１２３'),(3,'x1 2x'),(4,NULL),(5,'①②③'),(6,'12é34'),(7,'café')");
        for pattern in ["%12%", "%123%", "%cafe%", "%1%"] {
            let sql = format!("SELECT id FROM t WHERE body LIKE '{pattern}' ORDER BY id");
            run(&e, &mut s, "SET optimizer_switch='like_ngram_prefilter=on'");
            let accelerated = rows(&e, &mut s, &sql);
            let text = rows(&e, &mut s, &format!("EXPLAIN {sql}"))
                .into_iter()
                .flatten()
                .collect::<Vec<_>>()
                .join(" ");
            if pattern == "%12%" {
                assert!(text.contains("LIKE ngram prefilter"), "{collation}: {text}");
            }
            run(
                &e,
                &mut s,
                "SET optimizer_switch='like_ngram_prefilter=off'",
            );
            assert_eq!(accelerated, rows(&e, &mut s, &sql), "{collation}/{pattern}");
        }
    }
}

#[test]
fn audit1208_prepared_count_threshold_rebinds_before_existence_rewrite() {
    let (_dir, e, mut s) = fixture();
    for sql in [
        "CREATE TABLE a(id INT PRIMARY KEY)",
        "CREATE TABLE b(id INT,KEY(id))",
        "INSERT INTO a VALUES(1),(2),(3)",
        "INSERT INTO b VALUES(1),(1),(2)",
    ] {
        run(&e, &mut s, sql);
    }
    let sql = "SELECT a.id FROM a WHERE (SELECT COUNT(*) FROM b WHERE b.id=a.id)>? ORDER BY a.id";
    let parsed = e.prepare_cached(&mut s, sql, 1).unwrap();
    for (param, expected) in [
        (Value::Int(0), vec![vec!["1"], vec!["2"]]),
        (Value::Int(1), vec![vec!["1"]]),
        (Value::Int(2), vec![]),
        (Value::Null, vec![]),
        (Value::Int(0), vec![vec!["1"], vec!["2"]]),
    ] {
        let mut memo = PreparedSelectMemoState::default();
        assert!(
            e.execute_prepared_select(&mut s, &mut memo, &parsed, sql, &[param.clone()])
                .is_none(),
            "value-sensitive normalization must use dispatch"
        );
        let result = crate::engine::params::with_params(vec![param], || {
            e.execute_prepared_statement(&mut s, sql, (*parsed).clone())
        })
        .unwrap()
        .unwrap()
        .materialize()
        .unwrap();
        let QueryResponse::ResultSet(result) = result else {
            panic!()
        };
        let actual = result
            .rows
            .iter()
            .map(|row| row.iter().map(Value::to_display_string).collect::<Vec<_>>())
            .collect::<Vec<_>>();
        assert_eq!(actual, expected);
    }
}

#[test]
fn audit1208_unnamed_fk_index_uses_child_column_and_named_fk_retains_symbol() {
    let (_dir, e, mut s) = fixture();
    for sql in [
        "CREATE TABLE parent(id INT PRIMARY KEY)",
        "CREATE TABLE child(id INT PRIMARY KEY,pid INT,FOREIGN KEY(pid) REFERENCES parent(id))",
        "CREATE TABLE named(pid INT,CONSTRAINT fk_named FOREIGN KEY(pid) REFERENCES parent(id))",
    ] {
        run(&e, &mut s, sql);
    }
    let indexes = rows(&e, &mut s, "SHOW INDEX FROM child");
    assert!(indexes.iter().any(|row| row[2] == "pid"));
    assert!(!indexes.iter().any(|row| row[2].contains("ibfk")));
    assert!(rows(&e, &mut s, "SHOW INDEX FROM named")
        .iter()
        .any(|row| row[2] == "fk_named"));
    run(&e, &mut s, "INSERT INTO parent VALUES(1)");
    run(&e, &mut s, "INSERT INTO child VALUES(1,1)");
    assert_eq!(
        e.execute_with_session(&mut s, "INSERT INTO child VALUES(2,99)")
            .unwrap_err()
            .code(),
        1452
    );
}

#[test]
fn audit1208_named_locks_are_not_folded_or_acquired_during_prepare() {
    let (_dir, e, mut s) = fixture();
    for sql in [
        "SELECT GET_LOCK('audit1208-prepare',0)",
        "SELECT RELEASE_LOCK('audit1208-prepare')",
        "SELECT IS_FREE_LOCK('audit1208-prepare')",
        "SELECT IS_USED_LOCK('audit1208-prepare')",
        "SELECT RELEASE_ALL_LOCKS()",
    ] {
        let Statement::Select(select) = crate::parser::parse_statement(sql).unwrap() else {
            panic!()
        };
        let SelectItem::Expr { expr, .. } = &select.projection[0] else {
            panic!()
        };
        assert!(!crate::engine::expr::expr_is_constant(expr), "{sql}");
        let columns = e.describe_prepared_statement(&mut s, sql).unwrap();
        assert_eq!(columns[0].column_type, ColumnType::LongLong, "{sql}");
        assert_ne!(columns[0].source.wire_type, Some(6), "{sql}");
    }
    assert_eq!(
        rows(&e, &mut s, "SELECT IS_USED_LOCK('audit1208-prepare')"),
        vec![vec!["NULL"]]
    );
}
