use super::support::result_rows;
use super::*;

#[test]
fn tagged_calendar_values_use_scalar_order_and_do_not_loop_rebuilds() {
    let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
    for stage in 0..2 {
        let engine = open_strict_test_engine(dir.path());
        let session = std::cell::RefCell::new(SessionContext::default());
        let run = |sql: &str| {
            engine
                .execute_with_session(&mut session.borrow_mut(), sql)
                .unwrap()
        };
        run("SET sql_mode=''");
        if stage == 0 {
            run("CREATE TABLE tagged_order(id INT PRIMARY KEY,d DATE,dt DATETIME(6),d2 DATE,dt2 DATETIME(6)) ZONE_MAP=ON ZONE_SIZE=64K");
            run("INSERT INTO tagged_order VALUES
                (1,'2020-00-15','2020-00-15 12:00:00','2019-12-31','2019-12-31 00:00:00'),
                (2,'2019-01-01','2019-01-01 00:00:00','2019-12-31','2019-12-31 00:00:00')");
            run("ANALYZE TABLE tagged_order");
        }
        for predicate in [
            "d>'2019-12-31'",
            "dt>'2019-12-31 23:59:59'",
            "d BETWEEN '2019-12-31' AND '2021-01-01'",
            "dt BETWEEN CAST('2019-12-31' AS DATETIME(6)) AND CAST('2021-01-01' AS DATETIME(6))",
            "d>d2",
            "dt>dt2",
        ] {
            for hint in ["ZONE_MAP", "NO_ZONE_MAP"] {
                let sql=format!("SELECT /*+ NO_PARALLEL {hint}(tagged_order) */ id FROM tagged_order WHERE {predicate}");
                assert_eq!(
                    result_rows(run(&sql)),
                    vec![vec![Value::Int(1)]],
                    "stage={stage} {sql}"
                );
            }
        }
        let quiet = engine.database().zone_map_maintenance_quiet_ms();
        engine
            .database()
            .set_zone_map_maintenance_quiet_ms_for_tests(0);
        let repaired = engine.database().maintain_zone_maps();
        engine
            .database()
            .set_zone_map_maintenance_quiet_ms_for_tests(quiet);
        assert_eq!(
            repaired.unwrap(),
            0,
            "intentional unsupported-order columns must not be repair debt"
        );
        if stage == 1 {
            run("UPDATE tagged_order SET d='2020-01-01',dt='2020-01-01 12:00:00' WHERE id=1");
            run("ANALYZE TABLE tagged_order");
            let table = engine.database().table("test.tagged_order").unwrap();
            let predicate = crate::parser::parse_expr_fragment("d>'2021-01-01'").unwrap();
            assert_eq!(
                engine
                    .database()
                    .zone_map_cost_details_forced(&table, &predicate)
                    .unwrap()
                    .surviving_pages,
                0
            );
        }
    }
}

#[test]
fn calendar_function_range_access_preserves_tagged_values_and_warnings() {
    let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
    let engine = open_strict_test_engine(dir.path());
    let session = std::cell::RefCell::new(SessionContext::default());
    let run = |sql: &str| {
        engine
            .execute_with_session(&mut session.borrow_mut(), sql)
            .unwrap_or_else(|error| panic!("{sql}: {error:?}"))
            .materialize()
            .unwrap()
    };
    run("SET sql_mode='ALLOW_INVALID_DATES'");
    run(
        "CREATE TABLE calendar_range (id INT PRIMARY KEY,d DATE,dt DATETIME(6), \
         INDEX by_date(d), INDEX by_datetime(dt)) ZONE_MAP=ON ZONE_SIZE=64K",
    );
    run("INSERT INTO calendar_range VALUES
        (1,'0000-00-00','0000-00-00 00:00:00'),
        (2,'2026-11-00','2026-11-00 12:00:00'),
        (3,'2026-10-31','2026-10-31 23:59:59.999999'),
        (4,'2026-11-01','2026-11-01 00:00:00'),
        (5,'2026-11-01','2026-11-01 23:59:59.999999'),
        (6,'2026-11-02','2026-11-02 00:00:00'),
        (7,'2026-11-31','2026-11-31 23:59:59.999999'),
        (8,'9999-12-31','9999-12-31 23:59:59.999999'),
        (9,NULL,NULL)");
    run("ANALYZE TABLE calendar_range");
    for mode in [
        "ALLOW_INVALID_DATES",
        "STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE",
    ] {
        run(&format!("SET sql_mode='{mode}'"));
        for (function, index) in [
            ("DATE(d)", "by_date"),
            ("DATE(dt)", "by_datetime"),
            ("DATE_FORMAT(dt,'%Y-%m-%d')", "by_datetime"),
        ] {
            for comparison in ["<", "<=", "=", ">", ">="] {
                for day in ["2026-11-01", "9999-12-31"] {
                    let predicate =
                        format!("{function} {comparison} STR_TO_DATE('{day}','%Y-%m-%d')");
                    let query = |access: &str, hint: &str| {
                        let rows = result_rows(run(&format!(
                            "SELECT /*+ {hint} */ id FROM calendar_range {access} \
                             WHERE {predicate} ORDER BY id"
                        )));
                        let warnings = result_rows(run("SHOW WARNINGS"));
                        (rows, warnings)
                    };
                    let oracle = query("", "FULL_SCAN(calendar_range)");
                    assert_eq!(
                        query(
                            &format!("FORCE INDEX ({index})"),
                            "NO_ZONE_MAP(calendar_range)"
                        ),
                        oracle,
                        "{mode}: {predicate}"
                    );
                    assert_eq!(
                        query(
                            "IGNORE INDEX (by_date,by_datetime)",
                            "ZONE_MAP(calendar_range)"
                        ),
                        oracle,
                        "{mode}: {predicate}"
                    );
                }
            }
        }
    }
}

#[test]
fn calendar_function_range_prunes_only_ordinary_calendar_zones() {
    let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
    let engine = open_strict_test_engine(dir.path());
    engine
        .execute(
            "CREATE TABLE calendar_pages (id INT PRIMARY KEY,dt DATETIME(6), \
                  pad VARCHAR(800), KEY by_datetime(dt)) ZONE_MAP=ON ZONE_SIZE=64K",
        )
        .unwrap();
    let early = crate::storage::parse_datetime_to_micros("2026-01-01").unwrap();
    let late = crate::storage::parse_datetime_to_micros("2026-11-01").unwrap();
    insert_fixture_rows(
        &engine,
        "test.calendar_pages",
        (1..=800).map(|id| {
            vec![
                Value::Int(id),
                Value::DateTime(if id <= 700 { early } else { late }),
                Value::String("p".repeat(700)),
            ]
        }),
    );
    engine.execute("ANALYZE TABLE calendar_pages").unwrap();
    let table = engine.database().table("test.calendar_pages").unwrap();
    let predicate = crate::parser::parse_expr_fragment(
        "STR_TO_DATE('2026-11-01','%Y-%m-%d') <= DATE_FORMAT(dt,'%Y-%m-%d')",
    )
    .unwrap();
    let estimate = engine
        .database()
        .zone_map_cost_details_forced(&table, &predicate)
        .unwrap();
    assert!(
        estimate.surviving_pages < estimate.total_pages,
        "{estimate:?}"
    );
    let QueryResponse::ResultSet(plan) = engine
        .execute(
            "EXPLAIN SELECT id FROM calendar_pages FORCE INDEX(by_datetime) \
                  WHERE DATE(dt) < DATE '2026-02-01'",
        )
        .unwrap()
    else {
        panic!("expected EXPLAIN rows");
    };
    assert_eq!(plan.rows[0][4], Value::String("range".into()));
}

#[test]
fn compiled_update_preserves_current_row_assignments_and_savepoints() {
    let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
    let engine = open_test_engine(dir.path());
    engine.execute("CREATE TABLE update_bound (id BIGINT UNSIGNED PRIMARY KEY,x BIGINT DEFAULT 5,y DECIMAL(20,4),s VARCHAR(20),b VARBINARY(64),e ENUM('a','b'),bt BIT(8)) ZONE_MAP=OFF").unwrap();
    engine.execute("INSERT INTO update_bound VALUES (1,10,0,'A',X'61','a',0),(2,20,0,'B',X'62','b',0),(18446744073709551615,30,0,'C',X'63','a',0)").unwrap();
    let session = std::cell::RefCell::new(SessionContext::default());
    let run = |sql: &str| {
        engine
            .execute_with_session(&mut session.borrow_mut(), sql)
            .unwrap()
    };
    let snapshot = || {
        result_rows(run(
            "SELECT id,x,y,s,HEX(b),bt FROM update_bound ORDER BY id",
        ))
    };
    let before = snapshot();
    let update = "UPDATE update_bound SET x=x+1,y=x+0.125,s=CONCAT(s,'!'),b=CONCAT(b,X'00ff'),bt=e WHERE id IN (1,1,NULL,'2',18446744073709551615)";
    run("BEGIN");
    run("SAVEPOINT s");
    run(update);
    let changed = snapshot();
    for (index, row) in changed.iter().enumerate() {
        assert_eq!(row[1], Value::Int(11 + 10 * index as i64));
        assert_eq!(
            row[2].to_display_string(),
            format!("{}.1250", 11 + 10 * index as i64)
        );
        assert_eq!(
            row[3].to_display_string(),
            format!("{}!", ['A', 'B', 'C'][index])
        );
        assert_eq!(row[4].to_display_string(), format!("6{}00FF", index + 1));
        assert_eq!(
            row[5].to_display_string(),
            if index == 1 { "2" } else { "1" }
        );
    }
    run("ROLLBACK TO SAVEPOINT s");
    assert_eq!(snapshot(), before);
    run(update);
    run("COMMIT");
    assert_eq!(snapshot(), changed);
    run("UPDATE update_bound SET x=DEFAULT(x),y=x WHERE id IN (1,2)");
    let rows = snapshot();
    for row in &rows[..2] {
        assert_eq!(row[1], Value::Int(5));
        assert_eq!(row[2].to_display_string(), "5.0000");
    }
}
#[test]
fn timestamp_payload_predicate_output_reuse_is_initialized() {
    let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();
    session.sysvars.time_zone = "+00:00".into();
    engine.execute("CREATE TABLE timestamp_payload (c0 BIGINT PRIMARY KEY,c1 BIGINT,c2 DECIMAL(16,4),c3 DOUBLE,c4 DATETIME(6),c5 VARCHAR(64),c6 VARBINARY(64),c7 INT NULL,ts TIMESTAMP(6)) ZONE_MAP=ON").unwrap();
    let base = 1_577_836_800_000_000i64;
    insert_fixture_rows(
        &engine,
        "test.timestamp_payload",
        (0..10000).map(|i| {
            vec![
                Value::Int(i),
                Value::Int(i),
                Value::DecimalCompact(i, 4),
                Value::Double(i as f64),
                Value::DateTime(base + i * 1_000_000),
                Value::String(format!("s{i:020}")),
                Value::Bytes(format!("b{i:020}").into_bytes()),
                Value::Null,
                Value::Timestamp(base + i * 1_000_000),
            ]
        }),
    );
    engine.execute("ANALYZE TABLE timestamp_payload").unwrap();
    let hits = &crate::engine::executor::select::vec_bridge::NATIVE_TEMPORAL_RANGE_DECODE_HITS;
    let before = hits.load(std::sync::atomic::Ordering::Relaxed);
    for column in ["ts", "c4"] {
        for projection in [
            "COUNT(*),SUM(c1)".to_string(),
            format!("{column},c1"),
            column.to_string(),
        ] {
            let mut query = |hint: &str, cast: bool| {
                let bound = |text| {
                    if cast {
                        format!("CAST('{text}' AS DATETIME(6))")
                    } else {
                        format!("'{text}'")
                    }
                };
                let sql = format!("SELECT /*+ NO_PARALLEL {hint}(timestamp_payload) */ {projection} FROM timestamp_payload WHERE {column} BETWEEN {} AND {}",
                    bound("2020-01-01 00:16:40.000000"), bound("2020-01-01 00:16:49.000000"));
                result_rows(engine.execute_with_session(&mut session, &sql).unwrap())
            };
            let expected = query("NO_ZONE_MAP", true);
            assert!(!expected.is_empty());
            assert_eq!(
                query("ZONE_MAP", true),
                expected,
                "{column} {projection} CAST"
            );
            assert_eq!(query("ZONE_MAP", false), expected, "{column} {projection}");
            assert_eq!(
                query("NO_ZONE_MAP", false),
                expected,
                "{column} {projection}"
            );
        }
    }
    assert!(
        hits.load(std::sync::atomic::Ordering::Relaxed) > before,
        "native ranges must run without disabling output reuse"
    );
}

#[test]
fn date_payload_half_open_ranges_match_scalar_and_preserve_projected_values() {
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();
    engine
        .execute_with_session(&mut session, "SET sql_mode=''")
        .unwrap();
    engine.execute("CREATE TABLE calendar_payload(id INT, d DATE, amount DECIMAL(18,4), note VARCHAR(30)) ZONE_MAP=ON").unwrap();
    engine.execute_with_session(&mut session, "INSERT INTO calendar_payload VALUES (1,NULL,1.0000,'null'),(2,'0000-00-00',2.0000,'zero'),(3,'2020-00-15',3.0000,'tagged'),(4,'1995-12-31',4.0000,'before'),(5,'1996-01-01',5.2500,'low'),(6,'1996-02-29',6.1250,'leap'),(7,'1996-03-31',7.0000,'last'),(8,'1996-04-01',8.0000,'high')").unwrap();
    engine.execute("ANALYZE TABLE calendar_payload").unwrap();
    let table = engine.database().table("test.calendar_payload").unwrap();
    let rows = engine
        .database()
        .scan_rows(
            &table.qualified_name(),
            crate::storage::TxnView::read_only(
                u64::MAX,
                crate::storage::IsolationLevel::ReadCommitted,
            ),
        )
        .unwrap();
    let hits = &crate::engine::executor::select::vec_bridge::NATIVE_TEMPORAL_RANGE_DECODE_HITS;
    let before = hits.load(std::sync::atomic::Ordering::Relaxed);
    for predicate in [
        "d >= '1996-01-01' AND d < '1996-04-01'",
        "'1996-04-01' > d AND '1996-01-01' <= d",
        "d > '1996-02-28' AND d <= '1996-02-29'",
        "d >= '1996-04-01' AND d < '1996-01-01'",
        "d BETWEEN '0000-00-00' AND '2020-01-01'",
        "d BETWEEN NULL AND '1996-04-01'",
    ] {
        let expression = crate::parser::parse_expr_fragment(predicate).unwrap();
        let expected = crate::engine::expr::with_session_expr_info(&session, || {
            rows.iter()
                .filter(|row| {
                    crate::engine::expr::eval_bool(&expression, &table, &row.values).unwrap()
                })
                .map(|row| {
                    row.values
                        .iter()
                        .map(Value::to_display_string)
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>()
        });
        let mut run = |sql: &str| {
            crate::engine::executor::vec::config::with_vec_mode(
                crate::engine::executor::vec::config::VecMode::On,
                || result_rows(engine.execute_with_session(&mut session, sql).unwrap()),
            )
        };
        for hint in ["ZONE_MAP", "NO_ZONE_MAP"] {
            let sql = format!("SELECT /*+ NO_PARALLEL {hint}(calendar_payload) */ id,d,amount,note FROM calendar_payload WHERE {predicate} ORDER BY id");
            let actual = run(&sql);
            assert_eq!(
                actual
                    .iter()
                    .map(|row| row.iter().map(Value::to_display_string).collect::<Vec<_>>())
                    .collect::<Vec<_>>(),
                expected,
                "{sql}"
            );
            let sql = format!("SELECT /*+ NO_PARALLEL {hint}(calendar_payload) */ d FROM calendar_payload WHERE {predicate} ORDER BY id");
            let actual = run(&sql);
            assert_eq!(
                actual
                    .iter()
                    .map(|row| row[0].to_display_string())
                    .collect::<Vec<_>>(),
                expected
                    .iter()
                    .map(|row| row[1].clone())
                    .collect::<Vec<_>>(),
                "reused predicate lane: {sql}"
            );
        }
    }
    assert!(
        hits.load(std::sync::atomic::Ordering::Relaxed) > before,
        "DATE half-open predicates must use the native decode path"
    );
}

#[test]
fn temporal_typed_ranges_match_scalar_oracle_at_microsecond_boundaries() {
    let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
    let engine = open_test_engine(dir.path());
    let session = std::cell::RefCell::new(SessionContext::default());
    let run = |sql: &str| {
        engine
            .execute_with_session(&mut session.borrow_mut(), sql)
            .unwrap()
    };
    run("SET sql_mode=''");
    engine.execute("CREATE TABLE temporal_boundary (id INT PRIMARY KEY,dt DATETIME(6),tm TIME(6)) ZONE_MAP=ON").unwrap();
    run("INSERT INTO temporal_boundary VALUES
        (1,NULL,NULL),(2,'9999-12-31 23:59:59.999998','-838:59:58.999999'),
        (3,'9999-12-31 23:59:59.999999','-00:00:00.000001'),
        (4,'0000-00-00 00:00:00','00:00:00.000000'),
        (5,'2020-00-15 12:00:00','00:00:00.000001'),
        (6,'2020-01-01 00:00:00','838:59:58.999999')");
    engine.execute("ANALYZE TABLE temporal_boundary").unwrap();
    let table = engine.database().table("test.temporal_boundary").unwrap();
    let rows = engine
        .database()
        .scan_rows(
            &table.qualified_name(),
            crate::storage::TxnView::read_only(
                u64::MAX,
                crate::storage::IsolationLevel::ReadCommitted,
            ),
        )
        .unwrap();
    for predicate in [
        "dt > '9999-12-31 23:59:59.999998' AND dt <= '9999-12-31 23:59:59.999999'",
        "tm > '-00:00:00.000001' AND tm < '00:00:00.000001'",
        "dt BETWEEN '9999-12-31 23:59:59.999998' AND '9999-12-31 23:59:59.999998'",
        "dt >= '9999-12-31 23:59:59.999999'",
        "'9999-12-31 23:59:59.999999' = dt",
        "dt BETWEEN '0000-00-00 00:00:00' AND '2020-01-01 00:00:00'",
        "dt NOT BETWEEN NULL AND '2020-01-01 00:00:00'",
        "tm BETWEEN '-00:00:00.000001' AND '00:00:00.000001'",
        "tm < '00:00:00.000001' OR dt IS NULL",
    ] {
        let expression = crate::parser::parse_expr_fragment(predicate).unwrap();
        let mut expected = rows
            .iter()
            .filter(|row| crate::engine::expr::eval_bool(&expression, &table, &row.values).unwrap())
            .map(|row| vec![row.values[0].clone()])
            .collect::<Vec<_>>();
        expected.sort_by_key(|row| row[0].to_display_string());
        for hint in ["ZONE_MAP", "NO_ZONE_MAP"] {
            let sql = format!("SELECT /*+ NO_PARALLEL {hint}(temporal_boundary) */ id FROM temporal_boundary WHERE {predicate} ORDER BY id");
            assert_eq!(result_rows(run(&sql)), expected, "{sql}");
        }
    }
}

#[test]
fn binary_membership_uses_suffix_and_preserves_dml_restart_visibility() {
    let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
    {
        let engine = open_strict_test_engine(dir.path());
        let mut session = SessionContext::default();
        engine.execute("CREATE TABLE binary_suffix (id INT PRIMARY KEY,b VARBINARY(64),pad VARCHAR(800)) ZONE_SIZE=64K").unwrap();
        insert_fixture_rows(
            &engine,
            "test.binary_suffix",
            (1..=2000).map(|i| {
                vec![
                    Value::Int(i),
                    Value::Bytes(format!("b{i:020}").into_bytes()),
                    Value::String("p".repeat(700)),
                ]
            }),
        );
        engine.execute("ANALYZE TABLE binary_suffix").unwrap();
        let table = engine.database().table("test.binary_suffix").unwrap();
        let expr = crate::parser::parse_expr_fragment("b='b00000000000000001000'").unwrap();
        let estimate = engine
            .database()
            .zone_map_cost_details_forced(&table, &expr)
            .unwrap();
        assert!(
            estimate.surviving_pages < estimate.total_pages,
            "{estimate:?}"
        );
        for constant in [
            "'b00000000000000001000'",
            "X'623030303030303030303030303030303031303030'",
        ] {
            let rows = result_rows(engine.execute(&format!("SELECT /*+ ZONE_MAP(binary_suffix) */ id FROM binary_suffix WHERE b={constant}")).unwrap().materialize().unwrap());
            assert_eq!(rows, vec![vec![Value::Int(1000)]]);
        }
        engine.execute_with_session(&mut session, "BEGIN").unwrap();
        engine
            .execute_with_session(
                &mut session,
                "UPDATE binary_suffix SET b='b00000000000000009999' WHERE id=1000",
            )
            .unwrap();
        assert_eq!(result_rows(engine.execute_with_session(&mut session,"SELECT /*+ ZONE_MAP(binary_suffix) */ id FROM binary_suffix WHERE b='b00000000000000009999'").unwrap()),vec![vec![Value::Int(1000)]]);
        assert!(result_rows(engine.execute("SELECT /*+ ZONE_MAP(binary_suffix) */ id FROM binary_suffix WHERE b='b00000000000000009999'").unwrap()).is_empty());
        engine
            .execute_with_session(&mut session, "ROLLBACK")
            .unwrap();
        assert_eq!(result_rows(engine.execute("SELECT /*+ ZONE_MAP(binary_suffix) */ id FROM binary_suffix WHERE b='b00000000000000001000'").unwrap()),vec![vec![Value::Int(1000)]]);
        engine
            .execute("UPDATE binary_suffix SET b='b00000000000000009999' WHERE id=1000")
            .unwrap();
    }
    let engine = open_strict_test_engine(dir.path());
    for hint in ["ZONE_MAP", "NO_ZONE_MAP"] {
        assert_eq!(result_rows(engine.execute(&format!("SELECT /*+ {hint}(binary_suffix) */ id FROM binary_suffix WHERE b='b00000000000000009999'")).unwrap().materialize().unwrap()),vec![vec![Value::Int(1000)]]);
    }
}

#[test]
fn session_parallel_budget_bounds_hints_and_cached_plans() {
    let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
    let engine = open_test_engine(dir.path());
    engine
        .execute("CREATE TABLE budget_scan (id INT PRIMARY KEY,v INT) ZONE_MAP=OFF")
        .unwrap();
    insert_fixture_rows(
        &engine,
        "test.budget_scan",
        (0..2000).map(|i| vec![Value::Int(i), Value::Int(i)]),
    );
    engine.execute("ANALYZE TABLE budget_scan").unwrap();
    let mut session = SessionContext::default();
    let sql = "SELECT /*+ PARALLEL(8) */ SUM(v) FROM budget_scan";
    for budget in [1, 2, 1, 4, 1] {
        engine
            .execute_with_session(
                &mut session,
                &format!("SET SESSION wb_parallel_degree={budget}"),
            )
            .unwrap();
        let plan = engine
            .execute_with_session(&mut session, &format!("EXPLAIN ANALYZE {sql}"))
            .unwrap()
            .materialize()
            .unwrap();
        let text = format!("{plan:?}");
        if budget == 1 {
            assert!(!text.contains("Parallel table scan"), "{text}");
            assert!(!text.contains("workers="), "{text}");
        } else {
            assert!(text.contains(&format!("workers={budget}")), "{text}");
            assert!(!text.contains("workers=8"), "{text}");
        }
        let rows = result_rows(
            engine
                .execute_with_session(&mut session, sql)
                .unwrap()
                .materialize()
                .unwrap(),
        );
        assert_eq!(rows.len(), 1);
    }
}
