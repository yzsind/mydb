//! End-to-end tests for the PostgreSQL-compatible `generate_series(...)` table
//! function (M1 parser + M2 integer-family planner/executor). See
//! `docs/generate-series-design.md`.

use super::*;

fn rows(engine: &StorageQueryEngine, sql: &str) -> Vec<Vec<Value>> {
    let QueryResponse::ResultSet(result) = engine.execute(sql).unwrap() else {
        panic!("expected result set for: {sql}");
    };
    result.rows
}

fn ints(values: &[i64]) -> Vec<Vec<Value>> {
    values.iter().map(|&n| vec![Value::Int(n)]).collect()
}

#[test]
fn floating_cast_aggregates_and_projections_match_scalar_for_tables_and_series() {
    use crate::engine::executor::vec::config::{with_vec_mode, VecMode};
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_test_engine(dir.path());
    engine
        .execute(
            "CREATE TABLE cast_numbers (id BIGINT, n BIGINT, d DECIMAL(20,4), f FLOAT, v DOUBLE)",
        )
        .unwrap();
    engine.execute("INSERT INTO cast_numbers SELECT n, IF(MOD(n,11)=0,NULL,n+16777214), (n-16000)*0.25, (n-16000)*0.25, (n-16000)*0.25 FROM generate_series(1,32775) s(n)").unwrap();
    let run = |mode, sql: &str| {
        with_vec_mode(mode, || {
            let QueryResponse::ResultSet(result) =
                engine.execute(sql).unwrap().materialize().unwrap()
            else {
                panic!("expected result set: {sql}");
            };
            result
        })
    };
    for sql in [
        "SELECT SUM(CAST(n AS FLOAT)), AVG(CAST(n AS FLOAT)), MIN(CAST(n AS FLOAT)), MAX(CAST(n AS FLOAT)), COUNT(CAST(n AS FLOAT)) FROM generate_series(16777210,16809984) s(n)",
        "SELECT SUM(CAST(n AS FLOAT)), SUM(CAST(n AS DOUBLE)), AVG(CAST(n AS FLOAT)) FROM cast_numbers",
        "SELECT SUM(CAST(d AS FLOAT)), SUM(CAST(d AS DOUBLE)), SUM(CAST(f AS DOUBLE)), SUM(CAST(v AS FLOAT)) FROM cast_numbers WHERE MOD(id,7)=0",
        "SELECT MOD(id,3) k, SUM(CAST(n AS FLOAT)), SUM(CAST(d AS FLOAT)) FROM cast_numbers GROUP BY MOD(id,3) ORDER BY k",
        "SELECT SUM(CAST(n AS FLOAT)), COUNT(CAST(n AS FLOAT)) FROM cast_numbers WHERE id<0",
        "SELECT CAST(n AS FLOAT), CAST(d AS DOUBLE), CAST(CAST(n AS FLOAT) AS DOUBLE) FROM cast_numbers WHERE id IN (1,2,3,11,32775) ORDER BY id",
    ] {
        let scalar = run(VecMode::Off, sql);
        let before = crate::engine::expr_program::expr_program_stats().column_eval_rows;
        let vector = run(VecMode::On, sql);
        assert_eq!(vector.columns, scalar.columns, "metadata: {sql}");
        assert_eq!(vector.rows, scalar.rows, "values: {sql}");
        if !sql.contains("id<0") {
            assert!(crate::engine::expr_program::expr_program_stats().column_eval_rows > before, "cast must evaluate in columns: {sql}");
        }
    }
    assert_eq!(
        run(
            VecMode::On,
            "SELECT SUM(CAST(n AS FLOAT)) FROM generate_series(16777217,16777217) s(n)"
        )
        .rows[0][0]
            .to_display_string(),
        "16777216"
    );
    for mode in [VecMode::Off, VecMode::On] {
        let error = with_vec_mode(mode, || {
            engine.execute("SELECT SUM(CAST(v AS FLOAT)) FROM (SELECT 1.0e300 AS v) s")
        })
        .unwrap_err();
        assert!(error.is(crate::error::catalog::ER_DATA_OUT_OF_RANGE));
    }
}

#[test]
fn series_exists_and_in_use_hash_keys() {
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_test_engine(dir.path());
    for predicate in [
        "EXISTS (SELECT generate_series i FROM generate_series(1,200000,2) b WHERE a.generate_series=b.generate_series)",
        "generate_series IN (SELECT generate_series i FROM generate_series(1,200000,2) b)",
    ] {
        let sql = format!("SELECT SUM(i) FROM (SELECT generate_series i FROM generate_series(1,10000) a WHERE {predicate})");
        let explain = rows(&engine, &format!("EXPLAIN FORMAT=TREE {sql}"));
        let text = format!("{explain:?}");
        assert!(text.to_ascii_lowercase().contains("hash"), "missing hash join: {text}");
        assert!(!text.contains("Nested loop"), "quadratic join: {text}");
        let result = rows(&engine, &sql);
        assert_eq!(result, vec![vec![Value::DecimalCompact(25000000, 0)]]);
    }
}

#[test]
fn series_existence_join_semantics_match_apply() {
    use crate::engine::executor::vec::config::{with_vec_mode, VecMode};

    with_test_env(&[("MYDB_PLAN_CACHE", Some("off"))], || {
        let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
        let engine = open_test_engine(dir.path());
        engine
            .execute("CREATE TABLE series_keys(k BIGINT, v BIGINT)")
            .unwrap();
        engine
            .execute("INSERT INTO series_keys VALUES (NULL,0),(1,0),(1,2),(3,0),(8,9)")
            .unwrap();
        engine
            .execute("CREATE TABLE series_strings(k VARCHAR(20))")
            .unwrap();
        engine
            .execute("INSERT INTO series_strings VALUES (NULL),('01'),('1'),('1.0'),('oops'),('3')")
            .unwrap();
        for sql in [
        "SELECT n FROM generate_series(1,8) a(n) WHERE EXISTS (SELECT 1 FROM series_keys b WHERE a.n=b.k) ORDER BY n",
        "SELECT n FROM generate_series(1,8) a(n) WHERE NOT EXISTS (SELECT 1 FROM series_keys b WHERE a.n=b.k) ORDER BY n",
        "SELECT k,v FROM series_keys a WHERE EXISTS (SELECT 1 FROM generate_series(1,7,2) b(n) WHERE a.k=b.n) ORDER BY k,v",
        "SELECT k,v FROM series_keys a WHERE NOT EXISTS (SELECT 1 FROM generate_series(1,7,2) b(n) WHERE a.k=b.n) ORDER BY k,v",
        "SELECT k,v FROM series_keys a WHERE EXISTS (SELECT 1 FROM generate_series(1,7,2) b(n) WHERE a.k=b.n AND a.v<b.n) ORDER BY k,v",
        "SELECT k FROM series_strings a WHERE EXISTS (SELECT 1 FROM generate_series(0,3) b(n) WHERE a.k=b.n) ORDER BY k",
        "SELECT k,v FROM series_keys a WHERE NOT EXISTS (SELECT 1 FROM generate_series(1,7,2) b(n) WHERE a.k<=>b.n) ORDER BY k,v",
        "SELECT n FROM generate_series(1,8) a(n) WHERE EXISTS (SELECT 1 FROM generate_series(1,20) b(m) WHERE a.n=MOD(b.m,3)+1) ORDER BY n",
        "SELECT n FROM generate_series(1,8) a(n) WHERE NOT EXISTS (SELECT 1 FROM generate_series(NULL,5) b(m) WHERE a.n=b.m) ORDER BY n",
        "SELECT n FROM generate_series(8,1,-1) a(n) WHERE n IN (SELECT m FROM generate_series(1,8,2) b(m)) ORDER BY n",
        "SELECT n FROM generate_series(1.0,3.0,0.5) a(n) WHERE EXISTS (SELECT 1 FROM generate_series(1,3) b(m) WHERE a.n=b.m) ORDER BY n",
        "SELECT n FROM generate_series(1,4) WITH ORDINALITY a(n,pos) WHERE EXISTS (SELECT 1 FROM generate_series(2,4,2) b(m) WHERE a.pos=b.m) ORDER BY n",
        "SELECT n FROM generate_series(1,4) WITH ORDINALITY a(n,pos) WHERE EXISTS (SELECT 1 FROM generate_series(1,4) WITH ORDINALITY b(m,ord) WHERE a.n=b.m AND a.pos=b.ord AND b.m>2) ORDER BY n",
        "SELECT d FROM generate_series('2026-01-01','2026-01-04',INTERVAL '1' DAY) a(d) WHERE EXISTS (SELECT 1 FROM generate_series('2026-01-01','2026-01-04',INTERVAL '2' DAY) b(d) WHERE a.d=b.d) ORDER BY d",
    ] {
        let expected = with_test_env(&[("MYDB_DECORRELATE", Some("off"))], || {
            with_vec_mode(VecMode::Off, || rows(&engine, sql))
        });
        for mode in [VecMode::Off, VecMode::On] {
            let hashed_sql = sql.replacen("SELECT ", "SELECT /*+ HASH_JOIN(a,b) */ ", 1);
            let actual = with_vec_mode(mode, || rows(&engine, &hashed_sql));
            assert_eq!(actual, expected, "{sql}; mode={mode:?}");
        }
    }
    });
}

#[test]
fn series_equality_join_types_match_nested_loops() {
    use crate::engine::executor::vec::config::{with_vec_mode, VecMode};

    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_test_engine(dir.path());
    for (join, count) in [
        ("JOIN", 2),
        ("LEFT JOIN", 4),
        ("RIGHT JOIN", 4),
        ("FULL JOIN", 6),
    ] {
        let body = format!("a.n,b.m FROM generate_series(1,4) a(n) {join} generate_series(3,6) b(m) ON a.n=b.m ORDER BY a.n,b.m");
        let expected = rows(&engine, &format!("SELECT /*+ NO_HASH_JOIN(a,b) */ {body}"));
        assert_eq!(expected.len(), count);
        for mode in [VecMode::Off, VecMode::On] {
            let actual = with_vec_mode(mode, || {
                rows(&engine, &format!("SELECT /*+ HASH_JOIN(a,b) */ {body}"))
            });
            assert_eq!(actual, expected, "{join}; mode={mode:?}");
        }
    }
}

#[test]
fn integer_series_basic() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    let QueryResponse::ResultSet(rs) = engine
        .execute("SELECT * FROM generate_series(1, 5)")
        .unwrap()
    else {
        panic!("expected result set");
    };
    assert_eq!(rs.columns.len(), 1);
    assert_eq!(rs.columns[0].name, "generate_series");
    assert_eq!(rs.rows, ints(&[1, 2, 3, 4, 5]));
}

#[test]
fn integer_series_with_step() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    assert_eq!(
        rows(&engine, "SELECT * FROM generate_series(1, 10, 2)"),
        ints(&[1, 3, 5, 7, 9])
    );
}

#[test]
fn integer_series_negative_step() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    assert_eq!(
        rows(&engine, "SELECT * FROM generate_series(5, 1, -1)"),
        ints(&[5, 4, 3, 2, 1])
    );
}

#[test]
fn empty_when_direction_mismatch() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    assert!(rows(&engine, "SELECT * FROM generate_series(5, 1)").is_empty());
    assert!(rows(&engine, "SELECT * FROM generate_series(1, 5, -1)").is_empty());
}

#[test]
fn single_row_when_start_equals_stop() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    assert_eq!(
        rows(&engine, "SELECT * FROM generate_series(3, 3)"),
        ints(&[3])
    );
}

#[test]
fn negative_range() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    assert_eq!(
        rows(&engine, "SELECT * FROM generate_series(-2, 2)"),
        ints(&[-2, -1, 0, 1, 2])
    );
}

#[test]
fn zero_step_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    let err = engine
        .execute("SELECT * FROM generate_series(1, 5, 0)")
        .unwrap_err();
    assert_eq!(err.code(), 1210, "{}", err.message());
}

#[test]
fn null_argument_yields_empty() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    assert!(rows(&engine, "SELECT * FROM generate_series(1, NULL)").is_empty());
    assert!(rows(&engine, "SELECT * FROM generate_series(NULL, 5)").is_empty());
    assert!(rows(&engine, "SELECT * FROM generate_series(1, 5, NULL)").is_empty());
}

#[test]
fn wrong_arity_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    assert!(engine.execute("SELECT * FROM generate_series(1)").is_err());
    assert!(engine
        .execute("SELECT * FROM generate_series(1, 2, 3, 4)")
        .is_err());
}

#[test]
fn expression_arguments_are_evaluated() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    // Arguments may be constant expressions, not just literals.
    assert_eq!(
        rows(&engine, "SELECT * FROM generate_series(1, 2 * 3)"),
        ints(&[1, 2, 3, 4, 5, 6])
    );
}

#[test]
fn column_alias_renames_output() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    let QueryResponse::ResultSet(rs) = engine
        .execute("SELECT n FROM generate_series(1, 3) AS t(n)")
        .unwrap()
    else {
        panic!("expected result set");
    };
    assert_eq!(rs.columns[0].name, "n");
    assert_eq!(rs.rows, ints(&[1, 2, 3]));
}

#[test]
fn qualified_column_reference() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    assert_eq!(
        rows(&engine, "SELECT t.n FROM generate_series(1, 3) AS t(n)"),
        ints(&[1, 2, 3])
    );
}

#[test]
fn with_ordinality_appends_counter() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    let QueryResponse::ResultSet(rs) = engine
        .execute("SELECT * FROM generate_series(10, 12) WITH ORDINALITY")
        .unwrap()
    else {
        panic!("expected result set");
    };
    assert_eq!(rs.columns.len(), 2);
    assert_eq!(
        rs.rows,
        vec![
            vec![Value::Int(10), Value::Int(1)],
            vec![Value::Int(11), Value::Int(2)],
            vec![Value::Int(12), Value::Int(3)],
        ]
    );
}

#[test]
fn where_filter_on_series_column() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    assert_eq!(
        rows(
            &engine,
            "SELECT n FROM generate_series(1, 10) AS t(n) WHERE n > 7"
        ),
        ints(&[8, 9, 10])
    );
}

#[test]
fn order_by_desc_and_limit() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    assert_eq!(
        rows(
            &engine,
            "SELECT n FROM generate_series(1, 100) AS t(n) ORDER BY n DESC LIMIT 3"
        ),
        ints(&[100, 99, 98])
    );
}

#[test]
fn count_over_series() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    assert_eq!(
        rows(&engine, "SELECT COUNT(*) FROM generate_series(1, 100)"),
        vec![vec![Value::Int(100)]]
    );
}

#[test]
fn explain_reports_function_scan() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    for sql in [
        "EXPLAIN SELECT * FROM generate_series(1, 5)",
        "EXPLAIN FORMAT=TREE SELECT * FROM generate_series(1, 5)",
        "EXPLAIN FORMAT=JSON SELECT * FROM generate_series(1, 5)",
    ] {
        let QueryResponse::ResultSet(rs) = engine.execute(sql).unwrap() else {
            panic!("expected result set for: {sql}");
        };
        let text = rs
            .rows
            .iter()
            .flatten()
            .map(|v| format!("{v:?}"))
            .collect::<String>();
        assert!(
            text.contains("generate_series") || text.to_lowercase().contains("function"),
            "EXPLAIN missing function scan for `{sql}`: {text}"
        );
    }
}

// ---- M4: numeric (fixed-point) family ----

#[test]
fn numeric_series_decimal_step() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    // 1.0, 1.5, 2.0 at scale 1
    assert_eq!(
        rows(&engine, "SELECT * FROM generate_series(1.0, 2.0, 0.5)"),
        vec![
            vec![Value::DecimalCompact(10, 1)],
            vec![Value::DecimalCompact(15, 1)],
            vec![Value::DecimalCompact(20, 1)],
        ]
    );
}

#[test]
fn numeric_series_mixed_int_and_decimal_promotes() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    // int start/stop + decimal step → promote whole series to decimal
    assert_eq!(
        rows(&engine, "SELECT * FROM generate_series(1, 2, 0.5)"),
        vec![
            vec![Value::DecimalCompact(10, 1)],
            vec![Value::DecimalCompact(15, 1)],
            vec![Value::DecimalCompact(20, 1)],
        ]
    );
}

#[test]
fn numeric_series_negative_step() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    assert_eq!(
        rows(&engine, "SELECT * FROM generate_series(2.0, 1.0, -0.5)"),
        vec![
            vec![Value::DecimalCompact(20, 1)],
            vec![Value::DecimalCompact(15, 1)],
            vec![Value::DecimalCompact(10, 1)],
        ]
    );
}

#[test]
fn integer_args_stay_integer_family() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    // pure integer bounds must NOT be promoted to decimal
    assert_eq!(
        rows(&engine, "SELECT * FROM generate_series(1, 3)"),
        ints(&[1, 2, 3])
    );
}

#[test]
fn numeric_series_column_type_is_decimal() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    let QueryResponse::ResultSet(rs) = engine
        .execute("SELECT * FROM generate_series(1.0, 2.0, 0.5)")
        .unwrap()
    else {
        panic!("expected result set");
    };
    assert!(
        matches!(
            rs.columns[0].column_type,
            crate::types::ColumnType::Decimal { scale: 1, .. }
        ),
        "got {:?}",
        rs.columns[0].column_type
    );
}

#[test]
fn numeric_series_count_over_decimal() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    // 0.5, 1.0, 1.5, 2.0 → 4 rows
    assert_eq!(
        rows(
            &engine,
            "SELECT COUNT(*) FROM generate_series(0.5, 2.0, 0.5)"
        ),
        vec![vec![Value::Int(4)]]
    );
}

// ---- M3: JOIN support ----

fn seed_t(engine: &StorageQueryEngine) {
    engine
        .execute("CREATE TABLE t (id INT PRIMARY KEY)")
        .unwrap();
    engine.execute("INSERT INTO t VALUES (1), (2)").unwrap();
}

#[test]
fn join_table_with_series_on_condition() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    seed_t(&engine);
    // t.id=1 → gs.n in {1}; t.id=2 → gs.n in {1,2}
    assert_eq!(
        rows(
            &engine,
            "SELECT t.id, gs.n FROM t JOIN generate_series(1, 3) AS gs(n) \
             ON gs.n <= t.id ORDER BY t.id, gs.n"
        ),
        vec![
            vec![Value::Int(1), Value::Int(1)],
            vec![Value::Int(2), Value::Int(1)],
            vec![Value::Int(2), Value::Int(2)],
        ]
    );
}

#[test]
fn join_series_on_left_side() {
    use std::sync::atomic::Ordering;

    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    seed_t(&engine);
    let batch_before = crate::engine::executor::select::vec_bridge::NATIVE_RESULT_BATCH_HITS
        .load(Ordering::Relaxed);
    // series on the left, real table on the right
    assert_eq!(
        rows(
            &engine,
            "SELECT gs.n, t.id FROM generate_series(1, 2) AS gs(n) \
             JOIN t ON t.id = gs.n ORDER BY gs.n"
        ),
        vec![
            vec![Value::Int(1), Value::Int(1)],
            vec![Value::Int(2), Value::Int(2)],
        ]
    );
    let batch_after = crate::engine::executor::select::vec_bridge::NATIVE_RESULT_BATCH_HITS
        .load(Ordering::Relaxed);
    assert!(
        batch_after > batch_before,
        "generate_series join must stay in the common batch graph"
    );
}

#[test]
fn left_join_series_preserves_unmatched() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    seed_t(&engine);
    // gs.n = 1 only; t.id=2 has no match → NULL preserved
    assert_eq!(
        rows(
            &engine,
            "SELECT t.id, gs.n FROM t LEFT JOIN generate_series(1, 1) AS gs(n) \
             ON gs.n = t.id ORDER BY t.id"
        ),
        vec![
            vec![Value::Int(1), Value::Int(1)],
            vec![Value::Int(2), Value::Null],
        ]
    );
}

#[test]
fn cross_join_series_cartesian() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    seed_t(&engine);
    // 2 table rows × 3 series rows = 6
    assert_eq!(
        rows(
            &engine,
            "SELECT COUNT(*) FROM t CROSS JOIN generate_series(1, 3)"
        ),
        vec![vec![Value::Int(6)]]
    );
}

#[test]
fn join_series_group_by_aggregate() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    seed_t(&engine);
    // each t.id joined with gs.n <= t.id, count per id
    assert_eq!(
        rows(
            &engine,
            "SELECT t.id, COUNT(*) FROM t JOIN generate_series(1, 3) AS gs(n) \
             ON gs.n <= t.id GROUP BY t.id ORDER BY t.id"
        ),
        vec![
            vec![Value::Int(1), Value::Int(1)],
            vec![Value::Int(2), Value::Int(2)],
        ]
    );
}

// ---- M4b: timestamp + interval family ----

fn formatted_dates(engine: &StorageQueryEngine, sql: &str) -> Vec<String> {
    let QueryResponse::ResultSet(rs) = engine.execute(sql).unwrap() else {
        panic!("expected result set for: {sql}");
    };
    // The single projected column is DATE_FORMAT(...) → a string value.
    rs.rows
        .iter()
        .map(|r| {
            let dbg = format!("{:?}", r[0]);
            // Value::String("2026-01-01") / SmallString(...) → extract the quoted text.
            dbg.split('"').nth(1).unwrap_or(&dbg).to_string()
        })
        .collect()
}

#[test]
fn timestamp_series_daily() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    assert_eq!(
        formatted_dates(
            &engine,
            "SELECT DATE_FORMAT(d, '%Y-%m-%d') FROM \
             generate_series('2026-01-01', '2026-01-04', INTERVAL '1' DAY) AS t(d)"
        ),
        vec!["2026-01-01", "2026-01-02", "2026-01-03", "2026-01-04"]
    );
}

#[test]
fn timestamp_series_hourly_count_and_type() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    let QueryResponse::ResultSet(rs) = engine
        .execute(
            "SELECT * FROM generate_series('2026-01-01 00:00:00', \
             '2026-01-01 03:00:00', INTERVAL '1' HOUR)",
        )
        .unwrap()
    else {
        panic!("expected result set");
    };
    assert_eq!(rs.rows.len(), 4); // 00,01,02,03
    assert!(
        matches!(
            rs.columns[0].column_type,
            crate::types::ColumnType::DateTime
        ),
        "got {:?}",
        rs.columns[0].column_type
    );
}

#[test]
fn timestamp_series_monthly_clamps_day() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    // Jan 31 + 1 month → Feb 28 (clamped), etc.
    let got = formatted_dates(
        &engine,
        "SELECT DATE_FORMAT(d, '%Y-%m-%d') FROM \
         generate_series('2026-01-31', '2026-04-30', INTERVAL '1' MONTH) AS t(d)",
    );
    assert_eq!(got.len(), 4);
    assert_eq!(got[0], "2026-01-31");
    assert_eq!(got[1], "2026-02-28");
}

#[test]
fn timestamp_series_descending() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    assert_eq!(
        formatted_dates(
            &engine,
            "SELECT DATE_FORMAT(d, '%Y-%m-%d') FROM \
             generate_series('2026-01-03', '2026-01-01', INTERVAL '-1' DAY) AS t(d)"
        ),
        vec!["2026-01-03", "2026-01-02", "2026-01-01"]
    );
}

#[test]
fn timestamp_series_empty_when_direction_mismatch() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    // ascending interval but start > stop → empty
    assert!(rows(
        &engine,
        "SELECT * FROM generate_series('2026-01-05', '2026-01-01', INTERVAL '1' DAY)"
    )
    .is_empty());
}

// ---- M5: native vectorized integer leaf (ColumnVector::I64 direct) ----

#[test]
fn vectorized_integer_series_agg_matches_legacy() {
    use crate::engine::executor::vec::config::{with_vec_mode, VecMode};
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    // > DEFAULT_BATCH_ROWS (2048) to exercise multi-batch emission
    let sql = "SELECT COUNT(*), SUM(n), MIN(n), MAX(n) \
               FROM generate_series(1, 5000) AS t(n)";
    let vec = with_vec_mode(VecMode::On, || rows(&engine, sql));
    let legacy = with_vec_mode(VecMode::Off, || rows(&engine, sql));
    assert_eq!(vec, legacy, "vectorized vs legacy mismatch");
    // COUNT=5000, SUM(1..5000)=12502500, MIN=1, MAX=5000
    assert_eq!(vec[0][0], Value::Int(5000));
    assert_eq!(vec[0][2], Value::Int(1));
    assert_eq!(vec[0][3], Value::Int(5000));
}

#[test]
fn vectorized_series_with_step_and_negative_match_legacy() {
    use crate::engine::executor::vec::config::{with_vec_mode, VecMode};
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    for sql in [
        "SELECT COUNT(*), SUM(n) FROM generate_series(1, 10000, 7) AS t(n)",
        "SELECT COUNT(*), SUM(n) FROM generate_series(10000, 1, -3) AS t(n)",
        "SELECT SUM(n) FROM generate_series(-2500, 2500) AS t(n)",
    ] {
        let vec = with_vec_mode(VecMode::On, || rows(&engine, sql));
        let legacy = with_vec_mode(VecMode::Off, || rows(&engine, sql));
        assert_eq!(vec, legacy, "mismatch for `{sql}`");
    }
}

#[test]
fn vectorized_series_with_ordinality_matches_legacy() {
    use crate::engine::executor::vec::config::{with_vec_mode, VecMode};
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    let sql = "SELECT SUM(n), SUM(ord) \
               FROM generate_series(100, 3000) WITH ORDINALITY AS t(n, ord)";
    let vec = with_vec_mode(VecMode::On, || rows(&engine, sql));
    let legacy = with_vec_mode(VecMode::Off, || rows(&engine, sql));
    assert_eq!(vec, legacy);
}

#[test]
fn exact_series_sum_handles_both_sides_of_bigint_limit() {
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_test_engine(dir.path());
    for (start, count, expected) in [
        ("1+(1<<16)", 4_294_901_760_u64, "9223372036854743040"),
        ("1", 4_294_967_296_u64, "9223372039002259456"),
    ] {
        let sql = format!("SELECT SUM(generate_series) FROM generate_series({start},1<<32)");
        let explain = rows(&engine, &format!("EXPLAIN ANALYZE FORMAT=TREE {sql}"));
        let plan = format!("{explain:?}");
        assert!(plan.contains("aggregate_mode=exact_series"), "{plan}");
        assert!(
            plan.contains(&format!("native_aggregate_rows={count}")),
            "{plan}"
        );
        assert_eq!(rows(&engine, &sql)[0][0].to_display_string(), expected);
    }
}

#[test]
fn exact_series_aggregate_matches_row_consumption() {
    use crate::engine::executor::vec::config::{with_vec_mode, VecMode};
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_test_engine(dir.path());
    for bounds in [
        "-101, 50, 4",
        "101, -50, -4",
        "-50, 101, 4",
        "98, -101, -4",
        "9223372036854775699, 9223372036854775807, 3",
        "-9223372036854775698, -9223372036854775808, -3",
        "9223372036854775807, -9223372036854775808, -9223372036854775808",
        "-10.000, 20.024, 0.125",
        "20.024, -10.000, -0.125",
        "9223372036854775806, 9223372036854775807, 0.02",
        "NULL, 1.25",
        "1, 0",
        "10, 10, -2",
    ] {
        let sql = format!(
            "SELECT COUNT(*), COUNT(s.n), SUM(s.n), AVG(s.n), MIN(s.n), MAX(s.n), \
             COUNT(s.p), SUM(s.p), AVG(s.p), MIN(s.p), MAX(s.p) \
             FROM generate_series({bounds}) WITH ORDINALITY AS s(n,p)"
        );
        let execute = |mode| {
            with_vec_mode(mode, || {
                let QueryResponse::ResultSet(result) = engine.execute(&sql).unwrap() else {
                    panic!("expected result set for {sql}");
                };
                result
            })
        };
        let exact = execute(VecMode::On);
        let oracle = execute(VecMode::Off);
        assert_eq!(exact.columns, oracle.columns, "{sql}");
        assert_eq!(exact.rows, oracle.rows, "{sql}");
        let render = |row: &[Value]| row.iter().map(Value::to_display_string).collect::<Vec<_>>();
        assert_eq!(render(&exact.rows[0]), render(&oracle.rows[0]), "{sql}");
    }
}

#[test]
fn exact_decimal_series_aggregate_promotes_sum_past_i128() {
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_test_engine(dir.path());
    let sql =
        "SELECT /*+ MAX_EXECUTION_TIME(5000) */ COUNT(*), SUM(n), AVG(n) FROM generate_series(\
               9223372036854775806, 9223372036854775807, 0.000000000000000001) s(n)";
    let result = rows(&engine, sql);
    assert_eq!(result[0][0], Value::Int(1_000_000_000_000_000_001));
    assert_eq!(
        result[0][1].to_display_string(),
        "9223372036854775815723372036854775806.500000000000000000"
    );
    assert_eq!(
        result[0][2].to_display_string(),
        "9223372036854775806.5000000000000000000000"
    );
}

#[test]
fn exact_series_preserves_having_and_declines_row_dependent_consumers() {
    use crate::engine::executor::vec::config::{with_vec_mode, VecMode};
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_test_engine(dir.path());
    let sql = "SELECT SUM(s.n) + MAX(s.n) AS total, SUM(s.p) \
               FROM generate_series(5,222,2) WITH ORDINALITY s(n,p) HAVING total > 10000";
    let explain = rows(&engine, &format!("EXPLAIN ANALYZE FORMAT=TREE {sql}"));
    assert!(
        format!("{explain:?}").contains("aggregate_mode=exact_series"),
        "{explain:?}"
    );
    let result = rows(&engine, sql);
    assert_eq!(result[0][0].to_display_string(), "12538");
    assert_eq!(result[0][1].to_display_string(), "5995");
    assert!(rows(&engine, &sql.replace("10000", "15000")).is_empty());

    for sql in [
        "SELECT SUM(n), COUNT(*) FROM generate_series(1,200) s(n) WHERE n % 3 = 0",
        "SELECT SUM(n), SUM(DISTINCT n) FROM generate_series(1,200) s(n)",
        "SELECT SUM(n % 3), COUNT(*) FROM generate_series(1,200) s(n)",
        "SELECT n % 3, SUM(n) FROM generate_series(1,200) s(n) GROUP BY n % 3 ORDER BY 1",
        "SELECT COUNT(*), MIN(d) FROM generate_series('2025-01-31','2029-01-31',INTERVAL '1' MONTH) s(d)",
    ] {
        let explain = rows(&engine, &format!("EXPLAIN ANALYZE FORMAT=TREE {sql}"));
        assert!(
            !format!("{explain:?}").contains("aggregate_mode=exact_series"),
            "{sql}: {explain:?}"
        );
        assert_eq!(
            rows(&engine, sql),
            with_vec_mode(VecMode::Off, || rows(&engine, sql)),
            "{sql}"
        );
    }
}

#[test]
fn exact_series_prepared_sum_rebinds_having() {
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();
    engine
        .execute_with_session(
            &mut session,
            "PREPARE s FROM 'SELECT SUM(n) AS total FROM generate_series(1,100) g(n) HAVING total > ?'",
        )
        .unwrap();
    for (bound, expected) in [(100, Some("5050")), (5050, None)] {
        engine
            .execute_with_session(&mut session, &format!("SET @bound = {bound}"))
            .unwrap();
        let QueryResponse::ResultSet(result) = engine
            .execute_with_session(&mut session, "EXECUTE s USING @bound")
            .unwrap()
        else {
            panic!("expected result set for bound {bound}");
        };
        assert_eq!(
            result
                .rows
                .first()
                .map(|row| row[0].to_display_string())
                .as_deref(),
            expected
        );
    }
}

#[test]
fn integer_series_batches_preserve_endpoints_and_ordinals() {
    use crate::engine::executor::vec::DEFAULT_BATCH_ROWS;
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_test_engine(dir.path());
    let batch = DEFAULT_BATCH_ROWS as i64;
    let last = (batch * 3 + 7) / 3 + 1;
    for (start, stop, step) in [
        (i64::MAX - (batch * 3 + 7), i64::MAX, 3),
        (i64::MIN + (batch * 3 + 7), i64::MIN, -3),
    ] {
        let sql = format!(
            "SELECT n,p FROM generate_series({start},{stop},{step}) WITH ORDINALITY s(n,p) \
             WHERE p IN ({batch},{batch}+1,{last},{last}+1) ORDER BY p"
        );
        let expected: Vec<_> = [batch, batch + 1, last]
            .into_iter()
            .map(|p| vec![Value::Int(start + (p - 1) * step), Value::Int(p)])
            .collect();
        assert_eq!(rows(&engine, &sql), expected, "{sql}");
    }
}

#[test]
fn vectorized_grouped_series_matches_legacy() {
    use crate::engine::executor::vec::config::{with_vec_mode, VecMode};
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    // GROUP BY a simple column engages the vec hash-agg native I64 leaf
    // (`try_build_generate_series_batch` → ColumnVector::I64 direct).
    let sql = "SELECT n, COUNT(*) FROM generate_series(1, 5000) AS t(n) \
               GROUP BY n ORDER BY n LIMIT 5";
    let vec = with_vec_mode(VecMode::On, || rows(&engine, sql));
    let legacy = with_vec_mode(VecMode::Off, || rows(&engine, sql));
    assert_eq!(vec, legacy);
    assert_eq!(vec[0][0], Value::Int(1));
}

#[test]
fn vectorized_filtered_series_stays_in_the_batch_pipeline() {
    use crate::engine::executor::vec::config::{with_vec_mode, VecMode};
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    let sql = "SELECT n, COUNT(*) FROM generate_series(1, 5000) AS t(n) \
               WHERE n % 7 = 0 GROUP BY n ORDER BY n LIMIT 5";
    let vec = with_vec_mode(VecMode::On, || rows(&engine, sql));
    let legacy = with_vec_mode(VecMode::Off, || rows(&engine, sql));
    assert_eq!(vec, legacy);
    assert_eq!(
        vec.first().and_then(|row| row.first()),
        Some(&Value::Int(7))
    );

    let explain = with_vec_mode(VecMode::On, || {
        rows(&engine, &format!("EXPLAIN ANALYZE FORMAT=TREE {sql}"))
    })
    .into_iter()
    .flatten()
    .filter_map(|value| crate::types::value_str(&value).map(str::to_owned))
    .collect::<Vec<_>>()
    .join("\n");
    assert!(
        explain.contains("execution_mode=vector"),
        "filtered series unexpectedly left the batch pipeline:\n{explain}"
    );
}

#[test]
fn series_scalar_argument_subqueries() {
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_test_engine(dir.path());
    engine
        .execute("CREATE TABLE series_bounds(lo INT, hi INT, stride INT)")
        .unwrap();
    engine
        .execute("INSERT INTO series_bounds VALUES (1,5,2)")
        .unwrap();
    for sql in [
        "SELECT * FROM generate_series(1,(SELECT 2 FROM series_bounds))",
        "SELECT * FROM generate_series((SELECT 1),2)",
        "SELECT * FROM generate_series(1,2,(SELECT 1))",
        "SELECT * FROM generate_series(1,1+(SELECT MIN(lo) FROM series_bounds))",
    ] {
        assert_eq!(rows(&engine, sql), ints(&[1, 2]), "{sql}");
    }
    assert_eq!(rows(&engine, "SELECT * FROM generate_series((SELECT lo FROM series_bounds),(SELECT hi FROM series_bounds),(SELECT stride FROM series_bounds))"), ints(&[1,3,5]));
    for sql in [
        "SELECT * FROM generate_series(1,(SELECT hi FROM series_bounds WHERE 1=0))",
        "SELECT * FROM generate_series(1,(SELECT NULL))",
    ] {
        assert!(rows(&engine, sql).is_empty(), "{sql}");
    }
    let err = engine
        .execute("SELECT * FROM generate_series(1,(SELECT lo,hi FROM series_bounds))")
        .unwrap_err();
    assert_eq!(err.code(), 1241);
    engine
        .execute("INSERT INTO series_bounds VALUES (2,6,1)")
        .unwrap();
    let err = engine
        .execute("SELECT * FROM generate_series(1,(SELECT 2 FROM series_bounds))")
        .unwrap_err();
    assert_eq!(err.code(), 1242);
}

#[test]
fn series_lateral_argument_expressions() {
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_test_engine(dir.path());
    engine
        .execute("CREATE TABLE series_outer(id INT, hi INT)")
        .unwrap();
    engine
        .execute("INSERT INTO series_outer VALUES (1,2),(2,0),(3,NULL)")
        .unwrap();
    let expected = vec![
        vec![Value::Int(1), Value::Int(1), Value::Int(1)],
        vec![Value::Int(1), Value::Int(2), Value::Int(2)],
        vec![Value::Int(2), Value::Null, Value::Null],
        vec![Value::Int(3), Value::Null, Value::Null],
    ];
    assert_eq!(rows(&engine,"SELECT t.id,g.n,g.ord FROM series_outer t LEFT JOIN generate_series(1,t.hi) WITH ORDINALITY g(n,ord) ON TRUE ORDER BY t.id,g.n"),expected);
    for sql in [
        "SELECT t.id,g.n FROM series_outer t CROSS JOIN generate_series(1,t.hi) g(n) ORDER BY t.id,g.n",
        "SELECT t.id,g.n FROM series_outer t, generate_series(1,(SELECT t.hi)) g(n) ORDER BY t.id,g.n",
        "SELECT t.id,g.n FROM series_outer t CROSS JOIN LATERAL generate_series(1,t.hi) g(n) ORDER BY t.id,g.n",
    ] {
        assert_eq!(rows(&engine,sql),vec![vec![Value::Int(1),Value::Int(1)],vec![Value::Int(1),Value::Int(2)]],"{sql}");
    }
}

#[test]
fn series_dynamic_types_and_temporal_intervals() {
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_test_engine(dir.path());
    for mode in [
        crate::engine::executor::vec::config::VecMode::Off,
        crate::engine::executor::vec::config::VecMode::On,
    ] {
        crate::engine::executor::vec::config::with_vec_mode(mode, || {
            let QueryResponse::ResultSet(result) = engine
                .execute("SELECT * FROM generate_series((SELECT 1.0),(SELECT 2.0),(SELECT 0.5))")
                .unwrap()
            else {
                panic!()
            };
            assert!(matches!(
                result.columns[0].column_type,
                ColumnType::Decimal { scale: 1, .. }
            ));
            assert_eq!(
                result
                    .rows
                    .iter()
                    .map(|r| r[0].to_display_string())
                    .collect::<Vec<_>>(),
                ["1.0", "1.5", "2.0"]
            );
            assert_eq!(rows(&engine,"SELECT COUNT(*) FROM generate_series((SELECT '2026-01-01'),(SELECT '2026-01-03'),INTERVAL (SELECT 1) DAY)"),ints(&[3]));
            assert!(rows(&engine,"SELECT * FROM generate_series('2026-01-01','2026-01-03',INTERVAL (SELECT NULL) DAY)").is_empty());
        });
    }
    engine
        .execute("CREATE TABLE wide_series(v DECIMAL(38,0))")
        .unwrap();
    engine
        .execute("INSERT INTO wide_series VALUES (10000000000000000000)")
        .unwrap();
    let result=rows(&engine,"SELECT n FROM generate_series((SELECT v FROM wide_series),(SELECT v+1 FROM wide_series)) g(n)");
    assert_eq!(
        result
            .iter()
            .map(|r| r[0].to_display_string())
            .collect::<Vec<_>>(),
        ["10000000000000000000", "10000000000000000001"]
    );
}

#[test]
fn series_lateral_scope_chaining_and_empty_inputs() {
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_test_engine(dir.path());
    assert_eq!(rows(&engine,"SELECT b.n FROM generate_series(1,2) a(n),generate_series(a.n,a.n+1) b(n) ORDER BY a.n,b.n"),ints(&[1,2,2,3]));
    assert_eq!(rows(&engine,"SELECT g.n FROM (SELECT 2 AS generate_series) t,generate_series(1,generate_series) g(n) ORDER BY g.n"),ints(&[1,2]));
    assert_eq!(rows(&engine,"SELECT g.ord FROM (SELECT 2 AS hi) t CROSS JOIN LATERAL generate_series(1,t.hi) WITH ORDINALITY g(n,ord) ORDER BY g.ord"),ints(&[1,2]));
    engine
        .execute("CREATE TABLE empty_series_left(v DECIMAL(8,2))")
        .unwrap();
    let QueryResponse::ResultSet(result)=engine.execute("SELECT g.n FROM empty_series_left t CROSS JOIN generate_series(t.v,(SELECT n FROM generate_series(1,2) x(n)),0.5) g(n)").unwrap() else {panic!()};
    assert!(result.rows.is_empty());
    assert!(matches!(
        result.columns[0].column_type,
        ColumnType::Decimal { scale: 2, .. }
    ));
    for sql in [
        "SELECT * FROM generate_series(1,g.n) g(n)",
        "SELECT * FROM generate_series(1,t.hi) g(n), (SELECT 2 AS hi) t",
        "SELECT * FROM (SELECT 2 AS hi) t RIGHT JOIN generate_series(1,t.hi) g(n) ON TRUE",
        "SELECT * FROM (SELECT 2 AS hi) t FULL JOIN generate_series(1,t.hi) g(n) ON TRUE",
    ] {
        assert!(engine.execute(sql).is_err(), "{sql}");
    }
}

#[test]
fn series_arguments_rebind_prepared_and_transaction_views() {
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_test_engine(dir.path());
    engine
        .execute("CREATE TABLE runtime_bounds(v INT)")
        .unwrap();
    engine
        .execute("INSERT INTO runtime_bounds VALUES (2)")
        .unwrap();
    let mut session = SessionContext::default();
    engine.execute_with_session(&mut session,"PREPARE series_p FROM 'SELECT COUNT(*) FROM generate_series(1,(SELECT MAX(v) FROM runtime_bounds)+?) g(n)'").unwrap();
    for (bound, hi, expected) in [(0, 2, 2), (1, 3, 4), (0, 1, 1)] {
        engine
            .execute_with_session(&mut session, &format!("UPDATE runtime_bounds SET v={hi}"))
            .unwrap();
        engine
            .execute_with_session(&mut session, &format!("SET @series_p={bound}"))
            .unwrap();
        let QueryResponse::ResultSet(result) = engine
            .execute_with_session(&mut session, "EXECUTE series_p USING @series_p")
            .unwrap()
        else {
            panic!()
        };
        assert_eq!(result.rows, ints(&[expected]));
    }
    engine.execute_with_session(&mut session, "BEGIN").unwrap();
    engine
        .execute_with_session(&mut session, "UPDATE runtime_bounds SET v=5")
        .unwrap();
    let QueryResponse::ResultSet(result) = engine
        .execute_with_session(
            &mut session,
            "SELECT COUNT(*) FROM generate_series(1,(SELECT MAX(v) FROM runtime_bounds))",
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(result.rows, ints(&[5]));
    engine
        .execute_with_session(&mut session, "ROLLBACK")
        .unwrap();
    assert_eq!(
        rows(
            &engine,
            "SELECT COUNT(*) FROM generate_series(1,(SELECT MAX(v) FROM runtime_bounds))"
        ),
        ints(&[1])
    );
    engine.execute("CREATE VIEW runtime_series_view AS SELECT n FROM generate_series(1,(SELECT MAX(v) FROM runtime_bounds)) g(n)").unwrap();
    engine.execute("UPDATE runtime_bounds SET v=3").unwrap();
    assert_eq!(
        rows(&engine, "SELECT * FROM runtime_series_view ORDER BY n"),
        ints(&[1, 2, 3])
    );
    assert_eq!(rows(&engine,"WITH bounds AS (SELECT MAX(v) AS hi FROM runtime_bounds) SELECT n FROM generate_series(1,(SELECT hi FROM bounds)) g(n) ORDER BY n"),ints(&[1,2,3]));
    engine.execute("CREATE TABLE series_insert(n INT)").unwrap();
    engine.execute("INSERT INTO series_insert SELECT n FROM generate_series(1,(SELECT MAX(v) FROM runtime_bounds)) g(n)").unwrap();
    assert_eq!(
        rows(&engine, "SELECT * FROM series_insert ORDER BY n"),
        ints(&[1, 2, 3])
    );
}

#[test]
fn series_subqueries_are_not_run_during_description() {
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();
    engine
        .execute_with_session(&mut session, "SET @series_eval=0")
        .unwrap();
    engine.execute_with_session(&mut session,"PREPARE series_once FROM 'SELECT COUNT(*) FROM generate_series(1,(SELECT @series_eval:=@series_eval+1))'").unwrap();
    let QueryResponse::ResultSet(result) = engine
        .execute_with_session(&mut session, "SELECT @series_eval")
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(result.rows, ints(&[0]));
    for format in ["TREE", "JSON"] {
        engine.execute_with_session(&mut session, &format!("EXPLAIN FORMAT={format} SELECT * FROM generate_series(1,(SELECT @series_eval:=@series_eval+1))")).unwrap();
    }
    let QueryResponse::ResultSet(result) = engine
        .execute_with_session(&mut session, "SELECT @series_eval")
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(result.rows, ints(&[0]));
    for expected in [1, 2] {
        let QueryResponse::ResultSet(result) = engine
            .execute_with_session(&mut session, "EXECUTE series_once")
            .unwrap()
        else {
            panic!()
        };
        assert_eq!(result.rows, ints(&[expected]));
    }
}

#[test]
fn series_lateral_independent_sql_is_evaluated_once() {
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_test_engine(dir.path());
    engine
        .execute("CREATE TABLE series_once_left(v INT)")
        .unwrap();
    engine
        .execute("INSERT INTO series_once_left VALUES (2),(3)")
        .unwrap();
    let mut session = SessionContext::default();
    engine
        .execute_with_session(&mut session, "SET @series_counter=0")
        .unwrap();
    let QueryResponse::ResultSet(result)=engine.execute_with_session(&mut session,"SELECT SUM(g.n) FROM series_once_left t CROSS JOIN generate_series(1,t.v+(SELECT @series_counter:=@series_counter+1)) g(n)").unwrap() else {panic!()};
    assert_eq!(result.rows[0][0].to_display_string(), "16");
    let QueryResponse::ResultSet(result) = engine
        .execute_with_session(&mut session, "SELECT @series_counter")
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(result.rows, ints(&[1]));
}

#[test]
fn series_lateral_materialization_obeys_and_releases_budget() {
    use crate::engine::executor::mem_budget::{with_query_budget, MemBudget};
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_test_engine(dir.path());
    engine
        .execute("CREATE TABLE series_budget_left(v INT)")
        .unwrap();
    engine
        .execute("INSERT INTO series_budget_left VALUES (100000)")
        .unwrap();
    let budget = Arc::new(MemBudget::new(128 * 1024));
    let error = with_query_budget(Arc::clone(&budget), || {
        engine
            .execute("SELECT g.n FROM series_budget_left t CROSS JOIN generate_series(1,t.v) g(n)")
    })
    .unwrap_err();
    assert_eq!(error.code(), 1037, "{error}");
    assert_eq!(
        budget.used(),
        0,
        "failed lateral series must release its work area"
    );
    assert_eq!(rows(&engine,"SELECT COUNT(*) FROM series_budget_left t CROSS JOIN generate_series(1,LEAST(t.v,3)) g(n)"),ints(&[3]));
}

#[test]
fn series_argument_repeatable_read_and_cancel() {
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_test_engine(dir.path());
    engine
        .execute("CREATE TABLE series_snapshot(v INT)")
        .unwrap();
    engine
        .execute("INSERT INTO series_snapshot VALUES (2)")
        .unwrap();
    let mut reader = SessionContext::default();
    engine
        .execute_with_session(
            &mut reader,
            "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ",
        )
        .unwrap();
    engine.execute_with_session(&mut reader, "BEGIN").unwrap();
    let sql = "SELECT COUNT(*) FROM generate_series(1,(SELECT MAX(v) FROM series_snapshot))";
    for phase in 0..2 {
        let QueryResponse::ResultSet(result) =
            engine.execute_with_session(&mut reader, sql).unwrap()
        else {
            panic!()
        };
        assert_eq!(result.rows, ints(&[2]), "phase {phase}");
        if phase == 0 {
            engine.execute("UPDATE series_snapshot SET v=4").unwrap();
        }
    }
    engine.execute_with_session(&mut reader, "COMMIT").unwrap();
    assert_eq!(rows(&engine, sql), ints(&[4]));
    engine
        .execute_with_session(&mut reader, "SET max_execution_time=20")
        .unwrap();
    let error = engine
        .execute_with_session(
            &mut reader,
            "SELECT * FROM generate_series(1,(SELECT 2+SLEEP(0.2)))",
        )
        .and_then(QueryResponse::materialize)
        .unwrap_err();
    assert_eq!(error.code(), 3024, "{error}");
    engine
        .execute_with_session(&mut reader, "SET max_execution_time=0")
        .unwrap();
    let QueryResponse::ResultSet(result) = engine.execute_with_session(&mut reader, sql).unwrap()
    else {
        panic!()
    };
    assert_eq!(result.rows, ints(&[4]));
}

#[test]
fn series_user_variable_domains_rebind_in_cached_joins() {
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_test_engine(dir.path());
    engine
        .execute("CREATE TABLE series_anchor(id INT)")
        .unwrap();
    engine
        .execute("INSERT INTO series_anchor VALUES (1)")
        .unwrap();
    let mut session = SessionContext::default();
    let sql="SELECT g.n FROM series_anchor a CROSS JOIN generate_series(@series_start,2,0.5) g(n) ORDER BY g.n";
    for (start, expected) in [
        ("1.0", vec!["1.0", "1.5", "2.0"]),
        ("1.25", vec!["1.25", "1.75"]),
    ] {
        engine
            .execute_with_session(&mut session, &format!("SET @series_start={start}"))
            .unwrap();
        let QueryResponse::ResultSet(result) =
            engine.execute_with_session(&mut session, sql).unwrap()
        else {
            panic!()
        };
        assert_eq!(
            result
                .rows
                .iter()
                .map(|row| row[0].to_display_string())
                .collect::<Vec<_>>(),
            expected
        );
    }
}

#[test]
fn series_prepared_decimal_scale_invalidates_cached_join_metadata() {
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_test_engine(dir.path());
    engine
        .execute("CREATE TABLE series_scale_anchor(id INT)")
        .unwrap();
    engine
        .execute("INSERT INTO series_scale_anchor VALUES (1)")
        .unwrap();
    let mut session = SessionContext::default();
    engine.execute_with_session(&mut session,"PREPARE series_scale FROM 'SELECT g.n,g.n+0.01 FROM series_scale_anchor a CROSS JOIN generate_series(?,2,0.5) g(n) ORDER BY g.n'").unwrap();
    for (start, scale, expected) in [
        (
            "1.0",
            1,
            vec![
                vec!["1.0", "1.01"],
                vec!["1.5", "1.51"],
                vec!["2.0", "2.01"],
            ],
        ),
        ("1.25", 2, vec![vec!["1.25", "1.26"], vec!["1.75", "1.76"]]),
        (
            "1.125",
            3,
            vec![vec!["1.125", "1.135"], vec!["1.625", "1.635"]],
        ),
    ] {
        engine
            .execute_with_session(&mut session, &format!("SET @series_scale={start}"))
            .unwrap();
        let QueryResponse::ResultSet(result) = engine
            .execute_with_session(&mut session, "EXECUTE series_scale USING @series_scale")
            .unwrap()
        else {
            panic!()
        };
        assert!(
            matches!(result.columns[0].column_type,ColumnType::Decimal {scale:s,..} if s==scale),
            "{start}: {:?}",
            result
                .columns
                .iter()
                .map(|column| column.column_type)
                .collect::<Vec<_>>()
        );
        assert!(
            matches!(result.columns[1].column_type,ColumnType::Decimal {scale:s,..} if s==scale.max(2))
        );
        assert_eq!(
            result
                .rows
                .iter()
                .map(|row| row
                    .iter()
                    .map(|value| value.to_display_string())
                    .collect::<Vec<_>>())
                .collect::<Vec<_>>(),
            expected
        );
    }
}

#[test]
fn series_lateral_explain_reports_its_execution_boundary() {
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_test_engine(dir.path());
    engine
        .execute("CREATE TABLE series_explain_left(v INT)")
        .unwrap();
    for prefix in [
        "EXPLAIN",
        "EXPLAIN FORMAT=TREE",
        "EXPLAIN FORMAT=JSON",
        "EXPLAIN ANALYZE",
    ] {
        let error=engine.execute(&format!("{prefix} SELECT g.n FROM series_explain_left t CROSS JOIN generate_series(1,t.v) g(n)")).unwrap_err();
        assert_eq!(error.code(), 1235, "{prefix}: {error}");
        assert!(
            error.to_string().contains("lateral generate_series"),
            "{error}"
        );
    }
}

#[test]
fn series_exact_extreme_coefficients_emit_the_last_value_once() {
    use crate::engine::executor::vec::config::{with_vec_mode, VecMode};
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_test_engine(dir.path());
    let high = "170141183460469231731687303715884105727";
    let before_high = "170141183460469231731687303715884105726";
    let low = "-170141183460469231731687303715884105728";
    let before_low = "-170141183460469231731687303715884105727";
    for mode in [VecMode::Off, VecMode::On] {
        with_vec_mode(mode, || {
            for (start, stop, step, expected) in [
                (before_high, high, 1, vec![before_high, high]),
                (before_high, high, 2, vec![before_high]),
                (before_low, low, -1, vec![before_low, low]),
                (before_low, low, -2, vec![before_low]),
            ] {
                for deferred in [false, true] {
                    let bound = |value: &str| {
                        if deferred {
                            format!("(SELECT CAST({value} AS DECIMAL(65,0)))")
                        } else {
                            format!("CAST({value} AS DECIMAL(65,0))")
                        }
                    };
                    // Consume real rows, not the arithmetic-progression aggregate
                    // summary. LIMIT bounds the old duplicate-tail regression.
                    let sql = format!(
                        "SELECT n FROM generate_series({},{},{step}) g(n) LIMIT 4",
                        bound(start),
                        bound(stop)
                    );
                    let actual = rows(&engine, &sql)
                        .iter()
                        .map(|row| row[0].to_display_string())
                        .collect::<Vec<_>>();
                    assert_eq!(actual, expected, "{mode:?}: {sql}");
                }
            }
        });
    }
}
