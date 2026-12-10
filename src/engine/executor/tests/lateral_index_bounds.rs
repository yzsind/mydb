//! Correlated typed constants must retain both SQL semantics and bounded index access.
use super::support::{execute_materialized, query_rows};
use super::*;
use crate::parser::{parse_statement, Expr, Statement};
use crate::planner::{plan_select, walk_plan, PhysicalPlan};

fn fixture() -> (tempfile::TempDir, StorageQueryEngine) {
    let root = crate::util::file::test_temp_dir().join("lateral-index-bounds");
    std::fs::create_dir_all(&root).unwrap();
    let dir = tempfile::tempdir_in(&root).unwrap();
    let engine = open_test_engine(dir.path());
    (dir, engine)
}

fn bounded_query(engine: &StorageQueryEngine, sql: &str) -> Vec<Vec<Value>> {
    bounded_query_at_zone(engine, sql, "+00:00")
}

fn bounded_query_at_zone(engine: &StorageQueryEngine, sql: &str, zone: &str) -> Vec<Vec<Value>> {
    use crate::engine::status_counters::{SessionCounter, SessionStatus};
    let status = SessionStatus::new_untracked();
    let mut session = SessionContext {
        status: Some(status.clone()),
        ..Default::default()
    };
    execute_materialized(engine, &mut session, &format!("SET time_zone='{zone}'")).unwrap();
    status.reset();
    let result = execute_materialized(engine, &mut session, sql).unwrap();
    let snapshot = status.snapshot();
    let sequential = snapshot.value(SessionCounter::HandlerReadRndNext);
    let total = snapshot.value(SessionCounter::RowsRead);
    // Include outer input reads, but reject both heap scans and an unbounded
    // index walk. Each fixture has over 500 history rows for the first key.
    assert!(
        sequential <= 8,
        "sequential={sequential}, total={total}: {sql}"
    );
    assert!((2..=64).contains(&total), "total={total}: {sql}");
    super::support::result_rows(result)
}

fn typed_outer_value(engine: &StorageQueryEngine, id: i32) -> Expr {
    let mut session = SessionContext::default();
    execute_materialized(engine, &mut session, "SET time_zone='+00:00'").unwrap();
    let QueryResponse::ResultSet(rs) = execute_materialized(
        engine,
        &mut session,
        &format!("SELECT k FROM outer_keys WHERE id={id}"),
    )
    .unwrap() else {
        panic!("expected outer value");
    };
    crate::engine::expr_type::typed_constant(
        Expr::BoundValue(rs.rows[0][0].clone()),
        rs.columns[0].column_type,
        &rs.columns[0].source,
    )
}

fn bound_plan(engine: &StorageQueryEngine, binding: &Expr, predicate: &str) -> PhysicalPlan {
    let Statement::Select(mut select) = parse_statement(&format!(
        "SELECT id FROM history WHERE {predicate} AND kind='status' \
         ORDER BY collected_at DESC,id DESC LIMIT 1"
    ))
    .unwrap() else {
        panic!("expected select");
    };
    struct Bind<'a>(&'a Expr);
    impl crate::parser::visit::AstVisitorMut for Bind<'_> {
        fn enter_expr(&mut self, expr: &mut Expr) {
            if matches!(expr, Expr::Placeholder(_)) {
                *expr = self.0.clone();
            }
        }
    }
    crate::parser::visit::visit_select_mut(&mut Bind(binding), &mut select);
    let mut session = SessionContext::default();
    execute_materialized(engine, &mut session, "SET time_zone='+00:00'").unwrap();
    crate::engine::expr::with_session_expr_info(&session, || {
        plan_select(engine.db_for_tests(), &select)
    })
    .unwrap()
    .physical
}

fn assert_ordered_prefix(plan: &PhysicalPlan, context: &str) {
    let mut bounded = false;
    let mut sorted = false;
    walk_plan(plan, &mut |node| match node {
        PhysicalPlan::IndexRangeScan {
            index,
            low: Some(low),
            high: Some(high),
            reverse,
            ..
        }
        | PhysicalPlan::IndexFastScan {
            index,
            low: Some(low),
            high: Some(high),
            reverse,
            ..
        } if index.name == "latest" => {
            assert!(*reverse, "{context}: {plan:?}");
            assert!(
                low.key.0.len() >= 2 && high.key.0.len() >= 2,
                "{context}: {plan:?}"
            );
            assert_eq!(low.key.0[..2], high.key.0[..2], "{context}");
            bounded = true;
        }
        PhysicalPlan::Sort { .. }
        | PhysicalPlan::TopK { .. }
        | PhysicalPlan::ParallelSort { .. }
        | PhysicalPlan::ParallelTopK { .. } => sorted = true,
        _ => {}
    });
    assert!(
        bounded && !sorted,
        "expected bounded ordered latest index: {context}: {plan:?}"
    );
}

#[test]
fn lateral_typed_constants_keep_top1_index_bounds_across_scalar_types() {
    for (ty, low, high, missing) in [
        ("TINYINT", "-128", "127", "0"),
        ("SMALLINT", "-32768", "32767", "0"),
        ("MEDIUMINT", "-8388608", "8388607", "0"),
        ("INT", "-2147483648", "2147483647", "0"),
        ("BIGINT", "-9223372036854775808", "9223372036854775807", "0"),
        ("TINYINT UNSIGNED", "0", "255", "1"),
        ("SMALLINT UNSIGNED", "0", "65535", "1"),
        ("MEDIUMINT UNSIGNED", "0", "16777215", "1"),
        ("INT UNSIGNED", "0", "4294967295", "1"),
        (
            "BIGINT UNSIGNED",
            "9223372036854775808",
            "18446744073709551615",
            "9007199254740993",
        ),
        (
            "DECIMAL(30,2)",
            "-9007199254740993.25",
            "9007199254740993.25",
            "0",
        ),
        (
            "DECIMAL(65,2)",
            "-1000000000000000000000000000000000000000000000000000000000000.25",
            "1000000000000000000000000000000000000000000000000000000000000.25",
            "0",
        ),
        ("FLOAT", "-1.5", "1.5", "0"),
        ("DOUBLE", "-1.25", "1.25", "0"),
        ("DOUBLE", "-0.0", "1.25", "2.5"),
        ("FLOAT", "0.0", "1.5", "2.5"),
        (
            "TIME(6)",
            "'-12:34:56.123456'",
            "'12:34:56.123456'",
            "'00:00:00'",
        ),
        ("DATE", "'1000-01-01'", "'9999-12-31'", "'2026-01-01'"),
        ("TIME(6)", "'-838:59:59'", "'838:59:59'", "'00:00:00'"),
        (
            "DATETIME(6)",
            "'1000-01-01 00:00:00.000001'",
            "'9999-12-31 23:59:59.999999'",
            "'2026-01-01'",
        ),
        (
            "TIMESTAMP(6)",
            "'2000-01-01 00:00:00.000001'",
            "'2030-01-01 00:00:00.999999'",
            "'2026-01-01'",
        ),
        ("YEAR", "1901", "2155", "2026"),
    ] {
        let (_dir, e) = fixture();
        e.execute(&format!(
            "CREATE TABLE outer_keys(id INT PRIMARY KEY,k {ty})"
        ))
        .unwrap();
        e.execute(&format!("CREATE TABLE history(id INT PRIMARY KEY,k {ty},kind VARCHAR(12),collected_at DATETIME(6),payload JSON,KEY latest(k,kind,collected_at DESC,id DESC))")).unwrap();
        e.execute(&format!(
            "INSERT INTO outer_keys VALUES(1,{low}),(2,{high}),(3,NULL),(4,{missing})"
        ))
        .unwrap();
        e.execute(&format!(
            "INSERT INTO history VALUES \
            (1,{low},'status','2026-01-01',JSON_OBJECT('v',1)),\
            (2,{low},'status','2026-01-02',JSON_OBJECT('v',2)),\
            (3,{low},'status','2026-01-02',JSON_OBJECT('v',3)),\
            (4,{high},'status','2026-01-02',JSON_OBJECT('v',4)),\
            (5,NULL,'status','2026-01-03',JSON_OBJECT('v',5)),\
            (6,{low},'other','2026-01-03',JSON_OBJECT('v',6))"
        ))
        .unwrap();
        e.execute(&format!("INSERT INTO history SELECT n+10,{low},'status','2000-01-01',JSON_OBJECT('v',n) FROM generate_series(1,512) g(n)")).unwrap();
        e.execute("ANALYZE TABLE history").unwrap();
        for predicate in ["k=?", "?=k"] {
            assert_ordered_prefix(&bound_plan(&e, &typed_outer_value(&e, 1), predicate), ty);
        }
        let query = "SELECT o.id,x.id,JSON_EXTRACT(x.payload,'$.v') \
            FROM (SELECT id,k FROM outer_keys WHERE id<=2) o \
            JOIN LATERAL(SELECT h.id,h.payload FROM history h \
            WHERE h.k=o.k AND h.kind='status' \
            ORDER BY h.collected_at DESC,h.id DESC LIMIT 1) x ON true ORDER BY o.id";
        assert_eq!(
            bounded_query(&e, query),
            vec![
                vec![
                    Value::Int(1),
                    Value::Int(3),
                    Value::Json(crate::engine::json::parse_text_opt("3").unwrap())
                ],
                vec![
                    Value::Int(2),
                    Value::Int(4),
                    Value::Json(crate::engine::json::parse_text_opt("4").unwrap())
                ],
            ],
            "{ty}"
        );
        let left = "SELECT o.id,x.id FROM outer_keys o LEFT JOIN LATERAL(\
            SELECT h.id FROM history h WHERE h.k=o.k AND h.kind='status' \
            ORDER BY h.collected_at DESC,h.id DESC LIMIT 1) x ON true ORDER BY o.id";
        let expected = vec![
            vec![Value::Int(1), Value::Int(3)],
            vec![Value::Int(2), Value::Int(4)],
            vec![Value::Int(3), Value::Null],
            vec![Value::Int(4), Value::Null],
        ];
        assert_eq!(query_rows(&e, left), expected, "{ty}");
        let null_safe = left.replace("h.k=o.k", "h.k<=>o.k");
        let mut null_safe_expected = expected.clone();
        null_safe_expected[2][1] = Value::Int(5);
        assert_eq!(
            query_rows(&e, &null_safe),
            null_safe_expected,
            "NULL-safe: {ty}"
        );
        assert_eq!(
            query_rows(&e, left),
            query_rows(
                &e,
                &left.replace("history h", "history h IGNORE INDEX(latest)")
            ),
            "scan oracle: {ty}"
        );
    }
}

#[test]
fn lateral_typed_constants_preserve_lossy_numeric_comparison_domains() {
    for (outer_type, inner_type, outer_value, inner_values) in [
        (
            "DOUBLE",
            "BIGINT",
            "9007199254740992",
            "9007199254740992,9007199254740993",
        ),
        (
            "DOUBLE",
            "DECIMAL(30,0)",
            "9007199254740992",
            "9007199254740992,9007199254740993",
        ),
        ("DECIMAL(10,2)", "INT", "1.25", "1,2"),
        ("BIGINT", "BIGINT UNSIGNED", "-1", "0,18446744073709551615"),
        (
            "BIGINT UNSIGNED",
            "BIGINT",
            "18446744073709551615",
            "-1,9223372036854775807",
        ),
        ("DOUBLE", "DOUBLE", "0", "-0.0,0.0"),
        ("INT", "DOUBLE", "0", "CAST('-0.0' AS DOUBLE),0.0"),
        (
            "DECIMAL(10,2)",
            "DOUBLE",
            "0.00",
            "CAST('-0.0' AS DOUBLE),0.0",
        ),
        (
            "DOUBLE",
            "FLOAT",
            "1.00000001",
            "1.0,1.00000011920928955078125",
        ),
    ] {
        let (_dir, e) = fixture();
        e.execute(&format!(
            "CREATE TABLE outer_keys(id INT PRIMARY KEY,k {outer_type})"
        ))
        .unwrap();
        e.execute(&format!("CREATE TABLE history(id INT PRIMARY KEY,k {inner_type},kind VARCHAR(12),collected_at DATETIME,KEY latest(k,kind,collected_at,id))")).unwrap();
        e.execute(&format!(
            "INSERT INTO outer_keys VALUES(1,{outer_value}),(2,NULL)"
        ))
        .unwrap();
        for (i, value) in inner_values.split(',').enumerate() {
            e.execute(&format!(
                "INSERT INTO history VALUES({},{value},'status','2026-01-01')",
                i + 1
            ))
            .unwrap();
        }
        for op in ["=", "<", "<=", ">", ">="] {
            let q=format!("SELECT o.id,x.id FROM outer_keys o LEFT JOIN LATERAL(SELECT h.id FROM history h FORCE INDEX(latest) WHERE h.k{op}o.k AND h.kind='status' ORDER BY h.collected_at DESC,h.id DESC LIMIT 1) x ON true ORDER BY o.id");
            assert_eq!(
                query_rows(&e, &q),
                query_rows(
                    &e,
                    &q.replace("FORCE INDEX(latest)", "IGNORE INDEX(latest)")
                ),
                "{outer_type} -> {inner_type}: {q}"
            );
        }
    }
}

#[test]
fn lateral_typed_constants_preserve_string_collations_and_nulls() {
    for (outer_collation, inner_collation) in [
        ("utf8mb4_0900_ai_ci", "utf8mb4_0900_ai_ci"),
        ("utf8mb4_0900_bin", "utf8mb4_0900_ai_ci"),
        ("utf8mb4_0900_ai_ci", "utf8mb4_0900_bin"),
        ("utf8mb4_bin", "utf8mb4_bin"),
    ] {
        let (_dir, e) = fixture();
        e.execute(&format!(
            "CREATE TABLE outer_keys(id INT PRIMARY KEY,k VARCHAR(20) COLLATE {outer_collation})"
        ))
        .unwrap();
        e.execute(&format!("CREATE TABLE history(id INT PRIMARY KEY,k VARCHAR(20) COLLATE {inner_collation},kind VARCHAR(12),collected_at DATETIME,KEY latest(k,kind,collected_at,id))")).unwrap();
        e.execute("INSERT INTO outer_keys VALUES(1,'A'),(2,'a '),(3,NULL),(4,'missing')")
            .unwrap();
        e.execute("INSERT INTO history VALUES(1,'A','status','2026-01-01'),(2,'á','status','2026-01-02'),(3,'a ','status','2026-01-03'),(4,NULL,'status','2026-01-04')").unwrap();
        let q="SELECT o.id,x.id FROM outer_keys o LEFT JOIN LATERAL(SELECT h.id FROM history h FORCE INDEX(latest) WHERE h.k=o.k AND h.kind='status' ORDER BY h.collected_at DESC,h.id DESC LIMIT 1) x ON true ORDER BY o.id";
        let result = query_rows(&e, q);
        assert_eq!(
            result,
            query_rows(
                &e,
                &q.replace("FORCE INDEX(latest)", "IGNORE INDEX(latest)")
            ),
            "{outer_collation} -> {inner_collation}"
        );
        assert_eq!(result[2], vec![Value::Int(3), Value::Null]);
        assert_eq!(result[3], vec![Value::Int(4), Value::Null]);
    }
}

#[test]
fn lateral_typed_constants_reject_invalid_descriptors() {
    let (_dir, e) = fixture();
    e.execute("CREATE TABLE t(k INT PRIMARY KEY)").unwrap();
    e.execute("INSERT INTO t VALUES(1)").unwrap();
    for domain in ["not-json", "[]", "[\"Long\"]"] {
        let q = format!("SELECT k FROM t WHERE k=__TYPED_CONST(1,'{domain}')");
        assert_eq!(e.execute(&q).unwrap_err().code(), 1210, "{q}");
    }
}

#[test]
fn lateral_typed_constants_range_in_and_arithmetic_match_scan() {
    let (_dir, e) = fixture();
    e.execute("CREATE TABLE t(id INT PRIMARY KEY,k INT,KEY ik(k))")
        .unwrap();
    e.execute("INSERT INTO t VALUES(1,-2),(2,-1),(3,0),(4,1),(5,2),(6,NULL)")
        .unwrap();
    fn typed(value: &str) -> String {
        format!("__TYPED_CONST({value},'[\"Long\",0,null,null,null,null,null,null,2]')")
    }
    for (predicate, expected) in [
        (format!("k={}", typed("-1")), vec![2]),
        (format!("{}=k", typed("-1")), vec![2]),
        (format!("k>{}", typed("1")), vec![5]),
        (format!("k>={}", typed("1")), vec![4, 5]),
        (format!("k<{}", typed("-1")), vec![1]),
        (format!("k<={}", typed("-1")), vec![1, 2]),
        (
            format!("k BETWEEN {} AND {}", typed("-1"), typed("1")),
            vec![2, 3, 4],
        ),
        (
            format!("k IN ({},{},{})", typed("-1"), typed("1"), typed("NULL")),
            vec![2, 4],
        ),
        (format!("k={}+{}", typed("1"), typed("1")), vec![5]),
        (format!("k={}", typed("NULL")), vec![]),
        (format!("k>{}", typed("NULL")), vec![]),
    ] {
        let q = format!("SELECT id FROM t WHERE {predicate} ORDER BY id");
        let actual = query_rows(&e, &q);
        assert_eq!(
            actual,
            expected
                .into_iter()
                .map(|id| vec![Value::Int(id)])
                .collect::<Vec<_>>(),
            "{q}"
        );
        assert_eq!(
            actual,
            query_rows(&e, &q.replace("FROM t", "FROM t IGNORE INDEX(ik)")),
            "{q}"
        );
    }
}

#[test]
fn lateral_typed_timestamp_bounds_preserve_session_timezone() {
    let (_dir, e) = fixture();
    e.execute("CREATE TABLE outer_keys(id INT PRIMARY KEY,k TIMESTAMP(6))")
        .unwrap();
    e.execute("CREATE TABLE history(id INT PRIMARY KEY,k TIMESTAMP(6),kind VARCHAR(12),collected_at DATETIME,KEY latest(k,kind,collected_at,id))").unwrap();
    e.execute("INSERT INTO outer_keys VALUES(1,'2026-01-01 00:00:00.123456'),(2,'2026-01-02 00:00:00.654321')").unwrap();
    e.execute("INSERT INTO history VALUES(1,'2026-01-01 00:00:00.123456','status','2026-01-01'),(2,'2026-01-01 00:00:00.123456','status','2026-01-02'),(3,'2026-01-02 00:00:00.654321','status','2026-01-02')").unwrap();
    e.execute("INSERT INTO history SELECT n+10,'2026-01-01 00:00:00.123456','status','2000-01-01' FROM generate_series(1,512) g(n)").unwrap();
    e.execute("ANALYZE TABLE history").unwrap();
    for zone in ["+00:00", "+08:00", "-05:00"] {
        for source in ["outer_keys", "(SELECT id,k FROM outer_keys WHERE id<=2)"] {
            let q=format!("SELECT o.id,x.id FROM {source} o JOIN LATERAL(SELECT h.id FROM history h WHERE h.k=o.k AND h.kind='status' ORDER BY h.collected_at DESC,h.id DESC LIMIT 1) x ON true ORDER BY o.id");
            assert_eq!(
                bounded_query_at_zone(&e, &q, zone),
                vec![
                    vec![Value::Int(1), Value::Int(2)],
                    vec![Value::Int(2), Value::Int(3)]
                ],
                "{zone}: {q}"
            );
        }
    }
}

#[test]
fn lateral_typed_timestamp_local_bounds_preserve_both_dst_fold_instants() {
    let (_dir, e) = fixture();
    let mut session = SessionContext::default();
    for sql in [
        "SET time_zone='+00:00'",
        "CREATE TABLE outer_keys(id INT PRIMARY KEY,k DATETIME(6))",
        "CREATE TABLE history(id INT PRIMARY KEY,k TIMESTAMP(6),kind VARCHAR(12),collected_at DATETIME,KEY latest(k,kind,collected_at,id))",
        "INSERT INTO outer_keys VALUES(1,'2026-11-01 01:30:00.123456')",
        "INSERT INTO history VALUES(1,'2026-11-01 05:30:00.123456','status','2026-01-01'),(2,'2026-11-01 06:30:00.123456','status','2026-01-02')",
        "SET time_zone='America/New_York'",
    ] { execute_materialized(&e,&mut session,sql).unwrap(); }
    for (direction, id) in [("ASC", 1), ("DESC", 2)] {
        let q=format!("SELECT o.id,x.id FROM outer_keys o JOIN LATERAL(SELECT h.id FROM history h FORCE INDEX(latest) WHERE h.k=o.k AND h.kind='status' ORDER BY h.collected_at {direction},h.id {direction} LIMIT 1) x ON true");
        let actual =
            super::support::result_rows(execute_materialized(&e, &mut session, &q).unwrap());
        assert_eq!(actual, vec![vec![Value::Int(1), Value::Int(id)]], "{q}");
        let oracle = q.replace("FORCE INDEX(latest)", "IGNORE INDEX(latest)");
        assert_eq!(
            actual,
            super::support::result_rows(execute_materialized(&e, &mut session, &oracle).unwrap()),
            "{q}"
        );
    }
}

#[test]
fn lateral_top1_compiles_inner_once_per_statement() {
    let (_dir, e) = fixture();
    e.execute("CREATE TABLE sources(id INT PRIMARY KEY)")
        .unwrap();
    e.execute("INSERT INTO sources SELECT n FROM generate_series(1,100) g(n)")
        .unwrap();
    e.execute("CREATE TABLE samples(id INT PRIMARY KEY,k INT,payload JSON,KEY latest(k,id DESC))")
        .unwrap();
    e.execute("INSERT INTO samples SELECT n,MOD(n-1,100)+1,JSON_OBJECT('v',n) FROM generate_series(1,1000) g(n)").unwrap();
    e.execute("ANALYZE TABLE samples").unwrap();
    let sql = "SELECT s.id,x.id,x.v FROM sources s JOIN LATERAL(SELECT h.id,JSON_EXTRACT(h.payload,'$.v') v FROM samples h WHERE h.k=s.id ORDER BY h.id DESC LIMIT 1) x ON true ORDER BY s.id";
    let expected: Vec<_> = (1..=100)
        .map(|id| {
            vec![
                Value::Int(id),
                Value::Int(900 + id),
                Value::Json(crate::engine::json::parse_text_opt(&(900 + id).to_string()).unwrap()),
            ]
        })
        .collect();
    assert_eq!(query_rows(&e, sql), expected);
    let before = e.db_for_tests().storage_status().select_operator_compiles;
    assert_eq!(query_rows(&e, sql), expected);
    let compiles = e.db_for_tests().storage_status().select_operator_compiles - before;
    assert!(
        compiles <= 2,
        "expected constant inner compilation, got {compiles}"
    );
    use crate::engine::status_counters::{SessionCounter, SessionStatus};
    let status = SessionStatus::new_untracked();
    let mut session = SessionContext {
        status: Some(status.clone()),
        ..Default::default()
    };
    assert_eq!(
        super::support::result_rows(execute_materialized(&e, &mut session, sql).unwrap()),
        expected
    );
    let reads = status.snapshot();
    assert!(reads.value(SessionCounter::HandlerReadRndNext) <= 100);
    assert!(
        reads.value(SessionCounter::RowsRead) <= 200,
        "inner probes must stop at their row goal"
    );
}

#[test]
fn lateral_parameter_rescans_keep_nulls_offsets_aliases_and_fresh_catalog() {
    let (_dir, e) = fixture();
    e.execute("CREATE TABLE outer_keys(id INT PRIMARY KEY,k BIGINT UNSIGNED)")
        .unwrap();
    e.execute("INSERT INTO outer_keys VALUES(1,NULL),(2,18446744073709551615),(3,0),(4,123)")
        .unwrap();
    e.execute(
        "CREATE TABLE history(id INT PRIMARY KEY,k BIGINT UNSIGNED,v INT,KEY latest(k,id DESC))",
    )
    .unwrap();
    e.execute("INSERT INTO history VALUES(1,0,1),(2,0,2),(3,18446744073709551615,3),(4,18446744073709551615,4),(5,NULL,5)").unwrap();
    let sql = "SELECT o.id,x.val FROM (SELECT id,k FROM outer_keys ORDER BY id) o LEFT JOIN LATERAL(SELECT h.v FROM history h WHERE h.k=o.k ORDER BY h.id DESC LIMIT 1 OFFSET 1) x(val) ON true ORDER BY o.id";
    let expected = vec![
        vec![Value::Int(1), Value::Null],
        vec![Value::Int(2), Value::Int(3)],
        vec![Value::Int(3), Value::Int(1)],
        vec![Value::Int(4), Value::Null],
    ];
    for _ in 0..2 {
        assert_eq!(query_rows(&e, sql), expected);
    }
    e.execute("ANALYZE TABLE history").unwrap();
    assert_eq!(query_rows(&e, sql), expected);
    e.execute("ALTER TABLE history DROP INDEX latest").unwrap();
    assert_eq!(query_rows(&e, sql), expected);
    e.execute("CREATE INDEX latest ON history(k,id DESC)")
        .unwrap();
    assert_eq!(query_rows(&e, sql), expected);
    let null_safe = sql.replace("h.k=o.k", "h.k<=>o.k").replace(" OFFSET 1", "");
    assert_eq!(
        query_rows(&e, &null_safe),
        vec![
            vec![Value::Int(1), Value::Int(5)],
            vec![Value::Int(2), Value::Int(4)],
            vec![Value::Int(3), Value::Int(2)],
            vec![Value::Int(4), Value::Null]
        ]
    );
    let mut session = SessionContext::default();
    execute_materialized(&e, &mut session, "BEGIN").unwrap();
    execute_materialized(&e, &mut session, "INSERT INTO history VALUES(6,0,6)").unwrap();
    let mut changed = expected.clone();
    changed[2][1] = Value::Int(2);
    assert_eq!(
        super::support::result_rows(execute_materialized(&e, &mut session, sql).unwrap()),
        changed
    );
    execute_materialized(&e, &mut session, "ROLLBACK").unwrap();
    assert_eq!(query_rows(&e, sql), expected);
}

#[test]
fn lateral_parameter_slots_preserve_prepared_bindings_and_snapshot() {
    let (_dir, e) = fixture();
    e.execute("CREATE TABLE sources(id INT PRIMARY KEY)")
        .unwrap();
    e.execute("INSERT INTO sources VALUES(1),(2),(3)").unwrap();
    e.execute("CREATE TABLE history(id INT PRIMARY KEY,k INT,v INT,KEY latest(k,id DESC))")
        .unwrap();
    e.execute("INSERT INTO history VALUES(1,1,10),(2,1,20),(3,2,30)")
        .unwrap();
    let mut session = SessionContext::default();
    execute_materialized(&e,&mut session,"PREPARE lp FROM 'SELECT s.id,x.v FROM sources s LEFT JOIN LATERAL(SELECT h.v FROM history h WHERE h.k=s.id AND h.id>? ORDER BY h.id DESC LIMIT ?) x ON true ORDER BY s.id'").unwrap();
    for (min, limit, expected) in [
        (
            0,
            1,
            vec![
                vec![Value::Int(1), Value::Int(20)],
                vec![Value::Int(2), Value::Int(30)],
                vec![Value::Int(3), Value::Null],
            ],
        ),
        (
            2,
            1,
            vec![
                vec![Value::Int(1), Value::Null],
                vec![Value::Int(2), Value::Int(30)],
                vec![Value::Int(3), Value::Null],
            ],
        ),
        (
            0,
            0,
            vec![
                vec![Value::Int(1), Value::Null],
                vec![Value::Int(2), Value::Null],
                vec![Value::Int(3), Value::Null],
            ],
        ),
    ] {
        execute_materialized(&e, &mut session, &format!("SET @min={min},@lim={limit}")).unwrap();
        assert_eq!(
            super::support::result_rows(
                execute_materialized(&e, &mut session, "EXECUTE lp USING @min,@lim").unwrap()
            ),
            expected
        );
    }
    let sql="SELECT s.id,x.v FROM sources s LEFT JOIN LATERAL(SELECT h.v FROM history h WHERE h.k=s.id ORDER BY h.id DESC LIMIT 1) x ON true ORDER BY s.id";
    execute_materialized(
        &e,
        &mut session,
        "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ",
    )
    .unwrap();
    execute_materialized(
        &e,
        &mut session,
        "START TRANSACTION WITH CONSISTENT SNAPSHOT",
    )
    .unwrap();
    let before = super::support::result_rows(execute_materialized(&e, &mut session, sql).unwrap());
    // A separate session commits a new latest value while the reader retains
    // its original statement/transaction view for every inner rescan.
    e.execute("INSERT INTO history VALUES(4,1,40)").unwrap();
    assert_eq!(
        super::support::result_rows(execute_materialized(&e, &mut session, sql).unwrap()),
        before
    );
    execute_materialized(&e, &mut session, "COMMIT").unwrap();
    let mut after = before;
    after[0][1] = Value::Int(40);
    assert_eq!(query_rows(&e, sql), after);
}

#[test]
fn lateral_parameterized_diagnostics_match_per_row_executor() {
    let (_dir, e) = fixture();
    e.execute("CREATE TABLE diag_sources(id INT PRIMARY KEY)")
        .unwrap();
    e.execute("INSERT INTO diag_sources VALUES(1),(2),(3)")
        .unwrap();
    e.execute(
        "CREATE TABLE diag_history(id INT PRIMARY KEY,k INT,v VARCHAR(16),j JSON,KEY latest(k,id))",
    )
    .unwrap();
    e.execute("INSERT INTO diag_history VALUES(1,1,'bad',JSON_OBJECT('a',1)),(2,2,'12tail',NULL)")
        .unwrap();
    for projection in [
        "h.id/0",
        "CAST(h.v AS SIGNED)",
        "JSON_EXTRACT(h.j,'$.missing')",
        "JSON_EXTRACT(h.j,'$[')",
        "not_a_function(h.id)",
    ] {
        let sql=format!("SELECT s.id,x.v FROM diag_sources s LEFT JOIN LATERAL(SELECT {projection} v FROM diag_history h WHERE h.k=s.id ORDER BY h.id DESC LIMIT 1) x ON true ORDER BY s.id");
        let run = |enabled| {
            with_test_env(&[("WB_SUBQUERY_PLAN_CACHE", Some(enabled))], || {
                let mut session = SessionContext::default();
                let result = e
                    .execute_with_session(&mut session, &sql)
                    .map(super::support::result_rows)
                    .map_err(|err| err.code());
                let warnings = session
                    .warnings
                    .iter()
                    .map(|w| (w.code(), w.message().to_string()))
                    .collect::<Vec<_>>();
                (result, warnings)
            })
        };
        assert_eq!(run("on"), run("off"), "{projection}");
    }
}
