use super::*;

fn fixture() -> (tempfile::TempDir, StorageQueryEngine, SessionContext) {
    let root = std::path::Path::new("/tmp/mydb/release-audit-fix/tests");
    std::fs::create_dir_all(root).unwrap();
    let dir = tempfile::tempdir_in(root).unwrap();
    let engine = open_test_engine(dir.path());
    (dir, engine, SessionContext::default())
}

fn rows(e: &StorageQueryEngine, s: &mut SessionContext, sql: &str) -> Vec<Vec<String>> {
    let QueryResponse::ResultSet(r) = e
        .execute_with_session(s, sql)
        .unwrap_or_else(|err| panic!("{sql}: {err:?}"))
        .materialize()
        .unwrap()
    else {
        panic!("{sql}")
    };
    r.rows
        .iter()
        .map(|r| r.iter().map(Value::to_display_string).collect())
        .collect()
}
fn exec(e: &StorageQueryEngine, s: &mut SessionContext, sql: &str) {
    e.execute_with_session(s, sql)
        .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
}

#[test]
fn audit_p0p1_system_nested_expressions() {
    let (_d, e, mut s) = fixture();
    exec(&e, &mut s, "CREATE TABLE nested(dc DECIMAL(20,6))");
    let result=rows(&e,&mut s,"SELECT IFNULL(UPPER(data_type),''), COALESCE(UPPER(data_type),''), NULLIF(UPPER(data_type),'x'), UPPER(CASE WHEN UPPER(data_type)='DECIMAL' THEN numeric_scale END), IFNULL(CASE WHEN UPPER(data_type)='DECIMAL' THEN numeric_precision END,-1) FROM information_schema.columns WHERE table_schema='test' AND table_name='nested' AND column_name='dc'");
    assert_eq!(
        result,
        vec![vec!["DECIMAL", "DECIMAL", "DECIMAL", "6", "20"]]
    );
}
#[test]
fn audit_p0p1_update_qualified_assignment() {
    let (_d, e, mut s) = fixture();
    exec(&e, &mut s, "CREATE TABLE qual(id INT PRIMARY KEY,v INT)");
    exec(&e, &mut s, "INSERT INTO qual VALUES(1,0)");
    exec(&e, &mut s, "UPDATE test.qual SET test.qual.v=2 WHERE id=1");
    assert_eq!(rows(&e, &mut s, "SELECT v FROM qual"), vec![vec!["2"]]);
    assert!(e
        .execute_with_session(&mut s, "UPDATE test.qual SET wrong.qual.v=3")
        .is_err());
    assert!(e
        .execute_with_session(&mut s, "UPDATE test.qual SET test.wrong.v=3")
        .is_err());
}
#[test]
fn audit_p0p1_ignore_expression_errors() {
    let (_d, e, mut s) = fixture();
    exec(&e, &mut s, "CREATE TABLE ig(id INT PRIMARY KEY,b INT)");
    exec(&e, &mut s, "INSERT IGNORE INTO ig VALUES(1,1/0),(2,2)");
    assert_eq!(rows(&e, &mut s, "SHOW WARNINGS")[0][1], "1365");
    assert_eq!(
        rows(&e, &mut s, "SELECT * FROM ig ORDER BY id"),
        vec![vec!["1", "NULL"], vec!["2", "2"]]
    );
    exec(&e, &mut s, "UPDATE IGNORE ig SET b=1/0 WHERE id=2");
    assert_eq!(rows(&e, &mut s, "SHOW WARNINGS")[0][1], "1365");
    exec(
        &e,
        &mut s,
        "UPDATE IGNORE ig SET b=(SELECT v FROM (SELECT 1 v UNION ALL SELECT 2) x) WHERE id=2",
    );
    assert_eq!(rows(&e, &mut s, "SHOW WARNINGS")[0][1], "1242");
    exec(
        &e,
        &mut s,
        "INSERT IGNORE INTO ig VALUES(3,(SELECT id FROM ig))",
    );
    assert_eq!(rows(&e, &mut s, "SHOW WARNINGS")[0][1], "1242");
    assert_eq!(
        rows(&e, &mut s, "SELECT * FROM ig ORDER BY id"),
        vec![vec!["1", "NULL"], vec!["2", "NULL"], vec!["3", "NULL"]]
    );
    assert!(e
        .execute_with_session(&mut s, "INSERT INTO ig VALUES(4,1/0)")
        .is_err());
    assert!(e
        .execute_with_session(&mut s, "INSERT IGNORE INTO ig VALUES(5)")
        .is_err());
}
#[test]
fn audit_p0p1_decimal_projection_scale() {
    let (_d, e, mut s) = fixture();
    exec(
        &e,
        &mut s,
        "CREATE TABLE decs(id INT,a DECIMAL(10,2),b DECIMAL(10,2))",
    );
    exec(
        &e,
        &mut s,
        "INSERT INTO decs VALUES(1,123.44,45.67),(2,-123.44,45.67),(3,NULL,1)",
    );
    for suffix in [" LIMIT 1", " WHERE id=1 LIMIT 1", " ORDER BY id LIMIT 1"] {
        assert_eq!(
            rows(&e, &mut s, &format!("SELECT a/b FROM decs{suffix}")),
            vec![vec!["2.702868"]]
        );
    }
    assert_eq!(
        rows(
            &e,
            &mut s,
            "SELECT (a/b)*1000000 FROM decs WHERE id=1 LIMIT 1"
        ),
        vec![vec!["2702868.403766"]]
    );
}
#[test]
fn audit_p0p1_group_subquery_operands() {
    let (_d, e, mut s) = fixture();
    exec(&e, &mut s, "CREATE TABLE grp(id INT,v INT)");
    exec(&e, &mut s, "INSERT INTO grp VALUES(1,10),(1,20),(2,NULL)");
    assert_eq!(rows(&e,&mut s,"SELECT id,MAX(v) IN (SELECT 20),MAX(v) NOT IN (SELECT 20),MAX(v)>ALL(SELECT 0),MAX(v)=ANY(SELECT 20) FROM grp GROUP BY id ORDER BY id"),vec![vec!["1","1","0","1","1"],vec!["2","NULL","NULL","NULL","NULL"]]);
    assert_eq!(rows(&e,&mut s,"SELECT id FROM grp GROUP BY id HAVING MAX(v)>ALL(SELECT 0) ORDER BY MAX(v) IN (SELECT 20) LIMIT 3"),vec![vec!["1"]]);
}
#[test]
fn audit_p0p1_existing_diagnostics_contract() {
    let (_d, e, mut s) = fixture();
    exec(
        &e,
        &mut s,
        "CREATE TABLE opts(id INT) ROW_FORMAT=DYNAMIC STATS_PERSISTENT=1 KEY_BLOCK_SIZE=8",
    );
    assert_eq!(rows(&e, &mut s, "SHOW WARNINGS").len(), 3);
    for sql in [
        "INSERT /*+ FULL_SCAN(opts) UNKNOWN(1) */ INTO opts VALUES(1)",
        "UPDATE /*+ FULL_SCAN(opts) UNKNOWN(1) */ opts SET id=2",
        "DELETE /*+ FULL_SCAN(opts) UNKNOWN(1) */ FROM opts",
    ] {
        exec(&e, &mut s, sql);
        let warnings = rows(&e, &mut s, "SHOW WARNINGS");
        assert!(
            warnings.iter().any(|r| r[2].contains("unknown hint")),
            "{warnings:?}"
        );
        assert!(
            warnings.iter().any(|r| r[2].contains("ignored")),
            "{warnings:?}"
        );
    }
}

#[test]
fn audit_p0p1_filtered_ivf_before_analyze_matches_exact() {
    let (_d, e, mut s) = fixture();
    exec(
        &e,
        &mut s,
        "CREATE TABLE knn(id INT PRIMARY KEY,v VECTOR(16) NOT NULL)",
    );
    let mut state = 20261211_u64;
    let mut vectors = Vec::new();
    for _ in 0..15000 {
        let vector = (0..16)
            .map(|_| {
                state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
                format!(
                    "{:.6}",
                    ((state >> 32) as u32 as f64 / u32::MAX as f64) * 2.0 - 1.0
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        vectors.push(format!("TO_VECTOR('[{vector}]')"));
    }
    for (chunk, values) in vectors.chunks(500).enumerate() {
        let values = values
            .iter()
            .enumerate()
            .map(|(i, v)| format!("({}, {v})", chunk * 500 + i + 1))
            .collect::<Vec<_>>()
            .join(",");
        exec(&e, &mut s, &format!("INSERT INTO knn VALUES {values}"));
    }
    exec(
        &e,
        &mut s,
        "CREATE INDEX iv ON knn(v) USING IVF WITH(nlist=64)",
    );
    for (hint, expect_exact) in [("", true), ("/*+ IVF_NPROBE(1) */", false)] {
        let sql = format!(
            "SELECT {hint} id FROM knn WHERE id<3000 ORDER BY L2_DISTANCE(v,{}) LIMIT 10",
            vectors[2999]
        );
        let Statement::Select(select) = crate::parser::parse_statement(&sql).unwrap() else {
            unreachable!()
        };
        let planned = crate::engine::expr::with_session_expr_info(&s, || {
            crate::planner::plan_select(&e.db, &select)
        })
        .unwrap();
        assert!(
            planned.physical.any(|node| matches!(node,
            crate::planner::PhysicalPlan::FilteredVectorTopK { strategy,.. }
            if (*strategy == crate::planner::FilteredVectorStrategy::Exact) == expect_exact)),
            "hint={hint}"
        );
    }
    for phase in 0..2 {
        for i in [2999, 14999, 7, 1234, 777, 2500] {
            let query = format!(
                "SELECT id FROM knn WHERE id<3000 ORDER BY L2_DISTANCE(v,{}) LIMIT 10",
                vectors[i]
            );
            let actual = rows(&e, &mut s, &query);
            let oracle = rows(
                &e,
                &mut s,
                &query.replacen("SELECT", "SELECT /*+ NO_VECTOR_INDEX() */", 1),
            );
            assert_eq!(actual, oracle, "phase={phase}, query={i}");
        }
        exec(&e, &mut s, "ANALYZE TABLE knn");
    }
}

#[test]
fn audit_p0p1_text_escape_preserves_character_and_binary_domains() {
    let (_d, e, mut s) = fixture();
    exec(
        &e,
        &mut s,
        "CREATE TABLE text_domains(t TEXT COLLATE utf8mb3_bin,b BLOB)",
    );
    exec(
        &e,
        &mut s,
        "INSERT INTO text_domains VALUES('decimal','decimal'),(NULL,NULL)",
    );
    assert_eq!(rows(&e,&mut s,"SELECT IFNULL(UPPER(t),''),IFNULL(UPPER(b),''),IFNULL(CAST(t AS CHAR),''),CONCAT(CASE WHEN UPPER(t)='DECIMAL' THEN 'yes' ELSE 'no' END,'!') FROM text_domains"),vec![vec!["DECIMAL","decimal","decimal","yes!"],vec!["","","","no!"]]);
}

#[test]
fn audit_p0p1_decimal_streaming_preserves_shaping_contract() {
    let (_d, e, mut s) = fixture();
    exec(
        &e,
        &mut s,
        "CREATE TABLE streaming_decs(a DECIMAL(10,2),b DECIMAL(10,2))",
    );
    exec(
        &e,
        &mut s,
        "INSERT INTO streaming_decs VALUES(123.44,45.67)",
    );
    let response = e
        .execute_streaming_with_session_for_test(&mut s, "SELECT a/b FROM streaming_decs LIMIT 1")
        .unwrap()
        .materialize_preserving_precision()
        .unwrap();
    let QueryResponse::ResultSet(result) = response else {
        panic!("expected result set")
    };
    assert!(
        result.columns[0].source.round_decimal_result,
        "streaming decimal metadata must preserve result shaping"
    );
    let result = QueryResponse::ResultSet(result).materialize().unwrap();
    let QueryResponse::ResultSet(result) = result else {
        unreachable!()
    };
    assert_eq!(result.rows[0][0].to_display_string(), "2.702868");
}

#[test]
fn audit_p0p1_ignore_nested_select_and_rollback() {
    let (_d, e, mut s) = fixture();
    exec(&e, &mut s, "CREATE TABLE src(id INT PRIMARY KEY,v INT)");
    exec(&e, &mut s, "INSERT INTO src VALUES(1,1),(2,2)");
    exec(
        &e,
        &mut s,
        "CREATE TABLE dest(id INT PRIMARY KEY,v INT NOT NULL)",
    );
    exec(&e, &mut s, "BEGIN");
    exec(
        &e,
        &mut s,
        "INSERT IGNORE INTO dest SELECT id,IFNULL(1/(v-v),9) FROM src",
    );
    assert!(rows(&e, &mut s, "SHOW WARNINGS")
        .iter()
        .any(|r| r[1] == "1365"));
    assert_eq!(
        rows(&e, &mut s, "SELECT * FROM dest ORDER BY id"),
        vec![vec!["1", "9"], vec!["2", "9"]]
    );
    exec(
        &e,
        &mut s,
        "UPDATE IGNORE dest SET v=IFNULL((SELECT id FROM src),7)",
    );
    assert!(rows(&e, &mut s, "SHOW WARNINGS")
        .iter()
        .any(|r| r[1] == "1242"));
    assert_eq!(
        rows(&e, &mut s, "SELECT v FROM dest ORDER BY id"),
        vec![vec!["7"], vec!["7"]]
    );
    exec(&e, &mut s, "UPDATE IGNORE dest SET v=1/0");
    assert_eq!(
        rows(&e, &mut s, "SELECT v FROM dest ORDER BY id"),
        vec![vec!["0"], vec!["0"]]
    );
    exec(&e, &mut s, "ROLLBACK");
    assert_eq!(
        rows(&e, &mut s, "SELECT COUNT(*) FROM dest"),
        vec![vec!["0"]]
    );
    assert!(e
        .execute_with_session(&mut s, "INSERT INTO dest SELECT id,1/(v-v) FROM src")
        .is_err());
    assert_eq!(
        rows(&e, &mut s, "SELECT COUNT(*) FROM dest"),
        vec![vec!["0"]]
    );
}

#[test]
fn audit_p0p1_qualified_join_assignments_and_aliases() {
    let (_d, e, mut s) = fixture();
    exec(&e, &mut s, "CREATE TABLE qa(id INT PRIMARY KEY,v INT)");
    exec(&e, &mut s, "CREATE TABLE qb(id INT PRIMARY KEY,v INT)");
    exec(&e, &mut s, "INSERT INTO qa VALUES(1,1)");
    exec(&e, &mut s, "INSERT INTO qb VALUES(1,2)");
    exec(
        &e,
        &mut s,
        "UPDATE qa JOIN qb ON qa.id=qb.id SET test.qa.v=3,test.qb.v=4",
    );
    assert_eq!(
        rows(
            &e,
            &mut s,
            "SELECT qa.v,qb.v FROM qa JOIN qb ON qa.id=qb.id"
        ),
        vec![vec!["3", "4"]]
    );
    exec(&e, &mut s, "UPDATE qa AS a SET a.v=5");
    assert!(e
        .execute_with_session(&mut s, "UPDATE qa AS a SET test.qa.v=6")
        .is_err());
    assert!(e
        .execute_with_session(&mut s, "UPDATE qa JOIN qb ON qa.id=qb.id SET wrong.qa.v=6")
        .is_err());
    assert_eq!(rows(&e, &mut s, "SELECT v FROM qa"), vec![vec!["5"]]);
}

#[test]
fn audit_p0p1_ignore_row_subquery_cardinality() {
    let (_d, e, mut s) = fixture();
    exec(
        &e,
        &mut s,
        "CREATE TABLE row_subquery(id INT PRIMARY KEY,v INT)",
    );
    exec(&e,&mut s,"INSERT IGNORE INTO row_subquery VALUES(1,((1,2)=(SELECT a,b FROM (SELECT 1 a,2 b UNION ALL SELECT 3,4) x)))");
    assert!(rows(&e, &mut s, "SHOW WARNINGS")
        .iter()
        .any(|r| r[1] == "1242"));
    assert_eq!(
        rows(&e, &mut s, "SELECT v FROM row_subquery"),
        vec![vec!["NULL"]]
    );
    exec(&e,&mut s,"INSERT IGNORE INTO row_subquery VALUES(2,((1,2)<=>(SELECT a,b FROM (SELECT 1 a,2 b UNION ALL SELECT 3,4) x)))");
    assert_eq!(
        rows(&e, &mut s, "SELECT v FROM row_subquery WHERE id=2"),
        vec![vec!["0"]]
    );
    exec(&e,&mut s,"UPDATE IGNORE row_subquery SET v=((1,2)<=>(SELECT a,b FROM (SELECT 1 a,2 b UNION ALL SELECT 3,4) x))");
    assert_eq!(
        rows(&e, &mut s, "SELECT v FROM row_subquery ORDER BY id"),
        vec![vec!["0"], vec!["0"]]
    );
    assert!(e
        .execute_with_session(
            &mut s,
            "INSERT IGNORE INTO row_subquery VALUES(3,((1,2)=(SELECT 1)))"
        )
        .is_err());
    assert!(e.execute_with_session(&mut s,"INSERT INTO row_subquery VALUES(3,((1,2)=(SELECT a,b FROM (SELECT 1 a,2 b UNION ALL SELECT 3,4) x)))").is_err());
}

#[test]
fn audit_p0p1_ignore_does_not_suppress_trigger_failures() {
    let (_d, e, mut s) = fixture();
    exec(
        &e,
        &mut s,
        "CREATE TABLE trigger_outer(id INT PRIMARY KEY,v INT)",
    );
    exec(
        &e,
        &mut s,
        "CREATE TABLE trigger_inner(id INT PRIMARY KEY,v INT)",
    );
    exec(&e,&mut s,"CREATE TRIGGER ignore_bi BEFORE INSERT ON trigger_outer FOR EACH ROW BEGIN INSERT IGNORE INTO trigger_inner VALUES(NEW.id,1/0); SET NEW.v=1/0; END");
    let error = e
        .execute_with_session(&mut s, "INSERT IGNORE INTO trigger_outer VALUES(1,1)")
        .unwrap_err();
    assert!(error.is(crate::error::catalog::ER_DIVISION_BY_ZERO));
    assert_eq!(
        rows(&e, &mut s, "SELECT COUNT(*) FROM trigger_outer"),
        vec![vec!["0"]]
    );
    assert_eq!(
        rows(&e, &mut s, "SELECT COUNT(*) FROM trigger_inner"),
        vec![vec!["0"]]
    );
    exec(&e, &mut s, "INSERT IGNORE INTO trigger_inner VALUES(2,1/0)");
    assert_eq!(
        rows(&e, &mut s, "SELECT v FROM trigger_inner WHERE id=2"),
        vec![vec!["NULL"]]
    );
}
