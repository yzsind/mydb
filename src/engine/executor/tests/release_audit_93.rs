use super::*;

fn fixture() -> (tempfile::TempDir, StorageQueryEngine) {
    let root = std::path::Path::new("/tmp/mydb/audit-93-fixes-20261202/tests");
    std::fs::create_dir_all(root).unwrap();
    let dir = tempfile::tempdir_in(root).unwrap();
    let engine = open_test_engine(dir.path());
    (dir, engine)
}
fn run(e: &StorageQueryEngine, s: &mut SessionContext, sql: &str) {
    e.execute_with_session(s, sql)
        .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
}
fn rows(e: &StorageQueryEngine, s: &mut SessionContext, sql: &str) -> Vec<Vec<String>> {
    let response = e
        .execute_with_session(s, sql)
        .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
    let response = response.materialize().unwrap();
    let data = match &response {
        QueryResponse::ResultSet(rs) => &rs.rows,
        QueryResponse::SharedResultSet(rs) => &rs.rows,
        _ => panic!("{sql}"),
    };
    data.iter()
        .map(|row| row.iter().map(Value::to_display_string).collect())
        .collect()
}

#[test]
fn prepared_ast_fallback_honors_row_timeout_and_retains_prior_writes() {
    let (_dir, e) = fixture();
    let mut holder = SessionContext::default();
    let mut waiter = SessionContext::default();
    run(
        &e,
        &mut holder,
        "CREATE TABLE lock_fallback(id INT PRIMARY KEY,v INT)",
    );
    run(
        &e,
        &mut holder,
        "INSERT INTO lock_fallback VALUES(1,10),(2,20)",
    );
    run(&e, &mut holder, "BEGIN");
    rows(
        &e,
        &mut holder,
        "SELECT * FROM lock_fallback WHERE id=1 FOR UPDATE",
    );
    run(&e, &mut waiter, "BEGIN");
    run(&e, &mut waiter, "UPDATE lock_fallback SET v=21 WHERE id=2");
    run(&e, &mut waiter, "SAVEPOINT before_wait");
    run(&e, &mut waiter, "SET innodb_lock_wait_timeout=1");
    let sql = "UPDATE lock_fallback SET v=99 WHERE id=1";
    let started = std::time::Instant::now();
    let err = e
        .execute_prepared_statement(&mut waiter, sql, parse_statement(sql).unwrap())
        .expect("AST fallback accepts UPDATE")
        .unwrap_err();
    assert_eq!(err.code(), 1205);
    assert!(started.elapsed() < std::time::Duration::from_secs(5));
    assert_eq!(
        rows(&e, &mut waiter, "SELECT v FROM lock_fallback ORDER BY id"),
        vec![vec!["10"], vec!["21"]]
    );
    run(&e, &mut waiter, "ROLLBACK TO before_wait");
    run(&e, &mut waiter, "COMMIT");
    run(&e, &mut holder, "ROLLBACK");
    assert_eq!(
        rows(&e, &mut holder, "SELECT v FROM lock_fallback ORDER BY id"),
        vec![vec!["10"], vec!["21"]]
    );
}

#[test]
fn audit93_temp_first_persistent_writes_keep_repeatable_snapshot_and_rollback() {
    let (_dir, e) = fixture();
    let mut writer = SessionContext::default();
    let mut reader = SessionContext::default();
    run(&e, &mut writer, "CREATE TABLE p(id INT PRIMARY KEY,v INT)");
    run(&e, &mut writer, "INSERT INTO p VALUES(1,10),(2,20)");
    run(
        &e,
        &mut reader,
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
    );
    run(
        &e,
        &mut reader,
        "START TRANSACTION WITH CONSISTENT SNAPSHOT",
    );
    let before = rows(&e, &mut reader, "SELECT * FROM p ORDER BY id");
    for sql in [
        "BEGIN",
        "CREATE TEMPORARY TABLE t(id INT PRIMARY KEY,v INT)",
        "INSERT INTO t VALUES(1,100),(2,200)",
        "UPDATE p SET v=30 WHERE id=1",
        "COMMIT",
        "UPDATE t JOIN p ON t.id=p.id SET p.v=t.v",
        "DELETE p FROM t JOIN p ON t.id=p.id WHERE t.id=2",
    ] {
        run(&e, &mut writer, sql);
    }
    assert_eq!(rows(&e, &mut reader, "SELECT * FROM p ORDER BY id"), before);
    run(&e, &mut reader, "COMMIT");
    assert_eq!(
        rows(&e, &mut reader, "SELECT * FROM p"),
        vec![vec!["1", "100"]]
    );
    for sql in [
        "BEGIN",
        "INSERT INTO t VALUES(3,300)",
        "SAVEPOINT s",
        "UPDATE p SET v=999",
        "ROLLBACK TO s",
        "COMMIT",
    ] {
        run(&e, &mut writer, sql);
    }
    assert_eq!(
        rows(&e, &mut reader, "SELECT * FROM p"),
        vec![vec!["1", "100"]]
    );
}

#[test]
fn audit93_vector_btree_covering_matches_heap_across_types() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    for datatype in ["FLOAT32", "FLOAT16", "BFLOAT16", "INT8", "BINARY"] {
        run(
            &e,
            &mut s,
            &format!(
                "CREATE TABLE t_{datatype}(id INT PRIMARY KEY,v VECTOR(8,{datatype}),KEY k(v))"
            ),
        );
        run(&e, &mut s, &format!("INSERT INTO t_{datatype} VALUES(1,'[1,0,1,0,1,0,1,0]'),(2,NULL),(3,'[0,1,0,1,0,1,0,1]')"));
        let covering = rows(
            &e,
            &mut s,
            &format!("SELECT VECTOR_TO_STRING(v) FROM t_{datatype} FORCE INDEX(k) ORDER BY id"),
        );
        let heap = rows(
            &e,
            &mut s,
            &format!("SELECT VECTOR_TO_STRING(v) FROM t_{datatype} IGNORE INDEX(k) ORDER BY id"),
        );
        assert_eq!(covering, heap, "{datatype}");
        assert_eq!(
            rows(
                &e,
                &mut s,
                &format!("SELECT DISTINCT VECTOR_DIM(v) FROM t_{datatype} WHERE v IS NOT NULL")
            ),
            vec![vec!["8"]]
        );
    }
    run(
        &e,
        &mut s,
        "CREATE TABLE u(id INT PRIMARY KEY,v VECTOR(3) NOT NULL,UNIQUE KEY k(v))",
    );
    run(
        &e,
        &mut s,
        "INSERT INTO u VALUES(1,'[1,2,3]'),(2,'[4,5,6]')",
    );
    assert_eq!(
        rows(
            &e,
            &mut s,
            "SELECT VECTOR_TO_STRING(v) FROM u WHERE v=TO_VECTOR('[1,2,3]')"
        ),
        vec![vec!["[1,2,3]"]]
    );
    assert_eq!(
        rows(
            &e,
            &mut s,
            "SELECT VECTOR_TO_STRING(v),COUNT(*) FROM u GROUP BY v"
        )
        .len(),
        2
    );
}

#[test]
fn audit93_decorrelation_respects_alias_shadowing() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    for sql in [
        "CREATE TABLE t(id INT PRIMARY KEY,k INT NOT NULL,v INT NOT NULL)",
        "INSERT INTO t VALUES(1,10,2),(2,20,99),(3,10,1)",
    ] {
        run(&e, &mut s, sql);
    }
    assert_eq!(
        rows(
            &e,
            &mut s,
            "SELECT t.id FROM t WHERE t.id NOT IN(SELECT t.v FROM t AS x) ORDER BY t.id"
        ),
        vec![vec!["1"], vec!["2"], vec!["3"]]
    );
    run(&e, &mut s, "CREATE TABLE u(id INT PRIMARY KEY,k INT,v INT)");
    run(
        &e,
        &mut s,
        "INSERT INTO u VALUES(1,10,100),(2,20,200),(3,30,300)",
    );
    assert_eq!(rows(&e,&mut s,"SELECT t.id,u.id FROM t JOIN u ON t.id=u.id WHERE EXISTS(SELECT 1 FROM t x,t y WHERE x.id=y.id AND x.k=u.k AND t.v=2)"), vec![vec!["1","1"]]);
}

#[test]
fn audit93_outer_join_runtime_filter_cannot_invent_null_rows() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    for sql in [
        "CREATE TABLE a(id INT NOT NULL)",
        "CREATE TABLE b(id INT NOT NULL,a_id INT NOT NULL,k INT)",
        "CREATE TABLE c(id INT NOT NULL,k INT)",
        "INSERT INTO a VALUES(1),(2)",
        "INSERT INTO b VALUES(1,1,999),(2,2,999)",
        "INSERT INTO c VALUES(1,NULL),(2,1)",
    ] {
        run(&e, &mut s, sql);
    }
    for query in [
        "SELECT a.id,b.k,c.k FROM a LEFT JOIN b ON a.id=b.a_id INNER JOIN c ON b.k<=>c.k",
        "SELECT b.k,a.id,c.k FROM b RIGHT JOIN a ON b.a_id=a.id INNER JOIN c ON b.k<=>c.k",
        "SELECT a.id,b.k,c.k FROM a FULL OUTER JOIN b ON a.id=b.a_id INNER JOIN c ON b.k<=>c.k",
    ] {
        assert!(rows(&e, &mut s, query).is_empty(), "{query}");
    }
}

#[test]
fn audit93_ddl_tombstones_and_default_dependencies() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    for sql in [
        "CREATE TABLE t(id INT PRIMARY KEY,b INT)",
        "INSERT INTO t VALUES(1,10)",
        "ALTER TABLE t DROP b",
        "ALTER TABLE t ADD b INT",
    ] {
        run(&e, &mut s, sql);
    }
    assert!(e
        .execute_with_session(&mut s, "ALTER TABLE t MODIFY b INT NOT NULL")
        .is_err());
    run(&e, &mut s, "ALTER TABLE t CHANGE b c INT");
    run(&e, &mut s, "ALTER TABLE t CHANGE c b INT");
    run(&e, &mut s, "CREATE TABLE d(a INT,b INT DEFAULT (a+1))");
    for sql in ["ALTER TABLE d DROP a", "ALTER TABLE d ADD c INT,DROP a"] {
        assert!(e.execute_with_session(&mut s, sql).is_err(), "{sql}");
    }
    run(&e, &mut s, "INSERT INTO d(a) VALUES(10)");
    assert_eq!(rows(&e, &mut s, "SELECT * FROM d"), vec![vec!["10", "11"]]);
}

#[test]
fn audit93_year_list_routing_and_default_sequence() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    run(&e,&mut s,"CREATE TABLE y(y YEAR) PARTITION BY LIST(y)(PARTITION p0 VALUES IN(0,120),PARTITION p1 VALUES IN(2020))");
    run(&e, &mut s, "INSERT INTO y VALUES(2020),(0)");
    assert_eq!(
        rows(&e, &mut s, "SELECT y FROM y PARTITION(p1)"),
        vec![vec!["2020"]]
    );
    assert_eq!(
        rows(&e, &mut s, "SELECT y FROM y PARTITION(p0)"),
        vec![vec!["0000"]]
    );
    run(&e, &mut s, "CREATE SEQUENCE seq START WITH 7");
    run(
        &e,
        &mut s,
        "CREATE TABLE d(id BIGINT DEFAULT NEXTVAL('seq'))",
    );
    run(&e, &mut s, "INSERT INTO d VALUES(DEFAULT),(DEFAULT)");
    assert_eq!(
        rows(&e, &mut s, "SELECT id FROM d ORDER BY id"),
        vec![vec!["7"], vec!["8"]]
    );
    assert!(e
        .execute_with_session(&mut s, "CREATE TABLE bad(id INT,r BIGINT DEFAULT (ROWID))")
        .is_err());
}

#[test]
fn audit93_window_variable_outputs_obey_budget_and_release_on_error() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    run(
        &e,
        &mut s,
        "CREATE TABLE w(id INT PRIMARY KEY,pad VARCHAR(1024))",
    );
    run(
        &e,
        &mut s,
        &format!(
            "INSERT INTO w VALUES {}",
            (0..80)
                .map(|i| format!("({i},'{}')", "x".repeat(512)))
                .collect::<Vec<_>>()
                .join(",")
        ),
    );
    for expr in [
        "JSON_ARRAYAGG(pad) OVER(ORDER BY id)",
        "JSON_OBJECTAGG(id,pad) OVER(ORDER BY id)",
        "FIRST_VALUE(pad) OVER(ORDER BY id)",
        "LAST_VALUE(pad) OVER(ORDER BY id)",
        "NTH_VALUE(pad,1) OVER(ORDER BY id)",
        "LAG(pad,0) OVER(ORDER BY id)",
        "LEAD(pad,0) OVER(ORDER BY id)",
    ] {
        let budget = std::sync::Arc::new(crate::engine::executor::mem_budget::MemBudget::new(
            32 * 1024,
        ));
        let result = crate::engine::executor::mem_budget::with_query_budget(budget.clone(), || {
            e.execute_with_session(&mut s, &format!("SELECT {expr} FROM w"))
                .and_then(QueryResponse::materialize)
        });
        assert_eq!(result.unwrap_err().code(), 1037, "{expr}");
        assert_eq!(budget.used(), 0, "reservation leaked after {expr}");
        assert_eq!(rows(&e, &mut s, "SELECT 1"), vec![vec!["1"]]);
    }
    assert_eq!(
        rows(
            &e,
            &mut s,
            "SELECT JSON_ARRAYAGG(pad) OVER(ORDER BY id) FROM w WHERE id<2"
        )
        .len(),
        2
    );
}

#[test]
fn audit93_set_scopes_and_dotted_names_are_canonical() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    let global = rows(&e, &mut s, "SELECT @@GLOBAL.autocommit");
    run(&e, &mut s, "SET autocommit=0,GLOBAL max_connections=503");
    assert_eq!(rows(&e, &mut s, "SELECT @@GLOBAL.autocommit"), global);
    assert_eq!(
        rows(&e, &mut s, "SELECT @@SESSION.autocommit"),
        vec![vec!["0"]]
    );
    run(&e, &mut s, "SET autocommit=1");
    run(&e, &mut s, "SET @a=1,GLOBAL max_connections=501");
    run(&e, &mut s, "SET GLOBAL max_connections=502,@b=2");
    assert_eq!(rows(&e, &mut s, "SELECT @a,@b"), vec![vec!["1", "2"]]);
    run(&e, &mut s, "SET @@GLOBAL.validate_password.length=12");
    run(&e, &mut s, "SET @`a.b`=13");
    assert_eq!(
        rows(
            &e,
            &mut s,
            "SELECT @@GLOBAL.validate_password.length,@`a.b`"
        ),
        vec![vec!["12", "13"]]
    );
    let parsed = crate::parser::parse_statement("SET @@PERSIST.max_connections=504").unwrap();
    let Statement::Set(assignments) = parsed else {
        panic!()
    };
    assert_eq!(assignments[0].scope, Some(crate::parser::SetScope::Persist));
    assert_eq!(assignments[0].name, "max_connections");
}

#[test]
fn audit93_window_enum_set_ordinals_and_count_nonnumeric() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    for sql in ["CREATE TABLE w(id INT PRIMARY KEY,en ENUM('z','a'),st SET('z','a'),p VARCHAR(10),g GEOMETRY,v VECTOR(2))", "INSERT INTO w VALUES(1,'z','z','alpha',POINT(1,2),'[1,2]'),(2,'a','a','beta',POINT(2,3),'[2,3]'),(3,NULL,NULL,NULL,NULL,NULL)"] {run(&e,&mut s,sql);}
    let actual = rows(
        &e,
        &mut s,
        "SELECT id,SUM(en) OVER(),SUM(st) OVER(),ROW_NUMBER() OVER(ORDER BY en) FROM w ORDER BY id",
    );
    assert_eq!(
        actual.iter().map(|row| row[1].clone()).collect::<Vec<_>>(),
        vec!["3", "3", "3"]
    );
    assert_eq!(
        actual.iter().map(|row| row[2].clone()).collect::<Vec<_>>(),
        vec!["3", "3", "3"]
    );
    assert_eq!(
        actual.iter().map(|row| row[3].clone()).collect::<Vec<_>>(),
        vec!["2", "3", "1"]
    );
    assert_eq!(rows(&e,&mut s,"SELECT COUNT(g) OVER(ORDER BY id ROWS 1 PRECEDING),COUNT(v) OVER(ORDER BY id ROWS 1 PRECEDING),COUNT(p) OVER(ORDER BY id ROWS 1 PRECEDING) FROM w ORDER BY id"),vec![vec!["1","1","1"],vec!["2","2","2"],vec!["1","1","1"]]);
    assert_eq!(s.warning_count(), 0);
}

#[test]
fn audit93_set_operations_const_windows_and_found_rows() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    assert_eq!(
        rows(&e, &mut s, "SELECT 1,ROW_NUMBER() OVER()"),
        vec![vec!["1", "1"]]
    );
    run(&e, &mut s, "CREATE TABLE t(id INT)");
    run(&e, &mut s, "INSERT INTO t VALUES(1),(2),(3)");
    run(&e, &mut s, "SET sql_select_limit=2");
    assert_eq!(
        rows(&e, &mut s, "SELECT id FROM t UNION ALL SELECT id FROM t").len(),
        2
    );
    run(&e, &mut s, "SET sql_select_limit=0");
    assert!(rows(&e, &mut s, "SELECT 1").is_empty());
    run(&e, &mut s, "SET sql_select_limit=18446744073709551615");
    assert_eq!(
        rows(
            &e,
            &mut s,
            "SELECT SQL_CALC_FOUND_ROWS id FROM t UNION ALL SELECT id FROM t LIMIT 1"
        )
        .len(),
        1
    );
    assert_eq!(rows(&e, &mut s, "SELECT FOUND_ROWS()"), vec![vec!["6"]]);
    assert!(rows(&e, &mut s, "SELECT SQL_CALC_FOUND_ROWS 1 LIMIT 0").is_empty());
    assert_eq!(rows(&e, &mut s, "SELECT FOUND_ROWS()"), vec![vec!["1"]]);
}

#[test]
fn audit93_cte_snapshot_and_unreferenced_recursion() {
    let (_dir, e) = fixture();
    let mut a = SessionContext::default();
    let mut b = SessionContext::default();
    assert_eq!(
        rows(
            &e,
            &mut a,
            "WITH RECURSIVE r(n) AS(SELECT 1 UNION ALL SELECT n+1 FROM r) SELECT 42"
        ),
        vec![vec!["42"]]
    );
    run(&e, &mut a, "CREATE TABLE t(id INT PRIMARY KEY,v INT)");
    run(&e, &mut a, "INSERT INTO t VALUES(1,10)");
    run(
        &e,
        &mut a,
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
    );
    run(&e, &mut a, "BEGIN");
    assert_eq!(rows(&e, &mut a, "SELECT v FROM t"), vec![vec!["10"]]);
    run(&e, &mut b, "UPDATE t SET v=20");
    assert_eq!(
        rows(
            &e,
            &mut a,
            "WITH c AS(SELECT * FROM t) SELECT a.v,b.v FROM c a JOIN c b ON a.id=b.id"
        ),
        vec![vec!["10", "10"]]
    );
    run(&e, &mut a, "ROLLBACK");
    assert!(e.execute_with_session(&mut a,"WITH t AS(SELECT 42 AS id) SELECT * FROM t FOR SYSTEM_TIME AS OF '2026-01-01 00:00:00'").is_err());
}

#[test]
fn audit93_expression_text_binary_and_json_paths() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    assert_eq!(
        rows(&e, &mut s, "SELECT ELT(1,10,2,100),ELT(2,10,2,100)"),
        vec![vec!["10", "2"]]
    );
    run(
        &e,
        &mut s,
        "CREATE TABLE t(id INT PRIMARY KEY,j JSON,n INT)",
    );
    run(
        &e,
        &mut s,
        "INSERT INTO t VALUES(1,'{\"a\":1,\"b\":2}',1),(2,'{\"a\":3}',2),(3,NULL,3)",
    );
    assert_eq!(
        rows(
            &e,
            &mut s,
            "SELECT id FROM t WHERE ELT(n,10,2,100)<'5' ORDER BY ELT(n,10,2,100)"
        ),
        vec![vec!["1"], vec!["3"], vec!["2"]]
    );
    assert_eq!(
        rows(&e, &mut s, "SELECT JSON_KEYS(j->'$[0]') FROM t ORDER BY id"),
        vec![vec!["[\"a\", \"b\"]"], vec!["[\"a\"]"], vec!["NULL"]]
    );
    assert_eq!(rows(&e,&mut s,"SELECT FIND_IN_SET('a' COLLATE utf8mb4_general_ci,'a '),FIND_IN_SET('a ' COLLATE utf8mb4_general_ci,'a')"),vec![vec!["0","0"]]);
    assert_eq!(rows(&e,&mut s,"SELECT HEX(FROM_BASE64(CONCAT('YW',CHAR(11),'Jj'))),HEX(FROM_BASE64(CONCAT('YW',CHAR(12),'Jj')))"),vec![vec!["616263","616263"]]);
    assert_eq!(
        rows(&e, &mut s, "SELECT HEX(CAST(X'FF' AS CHAR))"),
        vec![vec!["NULL"]]
    );
    assert!(s.warning_count() > 0);
}

#[test]
fn audit93_charset_octets_and_paired_defaults() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    run(&e,&mut s,"CREATE TABLE c(id INT PRIMARY KEY,l TEXT CHARACTER SET latin1,g VARCHAR(10) CHARACTER SET gbk COLLATE gbk_bin)");
    run(&e, &mut s, "INSERT INTO c VALUES(1,'é','中')");
    assert_eq!(
        rows(&e, &mut s, "SELECT LENGTH(l),OCTET_LENGTH(l) FROM c"),
        vec![vec!["1", "1"]]
    );
    assert_eq!(rows(&e,&mut s,"SELECT BIT_LENGTH(l),HEX(CAST(l AS BINARY)),HEX(CONVERT(g USING binary)),ORD(g) FROM c"),vec![vec!["8","E9","D6D0","54992"]]);
    run(&e, &mut s, "SET GLOBAL collation_connection='utf8mb4_bin'");
    run(&e, &mut s, "SET GLOBAL character_set_connection='latin1'");
    assert_eq!(
        rows(
            &e,
            &mut s,
            "SELECT @@GLOBAL.character_set_connection,@@GLOBAL.collation_connection"
        ),
        vec![vec!["latin1", "latin1_swedish_ci"]]
    );
    let mut fresh = SessionContext::default();
    assert_eq!(
        rows(
            &e,
            &mut fresh,
            "SELECT @@character_set_connection,@@collation_connection"
        ),
        vec![vec!["latin1", "latin1_swedish_ci"]]
    );
    run(&e, &mut s, "SET collation_database='utf8mb4_bin'");
    assert_eq!(
        rows(
            &e,
            &mut s,
            "SELECT @@character_set_database,@@collation_database"
        ),
        vec![vec!["utf8mb4", "utf8mb4_bin"]]
    );
    for collation in [
        "gbk_chinese_ci",
        "gb18030_chinese_ci",
        "utf8mb4_unicode_520_ci",
        "utf8mb4_turkish_ci",
        "utf8mb4_swedish_ci",
        "latin1_general_cs",
    ] {
        assert_eq!(
            e.execute_with_session(&mut s, &format!("SELECT 'a' COLLATE {collation}"))
                .unwrap_err()
                .code(),
            1235,
            "{collation}"
        );
    }
}

#[test]
fn audit93_json_table_and_wide_json_storage() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    assert_eq!(rows(&e,&mut s,"SELECT * FROM JSON_TABLE('{\"s\":\"abcdef\"}','$' COLUMNS(s VARCHAR(3) PATH '$.s' NULL ON ERROR)) jt"),vec![vec!["NULL"]]);
    assert_eq!(rows(&e,&mut s,"SELECT * FROM JSON_TABLE('{\"s\":\"abcdef\"}','$' COLUMNS(s VARCHAR(3) PATH '$.s' DEFAULT '\"err\"' ON ERROR)) jt"),vec![vec!["err"]]);
    assert!(e.execute_with_session(&mut s,"SELECT * FROM JSON_TABLE('{\"s\":\"abcdef\"}','$' COLUMNS(s VARCHAR(3) PATH '$.s' ERROR ON ERROR)) jt").is_err());
    assert_eq!(rows(&e,&mut s,"SELECT * FROM JSON_TABLE('{\"b\":true,\"f\":false}','$' COLUMNS(b VARCHAR(10) PATH '$.b',f CHAR(10) PATH '$.f')) jt"),vec![vec!["true","false"]]);
    assert_eq!(
        rows(
            &e,
            &mut s,
            &format!(
                "SELECT JSON_TYPE(CAST('{}' AS JSON)),JSON_STORAGE_SIZE(CAST('{}' AS JSON))",
                "9".repeat(70),
                "9".repeat(70)
            )
        ),
        vec![vec!["DOUBLE", "9"]]
    );
}

#[test]
fn audit93_spatial_boundaries_and_text_metadata() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    assert_eq!(rows(&e,&mut s,"SELECT ST_AsText(ST_Simplify(ST_GeomFromText('LINESTRING(0 0,100 0,1 0)'),0.1)),ST_IsSimple(ST_GeomFromText('LINESTRING(0 0,0 0)')),ST_AsText(ST_Envelope(ST_GeomFromText('GEOMETRYCOLLECTION EMPTY')))"),vec![vec!["LINESTRING(0 0,100 0,1 0)","0","GEOMETRYCOLLECTION EMPTY"]]);
    for geometry in [
        "GEOMETRYCOLLECTION(POLYGON((0 0,10 0,10 10,0 10,0 0)),POINT(0 0))",
        "GEOMETRYCOLLECTION(LINESTRING(0 0,10 0),POINT(0 0))",
    ] {
        assert_eq!(
            rows(
                &e,
                &mut s,
                &format!("SELECT ST_Contains(ST_GeomFromText('{geometry}'),POINT(0,0))")
            ),
            vec![vec!["1"]]
        );
    }
    assert_eq!(rows(&e,&mut s,"SELECT CHARSET(ST_GeoHash(POINT(10,20),8)),CHARSET(ST_GeometryType(POINT(1,2))),CHARSET(ST_AsText(POINT(1,2)))"),vec![vec!["utf8mb4","utf8mb4","utf8mb4"]]);
}

#[test]
fn audit93_vector_query_precision_zero_null_and_identity() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    run(
        &e,
        &mut s,
        "CREATE TABLE v(id INT PRIMARY KEY,v VECTOR(2,FLOAT16))",
    );
    run(&e, &mut s, "INSERT INTO v VALUES(1,'[1,0]'),(2,'[0,1]')");
    assert_ne!(
        rows(
            &e,
            &mut s,
            "SELECT L2_DISTANCE(v,'[1.0004,0]') FROM v WHERE id=1"
        ),
        vec![vec!["0"]]
    );
    assert_eq!(
        rows(
            &e,
            &mut s,
            "SELECT id FROM v ORDER BY COSINE_DISTANCE(v,'[0,0]') LIMIT 2"
        )
        .len(),
        2
    );
    run(
        &e,
        &mut s,
        "PREPARE q FROM 'SELECT id,L2_DISTANCE(v,?) AS d FROM v ORDER BY d LIMIT 2'",
    );
    run(&e, &mut s, "SET @q=NULL");
    assert_eq!(
        rows(&e, &mut s, "EXECUTE q USING @q")
            .iter()
            .map(|row| row[1].clone())
            .collect::<Vec<_>>(),
        vec!["NULL", "NULL"]
    );
    for datatype in ["FLOAT16", "BFLOAT16", "INT8"] {
        assert_eq!(rows(&e,&mut s,&format!("SELECT COSINE_DISTANCE(TO_VECTOR('[1,1,1,1,1,1,1]','{datatype}'),TO_VECTOR('[1,1,1,1,1,1,1]','{datatype}'))")),vec![vec!["0"]]);
    }
}

#[test]
fn audit93_alter_syntax_and_using_subquery_scopes() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    for sql in ["CREATE TABLE t(id INT PRIMARY KEY,a INT,b INT,KEY k(a))","ALTER TABLE t ADD(c1 INT,c2 INT),ADD(c3 INT,c4 INT)","ALTER TABLE t RENAME INDEX k TO k2,ALGORITHM=INPLACE","ALTER TABLE t ALTER a SET INVISIBLE","ALTER TABLE t ALTER COLUMN b SET INVISIBLE,ALGORITHM=INSTANT","CREATE TABLE generated(id INT,s VARCHAR(20),g VARCHAR(20) AS(s COLLATE utf8mb4_bin) VIRTUAL)","CREATE TABLE u1(id INT,a INT)","CREATE TABLE u2(id INT,b INT)","CREATE TABLE u3(x INT)","INSERT INTO u1 VALUES(1,10)","INSERT INTO u2 VALUES(1,20),(2,30)","INSERT INTO u3 VALUES(2)"]{run(&e,&mut s,sql);}
    assert_eq!(rows(&e, &mut s, "TABLE u1 UNION TABLE u1").len(), 1);
    assert_eq!(
        rows(&e, &mut s, "SELECT * FROM(TABLE u2) d ORDER BY id").len(),
        2
    );
    assert_eq!(rows(&e,&mut s,"SELECT id,a,b FROM u1 RIGHT JOIN u2 USING(id) WHERE EXISTS(SELECT 1 FROM u3 WHERE x=id)"),vec![vec!["2","NULL","30"]]);
    assert_eq!(rows(&e,&mut s,"SELECT id FROM u1 RIGHT JOIN u2 USING(id) WHERE EXISTS(SELECT 1 FROM u1 z WHERE z.id=id) ORDER BY id"),vec![vec!["1"],vec!["2"]]);
}

#[test]
fn audit93_show_create_quoting_and_native_scalar_round_trip() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    run(&e,&mut s,"CREATE TABLE t(id INT PRIMARY KEY,a INT,g INT AS(a IS TRUE),d DATETIME,y INT AS(EXTRACT(YEAR FROM d)))");
    let ddl = rows(&e, &mut s, "SHOW CREATE TABLE t")[0][1].clone();
    assert!(
        ddl.contains("IS TRUE") && ddl.contains("EXTRACT(YEAR FROM"),
        "{ddl}"
    );
    crate::parser::parse_statement(&ddl).unwrap();
    run(&e, &mut s, "SET sql_quote_show_create=0");
    let ddl = rows(&e, &mut s, "SHOW CREATE TABLE t")[0][1].clone();
    assert!(ddl.starts_with("CREATE TABLE t ("), "{ddl}");
    crate::parser::parse_statement(&ddl).unwrap();
    run(&e, &mut s, "SET sql_quote_show_create=1");
    assert!(rows(&e, &mut s, "SHOW CREATE TABLE t")[0][1].starts_with("CREATE TABLE `t`"));
}

#[test]
fn audit93_set_validation_rolls_back_users_and_resolves_staged_defaults() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    run(&e, &mut s, "SET @a=10");
    assert!(e
        .execute_with_session(&mut s, "SET @a=99,max_connections=123")
        .is_err());
    assert_eq!(rows(&e, &mut s, "SELECT @a"), vec![vec!["10"]]);
    let before = rows(&e, &mut s, "SELECT @@GLOBAL.max_connections");
    assert!(e
        .execute_with_session(
            &mut s,
            "SET @@PERSIST.max_connections=888,@@PERSIST.sql_mode='PAD_CHAR_TO_FULL_LENGTH'"
        )
        .is_err());
    assert_eq!(rows(&e, &mut s, "SELECT @@GLOBAL.max_connections"), before);
    assert!(rows(&e,&mut s,"SELECT * FROM performance_schema.persisted_variables WHERE VARIABLE_NAME='max_connections'").is_empty());
    run(
        &e,
        &mut s,
        "SET GLOBAL sort_buffer_size=65536,SESSION sort_buffer_size=DEFAULT",
    );
    assert_eq!(
        rows(&e, &mut s, "SELECT @@sort_buffer_size"),
        vec![vec!["65536"]]
    );
}

#[test]
fn audit93_lowered_scalar_functions_round_trip_and_execute_in_generated_columns() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    for sql in [
        "CREATE VIEW v AS SELECT CHAR(65 USING utf8mb4) AS c,WEIGHT_STRING('abc' AS CHAR(5)) AS w",
        "CREATE TABLE a(id INT PRIMARY KEY,n INT,g INT AS(INTERVAL(n,10,20)) VIRTUAL)",
        "CREATE TABLE b(id INT PRIMARY KEY,j JSON,g TINYINT AS(1 MEMBER OF(j)) VIRTUAL)",
        "CREATE TABLE c(id INT PRIMARY KEY,g VARCHAR(10) AS(CHAR(65 USING utf8mb4)) VIRTUAL)",
        "INSERT INTO a(id,n) VALUES(1,15)",
        "INSERT INTO b(id,j) VALUES(1,'[1,2]')",
        "INSERT INTO c(id) VALUES(1)",
    ] {
        run(&e, &mut s, sql);
    }
    assert_eq!(rows(&e, &mut s, "SELECT g FROM a"), vec![vec!["1"]]);
    assert_eq!(rows(&e, &mut s, "SELECT g FROM b"), vec![vec!["1"]]);
    assert_eq!(rows(&e, &mut s, "SELECT g FROM c"), vec![vec!["A"]]);
    let ddl = rows(&e, &mut s, "SHOW CREATE VIEW v")[0][1].clone();
    assert!(
        !ddl.contains("CHAR_USING") && !ddl.contains("WEIGHT_STRING_TYPED"),
        "{ddl}"
    );
}

#[test]
fn audit93_ordered_locking_and_dml_recheck_after_wait() {
    use std::time::{Duration, Instant};
    let (_dir, engine) = fixture();
    let engine = std::sync::Arc::new(engine);
    let mut writer = SessionContext::default();
    writer.connection_id = 101;
    run(
        &engine,
        &mut writer,
        "CREATE TABLE q(id INT PRIMARY KEY,active INT,score INT)",
    );
    for (kind, sql) in [
        "SELECT id,score FROM q WHERE active=1 ORDER BY score DESC LIMIT 1 FOR UPDATE",
        "UPDATE q SET active=0 WHERE active=1 ORDER BY score DESC LIMIT 1",
        "DELETE FROM q WHERE active=1 ORDER BY score DESC LIMIT 1",
    ]
    .into_iter()
    .enumerate()
    {
        run(&engine, &mut writer, "TRUNCATE TABLE q");
        run(
            &engine,
            &mut writer,
            "INSERT INTO q VALUES(1,1,100),(2,1,90),(3,1,80)",
        );
        run(&engine, &mut writer, "BEGIN");
        run(&engine, &mut writer, "UPDATE q SET score=1 WHERE id=1");
        let e = engine.clone();
        let sql = sql.to_string();
        let worker = std::thread::spawn(move || {
            let mut reader = SessionContext::default();
            reader.connection_id = 102;
            run(&e, &mut reader, "BEGIN");
            let result = e
                .execute_with_session(&mut reader, &sql)
                .and_then(QueryResponse::materialize);
            run(&e, &mut reader, "COMMIT");
            result
        });
        let deadline = Instant::now() + Duration::from_secs(5);
        while engine.db_handle().mysql_status().active_lock_waits == 0 {
            assert!(Instant::now() < deadline, "reader did not wait");
            std::thread::sleep(Duration::from_millis(5));
        }
        run(&engine, &mut writer, "COMMIT");
        let result = worker.join().unwrap().unwrap();
        if let QueryResponse::ResultSet(result) = result {
            assert_eq!(result.rows, vec![vec![Value::Int(2), Value::Int(90)]]);
        }
        let actual = rows(
            &engine,
            &mut writer,
            "SELECT id,active,score FROM q ORDER BY id",
        );
        let expected = match kind {
            0 => vec![
                vec!["1", "1", "1"],
                vec!["2", "1", "90"],
                vec!["3", "1", "80"],
            ],
            1 => vec![
                vec!["1", "1", "1"],
                vec!["2", "0", "90"],
                vec!["3", "1", "80"],
            ],
            _ => vec![vec!["1", "1", "1"], vec!["3", "1", "80"]],
        };
        assert_eq!(actual, expected);
    }
}

#[test]
fn audit93_real_rowid_column_can_be_used_in_default() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    run(
        &e,
        &mut s,
        "CREATE TABLE named(rowid INT,r INT DEFAULT(rowid+1))",
    );
    run(&e, &mut s, "INSERT INTO named(rowid) VALUES(7)");
    assert_eq!(
        rows(&e, &mut s, "SELECT * FROM named"),
        vec![vec!["7", "8"]]
    );
}

#[test]
fn audit93_skip_locked_releases_only_new_unreturned_rows() {
    let (_dir, e) = fixture();
    let mut a = SessionContext::default();
    let mut b = SessionContext::default();
    let mut c = SessionContext::default();
    a.connection_id = 201;
    b.connection_id = 202;
    c.connection_id = 203;
    for sql in [
        "CREATE TABLE a(id INT PRIMARY KEY)",
        "CREATE TABLE b(id INT PRIMARY KEY)",
        "INSERT INTO a VALUES(1),(2),(3)",
        "INSERT INTO b VALUES(1),(2)",
    ] {
        run(&e, &mut a, sql);
    }
    for inherited in [false, true] {
        run(&e, &mut a, "BEGIN");
        rows(&e, &mut a, "SELECT * FROM a WHERE id=1 FOR UPDATE");
        run(&e, &mut b, "BEGIN");
        if inherited {
            rows(&e, &mut b, "SELECT * FROM b WHERE id=1 FOR UPDATE");
        }
        run(&e, &mut b, "SAVEPOINT before_join");
        assert_eq!(rows(&e,&mut b,"SELECT a.id,b.id FROM a JOIN b ON a.id=b.id ORDER BY a.id LIMIT 1 FOR UPDATE SKIP LOCKED"),vec![vec!["2","2"]]);
        let result = e.execute_with_session(&mut c, "SELECT * FROM b WHERE id=1 FOR UPDATE NOWAIT");
        if inherited {
            assert_eq!(result.unwrap_err().code(), 3572);
        } else {
            assert!(result.is_ok());
        }
        run(&e, &mut b, "ROLLBACK TO before_join");
        run(&e, &mut b, "ROLLBACK");
        run(&e, &mut a, "ROLLBACK");
    }
    run(&e, &mut b, "BEGIN");
    assert_eq!(
        rows(
            &e,
            &mut b,
            "SELECT id FROM a ORDER BY id LIMIT 1 OFFSET 2 FOR UPDATE SKIP LOCKED"
        ),
        vec![vec!["3"]]
    );
    assert_eq!(
        rows(
            &e,
            &mut c,
            "SELECT id FROM a WHERE id IN(1,2) ORDER BY id FOR UPDATE NOWAIT"
        ),
        vec![vec!["1"], vec!["2"]]
    );
    run(&e, &mut b, "ROLLBACK");
}

#[test]
fn audit93_snapshot_views_reject_locks_and_dml_through_nested_views() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    run(&e, &mut s, "CREATE TABLE t(id INT PRIMARY KEY,v INT)");
    run(&e, &mut s, "INSERT INTO t VALUES(1,10)");
    run(&e, &mut s, "SET time_zone='+00:00'");
    let timestamp = rows(&e, &mut s, "SELECT NOW(6)")[0][0].clone();
    run(
        &e,
        &mut s,
        &format!("CREATE VIEW h AS SELECT * FROM t FOR SYSTEM_TIME AS OF '{timestamp}'"),
    );
    run(&e, &mut s, "CREATE VIEW nh AS SELECT * FROM h");
    run(
        &e,
        &mut s,
        "CREATE VIEW z AS SELECT * FROM t TABLESAMPLE BERNOULLI(0 PERCENT)",
    );
    run(&e, &mut s, "CREATE VIEW nz AS SELECT * FROM z");
    assert!(rows(&e, &mut s, "SELECT * FROM nz").is_empty());
    for view in ["h", "nh", "z", "nz"] {
        for mode in ["FOR UPDATE", "FOR SHARE"] {
            assert_eq!(
                e.execute_with_session(&mut s, &format!("SELECT * FROM {view} {mode}"))
                    .unwrap_err()
                    .code(),
                1235,
                "{view} {mode}"
            );
        }
        assert!(e
            .execute_with_session(&mut s, &format!("UPDATE {view} SET v=999"))
            .is_err());
        assert!(e
            .execute_with_session(&mut s, &format!("DELETE FROM {view}"))
            .is_err());
    }
    assert_eq!(rows(&e, &mut s, "SELECT * FROM t"), vec![vec!["1", "10"]]);
}

#[test]
fn audit93_sequence_defaults_are_consumed_once_and_survive_values_rewrites() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    for sql in [
        "CREATE SEQUENCE sq START WITH 100 INCREMENT BY 1",
        "CREATE TABLE sq_t(id BIGINT DEFAULT(NEXTVAL('sq')) PRIMARY KEY,v DOUBLE UNIQUE)",
        "INSERT INTO sq_t(v) VALUES(RAND())",
        "INSERT INTO sq_t(v) VALUES(id)",
        "INSERT INTO sq_t(id,v) VALUES(999,999)",
        "INSERT IGNORE INTO sq_t(v) VALUES(2)",
        "INSERT INTO sq_t(v) VALUES(3) AS n(k) ON DUPLICATE KEY UPDATE v=n.k",
        "REPLACE INTO sq_t(v) VALUES(4)",
        "PREPARE p FROM 'INSERT INTO sq_t(v) VALUES(?)'",
        "SET @v=5",
        "EXECUTE p USING @v",
        "SET @v=6",
        "EXECUTE p USING @v",
        "CREATE VIEW sq_v AS SELECT * FROM sq_t WHERE v>=0 WITH CHECK OPTION",
        "INSERT INTO sq_v(v) VALUES(7)",
    ] {
        run(&e, &mut s, sql);
    }
    assert_eq!(
        rows(&e, &mut s, "SELECT id FROM sq_t ORDER BY id"),
        vec![
            vec!["100"],
            vec!["101"],
            vec!["102"],
            vec!["103"],
            vec!["104"],
            vec!["105"],
            vec!["106"],
            vec!["107"],
            vec!["999"]
        ]
    );
    assert_eq!(
        rows(&e, &mut s, "SELECT v FROM sq_t WHERE id=101"),
        vec![vec!["101"]]
    );
    assert_eq!(rows(&e, &mut s, "SELECT NEXTVAL('sq')"), vec![vec!["108"]]);
    run(&e, &mut s, "INSERT INTO sq_v(v) SELECT 8");
    assert_eq!(
        rows(&e, &mut s, "SELECT id FROM sq_t WHERE v=8"),
        vec![vec!["109"]]
    );
    assert_eq!(rows(&e, &mut s, "SELECT NEXTVAL('sq')"), vec![vec!["110"]]);
}

#[test]
fn audit93_generated_member_preserves_boolean_and_numeric_candidates() {
    let root = std::path::Path::new("/tmp/mydb/audit-93-fixes-20261202/tests");
    std::fs::create_dir_all(root).unwrap();
    let _dir = tempfile::tempdir_in(root).unwrap();
    let e = open_strict_test_engine(_dir.path());
    let mut s = SessionContext::default();
    run(&e,&mut s,"CREATE TABLE mb(id INT PRIMARY KEY,j JSON,b TINYINT AS(TRUE MEMBER OF(j)) VIRTUAL,n TINYINT AS(1 MEMBER OF(j)) VIRTUAL,bs TINYINT AS(TRUE MEMBER OF(j)) STORED,KEY kb(bs))");
    run(
        &e,
        &mut s,
        "INSERT INTO mb(id,j) VALUES(1,'[true]'),(2,'[1]'),(3,'[false]'),(4,NULL)",
    );
    assert_eq!(
        rows(&e, &mut s, "SELECT b,n FROM mb ORDER BY id"),
        vec![
            vec!["1", "0"],
            vec!["0", "1"],
            vec!["0", "0"],
            vec!["NULL", "NULL"]
        ]
    );
    assert_eq!(
        rows(&e, &mut s, "SELECT id FROM mb FORCE INDEX(kb) WHERE bs=1"),
        vec![vec!["1"]]
    );
    drop(e);
    let reopened = open_strict_test_engine(_dir.path());
    let mut fresh = SessionContext::default();
    assert_eq!(
        rows(&reopened, &mut fresh, "SELECT bs FROM mb ORDER BY id"),
        vec![vec!["1"], vec!["0"], vec!["0"], vec!["NULL"]]
    );
}

#[test]
fn audit93_lowered_functions_preserve_nullable_booleans_and_column_weights() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    run(
        &e,
        &mut s,
        "CREATE TABLE nb(id INT,j JSON,g TINYINT AS((id>0) MEMBER OF(j)) VIRTUAL)",
    );
    run(
        &e,
        &mut s,
        "INSERT INTO nb(id,j) VALUES(1,'[true]'),(0,'[false]'),(NULL,'[null]')",
    );
    assert_eq!(
        rows(&e, &mut s, "SELECT g FROM nb ORDER BY id IS NULL,id"),
        vec![vec!["1"], vec!["1"], vec!["NULL"]]
    );
    run(&e,&mut s,"CREATE TABLE wg(id INT PRIMARY KEY,s VARCHAR(10) COLLATE utf8mb4_bin,g VARBINARY(64) AS(WEIGHT_STRING(s AS CHAR(5))) VIRTUAL)");
    run(&e, &mut s, "INSERT INTO wg(id,s) VALUES(1,'a'),(2,NULL)");
    assert_eq!(
        rows(&e, &mut s, "SELECT HEX(g) FROM wg ORDER BY id"),
        vec![vec!["000061000020000020000020000020"], vec!["NULL"]]
    );
}
