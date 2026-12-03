use super::*;

fn setup() -> (tempfile::TempDir, StorageQueryEngine, SessionContext) {
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_test_engine(dir.path());
    (dir, engine, SessionContext::default())
}

fn run(engine: &StorageQueryEngine, session: &mut SessionContext, sql: &str) -> QueryResponse {
    engine
        .execute_with_session(session, sql)
        .and_then(QueryResponse::materialize)
        .unwrap_or_else(|err| panic!("{sql}: {err:?}"))
}

fn rows(engine: &StorageQueryEngine, session: &mut SessionContext, sql: &str) -> Vec<Vec<String>> {
    let mut response = run(engine, session, sql);
    while let QueryResponse::MultiResult(mut results) = response {
        response = results.remove(0);
    }
    let QueryResponse::ResultSet(result) = response else {
        panic!("{sql}");
    };
    result
        .rows
        .iter()
        .map(|row| row.iter().map(Value::to_display_string).collect())
        .collect()
}

#[test]
fn release1201_timeout_overflow_and_padding_are_bounded() {
    let (_dir, engine, mut session) = setup();
    assert!(engine
        .execute_with_session(&mut session, "SELECT SLEEP(1e19)")
        .is_err());
    assert_eq!(
        rows(
            &engine,
            &mut session,
            "SELECT GET_LOCK('huge',1e30),RELEASE_LOCK('huge')"
        ),
        vec![vec!["1", "1"]]
    );
    assert_eq!(
        rows(
            &engine,
            &mut session,
            "SELECT LPAD('',4611686018427387904,'😀'),RPAD('',4611686018427387904,'😀')"
        ),
        vec![vec!["NULL", "NULL"]]
    );
    assert_eq!(
        rows(
            &engine,
            &mut session,
            "SELECT LPAD('x',4,'😀a'),RPAD('x',4,'😀a'),SLEEP(0)"
        ),
        vec![vec!["😀a😀x", "x😀a😀", "0"]]
    );
}

#[test]
fn release1201_enum_empty_member_keeps_ordinal_identity() {
    let (_dir, engine, mut session) = setup();
    run(
        &engine,
        &mut session,
        "CREATE TABLE t(id INT PRIMARY KEY,e ENUM('','a','b'),KEY(e))",
    );
    run(
        &engine,
        &mut session,
        "INSERT INTO t VALUES(1,''),(2,'a'),(3,'b')",
    );
    assert_eq!(rows(&engine, &mut session, "SELECT id,e=0,e<>0,e=1,CASE e WHEN 0 THEN 'zero' WHEN 1 THEN 'one' ELSE 'other' END FROM t ORDER BY id"), vec![vec!["1","0","1","1","one"],vec!["2","0","1","0","other"],vec!["3","0","1","0","other"]]);
    run(&engine, &mut session, "DELETE FROM t WHERE e=0");
    assert_eq!(
        rows(&engine, &mut session, "SELECT COUNT(*) FROM t"),
        vec![vec!["3"]]
    );
}

#[test]
fn release1201_regex_positions_and_zero_width_replacements() {
    let (_dir, engine, mut session) = setup();
    for (sql, expected) in [
        ("SELECT REGEXP_INSTR('abc','^b',2)", "2"),
        ("SELECT REGEXP_INSTR(_binary'abc',_binary'^b',2)", "2"),
        ("SELECT REGEXP_SUBSTR('abc','^b',2)", "NULL"),
        ("SELECT REGEXP_SUBSTR(_binary'abc',_binary'^b',2)", "NULL"),
        ("SELECT REGEXP_INSTR('abc','b',2)", "2"),
        ("SELECT REGEXP_REPLACE('','^$','X')", "X"),
        ("SELECT REGEXP_REPLACE('','.*','X')", "X"),
        ("SELECT REGEXP_REPLACE('ab','a*','X')", "XXbX"),
        ("SELECT REGEXP_REPLACE('aabb','a*','X')", "XXbXbX"),
    ] {
        assert_eq!(
            rows(&engine, &mut session, sql),
            vec![vec![expected]],
            "{sql}"
        );
    }
    run(
        &engine,
        &mut session,
        "CREATE TABLE t(id INT,s VARCHAR(20))",
    );
    run(&engine, &mut session, "INSERT INTO t VALUES(1,''),(2,'ab')");
    assert_eq!(
        rows(
            &engine,
            &mut session,
            "SELECT REGEXP_REPLACE(s,'^$','X'),REGEXP_REPLACE(s,'a*','X') FROM t ORDER BY id"
        ),
        vec![vec!["X", "X"], vec!["ab", "XXbX"]]
    );
}

#[test]
fn release1201_decorrelation_preserves_wildcard_schema_and_union() {
    let (_dir, engine, mut session) = setup();
    for sql in [
        "CREATE TABLE a(id INT PRIMARY KEY,v INT)",
        "CREATE TABLE b(id INT PRIMARY KEY,k INT)",
        "CREATE TABLE c(id INT PRIMARY KEY,k INT)",
        "INSERT INTO a VALUES(1,10),(2,20),(3,30)",
        "INSERT INTO b VALUES(1,1),(2,2),(3,2)",
        "INSERT INTO c VALUES(1,1)",
    ] {
        run(&engine, &mut session, sql);
    }
    let QueryResponse::ResultSet(result) = run(
        &engine,
        &mut session,
        "SELECT *, (SELECT COUNT(*) FROM b WHERE b.k=a.id) AS cnt FROM a ORDER BY a.id",
    ) else {
        panic!();
    };
    assert_eq!(
        result
            .columns
            .iter()
            .map(|column| column.name.as_str())
            .collect::<Vec<_>>(),
        ["id", "v", "cnt"]
    );
    assert_eq!(rows(&engine,&mut session,"SELECT * FROM a WHERE EXISTS(SELECT 1 FROM b JOIN c ON b.k=c.k WHERE b.k=a.id) UNION ALL SELECT id,v FROM a WHERE id=3"),vec![vec!["1","10"],vec!["3","30"]]);
    run(&engine,&mut session,"EXPLAIN SELECT a.id FROM a WHERE a.id NOT IN(SELECT b.id FROM b) AND a.id NOT IN(SELECT b.id FROM b)");
}

#[test]
fn release1201_derived_output_aliases_and_having_are_scoped() {
    let (_dir, engine, mut session) = setup();
    run(&engine, &mut session, "CREATE TABLE t(a INT,b INT)");
    run(
        &engine,
        &mut session,
        "INSERT INTO t VALUES(1,50),(1,60),(100,1),(100,2)",
    );
    assert_eq!(
        rows(
            &engine,
            &mut session,
            "SELECT * FROM(SELECT a AS b,SUM(b) AS s FROM t GROUP BY a)d WHERE d.s>10"
        ),
        vec![vec!["1", "110"]]
    );
    assert_eq!(
        rows(
            &engine,
            &mut session,
            "SELECT * FROM(SELECT a AS old_name FROM t ORDER BY old_name DESC LIMIT 1)d(new_name)"
        ),
        vec![vec!["100"]]
    );
}

#[test]
fn release1201_cte_pruning_keeps_aggregate_cardinality_and_group_aliases() {
    let (_dir, engine, mut session) = setup();
    run(&engine, &mut session, "CREATE TABLE t(a INT)");
    for populated in [false, true] {
        if populated {
            run(&engine, &mut session, "INSERT INTO t VALUES(1),(2),(3)");
        }
        assert_eq!(rows(&engine,&mut session,"WITH c AS(SELECT 1 AS k,COUNT(*) AS n FROM t) SELECT a.k,b.k FROM c a JOIN c b ON a.k=b.k"),vec![vec!["1","1"]]);
    }
    assert_eq!(
        rows(
            &engine,
            &mut session,
            "WITH c AS(SELECT a%2 AS k,COUNT(*) AS n FROM t GROUP BY k) SELECT SUM(n) FROM c"
        ),
        vec![vec!["3"]]
    );
}

#[test]
fn release1201_cte_union_aggregate_uses_positions_and_real_group_keys() {
    let (_dir, engine, mut session) = setup();
    for sql in [
        "CREATE TABLE a(k INT,v INT)",
        "CREATE TABLE b(x INT,y INT,k INT,v INT)",
        "INSERT INTO a VALUES(1,10),(2,20)",
        "INSERT INTO b VALUES(1,5,99,999),(2,7,88,888)",
    ] {
        run(&engine, &mut session, sql);
    }
    for projection in ["k,SUM(v) AS s", "1 AS k2,SUM(v) AS s"] {
        let sql=format!("WITH u AS(SELECT k,v FROM a UNION ALL SELECT x,y FROM b),g AS(SELECT {projection} FROM u GROUP BY k) SELECT s FROM g ORDER BY s");
        assert_eq!(
            rows(&engine, &mut session, &sql),
            vec![vec!["15"], vec!["27"]]
        );
    }
    assert_eq!(rows(&engine,&mut session,"WITH u(ck,cv) AS(SELECT k,v FROM a UNION ALL SELECT x,y FROM b),g AS(SELECT ck,SUM(cv) AS s FROM u GROUP BY ck)SELECT s FROM g ORDER BY s"),vec![vec!["15"],vec!["27"]]);
}

#[test]
fn release1201_routine_and_trigger_collations_survive_binding() {
    let (_dir, engine, mut session) = setup();
    run(
        &engine,
        &mut session,
        "CREATE PROCEDURE p(IN s VARCHAR(10) COLLATE utf8mb4_bin) SELECT s='a'",
    );
    assert_eq!(rows(&engine, &mut session, "CALL p('A')"), vec![vec!["0"]]);
    run(&engine,&mut session,"CREATE FUNCTION f(s VARCHAR(10) COLLATE utf8mb4_bin) RETURNS INT DETERMINISTIC RETURN s='a'");
    assert_eq!(
        rows(&engine, &mut session, "SELECT f('A')"),
        vec![vec!["0"]]
    );
    run(
        &engine,
        &mut session,
        "CREATE TABLE t(id INT PRIMARY KEY,s VARCHAR(10) COLLATE utf8mb4_bin)",
    );
    run(&engine, &mut session, "CREATE TABLE changes(n INT)");
    run(&engine, &mut session, "INSERT INTO t VALUES(1,'a')");
    run(&engine,&mut session,"CREATE TRIGGER tr AFTER UPDATE ON t FOR EACH ROW BEGIN IF NEW.s<>OLD.s THEN INSERT INTO changes VALUES(1); END IF; END");
    run(&engine, &mut session, "UPDATE t SET s='A'");
    assert_eq!(
        rows(&engine, &mut session, "SELECT COUNT(*) FROM changes"),
        vec![vec!["1"]]
    );
}

#[test]
fn release1201_generated_view_check_and_logical_order() {
    let (_dir, engine, mut session) = setup();
    run(
        &engine,
        &mut session,
        "CREATE TABLE t(a INT,g1 INT AS(a*2) STORED,g2 INT AS(g1+1) STORED)",
    );
    run(&engine, &mut session, "INSERT INTO t(a) VALUES(5)");
    run(
        &engine,
        &mut session,
        "CREATE VIEW v AS SELECT * FROM t WHERE g2<20 WITH CHECK OPTION",
    );
    assert!(engine
        .execute_with_session(&mut session, "UPDATE v SET a=20")
        .unwrap_err()
        .is(crate::error::catalog::ER_VIEW_CHECK_FAILED));
    assert!(engine
        .execute_with_session(
            &mut session,
            "ALTER TABLE t MODIFY g2 INT AS(g1+1) STORED FIRST"
        )
        .is_err());
    run(
        &engine,
        &mut session,
        "CREATE TABLE u(a INT,g1 INT AS(a*2) STORED,g2 INT AS(a+1) STORED)",
    );
    run(
        &engine,
        &mut session,
        "ALTER TABLE u MODIFY g2 INT AS(a+1) STORED FIRST",
    );
    run(
        &engine,
        &mut session,
        "ALTER TABLE u MODIFY g1 INT AS(g2+10) STORED",
    );
    run(&engine, &mut session, "INSERT INTO u(a) VALUES(5)");
    assert_eq!(
        rows(&engine, &mut session, "SELECT a,g1,g2 FROM u"),
        vec![vec!["5", "16", "6"]]
    );
}

#[test]
fn release1201_self_reference_and_multi_update_snapshot() {
    let (_dir, engine, mut session) = setup();
    run(
        &engine,
        &mut session,
        "CREATE TABLE node(id INT PRIMARY KEY,pid INT,FOREIGN KEY(pid) REFERENCES node(id))",
    );
    run(&engine, &mut session, "INSERT INTO node VALUES(10,10)");
    run(
        &engine,
        &mut session,
        "UPDATE node SET id=20,pid=20 WHERE id=10",
    );
    run(&engine, &mut session, "DELETE FROM node WHERE id=20");
    assert_eq!(
        rows(&engine, &mut session, "SELECT COUNT(*) FROM node"),
        vec![vec!["0"]]
    );
    run(
        &engine,
        &mut session,
        "CREATE TABLE t(id INT PRIMARY KEY,a INT,b INT)",
    );
    run(&engine, &mut session, "INSERT INTO t VALUES(1,10,20)");
    run(&engine, &mut session, "CREATE TABLE t2(id INT PRIMARY KEY)");
    run(&engine, &mut session, "INSERT INTO t2 VALUES(1)");
    run(
        &engine,
        &mut session,
        "UPDATE t JOIN t2 ON t.id=t2.id SET t.a=t.b,t.b=t.a",
    );
    assert_eq!(
        rows(&engine, &mut session, "SELECT a,b FROM t"),
        vec![vec!["20", "10"]]
    );
}

#[test]
fn release1201_user_variables_keep_context_in_prepare_and_call() {
    let (_dir, engine, mut session) = setup();
    run(&engine, &mut session, "CREATE TABLE t(id INT PRIMARY KEY)");
    run(&engine, &mut session, "INSERT INTO t VALUES(1),(2),(3)");
    run(&engine, &mut session, "SET @rn=0");
    run(
        &engine,
        &mut session,
        "PREPARE ps FROM 'SELECT id,@rn:=@rn+1 AS rn FROM t ORDER BY id'",
    );
    assert_eq!(
        rows(&engine, &mut session, "EXECUTE ps"),
        vec![vec!["1", "1"], vec!["2", "2"], vec!["3", "3"]]
    );
    run(
        &engine,
        &mut session,
        "CREATE PROCEDURE p() SELECT id,@rn:=@rn+1 AS rn FROM t ORDER BY id",
    );
    run(&engine, &mut session, "SET @rn=0");
    assert_eq!(
        rows(&engine, &mut session, "CALL p()"),
        vec![vec!["1", "1"], vec!["2", "2"], vec!["3", "3"]]
    );
}

#[test]
fn release1201_parser_sampling_and_routine_statement_boundaries() {
    for sql in [
        "UPDATE a JOIN b TABLESAMPLE BERNOULLI(0) ON a.id=b.id SET a.id=9",
        "UPDATE a TABLESAMPLE BERNOULLI(0) JOIN b ON a.id=b.id SET a.id=9",
        "DELETE a FROM a JOIN b TABLESAMPLE BERNOULLI(-50) ON a.id=b.id",
    ] {
        assert!(
            matches!(
                parse_statement(sql),
                Err(_) | Ok(Statement::Unsupported { .. })
            ),
            "{sql}"
        );
    }
    for sql in [
        "CREATE PROCEDURE p() BEGIN XA START 'x'; XA END 'x'; XA PREPARE 'x'; XA COMMIT 'x'; END",
        "CREATE PROCEDURE p() BEGIN BEGIN WORK; SELECT 1; COMMIT; END",
        "CREATE EVENT e ON SCHEDULE AT CURRENT_TIMESTAMP + INTERVAL 1 DAY DO BEGIN XA START 'x'; XA END 'x'; XA ROLLBACK 'x'; END",
    ] { parse_statement(sql).unwrap_or_else(|err|panic!("{sql}: {err:?}")); }
}

#[test]
fn release1201_parameter_restore_keeps_order_by_and_sampling_bindings() {
    let (_dir, engine, mut session) = setup();
    run(
        &engine,
        &mut session,
        "CREATE TABLE t(id INT PRIMARY KEY,v INT)",
    );
    run(&engine, &mut session, "INSERT INTO t VALUES(1,10),(2,20)");
    for (sql, params) in [
        (
            "SELECT id FROM t WHERE id>? ORDER BY v+? LIMIT 1",
            vec![Value::Int(0), Value::Int(1)],
        ),
        (
            "SELECT id FROM t TABLESAMPLE BERNOULLI(?) WHERE id>? ORDER BY id LIMIT 1",
            vec![Value::Int(100), Value::Int(0)],
        ),
    ] {
        let mut statement = parse_statement(sql).unwrap();
        let mut count = 0;
        crate::parser::number_statement_placeholders(&mut statement, &mut count);
        let response = QueryEngine::execute_parsed_with_params(
            &engine,
            &mut session,
            sql,
            Arc::new(statement),
            params,
            Arc::from(sql),
        )
        .unwrap()
        .materialize()
        .unwrap();
        let QueryResponse::ResultSet(result) = response else {
            panic!();
        };
        assert_eq!(result.rows, vec![vec![Value::Int(1)]], "{sql}");
    }
}

#[test]
fn release1202_shared_cte_union_aggregate_preserves_scoped_columns() {
    let (_dir, engine, mut session) = setup();
    for sql in [
        "CREATE DATABASE release1202_cte",
        "USE release1202_cte",
        "CREATE TABLE t1(k INT,v INT,a INT,b INT,s VARCHAR(20) COLLATE utf8mb4_general_ci)",
        "CREATE TABLE t2(k INT,v INT,x INT,y INT,s VARCHAR(20) COLLATE utf8mb4_general_ci)",
        "INSERT INTO t1 VALUES(1,10,1,10,'abc'),(2,20,2,20,'xyz')",
        "INSERT INTO t2 VALUES(99,999,1,5,'ABC'),(88,888,2,7,'XYZ')",
    ] {
        run(&engine, &mut session, sql);
    }
    for (producer, key) in [
        ("u AS(SELECT k,v FROM t1 UNION ALL SELECT x,y FROM t2)", "k"),
        (
            "u(ck,cv) AS(SELECT a,b FROM t1 UNION ALL SELECT x,y FROM t2)",
            "ck",
        ),
        (
            "u AS(SELECT a.k+0 AS k,a.v AS v FROM t1 a UNION ALL SELECT b.x,b.y FROM t2 b)",
            "k",
        ),
    ] {
        let value = if key == "ck" { "cv" } else { "v" };
        let sql = format!("WITH {producer},g AS(SELECT {key},SUM({value}) AS total FROM u GROUP BY {key}) SELECT a.{key},a.total FROM g a JOIN g b ON a.{key}=b.{key} ORDER BY a.{key}");
        assert_eq!(
            rows(&engine, &mut session, &sql),
            vec![vec!["1", "15"], vec!["2", "27"]],
            "{sql}"
        );
    }
    assert_eq!(
        rows(&engine, &mut session, "WITH u AS(SELECT s,v FROM t1 UNION ALL SELECT s,y FROM t2),g AS(SELECT s,SUM(v) AS total FROM u GROUP BY s) SELECT a.s,a.total FROM g a JOIN g b ON a.s=b.s ORDER BY a.s"),
        vec![vec!["abc", "15"], vec!["xyz", "27"]],
    );
}

#[test]
fn release1202_shared_cte_lateral_sources_remain_correlated() {
    let (_dir, engine, mut session) = setup();
    for sql in [
        "CREATE TABLE lp(id INT)",
        "CREATE TABLE lc(pid INT,score INT)",
        "INSERT INTO lp VALUES(1),(2),(3)",
        "INSERT INTO lc VALUES(1,5),(1,8),(2,3)",
    ] {
        run(&engine, &mut session, sql);
    }
    for source in [
        "lp,LATERAL(SELECT MAX(score) AS mx FROM lc WHERE lc.pid=lp.id)d",
        "lp LEFT JOIN LATERAL(SELECT score AS mx FROM lc WHERE lc.pid=lp.id ORDER BY score DESC LIMIT 1)d ON TRUE",
    ] {
        let sql = format!("WITH ct(pk,m) AS(SELECT lp.id,d.mx FROM {source}) SELECT a.pk,a.m,b.m FROM ct a JOIN ct b ON a.pk=b.pk ORDER BY a.pk");
        assert_eq!(rows(&engine, &mut session, &sql), vec![vec!["1", "8", "8"], vec!["2", "3", "3"], vec!["3", "NULL", "NULL"]], "{sql}");
        run(&engine, &mut session, &format!("EXPLAIN ANALYZE {sql}"));
    }
    assert_eq!(
        rows(&engine, &mut session, "WITH ct AS(SELECT lp.id,d.mx FROM lp,LATERAL(SELECT MAX(score) AS mx FROM lc WHERE lc.pid=lp.id)d UNION ALL SELECT 4,9) SELECT a.id,a.mx,b.mx FROM ct a JOIN ct b ON a.id=b.id ORDER BY a.id"),
        vec![vec!["1", "8", "8"], vec!["2", "3", "3"], vec!["3", "NULL", "NULL"], vec!["4", "9", "9"]],
    );
}

fn check_rebound_foreign_key_indexes(engine: &StorageQueryEngine, session: &mut SessionContext) {
    for (suffix, indexes, alter) in [
        (
            1,
            "PRIMARY KEY(pid,cid),KEY replacement(pid)",
            "DROP PRIMARY KEY",
        ),
        (
            2,
            "PRIMARY KEY(cid),KEY original(pid),KEY replacement(pid)",
            "DROP INDEX original",
        ),
        (
            3,
            "PRIMARY KEY(cid),KEY original(pid),KEY replacement(pid)",
            "DROP INDEX original,ADD COLUMN extra INT,ALGORITHM=COPY",
        ),
    ] {
        for sql in [
            format!("CREATE TABLE p{suffix}(id INT PRIMARY KEY)"),
            format!("INSERT INTO p{suffix} VALUES(1),(2)"),
            format!("CREATE TABLE c{suffix}(cid INT,pid INT,{indexes},FOREIGN KEY(pid) REFERENCES p{suffix}(id) ON UPDATE CASCADE ON DELETE CASCADE)"),
            format!("INSERT INTO c{suffix} VALUES(10,1)"),
            format!("ALTER TABLE c{suffix} {alter}"),
            format!("DELETE FROM p{suffix} WHERE id=2"),
            format!("UPDATE p{suffix} SET id=3 WHERE id=1"),
        ] {
            run(engine, session, &sql);
        }
        assert_eq!(
            rows(engine, session, &format!("SELECT cid,pid FROM c{suffix}")),
            vec![vec!["10", "3"]]
        );
    }
}

fn delete_rebound_foreign_key_children(engine: &StorageQueryEngine, session: &mut SessionContext) {
    for suffix in 1..=3 {
        run(
            engine,
            session,
            &format!("DELETE FROM p{suffix} WHERE id=3"),
        );
        assert!(rows(engine, session, &format!("SELECT cid FROM c{suffix}")).is_empty());
    }
}

#[test]
fn release1202_foreign_keys_rebind_after_index_ddl_and_reopen() {
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_strict_test_engine(dir.path());
    let mut session = SessionContext::default();
    check_rebound_foreign_key_indexes(&engine, &mut session);
    engine.db.checkpoint().unwrap();
    drop(engine);
    let engine = open_strict_test_engine(dir.path());
    delete_rebound_foreign_key_children(&engine, &mut session);
}

#[test]
fn release1202_memory_copy_rebinds_foreign_key_indexes() {
    let (_dir, engine, mut session) = setup();
    check_rebound_foreign_key_indexes(&engine, &mut session);
    delete_rebound_foreign_key_children(&engine, &mut session);
}

#[test]
fn release1202_set_operations_preserve_derived_column_aliases() {
    let (_dir, engine, mut session) = setup();
    run(&engine, &mut session, "CREATE TABLE t(id INT)");
    run(&engine, &mut session, "CREATE TABLE u(id INT)");
    run(&engine, &mut session, "INSERT INTO t VALUES(1),(2),(2)");
    run(&engine, &mut session, "INSERT INTO u VALUES(2),(3)");
    for (operation, expected) in [
        ("UNION", vec![vec!["1"], vec!["2"], vec!["3"]]),
        (
            "UNION ALL",
            vec![vec!["1"], vec!["2"], vec!["2"], vec!["3"]],
        ),
        ("INTERSECT", vec![vec!["2"]]),
        ("EXCEPT", vec![vec!["1"]]),
    ] {
        let sql = format!(
            "SELECT x FROM (SELECT id AS old_name FROM t GROUP BY id) d(x) {operation} SELECT id FROM u ORDER BY 1"
        );
        assert_eq!(rows(&engine, &mut session, &sql), expected, "{sql}");
    }
    assert_eq!(
        rows(
            &engine,
            &mut session,
            "SELECT x FROM (SELECT NULL FROM t GROUP BY id) d(x) INTERSECT SELECT id FROM u"
        ),
        Vec::<Vec<String>>::new()
    );
    assert_eq!(
        rows(&engine, &mut session,
            "SELECT y FROM t JOIN (SELECT id FROM u GROUP BY id) d(y) ON t.id=y UNION SELECT 3 ORDER BY 1"),
        vec![vec!["2"], vec!["3"]]
    );
}

#[test]
fn release1202_binary_prepared_user_assignments_drain_with_session_context() {
    let (_dir, engine, mut session) = setup();
    run(&engine, &mut session, "CREATE TABLE t(id INT PRIMARY KEY)");
    run(&engine, &mut session, "INSERT INTO t VALUES(1),(2),(3)");
    let sql = "SELECT id,@rn:=@rn+1 AS rn FROM t ORDER BY id";
    let parsed = Arc::new(parse_statement(sql).unwrap());
    let mut memo = crate::engine::api::PreparedSelectMemoState::default();
    for _ in 0..2 {
        run(&engine, &mut session, "SET @rn=0");
        assert!(QueryEngine::execute_prepared_select(
            &engine,
            &mut session,
            &mut memo,
            &parsed,
            sql,
            &[]
        )
        .is_none());
        let response = QueryEngine::execute_prepared_statement(
            &engine,
            &mut session,
            sql,
            parsed.as_ref().clone(),
        )
        .unwrap()
        .unwrap();
        let QueryResponse::ResultSet(result) = response.materialize().unwrap() else {
            panic!("expected prepared rows")
        };
        assert_eq!(
            result.rows,
            vec![
                vec![Value::Int(1), Value::Int(1)],
                vec![Value::Int(2), Value::Int(2)],
                vec![Value::Int(3), Value::Int(3)]
            ]
        );
        assert_eq!(rows(&engine, &mut session, "SELECT @rn"), vec![vec!["3"]]);
    }
}
