use super::support::execute_materialized;
use super::*;

fn directory() -> tempfile::TempDir {
    let root = std::path::Path::new("/tmp/mydb/p1-fixes/tests");
    std::fs::create_dir_all(root).unwrap();
    tempfile::tempdir_in(root).unwrap()
}

fn rows(engine: &StorageQueryEngine, session: &mut SessionContext, sql: &str) -> Vec<Vec<String>> {
    let response = execute_materialized(engine, session, sql)
        .unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    let QueryResponse::ResultSet(result) = response else {
        panic!("expected rows: {sql}");
    };
    result
        .rows
        .iter()
        .map(|row| row.iter().map(Value::to_display_string).collect())
        .collect()
}

#[test]
fn p1_issue_179_duplicate_set_declarations_survive_checkpoint_and_recovery() {
    let dir = directory();
    let members = (1..=64)
        .chain([1])
        .map(|n| format!("'{n}'"))
        .collect::<Vec<_>>()
        .join(",");
    {
        let engine = open_strict_test_engine(dir.path());
        let mut session = SessionContext::default();
        engine
            .execute_with_session(&mut session, "SET sql_mode=''")
            .unwrap();
        engine
            .execute_with_session(
                &mut session,
                &format!("CREATE TABLE s(id INT PRIMARY KEY, v SET({members}))"),
            )
            .unwrap();
        engine
            .execute_with_session(
                &mut session,
                "INSERT INTO s VALUES(1,'1'),(2,'64'),(3,9223372036854775808)",
            )
            .unwrap();
        assert_eq!(
            rows(&engine, &mut session, "SELECT v FROM s ORDER BY id"),
            vec![vec!["1"], vec!["64"], vec!["64"]]
        );
        engine.db.checkpoint().unwrap();
    }
    let engine = open_strict_test_engine(dir.path());
    let mut session = SessionContext::default();
    assert_eq!(
        rows(&engine, &mut session, "SELECT v FROM s ORDER BY id"),
        vec![vec!["1"], vec!["64"], vec!["64"]]
    );
    let create = rows(&engine, &mut session, "SHOW CREATE TABLE s");
    assert!(create[0][1].contains(&format!("set({members})")));
    let error = engine
        .execute_with_session(
            &mut session,
            &format!("CREATE TABLE invalid(v SET({members},'65'))"),
        )
        .unwrap_err();
    assert_eq!(error.code(), 1097);
}

#[test]
fn p1_issue_179_recovery_uses_the_declared_set_collation() {
    let dir = directory();
    let members = (1..64)
        .map(|n| format!("'{n}'"))
        .chain(["'a'".into(), "'A'".into()])
        .collect::<Vec<_>>()
        .join(",");
    {
        let engine = open_strict_test_engine(dir.path());
        let mut session = SessionContext::default();
        engine
            .execute_with_session(&mut session, "SET sql_mode=''")
            .unwrap();
        engine
            .execute_with_session(
                &mut session,
                &format!("CREATE TABLE s(v SET({members}) COLLATE utf8mb4_0900_ai_ci)"),
            )
            .unwrap();
        engine
            .execute_with_session(&mut session, "INSERT INTO s VALUES('A')")
            .unwrap();
        engine.db.checkpoint().unwrap();
        let error = engine
            .execute_with_session(
                &mut session,
                &format!("CREATE TABLE invalid(v SET({members}) COLLATE utf8mb4_0900_bin)"),
            )
            .unwrap_err();
        assert_eq!(error.code(), 1097);
    }
    let engine = open_strict_test_engine(dir.path());
    assert_eq!(
        rows(&engine, &mut SessionContext::default(), "SELECT v FROM s"),
        vec![vec!["a"]]
    );
}

#[test]
fn p1_issue_190_left_join_unsigned_runtime_filter_retains_unmatched_rows() {
    let dir = directory();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();
    for sql in [
        "CREATE TABLE tracks(id INT UNSIGNED PRIMARY KEY, name VARCHAR(100) NOT NULL)",
        "CREATE TABLE artists(id INT UNSIGNED PRIMARY KEY, name VARCHAR(100) NOT NULL)",
        "CREATE TABLE links(track INT UNSIGNED, artist INT UNSIGNED, PRIMARY KEY(track,artist))",
        "INSERT INTO tracks VALUES(1,'April In Paris'),(2,'Autumn In New York')",
        "INSERT INTO artists VALUES(1,'Vernon Duke')",
        "INSERT INTO links VALUES(1,1)",
    ] {
        engine.execute_with_session(&mut session, sql).unwrap();
    }
    assert_eq!(rows(&engine, &mut session, "SELECT CONCAT_WS(' ',tracks.name,artists.name),artists.name FROM tracks LEFT JOIN links ON tracks.id=links.track LEFT JOIN artists ON artists.id=links.artist WHERE CONCAT_WS(' ',tracks.name,artists.name) LIKE '%In%' ORDER BY tracks.id"), vec![vec!["April In Paris Vernon Duke","Vernon Duke"],vec!["Autumn In New York","NULL"]]);
}

#[test]
fn p1_issue_193_functional_index_overflow_rejects_and_rolls_back_the_statement() {
    let dir = directory();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();
    for sql in [
        "SET sql_mode='STRICT_TRANS_TABLES'",
        "CREATE TABLE t(id INT PRIMARY KEY, j JSON)",
        "CREATE INDEX fx ON t((CAST(j AS DECIMAL(2,1))))",
        "INSERT INTO t VALUES(1,CAST(1 AS JSON))",
        "BEGIN",
    ] {
        engine.execute_with_session(&mut session, sql).unwrap();
    }
    for sql in [
        "INSERT INTO t VALUES(2,CAST(2 AS JSON)),(3,CAST(1000 AS JSON))",
        "UPDATE t SET j=CAST(1000 AS JSON) WHERE id=1",
    ] {
        let error = engine.execute_with_session(&mut session, sql).unwrap_err();
        assert_eq!(error.code(), 3752, "{sql}: {error:?}");
        assert_eq!(error.sql_state().as_ref(), "22003");
        assert!(error.message().contains("'fx'"), "{error:?}");
        assert_eq!(
            rows(&engine, &mut session, "SELECT id,j FROM t ORDER BY id"),
            vec![vec!["1", "1"]]
        );
        assert_eq!(
            rows(
                &engine,
                &mut session,
                "SELECT id FROM t FORCE INDEX(fx) WHERE CAST(j AS DECIMAL(2,1))=1.0"
            ),
            vec![vec!["1"]]
        );
    }
    engine
        .execute_with_session(&mut session, "INSERT INTO t VALUES(4,CAST(4 AS JSON))")
        .unwrap();
    engine.execute_with_session(&mut session, "COMMIT").unwrap();
    assert_eq!(
        rows(&engine, &mut session, "SELECT id FROM t ORDER BY id"),
        vec![vec!["1"], vec!["4"]]
    );
    assert_eq!(
        rows(&engine, &mut session, "SELECT CAST(1000 AS DECIMAL(2,1))"),
        vec![vec!["9.9"]]
    );
    assert!(session
        .warnings
        .iter()
        .any(|warning| warning.code() == 1264));
}

#[test]
fn p1_issue_193_permissive_and_ignore_keep_the_converted_index_key() {
    for mode in ["", "STRICT_TRANS_TABLES"] {
        let dir = directory();
        let engine = open_test_engine(dir.path());
        let mut session = SessionContext::default();
        engine
            .execute_with_session(&mut session, &format!("SET sql_mode='{mode}'"))
            .unwrap();
        engine
            .execute_with_session(
                &mut session,
                "CREATE TABLE t(id INT PRIMARY KEY, n DECIMAL(10,1))",
            )
            .unwrap();
        engine
            .execute_with_session(
                &mut session,
                "CREATE INDEX fx ON t((CAST(n AS DECIMAL(2,1))))",
            )
            .unwrap();
        let insert = if mode.is_empty() {
            "INSERT INTO t VALUES(1,1000)"
        } else {
            "INSERT IGNORE INTO t VALUES(1,1000)"
        };
        engine.execute_with_session(&mut session, insert).unwrap();
        assert!(
            session
                .warnings
                .iter()
                .any(|warning| warning.code() == 3752 && warning.message().contains("'fx'")),
            "{:?}",
            session.warnings
        );
        assert_eq!(
            rows(
                &engine,
                &mut session,
                "SELECT id FROM t FORCE INDEX(fx) WHERE CAST(n AS DECIMAL(2,1))=9.9"
            ),
            vec![vec!["1"]]
        );
    }
}

#[test]
fn p1_issue_185_prepared_double_comparison_keeps_approximate_numeric_domain() {
    let dir = directory();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();
    for sql in [
        "CREATE TABLE t(i BIGINT)",
        "INSERT INTO t VALUES(9007199254740992),(9007199254740993),(9223372036854775807)",
        "PREPARE q FROM 'SELECT i=? AS eq,i<? AS lt,i>? AS gt FROM t ORDER BY i'",
    ] {
        engine.execute_with_session(&mut session, sql).unwrap();
    }
    for value in ["9223372036854775807e0", "9007199254740992e0", "2e0"] {
        engine
            .execute_with_session(&mut session, &format!("SET @p={value}"))
            .unwrap();
        let expected = rows(
            &engine,
            &mut session,
            "SELECT i=@p AS eq,i<@p AS lt,i>@p AS gt FROM t ORDER BY i",
        );
        let actual = rows(&engine, &mut session, "EXECUTE q USING @p,@p,@p");
        assert_eq!(actual, expected, "value={value}");
    }
    engine
        .execute_with_session(&mut session, "SET @p=9223372036854775807e0")
        .unwrap();
    assert_eq!(
        rows(&engine, &mut session, "EXECUTE q USING @p,@p,@p")[2],
        vec!["1", "0", "0"]
    );
    for sql in [
        "CREATE TABLE u(i BIGINT UNSIGNED)",
        "INSERT INTO u VALUES(9223372036854775808),(9223372036854775809),(18446744073709551615)",
        "PREPARE uq FROM 'SELECT i=? AS eq FROM u ORDER BY i'",
        "SET @p=9223372036854775808e0",
    ] {
        engine.execute_with_session(&mut session, sql).unwrap();
    }
    assert_eq!(
        rows(&engine, &mut session, "EXECUTE uq USING @p"),
        vec![vec!["1"], vec!["1"], vec!["0"]]
    );
    engine
        .execute_with_session(&mut session, "SET @p=18446744073709551615e0")
        .unwrap();
    assert_eq!(
        rows(&engine, &mut session, "EXECUTE uq USING @p"),
        vec![vec!["0"], vec!["0"], vec!["1"]]
    );
    engine
        .execute_with_session(
            &mut session,
            "INSERT INTO t VALUES(-9223372036854775808),(-9223372036854775807)",
        )
        .unwrap();
    engine
        .execute_with_session(&mut session, "SET @p=-9223372036854775808e0")
        .unwrap();
    assert_eq!(
        rows(&engine, &mut session, "EXECUTE q USING @p,@p,@p")[..2],
        [vec!["1", "0", "0"], vec!["1", "0", "0"]]
    );
}

#[test]
fn p1_issue_209_json_prepared_parameter_retains_its_first_runtime_domain() {
    let dir = directory();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();
    for sql in [
        "CREATE TABLE t(id INT PRIMARY KEY, j JSON)",
        "INSERT INTO t VALUES(1,'{\"x\":123}'),(2,'{\"x\":\"123\"}'),(3,'{\"x\":null}')",
        "PREPARE q FROM 'SELECT id FROM t WHERE JSON_EXTRACT(j,\"$.x\")=? ORDER BY id'",
    ] {
        engine.execute_with_session(&mut session, sql).unwrap();
    }
    engine
        .execute_with_session(&mut session, "SET @p=NULL")
        .unwrap();
    assert!(rows(&engine, &mut session, "EXECUTE q USING @p").is_empty());
    for value in ["123", "'123'", "123", "'123'"] {
        engine
            .execute_with_session(&mut session, &format!("SET @p={value}"))
            .unwrap();
        assert_eq!(
            rows(&engine, &mut session, "EXECUTE q USING @p"),
            vec![vec!["1"]],
            "value={value}"
        );
    }
    engine
        .execute_with_session(&mut session, "DEALLOCATE PREPARE q")
        .unwrap();
    engine
        .execute_with_session(
            &mut session,
            "PREPARE q FROM 'SELECT id FROM t WHERE JSON_EXTRACT(j,\"$.x\")=? ORDER BY id'",
        )
        .unwrap();
    assert_eq!(
        rows(&engine, &mut session, "EXECUTE q USING @p"),
        vec![vec!["2"]]
    );
    assert_eq!(
        rows(
            &engine,
            &mut session,
            "SELECT id FROM t WHERE JSON_EXTRACT(j,'$.x')='123'"
        ),
        vec![vec!["2"]]
    );

    engine
        .execute_with_session(
            &mut session,
            "PREPARE path_q FROM 'SELECT id FROM t WHERE JSON_EXTRACT(j,?)=? ORDER BY id'",
        )
        .unwrap();
    engine
        .execute_with_session(&mut session, "SET @path='$.x',@p=123")
        .unwrap();
    assert_eq!(
        rows(&engine, &mut session, "EXECUTE path_q USING @path,@p"),
        vec![vec!["1"]]
    );
    engine
        .execute_with_session(&mut session, "SET @p='123'")
        .unwrap();
    assert_eq!(
        rows(&engine, &mut session, "EXECUTE path_q USING @path,@p"),
        vec![vec!["1"]]
    );
}
