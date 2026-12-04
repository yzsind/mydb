use super::*;

fn fixture() -> (tempfile::TempDir, StorageQueryEngine, SessionContext) {
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_test_engine(dir.path());
    (dir, engine, SessionContext::default())
}
fn run(e: &StorageQueryEngine, s: &mut SessionContext, sql: &str) {
    e.execute_with_session(s, sql)
        .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
}
fn rows(e: &StorageQueryEngine, s: &mut SessionContext, sql: &str) -> Vec<Vec<String>> {
    let response = e
        .execute_with_session(s, sql)
        .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
    let QueryResponse::ResultSet(result) = response.materialize().unwrap() else {
        panic!("{sql}")
    };
    result
        .rows
        .iter()
        .map(|row| row.iter().map(Value::to_display_string).collect())
        .collect()
}
fn denied(e: &StorageQueryEngine, s: &mut SessionContext, sql: &str, code: u16) {
    assert_eq!(
        e.execute_with_session(s, sql).unwrap_err().code(),
        code,
        "{sql}"
    );
}
fn low() -> SessionContext {
    SessionContext {
        authenticated_as: AccountKey::new("review_low", "%"),
        user: "review_low".into(),
        login_user: "review_low".into(),
        connection_id: 61203,
        ..SessionContext::default()
    }
}

#[test]
fn release_review_prepared_rejects_recursive_commands_and_validates_names() {
    let (_d, e, mut s) = fixture();
    for sql in [
        "EXECUTE p",
        "PREPARE q FROM 'SELECT 1'",
        "DEALLOCATE PREPARE q",
        "USE test",
        "LOCK TABLES t READ",
        "UNLOCK TABLES",
    ] {
        let sql = format!("PREPARE p FROM '{}'", sql.replace('\'', "''"));
        denied(&e, &mut s, &sql, 1295);
    }
    run(&e, &mut s, "CREATE TABLE t(id INT PRIMARY KEY,v INT)");
    for sql in [
        "SELECT id FROM t WHERE missing=?",
        "INSERT INTO t(missing) VALUES(?)",
        "UPDATE t SET missing=?",
        "UPDATE t SET v=? WHERE missing=1",
        "DELETE FROM t WHERE missing=?",
    ] {
        denied(&e, &mut s, &format!("PREPARE p FROM '{sql}'"), 1054);
    }
    for sql in [
        "INSERT INTO missing VALUES(?)",
        "UPDATE missing SET a=?",
        "DELETE FROM missing WHERE a=?",
        "SELECT * FROM missing",
    ] {
        denied(&e, &mut s, &format!("PREPARE p FROM '{sql}'"), 1146);
    }
    run(&e, &mut s, "PREPARE p FROM 'INSERT INTO t VALUES(?,?)'");
    run(&e, &mut s, "SET @a=1,@b=2");
    run(&e, &mut s, "EXECUTE p USING @a,@b");
    assert_eq!(rows(&e, &mut s, "SELECT * FROM t"), vec![vec!["1", "2"]]);
}

#[test]
fn release_review_case_collation_survives_compilation() {
    let (_d, e, mut s) = fixture();
    run(
        &e,
        &mut s,
        "CREATE TABLE t(a VARCHAR(8) COLLATE utf8mb4_bin,b VARCHAR(8) COLLATE utf8mb4_bin)",
    );
    run(
        &e,
        &mut s,
        "INSERT INTO t VALUES('a','A'),('b','b'),(NULL,NULL)",
    );
    assert_eq!(
        rows(
            &e,
            &mut s,
            "SELECT a=b,CASE a WHEN b THEN 1 ELSE 0 END FROM t"
        ),
        vec![vec!["0", "0"], vec!["1", "1"], vec!["NULL", "0"]]
    );
}

#[test]
fn release_review_enum_set_dml_order() {
    let (_d, e, mut s) = fixture();
    run(
        &e,
        &mut s,
        "CREATE TABLE t(id INT PRIMARY KEY,e ENUM('z','a'),v INT)",
    );
    run(&e, &mut s, "INSERT INTO t VALUES(1,'z',0),(2,'a',0)");
    run(&e, &mut s, "UPDATE t SET v=1 ORDER BY e LIMIT 1");
    assert_eq!(
        rows(&e, &mut s, "SELECT id FROM t WHERE v=1"),
        vec![vec!["1"]]
    );
    run(&e, &mut s, "DELETE FROM t ORDER BY e DESC LIMIT 1");
    assert_eq!(rows(&e, &mut s, "SELECT id,e FROM t"), vec![vec!["1", "z"]]);
}

#[test]
fn release_review_quantified_rows_and_nulls() {
    let (_d, e, mut s) = fixture();
    run(&e, &mut s, "CREATE TABLE t(a INT,b INT)");
    run(&e, &mut s, "INSERT INTO t VALUES(1,2),(3,4),(NULL,2)");
    assert_eq!(rows(&e,&mut s,"SELECT (1,2)=ANY(SELECT a,b FROM t),(8,9)=ANY(SELECT a,b FROM t),(1,2)=ALL(SELECT a,b FROM t),(1,2)=ALL(SELECT a,b FROM t WHERE 0),(1,2)=ANY(SELECT a,b FROM t WHERE 0)"),vec![vec!["1","0","0","1","0"]]);
    assert_eq!(
        rows(&e, &mut s, "SELECT (8,2)=ANY(SELECT a,b FROM t)"),
        vec![vec!["NULL"]]
    );
    denied(&e, &mut s, "SELECT (1,2)=ANY(SELECT a FROM t)", 1241);
}

#[test]
fn release_review_having_visible_names_and_preserved_alias_precedence() {
    let (_d, e, mut s) = fixture();
    run(&e, &mut s, "CREATE TABLE t(a INT,b INT)");
    run(&e, &mut s, "INSERT INTO t VALUES(1,10),(10,-1)");
    for sql in [
        "SELECT a FROM t HAVING b>0",
        "SELECT a FROM t GROUP BY a HAVING b>0",
        "SELECT a+1 FROM t HAVING a>0",
    ] {
        denied(&e, &mut s, sql, 1054);
    }
    assert_eq!(
        rows(&e, &mut s, "SELECT a+10 AS a FROM t HAVING a>5"),
        vec![vec!["11"], vec!["20"]]
    );
    assert_eq!(
        rows(&e, &mut s, "SELECT a AS x FROM t HAVING a>5"),
        vec![vec!["10"]]
    );
}

#[test]
fn release_review_instant_not_null_default_rejected_atomically() {
    let (_d, e, mut s) = fixture();
    run(&e, &mut s, "CREATE TABLE t(a INT)");
    run(&e, &mut s, "INSERT INTO t VALUES(1)");
    denied(
        &e,
        &mut s,
        "ALTER TABLE t ADD COLUMN c INT NOT NULL DEFAULT(NULL)",
        1067,
    );
    assert_eq!(rows(&e, &mut s, "SELECT * FROM t"), vec![vec!["1"]]);
    run(&e, &mut s, "ALTER TABLE t ADD COLUMN c INT DEFAULT(NULL)");
    assert_eq!(rows(&e, &mut s, "SELECT * FROM t"), vec![vec!["1", "NULL"]]);
}

#[test]
fn release_review_temp_shadow_cannot_authorize_persistent_objects() {
    let (_d, e, mut root) = fixture();
    for sql in [
        "CREATE DATABASE private_db",
        "CREATE DATABASE owned_db",
        "CREATE USER review_low",
        "CREATE TABLE private_db.secret(id INT PRIMARY KEY,s VARCHAR(64))",
        "INSERT INTO private_db.secret VALUES(1,'confidential')",
        "CREATE SQL SECURITY INVOKER VIEW private_db.v AS SELECT * FROM private_db.secret",
        "GRANT SELECT ON private_db.v TO review_low",
        "GRANT CREATE TEMPORARY TABLES ON private_db.* TO review_low",
        "GRANT ALL ON owned_db.* TO review_low",
    ] {
        run(&e, &mut root, sql);
    }
    let mut s = low();
    run(
        &e,
        &mut s,
        "CREATE TEMPORARY TABLE private_db.secret(id INT)",
    );
    denied(&e, &mut s, "SELECT * FROM private_db.v", 1356);
    run(&e, &mut s, "CREATE TEMPORARY TABLE owned_db.stolen(id INT)");
    denied(
        &e,
        &mut s,
        "RENAME TABLE private_db.secret TO owned_db.stolen",
        1142,
    );
    assert_eq!(
        rows(&e, &mut s, "SELECT * FROM private_db.secret"),
        Vec::<Vec<String>>::new()
    );
    assert_eq!(
        rows(&e, &mut root, "SELECT s FROM private_db.secret"),
        vec![vec!["confidential"]]
    );
}

#[test]
fn release_review_nested_view_checks_intermediate_write_privilege() {
    let (_d, e, mut root) = fixture();
    for sql in [
        "CREATE DATABASE private_db",
        "CREATE DATABASE owned_db",
        "CREATE USER review_low",
        "CREATE TABLE private_db.secret(id INT PRIMARY KEY,v INT)",
        "INSERT INTO private_db.secret VALUES(1,10)",
        "CREATE SQL SECURITY DEFINER VIEW private_db.readable AS SELECT * FROM private_db.secret",
        "GRANT SELECT ON private_db.readable TO review_low",
        "GRANT ALL ON owned_db.* TO review_low",
    ] {
        run(&e, &mut root, sql);
    }
    let mut s = low();
    run(
        &e,
        &mut s,
        "CREATE VIEW owned_db.wrap AS SELECT * FROM private_db.readable",
    );
    for sql in [
        "UPDATE owned_db.wrap SET v=99",
        "DELETE FROM owned_db.wrap",
        "INSERT INTO owned_db.wrap VALUES(2,20)",
    ] {
        assert!(e.execute_with_session(&mut s, sql).is_err(), "{sql}");
    }
    assert_eq!(
        rows(&e, &mut root, "SELECT v FROM private_db.secret"),
        vec![vec!["10"]]
    );
    run(
        &e,
        &mut root,
        "GRANT UPDATE ON private_db.readable TO review_low",
    );
    run(&e, &mut s, "UPDATE owned_db.wrap SET v=11");
    assert_eq!(
        rows(&e, &mut root, "SELECT v FROM private_db.secret"),
        vec![vec!["11"]]
    );
}

#[test]
fn release_review_functional_indexes_reject_global_side_effects() {
    let (_d, e, mut root) = fixture();
    run(&e, &mut root, "CREATE USER review_low");
    run(
        &e,
        &mut root,
        "GRANT CREATE,INDEX,INSERT ON test.* TO review_low",
    );
    let mut s = low();
    run(&e, &mut s, "CREATE TABLE t(k VARCHAR(64))");
    for sql in [
        "CREATE INDEX i ON t((KEYRING_KEY_REMOVE(k)))",
        "ALTER TABLE t ADD INDEX i((KEYRING_KEY_REMOVE(k)))",
        "CREATE TABLE t2(k VARCHAR(64),INDEX i((KEYRING_KEY_REMOVE(k))))",
    ] {
        assert!(e.execute_with_session(&mut s, sql).is_err(), "{sql}");
    }
    run(&e, &mut s, "CREATE INDEX i ON t((LOWER(k)))");
    run(&e, &mut s, "INSERT INTO t VALUES('safe')");
}

#[test]
fn release_review_sysvar_scope_and_enum_bounds() {
    let (_d, e, mut s) = fixture();
    run(&e, &mut s, "SET sql_mode=0");
    assert_eq!(rows(&e, &mut s, "SELECT @@sql_mode"), vec![vec![""]]);
    run(&e, &mut s, "SET sql_mode=1");
    assert_eq!(
        rows(&e, &mut s, "SELECT @@sql_mode"),
        vec![vec!["REAL_AS_FLOAT"]]
    );
    for sql in [
        "SET completion_type=3",
        "SET completion_type=4",
        "SET transaction_isolation=4",
        "SET transaction_isolation=5",
    ] {
        denied(&e, &mut s, sql, 1231);
    }
    run(&e, &mut s, "SET timestamp=1700000000");
    assert!(rows(&e, &mut s, "SHOW GLOBAL VARIABLES LIKE 'timestamp'").is_empty());
}

#[test]
fn release_review_binary_strings_and_integer_boundaries() {
    let (_d, e, mut s) = fixture();
    assert_eq!(rows(&e,&mut s,"SELECT FIND_IN_SET(0xFE,0xFF),HEX(CAST(CONVERT('é' USING latin1) AS BINARY)),CAST(DATE'2024-05-01' AS YEAR),CAST('0000' AS YEAR),BIT_COUNT(2.6),BIT_COUNT(9223372036854775808.0),BIN(9223372036854775808.0)"),vec![vec!["0","E9","2024","2000","2","63","1000000000000000000000000000000000000000000000000000000000000000"]]);
    run(&e, &mut s, "SELECT LAST_INSERT_ID(0)");
    denied(&e, &mut s, "SELECT LAST_INSERT_ID()-1", 1690);
    assert_eq!(
        rows(
            &e,
            &mut s,
            "SELECT UNCOMPRESS(CONCAT(0x06000000,SUBSTRING(COMPRESS('hello'),5)))"
        ),
        vec![vec!["hello"]]
    );
}

#[test]
fn release_review_found_rows_survives_non_select_and_matched_row_count() {
    let (_d, e, mut s) = fixture();
    run(&e, &mut s, "CREATE TABLE t(id INT PRIMARY KEY,v INT)");
    run(&e, &mut s, "INSERT INTO t VALUES(1,10),(2,20),(3,30)");
    for sql in ["SET @a=1", "COMMIT", "UPDATE t SET v=v WHERE id=1"] {
        rows(&e, &mut s, "SELECT SQL_CALC_FOUND_ROWS * FROM t LIMIT 1");
        run(&e, &mut s, sql);
        assert_eq!(rows(&e, &mut s, "SELECT FOUND_ROWS()"), vec![vec!["3"]]);
    }
    s.client_found_rows = true;
    run(&e, &mut s, "UPDATE t SET v=v WHERE id=1");
    assert_eq!(rows(&e, &mut s, "SELECT ROW_COUNT()"), vec![vec!["1"]]);
}

#[test]
fn release_review_plan_cache_threshold_binding_changes() {
    let (_d, e, mut s) = fixture();
    for sql in [
        "CREATE TABLE t(id INT PRIMARY KEY)",
        "INSERT INTO t VALUES(1),(2),(3)",
        "CREATE TABLE t2(id INT)",
        "INSERT INTO t2 VALUES(1),(2)",
        "SET @p=0",
        "PREPARE p FROM 'SELECT id FROM t WHERE (SELECT COUNT(*) FROM t2)>?'",
    ] {
        run(&e, &mut s, sql);
    }
    for _ in 0..4 {
        assert_eq!(rows(&e, &mut s, "EXECUTE p USING @p").len(), 3);
    }
    run(&e, &mut s, "SET @p=5");
    assert!(rows(&e, &mut s, "EXECUTE p USING @p").is_empty());
}

#[test]
fn release_review_keyring_binary_roundtrip() {
    let (_d, e, mut s) = fixture();
    rows(
        &e,
        &mut s,
        "SELECT KEYRING_KEY_STORE('review_bytes','AES',0x00FFFE80)",
    );
    assert_eq!(
        rows(&e, &mut s, "SELECT HEX(KEYRING_KEY_FETCH('review_bytes'))"),
        vec![vec!["00FFFE80"]]
    );
    rows(
        &e,
        &mut s,
        "SELECT KEYRING_KEY_GENERATE('review_random','AES',256)",
    );
    assert_eq!(
        rows(
            &e,
            &mut s,
            "SELECT OCTET_LENGTH(KEYRING_KEY_FETCH('review_random'))"
        ),
        vec![vec!["32"]]
    );
}

#[test]
fn release_review_grant_all_does_not_grant_dynamic_privileges() {
    let (_d, e, mut s) = fixture();
    run(&e, &mut s, "CREATE USER review_low");
    run(&e, &mut s, "GRANT ALL ON *.* TO review_low");
    let grants = rows(&e, &mut s, "SHOW GRANTS FOR review_low")
        .into_iter()
        .flatten()
        .collect::<Vec<_>>()
        .join(";");
    for privilege in ["SYSTEM_USER", "ROLE_ADMIN", "APPLICATION_PASSWORD_ADMIN"] {
        assert!(!grants.contains(privilege), "{grants}");
    }
}

#[test]
fn release_review_password_rejects_reversed_account_name() {
    use crate::engine::password_policy as policy;
    policy::set_policy(0);
    policy::set_length(8);
    policy::set_check_user_name(true);
    assert_eq!(
        policy::validate_with_installation(true, "hgfedcba", Some("abcdefgh"))
            .unwrap_err()
            .code(),
        1819
    );
    assert_eq!(
        policy::validate_with_installation(true, "ABCDEFGH", Some("abcdefgh"))
            .unwrap_err()
            .code(),
        1819
    );
    assert!(policy::validate_with_installation(true, "different1!", Some("abcdefgh")).is_ok());
}

#[test]
fn release_review_expression_chains_are_rejected_before_ast_drop() {
    for query in [
        format!("SELECT 1{}", "&&1".repeat(100_000)),
        format!("SELECT 'x'{}", " COLLATE utf8mb4_bin".repeat(100_000)),
        format!("SELECT 1{}", "==1".repeat(100_000)),
    ] {
        assert!(crate::parser::parse_statement(&query).is_err());
    }
}

#[test]
fn release_review_odku_consumes_candidate_independently_of_triggers() {
    let (_d, e, mut s) = fixture();
    for sql in [
        "CREATE TABLE ai(id INT PRIMARY KEY AUTO_INCREMENT,k INT UNIQUE)",
        "INSERT INTO ai(k) VALUES(1)",
        "INSERT INTO ai(k) VALUES(1) ON DUPLICATE KEY UPDATE k=1",
        "INSERT INTO ai(k) VALUES(2)",
        "CREATE TRIGGER ai_tr AFTER INSERT ON ai FOR EACH ROW SET @seen=1",
        "INSERT INTO ai(k) VALUES(1) ON DUPLICATE KEY UPDATE k=1",
        "INSERT INTO ai(k) VALUES(3)",
    ] {
        run(&e, &mut s, sql);
    }
    assert_eq!(
        rows(&e, &mut s, "SELECT id,k FROM ai ORDER BY id"),
        vec![vec!["1", "1"], vec!["3", "2"], vec!["5", "3"]]
    );
}

#[test]
fn release_review_field_list_filters_column_grants() {
    let (_d, e, mut root) = fixture();
    for sql in [
        "CREATE USER review_low",
        "CREATE TABLE t(id INT,secret VARCHAR(16))",
        "GRANT SELECT(id) ON test.t TO review_low",
    ] {
        run(&e, &mut root, sql);
    }
    let fields = e.field_list_columns(&low(), "t", "").unwrap();
    assert_eq!(fields.len(), 1);
}
