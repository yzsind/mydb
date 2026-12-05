use super::support::execute_materialized;
use super::*;

fn setup() -> (tempfile::TempDir, StorageQueryEngine, SessionContext) {
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_test_engine(dir.path());
    (dir, engine, SessionContext::default())
}

#[test]
fn report1204_set_key_partition_duplicate_declarations() {
    let (_dir, engine, mut s) = setup();
    engine
        .execute_with_session(&mut s, "SET sql_mode=''")
        .unwrap();
    let members = (0..64)
        .chain([0])
        .map(|n| format!("'m{n}'"))
        .collect::<Vec<_>>()
        .join(",");
    engine.execute_with_session(&mut s, &format!("CREATE TABLE t(id INT, s SET({members}), PRIMARY KEY(id,s)) PARTITION BY KEY(s) PARTITIONS 4")).unwrap();
    engine
        .execute_with_session(&mut s, "INSERT INTO t VALUES(1,'m0'),(2,'m63')")
        .unwrap();
    let QueryResponse::ResultSet(rs) =
        execute_materialized(&engine, &mut s, "SELECT id FROM t ORDER BY id").unwrap()
    else {
        panic!()
    };
    assert_eq!(rs.rows.len(), 2);
}

#[test]
fn report1204_view_reference_column_aliases() {
    let (_dir, engine, mut s) = setup();
    for sql in [
        "CREATE TABLE t(a INT,b INT)",
        "INSERT INTO t VALUES(1,2)",
        "CREATE VIEW v AS SELECT * FROM t",
    ] {
        engine.execute_with_session(&mut s, sql).unwrap();
    }
    for sql in ["SELECT x,y FROM v AS r(x,y)", "SELECT * FROM v AS r(x)"] {
        let error = execute_materialized(&engine, &mut s, sql).unwrap_err();
        assert_eq!(error.code(), 1235);
        assert!(error.message().contains("column aliases"));
    }
}

#[test]
fn report1204_read_only_expression_locking_reads() {
    let (_dir, engine, mut s) = setup();
    engine
        .execute_with_session(&mut s, "CREATE TABLE t(id INT PRIMARY KEY)")
        .unwrap();
    engine
        .execute_with_session(&mut s, "INSERT INTO t VALUES(1)")
        .unwrap();
    engine
        .execute_with_session(&mut s, "START TRANSACTION READ ONLY")
        .unwrap();
    for sql in [
        "SET @x=(SELECT id FROM t FOR UPDATE)",
        "DO (SELECT id FROM t FOR UPDATE)",
    ] {
        let e = engine.execute_with_session(&mut s, sql).unwrap_err();
        assert_eq!(e.code(), 1792, "{sql}: {e:?}");
    }
    engine
        .execute_with_session(&mut s, "SET @x=(SELECT id FROM t FOR SHARE)")
        .unwrap();
    engine.execute_with_session(&mut s, "ROLLBACK").unwrap();
}

#[test]
fn report1204_select_adjacent_variables() {
    let (_dir, engine, mut s) = setup();
    engine.execute_with_session(&mut s, "SET @x=3").unwrap();
    for sql in [
        "SELECT@x",
        "SELECT@@version",
        "SELECT@@warning_count",
        "SELECT@@session.sql_mode",
    ] {
        execute_materialized(&engine, &mut s, sql).unwrap();
    }
}

#[test]
fn report1204_odku_alias_validated_before_conflicts() {
    let (_dir, engine, mut s) = setup();
    engine
        .execute_with_session(&mut s, "CREATE TABLE t(a INT PRIMARY KEY,b INT DEFAULT 7)")
        .unwrap();
    for sql in [
        "INSERT INTO t(a) VALUES(1) AS new ON DUPLICATE KEY UPDATE b=new.b",
        "INSERT INTO t(a) VALUES(2) AS new(x) ON DUPLICATE KEY UPDATE b=new.b",
    ] {
        let e = engine.execute_with_session(&mut s, sql).unwrap_err();
        assert_eq!(e.code(), 1054, "{sql}: {e:?}");
    }
}

#[test]
fn report1204_keyring_isolates_effective_accounts() {
    let (_dir, engine, mut root) = setup();
    for sql in [
        "CREATE USER 'r_key'@'%'",
        "GRANT EXECUTE ON *.* TO 'r_key'@'%'",
        "SELECT KEYRING_KEY_STORE('report1204_owner','AES','root key')",
    ] {
        engine.execute_with_session(&mut root, sql).unwrap();
    }
    let mut low = SessionContext::default();
    low.user = "r_key".into();
    low.authenticated_as = crate::engine::auth::AccountKey::new("r_key", "%");
    for (sql, expected) in [
        ("SELECT KEYRING_KEY_FETCH('report1204_owner')", Value::Null),
        (
            "SELECT KEYRING_KEY_REMOVE('report1204_owner')",
            Value::Int(0),
        ),
        (
            "SELECT KEYRING_KEY_LENGTH_FETCH('report1204_owner')",
            Value::Null,
        ),
        (
            "SELECT KEYRING_KEY_TYPE_FETCH('report1204_owner')",
            Value::Null,
        ),
        (
            "SELECT KEYRING_KEY_STORE('report1204_owner','AES','user key')",
            Value::Int(1),
        ),
        (
            "SELECT KEYRING_KEY_FETCH('report1204_owner')",
            Value::Bytes(b"user key".to_vec()),
        ),
    ] {
        let QueryResponse::ResultSet(rs) = execute_materialized(&engine, &mut low, sql).unwrap()
        else {
            panic!()
        };
        assert_eq!(rs.rows[0][0], expected, "{sql}");
    }
    let QueryResponse::ResultSet(rs) = execute_materialized(
        &engine,
        &mut root,
        "SELECT KEYRING_KEY_FETCH('report1204_owner')",
    )
    .unwrap() else {
        panic!()
    };
    assert_eq!(rs.rows[0][0], Value::Bytes(b"root key".to_vec()));
    engine
        .execute_with_session(&mut root, "SELECT KEYRING_KEY_REMOVE('report1204_owner')")
        .unwrap();
    engine
        .execute_with_session(&mut low, "SELECT KEYRING_KEY_REMOVE('report1204_owner')")
        .unwrap();
}

#[test]
fn report1204_adjacent_diagnostic_variables_read_previous_conditions() {
    let (_dir, engine, mut s) = setup();
    for sql in [
        "SELECT@@warning_count",
        "SELECT@@session.warning_count",
        "SELECT(@@warning_count)",
        "SELECT/**/@@warning_count",
        "SELECT @@warning_count",
    ] {
        execute_materialized(&engine, &mut s, "SELECT CAST('x' AS SIGNED)").unwrap();
        let QueryResponse::ResultSet(rs) = execute_materialized(&engine, &mut s, sql).unwrap()
        else {
            panic!()
        };
        assert_eq!(rs.rows[0][0].to_display_string(), "1", "{sql}");
    }
    for sql in ["SELECT@@error_count", "SELECT@@session.error_count"] {
        assert!(execute_materialized(&engine, &mut s, "SELECT * FROM report1204_missing").is_err());
        let QueryResponse::ResultSet(rs) = execute_materialized(&engine, &mut s, sql).unwrap()
        else {
            panic!()
        };
        assert_eq!(rs.rows[0][0].to_display_string(), "1", "{sql}");
    }
    execute_materialized(&engine, &mut s, "SELECT CAST('x' AS SIGNED)").unwrap();
    execute_materialized(&engine, &mut s, "SELECT '@@warning_count'").unwrap();
    let QueryResponse::ResultSet(rs) =
        execute_materialized(&engine, &mut s, "SELECT @@warning_count").unwrap()
    else {
        panic!()
    };
    assert_eq!(rs.rows[0][0].to_display_string(), "0");
}
