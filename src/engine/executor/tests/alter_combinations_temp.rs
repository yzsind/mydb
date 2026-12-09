use super::*;

#[test]
fn compound_temporary_rename_and_counter_restore_with_a_late_constraint_failure() {
    std::fs::create_dir_all("/tmp/mydb/alter-combinations-online").unwrap();
    let dir = tempfile::tempdir_in("/tmp/mydb/alter-combinations-online").unwrap();
    let e = open_strict_test_engine(dir.path());
    let mut session = SessionContext::default();
    session.connection_id = 39813;
    e.execute_with_session(
        &mut session,
        "CREATE TEMPORARY TABLE t(id INT AUTO_INCREMENT PRIMARY KEY,v INT)",
    )
    .unwrap();
    e.execute_with_session(&mut session, "INSERT INTO t(v) VALUES(7)")
        .unwrap();
    let err=e.execute_with_session(&mut session,"ALTER TABLE t AUTO_INCREMENT=1000000, RENAME TO renamed, ADD CONSTRAINT bad CHECK(v<0)").unwrap_err();
    assert_eq!(err.code(), 3819);
    assert!(e
        .execute_with_session(&mut session, "SELECT * FROM renamed")
        .is_err());
    e.execute_with_session(&mut session, "INSERT INTO t(v) VALUES(8)")
        .unwrap();
    let response = e
        .execute_with_session(&mut session, "SELECT id FROM t ORDER BY id")
        .unwrap();
    let QueryResponse::ResultSet(result) = response else {
        panic!("result set expected");
    };
    assert_eq!(result.rows, vec![vec![Value::Int(1)], vec![Value::Int(2)]]);
    e.execute_with_session(
        &mut session,
        "ALTER TABLE t MODIFY v BIGINT, RENAME TO renamed, ADD CONSTRAINT good CHECK(v>0)",
    )
    .unwrap();
    assert!(e
        .execute_with_session(&mut session, "SELECT * FROM t")
        .is_err());
    assert_eq!(
        e.execute_with_session(&mut session, "INSERT INTO renamed(v) VALUES(-1)")
            .unwrap_err()
            .code(),
        3819
    );
}

#[test]
fn compound_exchange_rejects_temporary_shadow_of_a_persistent_participant() {
    std::fs::create_dir_all("/tmp/mydb/alter-combinations-online").unwrap();
    let dir = tempfile::tempdir_in("/tmp/mydb/alter-combinations-online").unwrap();
    let e = open_strict_test_engine(dir.path());
    e.execute("CREATE TABLE t(id INT PRIMARY KEY) PARTITION BY RANGE(id)(PARTITION p0 VALUES LESS THAN(10),PARTITION p1 VALUES LESS THAN MAXVALUE)").unwrap();
    e.execute("CREATE TABLE x(id INT PRIMARY KEY)").unwrap();
    e.execute("INSERT INTO t VALUES(1)").unwrap();
    e.execute("INSERT INTO x VALUES(2)").unwrap();
    let mut session = SessionContext::default();
    session.connection_id = 39817;
    e.execute_with_session(&mut session, "CREATE TEMPORARY TABLE x(id INT PRIMARY KEY)")
        .unwrap();
    e.execute_with_session(&mut session, "INSERT INTO x VALUES(3)")
        .unwrap();
    assert_eq!(
        e.execute_with_session(
            &mut session,
            "ALTER TABLE t EXCHANGE PARTITION p0 WITH TABLE x, COMMENT='invalid', LOCK=NONE"
        )
        .unwrap_err()
        .code(),
        1733
    );
    assert_eq!(e.database().table("test.t").unwrap().comment, "");
    assert_eq!(
        super::support::query_rows(&e, "SELECT id FROM t"),
        vec![vec![Value::Int(1)]]
    );
    assert_eq!(
        super::support::query_rows(&e, "SELECT id FROM x"),
        vec![vec![Value::Int(2)]]
    );
}
