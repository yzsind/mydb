use super::*;

fn fixture() -> (tempfile::TempDir, StorageQueryEngine, SessionContext) {
    std::fs::create_dir_all("/tmp/mydb/bug-hunt-followup-20261209/tests").unwrap();
    let directory = tempfile::tempdir_in("/tmp/mydb/bug-hunt-followup-20261209/tests").unwrap();
    let engine = open_test_engine(directory.path());
    (directory, engine, SessionContext::default())
}

fn rows(e: &StorageQueryEngine, s: &mut SessionContext, sql: &str) -> Vec<Vec<Value>> {
    let QueryResponse::ResultSet(result) = e.execute_with_session(s, sql).unwrap() else {
        panic!("expected rows: {sql}")
    };
    result.rows
}

#[test]
fn hunt1209_diagnostics_preserve_found_rows() {
    let (_directory, e, mut s) = fixture();
    e.execute_with_session(&mut s, "CREATE TABLE t(v INT)")
        .unwrap();
    e.execute_with_session(&mut s, "INSERT INTO t VALUES(1),(2),(3)")
        .unwrap();
    for diagnostic in [
        "SHOW WARNINGS",
        "SHOW ERRORS",
        "SHOW COUNT(*) WARNINGS",
        "SHOW COUNT(*) ERRORS",
    ] {
        rows(&e, &mut s, "SELECT SQL_CALC_FOUND_ROWS * FROM t LIMIT 1");
        rows(&e, &mut s, diagnostic);
        assert_eq!(
            rows(&e, &mut s, "SELECT FOUND_ROWS()")[0][0].to_display_string(),
            "3",
            "{diagnostic}"
        );
    }
    rows(&e, &mut s, "SELECT * FROM t LIMIT 2");
    assert_eq!(
        rows(&e, &mut s, "SELECT FOUND_ROWS()")[0][0].to_display_string(),
        "2"
    );
}

#[test]
fn hunt1209_rename_self_rejects_and_rolls_back_prior_pairs() {
    let (_directory, e, mut s) = fixture();
    for sql in [
        "CREATE TABLE a(id INT)",
        "INSERT INTO a VALUES(7)",
        "CREATE TABLE b(id INT)",
        "CREATE VIEW v AS SELECT * FROM a",
    ] {
        e.execute_with_session(&mut s, sql).unwrap();
    }
    for sql in [
        "RENAME TABLE a TO a",
        "RENAME TABLE a TO A",
        "RENAME TABLE v TO v",
        "RENAME TABLE a TO moved, b TO b",
    ] {
        let err = e.execute_with_session(&mut s, sql).unwrap_err();
        assert!(
            err.is(crate::error::catalog::ER_TABLE_EXISTS_ERROR),
            "{sql}: {err:?}"
        );
        assert_eq!(
            rows(&e, &mut s, "SELECT id FROM a"),
            vec![vec![Value::Int(7)]]
        );
        assert!(e
            .execute_with_session(&mut s, "SELECT * FROM moved")
            .is_err());
    }
    assert!(e
        .execute_with_session(&mut s, "RENAME TABLE absent TO absent")
        .unwrap_err()
        .is(crate::error::catalog::ER_NO_SUCH_TABLE));
    e.execute_with_session(&mut s, "RENAME TABLE a TO tmp, b TO a, tmp TO b")
        .unwrap();
    e.execute_with_session(&mut s, "ALTER TABLE b RENAME TO b")
        .unwrap();
    e.execute_with_session(&mut s, "ALTER TABLE b ADD v INT, RENAME TO b")
        .unwrap();
    assert_eq!(rows(&e, &mut s, "SHOW COLUMNS FROM b").len(), 2);
    let error = e
        .execute_with_session(
            &mut s,
            "ALTER TABLE b ADD leaked INT, RENAME TO b, ADD CONSTRAINT bad CHECK(id<0)",
        )
        .unwrap_err();
    assert_eq!(error.code(), 3819);
    assert_eq!(
        rows(&e, &mut s, "SHOW COLUMNS FROM b").len(),
        2,
        "a late failure must preserve the complete prior definition"
    );

    assert_eq!(
        rows(&e, &mut s, "SELECT id FROM b"),
        vec![vec![Value::Int(7)]]
    );
}

#[test]
fn hunt1209_missing_graph_errors_use_public_names() {
    let (_directory, e, mut s) = fixture();
    for sql in [
        "CREATE GRAPH g ANY PROPERTY GRAPH",
        "SESSION SET GRAPH g",
        "INSERT (:N {id:1})",
        "DROP GRAPH g",
    ] {
        e.execute_with_session(&mut s, sql).unwrap();
    }
    for sql in [
        "MATCH (n) RETURN COUNT(*)",
        "INSERT (:N {id:2})",
        "SESSION SET GRAPH absent",
        "SELECT * FROM GRAPH_TABLE(g MATCH (n) COLUMNS(n.id AS id)) AS gt",
    ] {
        let err = e.execute_with_session(&mut s, sql).unwrap_err();
        assert!(
            err.is(crate::error::catalog::ER_NO_SUCH_TABLE),
            "{sql}: {err:?}"
        );
        assert!(!err.message().contains("__wb_graph_"), "{sql}: {err:?}");
        assert!(
            err.message().to_ascii_lowercase().contains("graph"),
            "{sql}: {err:?}"
        );
    }
    e.execute_with_session(&mut s, "CREATE GRAPH g ANY PROPERTY GRAPH")
        .unwrap();
    assert!(
        e.execute_with_session(&mut s, "MATCH (n) RETURN COUNT(*)")
            .is_err(),
        "recreated graph must not reuse the selected object's identity"
    );
}

#[test]
fn hunt1209_xa_duplicate_preserves_primary_and_cleanup_failure() {
    let directory = fixture().0;
    let e = StorageQueryEngine::open(directory.path().join("persistent")).unwrap();
    let mut owner = SessionContext::default();
    let mut other = SessionContext::default();
    e.execute_with_session(&mut owner, "XA START 'duplicate'")
        .unwrap();
    // BEGIN remains buffered until duplicate-XID cleanup drains it. The
    // injected append failure therefore occurs inside rollback, not BEGIN.
    crate::wal::FAIL_NEXT_APPEND.with(|flag| flag.set(true));
    let result = e.execute_with_session(&mut other, "XA START 'duplicate'");
    crate::wal::FAIL_NEXT_APPEND.with(|flag| flag.set(false));
    let err = result.unwrap_err();
    assert!(err.is(crate::error::catalog::ER_XAER_DUPID), "{err:?}");
    assert!(
        !err.followup_errors().is_empty(),
        "cleanup failure must remain visible"
    );
    assert!(other.current_txn.is_none());
    assert!(other.active_txn_isolation.is_none());
    assert!(
        e.db_handle().ensure_operational().is_err(),
        "rollback failure must retain quarantine"
    );
    let conditions = &other.warnings;
    assert!(conditions.len() >= 2, "{conditions:?}");
    assert_eq!(conditions[0].code(), 1440);
    let _ = e.shutdown();
}
