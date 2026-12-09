use super::*;

fn task_dir() -> tempfile::TempDir {
    std::fs::create_dir_all("/tmp/mydb/alter-combinations-online").unwrap();
    tempfile::tempdir_in("/tmp/mydb/alter-combinations-online").unwrap()
}

#[test]
fn compound_copy_combines_metadata_and_checks_without_partial_publication() {
    for tail in [
        "COMMENT='converted'",
        "ALTER COLUMN a SET DEFAULT 42",
        "ALTER COLUMN a SET INVISIBLE",
        "RENAME INDEX ix TO renamed",
        "ALTER INDEX ix INVISIBLE",
        "ADD CONSTRAINT positive CHECK(a > 0)",
    ] {
        let dir = task_dir();
        let e = open_strict_test_engine(dir.path());
        e.execute("CREATE TABLE t(id INT PRIMARY KEY, a INT, KEY ix(a))")
            .unwrap();
        e.execute("INSERT INTO t VALUES(1,7),(2,NULL)").unwrap();
        let sql = format!("ALTER TABLE t MODIFY a BIGINT, {tail}, LOCK=NONE");
        e.execute(&sql)
            .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
        assert_eq!(
            super::support::query_rows(&e, "SELECT id,a FROM t ORDER BY id"),
            vec![
                vec![Value::Int(1), Value::Int(7)],
                vec![Value::Int(2), Value::Null]
            ]
        );
        let before = e.database().table("test.t").unwrap();
        let err = e.execute("ALTER TABLE t MODIFY a DECIMAL(20,0), COMMENT='failed', ADD CONSTRAINT bad CHECK(a < 0), LOCK=NONE").unwrap_err();
        assert_eq!(err.code(), 3819, "{err:?}");
        let after = e.database().table("test.t").unwrap();
        assert_eq!(before.schema_version, after.schema_version);
        assert_eq!(before.active_generation, after.active_generation);
        drop(e);
        let e = open_strict_test_engine(dir.path());
        e.execute("INSERT INTO t(id,a) VALUES(3,9)").unwrap();
        assert_eq!(
            super::support::query_rows(&e, "SELECT a FROM t WHERE id=3"),
            vec![vec![Value::Int(9)]]
        );
    }
}

#[test]
fn compound_copy_metadata_allows_committed_dml_and_savepoint_rollback() {
    let dir = task_dir();
    let e = Arc::new(open_strict_test_engine(dir.path()));
    e.execute("CREATE TABLE t(id INT PRIMARY KEY, a INT)")
        .unwrap();
    e.execute("INSERT INTO t VALUES(1,7),(2,8)").unwrap();
    let hook = e.database().install_ddl_backfill_test_hook();
    let worker = e.clone();
    let ddl = std::thread::spawn(move || {
        worker.execute("ALTER TABLE t MODIFY a BIGINT, COMMENT='online', ADD CONSTRAINT positive CHECK(a>0), ADD INDEX ix(a), LOCK=NONE")
    });
    let reached = hook.wait_until_reached(Duration::from_secs(10));
    let mut session = SessionContext::default();
    session.connection_id = 39801;
    session.sysvars.lock_wait_timeout = Some(0);
    let writes = [
        "BEGIN",
        "UPDATE t SET a=11 WHERE id=1",
        "DELETE FROM t WHERE id=2",
        "INSERT INTO t VALUES(3,12)",
        "SAVEPOINT s",
        "UPDATE t SET a=-1 WHERE id=3",
        "ROLLBACK TO s",
        "COMMIT",
    ]
    .map(|sql| e.execute_with_session(&mut session, sql));
    hook.release();
    let result = ddl.join().unwrap();
    assert!(reached, "backfill was not reached: {result:?}");
    for write in writes {
        write.unwrap();
    }
    result.unwrap();
    assert_eq!(
        super::support::query_rows(
            &e,
            "SELECT id,a FROM t FORCE INDEX(ix) WHERE a>0 ORDER BY id"
        ),
        vec![
            vec![Value::Int(1), Value::Int(11)],
            vec![Value::Int(3), Value::Int(12)]
        ]
    );
}

#[test]
fn compound_auto_increment_commits_with_indexes_and_rolls_back_with_failed_check() {
    for lock in ["NONE", "SHARED", "EXCLUSIVE"] {
        let dir = task_dir();
        let e = open_strict_test_engine(dir.path());
        e.execute("CREATE TABLE t(id BIGINT AUTO_INCREMENT PRIMARY KEY,a INT)")
            .unwrap();
        e.execute("INSERT INTO t(a) VALUES(7)").unwrap();
        let err = e.execute(&format!("ALTER TABLE t AUTO_INCREMENT=1000000, ADD CONSTRAINT bad CHECK(a<0), ADD INDEX ix(a), LOCK={lock}")).unwrap_err();
        assert_eq!(err.code(), 3819, "{lock}: {err:?}");
        e.execute("INSERT INTO t(a) VALUES(8)").unwrap();
        let rows = super::support::query_rows(&e, "SELECT MAX(id) FROM t");
        assert_eq!(
            rows,
            vec![vec![Value::Int(2)]],
            "failed ALTER changed counter: {rows:?}"
        );
        e.execute(&format!("ALTER TABLE t AUTO_INCREMENT=1000000, ADD INDEX ix(a), COMMENT='atomic counter', LOCK={lock}")).unwrap();
        drop(e);
        let e = open_strict_test_engine(dir.path());
        e.execute("INSERT INTO t(a) VALUES(9)").unwrap();
        assert_eq!(
            super::support::query_rows(&e, "SELECT id FROM t FORCE INDEX(ix) WHERE a=9"),
            vec![vec![Value::Int(1000000)]]
        );
    }
}

#[test]
fn compound_new_auto_increment_uses_requested_start_for_backfill() {
    let dir = task_dir();
    let e = open_strict_test_engine(dir.path());
    e.execute("CREATE TABLE t(a INT)").unwrap();
    e.execute("INSERT INTO t VALUES(7),(8)").unwrap();
    e.execute("ALTER TABLE t ADD COLUMN id BIGINT AUTO_INCREMENT, ADD PRIMARY KEY(id), AUTO_INCREMENT=100, COMMENT='new identity', LOCK=NONE").unwrap();
    assert_eq!(
        super::support::query_rows(&e, "SELECT id FROM t ORDER BY id"),
        vec![vec![Value::Int(100)], vec![Value::Int(101)]]
    );
    e.execute("INSERT INTO t(a) VALUES(9)").unwrap();
    assert_eq!(
        super::support::query_rows(&e, "SELECT id FROM t WHERE a=9"),
        vec![vec![Value::Int(102)]]
    );
}

#[test]
fn compound_added_column_preserves_backfill_default_when_final_default_changes() {
    let dir = task_dir();
    let e = open_strict_test_engine(dir.path());
    e.execute("CREATE TABLE t(id INT PRIMARY KEY)").unwrap();
    e.execute("INSERT INTO t VALUES(1)").unwrap();
    e.execute("ALTER TABLE t ADD COLUMN a INT DEFAULT 7, ALTER COLUMN a SET DEFAULT 9, ADD INDEX ix(a), LOCK=NONE").unwrap();
    e.execute("INSERT INTO t(id) VALUES(2)").unwrap();
    assert_eq!(
        super::support::query_rows(&e, "SELECT id,a FROM t ORDER BY id"),
        vec![
            vec![Value::Int(1), Value::Int(7)],
            vec![Value::Int(2), Value::Int(9)]
        ]
    );
    e.execute("ALTER TABLE t MODIFY a BIGINT, RENAME COLUMN a TO b, ALTER COLUMN b SET DEFAULT 11, LOCK=NONE").unwrap();
    e.execute("INSERT INTO t(id) VALUES(3)").unwrap();
    assert_eq!(
        super::support::query_rows(&e, "SELECT b FROM t FORCE INDEX(ix) WHERE id=3"),
        vec![vec![Value::Int(11)]]
    );
}

#[test]
fn compound_partition_ast_preserves_interleaved_clause_and_expansion_order() {
    use crate::parser::{AlterActionOrder as O, Statement};
    let Statement::AlterTable(table) = crate::parser::parse_statement(
        "ALTER TABLE t ADD COLUMN c INT FIRST, DROP PARTITION p0, COMMENT='x', ADD PARTITION (PARTITION p2 VALUES LESS THAN (30)), ALGORITHM=COPY, LOCK=NONE",
    ).unwrap() else { panic!("expected ALTER"); };
    assert_eq!(
        table.action_order,
        vec![
            O::Action(0),
            O::Action(1),
            O::Partition(0),
            O::Action(2),
            O::Partition(1)
        ]
    );
    assert_eq!(table.actions.len(), 3);
    assert_eq!(table.partition_actions.len(), 2);
}
