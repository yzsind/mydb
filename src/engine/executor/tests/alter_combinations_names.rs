use super::*;

fn task_dir() -> tempfile::TempDir {
    std::fs::create_dir_all("/tmp/mydb/alter-combinations-online").unwrap();
    tempfile::tempdir_in("/tmp/mydb/alter-combinations-online").unwrap()
}

#[test]
fn compound_parent_rename_and_copy_rebind_child_and_survive_restart() {
    let dir = task_dir();
    let e = open_strict_test_engine(dir.path());
    e.execute("CREATE TABLE p(id INT PRIMARY KEY,v VARCHAR(10), CONSTRAINT ck CHECK(id>0))")
        .unwrap();
    e.execute("CREATE TABLE c(id INT PRIMARY KEY,pid INT, CONSTRAINT cp FOREIGN KEY(pid) REFERENCES p(id) ON DELETE CASCADE)").unwrap();
    e.execute("INSERT INTO p VALUES(1,'7')").unwrap();
    e.execute("INSERT INTO c VALUES(1,1)").unwrap();
    e.execute("ALTER TABLE p RENAME COLUMN id TO ident, MODIFY v INT, RENAME TO renamed, COMMENT='renamed', ADD CONSTRAINT cv CHECK(v>0), LOCK=NONE").unwrap();
    assert!(e.database().table("test.p").is_err());
    let child = e.database().table("test.c").unwrap();
    assert_eq!(child.foreign_keys[0].referenced_table, "renamed");
    assert_eq!(child.foreign_keys[0].referenced_columns, ["ident"]);
    assert_eq!(
        e.execute("INSERT INTO c VALUES(2,99)").unwrap_err().code(),
        1452
    );
    assert_eq!(
        super::support::query_rows(&e, "SELECT ident,v FROM renamed"),
        vec![vec![Value::Int(1), Value::Int(7)]]
    );
    drop(e);
    let e = open_strict_test_engine(dir.path());
    e.execute("DELETE FROM renamed WHERE ident=1").unwrap();
    assert!(super::support::query_rows(&e, "SELECT * FROM c").is_empty());
}

#[test]
fn compound_child_change_column_and_rename_rebuild_parent_reverse_identity() {
    let dir = task_dir();
    let e = open_strict_test_engine(dir.path());
    e.execute("CREATE TABLE p(id INT PRIMARY KEY)").unwrap();
    e.execute("CREATE TABLE c(id INT PRIMARY KEY,pid INT,v VARCHAR(10), CONSTRAINT cp FOREIGN KEY(pid) REFERENCES p(id))").unwrap();
    e.execute("INSERT INTO p VALUES(1)").unwrap();
    e.execute("INSERT INTO c VALUES(1,1,'7')").unwrap();
    e.execute("ALTER TABLE c CHANGE pid parent_id INT, MODIFY v INT, RENAME TO child, LOCK=NONE")
        .unwrap();
    let parent = e.database().table("test.p").unwrap();
    let child = e.database().table("test.child").unwrap();
    assert_eq!(parent.fk_referenced_by[0].child_table_id, child.id);
    assert_eq!(parent.fk_referenced_by[0].child_table_key, "test.child");
    assert_eq!(
        e.execute("DELETE FROM p WHERE id=1").unwrap_err().code(),
        1451
    );
    e.execute("DELETE FROM child WHERE parent_id=1").unwrap();
    e.execute("DELETE FROM p WHERE id=1").unwrap();
    drop(e);
    let e = open_strict_test_engine(dir.path());
    assert_eq!(
        e.execute("INSERT INTO child VALUES(2,99,8)")
            .unwrap_err()
            .code(),
        1452
    );
}

#[test]
fn compound_rename_partition_failure_preserves_names_and_trigger_ownership() {
    let dir = task_dir();
    let e = open_strict_test_engine(dir.path());
    e.execute(
        "CREATE TABLE t(id INT PRIMARY KEY,v VARCHAR(10)) PARTITION BY HASH(id) PARTITIONS 2",
    )
    .unwrap();
    e.execute("CREATE TABLE log(id INT)").unwrap();
    e.execute("CREATE TRIGGER tr AFTER INSERT ON t FOR EACH ROW INSERT INTO log VALUES(NEW.id)")
        .unwrap();
    e.execute("INSERT INTO t VALUES(1,'bad')").unwrap();
    assert!(e
        .execute("ALTER TABLE t RENAME TO renamed, MODIFY v INT, COALESCE PARTITION 1, LOCK=NONE")
        .is_err());
    assert!(e.database().table("test.renamed").is_err());
    assert_eq!(
        e.database()
            .table("test.t")
            .unwrap()
            .partitioning
            .as_ref()
            .unwrap()
            .partitions
            .len(),
        2
    );
    e.execute("UPDATE t SET v='7'").unwrap();
    e.execute("ALTER TABLE t RENAME TO renamed, MODIFY v INT, COALESCE PARTITION 1, LOCK=NONE")
        .unwrap();
    e.execute("INSERT INTO renamed VALUES(2,9)").unwrap();
    assert_eq!(
        super::support::query_rows(&e, "SELECT id FROM log ORDER BY id"),
        vec![vec![Value::Int(1)], vec![Value::Int(2)]]
    );
    drop(e);
    let e = open_strict_test_engine(dir.path());
    e.execute("INSERT INTO renamed VALUES(3,10)").unwrap();
    assert_eq!(
        super::support::query_rows(&e, "SELECT COUNT(*) FROM log"),
        vec![vec![Value::Int(3)]]
    );
}

#[test]
fn compound_self_reference_rename_preserves_copy_validation() {
    let dir = task_dir();
    let e = open_strict_test_engine(dir.path());
    e.execute("CREATE TABLE t(id INT PRIMARY KEY,pid INT,v VARCHAR(10),CONSTRAINT self_fk FOREIGN KEY(pid) REFERENCES t(id))").unwrap();
    e.execute("INSERT INTO t VALUES(1,NULL,'7'),(2,1,'8')")
        .unwrap();
    e.execute("ALTER TABLE t RENAME COLUMN id TO ident, RENAME COLUMN pid TO parent_id, RENAME TO renamed, MODIFY v INT, LOCK=NONE").unwrap();
    assert_eq!(
        e.execute("DELETE FROM renamed WHERE ident=1")
            .unwrap_err()
            .code(),
        1451
    );
    assert_eq!(
        e.execute("INSERT INTO renamed VALUES(3,99,7)")
            .unwrap_err()
            .code(),
        1452
    );
    drop(e);
    let e = open_strict_test_engine(dir.path());
    assert_eq!(
        e.execute("DELETE FROM renamed WHERE ident=1")
            .unwrap_err()
            .code(),
        1451
    );
}

#[test]
fn compound_explicit_copy_single_fk_column_rename_uses_definition_cohort() {
    let dir = task_dir();
    let e = open_strict_test_engine(dir.path());
    e.execute("CREATE TABLE p(id INT PRIMARY KEY)").unwrap();
    e.execute("CREATE TABLE c(id INT PRIMARY KEY,pid INT,CONSTRAINT cp FOREIGN KEY(pid) REFERENCES p(id))").unwrap();
    e.execute("INSERT INTO p VALUES(1)").unwrap();
    e.execute("INSERT INTO c VALUES(1,1)").unwrap();
    e.execute("ALTER TABLE p RENAME COLUMN id TO ident, ALGORITHM=COPY, LOCK=NONE")
        .unwrap();
    assert_eq!(
        e.database().table("test.c").unwrap().foreign_keys[0].referenced_columns,
        ["ident"]
    );
    assert_eq!(
        e.execute("DELETE FROM p WHERE ident=1").unwrap_err().code(),
        1451
    );
}

#[test]
fn compound_same_name_rename_keeps_the_source_online_during_copy() {
    let dir = task_dir();
    let e = Arc::new(open_strict_test_engine(dir.path()));
    e.execute("CREATE TABLE t(id INT PRIMARY KEY,v INT)")
        .unwrap();
    e.execute("INSERT INTO t VALUES(1,7)").unwrap();
    let hook = e.database().install_ddl_backfill_test_hook();
    let worker = e.clone();
    let ddl = std::thread::spawn(move || {
        worker.execute("ALTER TABLE t RENAME TO t, MODIFY v BIGINT, LOCK=NONE")
    });
    let reached = hook.wait_until_reached(Duration::from_secs(15));
    let mut session = SessionContext::default();
    session.connection_id = 39816;
    session.sysvars.lock_wait_timeout = Some(0);
    let write = e.execute_with_session(&mut session, "INSERT INTO t VALUES(2,8)");
    hook.release();
    let result = ddl.join().unwrap();
    assert!(reached, "{result:?}");
    write.unwrap();
    result.unwrap();
    assert_eq!(
        super::support::query_rows(&e, "SELECT id FROM t ORDER BY id"),
        vec![vec![Value::Int(1)], vec![Value::Int(2)]]
    );
}

#[test]
fn compound_drop_self_foreign_key_releases_parent_column_and_partition_dependencies() {
    for partition in [false, true] {
        let dir = task_dir();
        let e = open_strict_test_engine(dir.path());
        e.execute("CREATE TABLE t(id INT PRIMARY KEY,pid INT,CONSTRAINT self_fk FOREIGN KEY(pid) REFERENCES t(id))").unwrap();
        e.execute("INSERT INTO t VALUES(1,NULL),(2,1)").unwrap();
        let suffix = if partition {
            ", PARTITION BY HASH(id) PARTITIONS 2"
        } else {
            ""
        };
        e.execute(&format!("ALTER TABLE t DROP FOREIGN KEY self_fk, MODIFY id BIGINT, MODIFY pid BIGINT{suffix}, LOCK=NONE")).unwrap();
        let table = e.database().table("test.t").unwrap();
        assert!(table.foreign_keys.is_empty());
        assert!(table.fk_referenced_by.is_empty());
        assert_eq!(table.is_partitioned(), partition);
        e.execute("DELETE FROM t WHERE id=1").unwrap();
        drop(e);
        let e = open_strict_test_engine(dir.path());
        assert_eq!(
            super::support::query_rows(&e, "SELECT id,pid FROM t"),
            vec![vec![Value::Int(2), Value::Int(1)]]
        );
    }
}
