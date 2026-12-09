use super::*;

fn task_dir() -> tempfile::TempDir {
    std::fs::create_dir_all("/tmp/mydb/alter-combinations-online").unwrap();
    tempfile::tempdir_in("/tmp/mydb/alter-combinations-online").unwrap()
}

#[test]
fn compound_copy_adds_foreign_keys_and_their_indexes_in_one_commit() {
    let dir = task_dir();
    let e = open_strict_test_engine(dir.path());
    e.execute("CREATE TABLE p(id INT PRIMARY KEY)").unwrap();
    e.execute("CREATE TABLE c(id INT PRIMARY KEY,pid INT,v INT)")
        .unwrap();
    e.execute("INSERT INTO p VALUES(1)").unwrap();
    e.execute("INSERT INTO c VALUES(1,1,7),(2,NULL,8)").unwrap();
    e.execute("ALTER TABLE c MODIFY v BIGINT, ADD CONSTRAINT cp FOREIGN KEY(pid) REFERENCES p(id), COMMENT='converted', ADD INDEX ix(v), LOCK=NONE").unwrap();
    assert_eq!(
        e.execute("DELETE FROM p WHERE id=1").unwrap_err().code(),
        1451
    );
    assert_eq!(
        e.execute("INSERT INTO c VALUES(3,99,9)")
            .unwrap_err()
            .code(),
        1452
    );
    assert_eq!(
        super::support::query_rows(
            &e,
            "SELECT id,v FROM c FORCE INDEX(ix) WHERE v>=7 ORDER BY id"
        ),
        vec![
            vec![Value::Int(1), Value::Int(7)],
            vec![Value::Int(2), Value::Int(8)]
        ]
    );
    drop(e);
    let e = open_strict_test_engine(dir.path());
    assert_eq!(
        e.execute("DELETE FROM p WHERE id=1").unwrap_err().code(),
        1451
    );
    e.execute("ALTER TABLE c DROP FOREIGN KEY cp, MODIFY v DECIMAL(20,0), DROP INDEX ix, COMMENT='dropped', LOCK=NONE").unwrap();
    e.execute("DELETE FROM p WHERE id=1").unwrap();
}

#[test]
fn compound_copy_foreign_key_failure_preserves_old_definition_and_committed_writes() {
    let dir = task_dir();
    let e = Arc::new(open_strict_test_engine(dir.path()));
    e.execute("CREATE TABLE p(id INT PRIMARY KEY)").unwrap();
    e.execute("CREATE TABLE c(id INT PRIMARY KEY,pid INT,v INT)")
        .unwrap();
    e.execute("INSERT INTO p VALUES(1)").unwrap();
    e.execute("INSERT INTO c VALUES(1,1,7)").unwrap();
    let before = e.database().table("test.c").unwrap();
    let hook = e.database().install_online_copy_publish_test_hook();
    let worker = e.clone();
    let ddl = std::thread::spawn(move || {
        worker.execute("ALTER TABLE c MODIFY v BIGINT, ADD CONSTRAINT cp FOREIGN KEY(pid) REFERENCES p(id), COMMENT='failed', LOCK=NONE")
    });
    let reached = hook.wait_until_reached(Duration::from_secs(15));
    let mut session = SessionContext::default();
    session.connection_id = 39802;
    session.sysvars.lock_wait_timeout = Some(0);
    let write = e.execute_with_session(&mut session, "DELETE FROM p WHERE id=1");
    hook.release();
    let result = ddl.join().unwrap();
    assert!(reached, "publish hook not reached: {result:?}");
    write.unwrap();
    assert_eq!(result.unwrap_err().code(), 1452);
    let after = e.database().table("test.c").unwrap();
    assert_eq!(after.schema_version, before.schema_version);
    assert_eq!(after.active_generation, before.active_generation);
    assert!(after.foreign_keys.is_empty());
    assert_eq!(after.comment, before.comment);
    assert!(super::support::query_rows(&e, "SELECT id FROM p").is_empty());
    e.execute("INSERT INTO c VALUES(2,99,8)").unwrap();
}

#[test]
fn compound_copy_foreign_key_validation_replays_parent_and_child_transactions() {
    let dir = task_dir();
    let e = Arc::new(open_strict_test_engine(dir.path()));
    e.execute("CREATE TABLE p(id INT PRIMARY KEY)").unwrap();
    e.execute("CREATE TABLE c(id INT PRIMARY KEY,pid INT,v INT)")
        .unwrap();
    e.execute("INSERT INTO p VALUES(1)").unwrap();
    e.execute("INSERT INTO c VALUES(1,1,7)").unwrap();
    let hook = e.database().install_ddl_backfill_test_hook();
    let worker = e.clone();
    let ddl = std::thread::spawn(move || {
        worker.execute("ALTER TABLE c MODIFY v BIGINT, ADD CONSTRAINT cp FOREIGN KEY(pid) REFERENCES p(id), ADD INDEX ix(v), LOCK=NONE")
    });
    let reached = hook.wait_until_reached(Duration::from_secs(15));
    let mut session = SessionContext::default();
    session.connection_id = 39803;
    session.sysvars.lock_wait_timeout = Some(0);
    let writes = [
        "BEGIN",
        "DELETE FROM p WHERE id=1",
        "ROLLBACK",
        "INSERT INTO p VALUES(2)",
        "INSERT INTO c VALUES(2,2,8)",
    ]
    .map(|sql| e.execute_with_session(&mut session, sql));
    hook.release();
    let result = ddl.join().unwrap();
    assert!(reached, "backfill not reached: {result:?}");
    for write in writes {
        write.unwrap();
    }
    result.unwrap();
    assert_eq!(
        super::support::query_rows(&e, "SELECT id FROM c FORCE INDEX(ix) WHERE v>0 ORDER BY id"),
        vec![vec![Value::Int(1)], vec![Value::Int(2)]]
    );
    assert_eq!(
        e.execute("DELETE FROM p WHERE id=2").unwrap_err().code(),
        1451
    );
}
