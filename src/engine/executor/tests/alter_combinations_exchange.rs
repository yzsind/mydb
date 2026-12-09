use super::*;

fn task_dir() -> tempfile::TempDir {
    std::fs::create_dir_all("/tmp/mydb/alter-combinations-online").unwrap();
    tempfile::tempdir_in("/tmp/mydb/alter-combinations-online").unwrap()
}

fn setup(e: &StorageQueryEngine) {
    e.execute("CREATE TABLE t(id INT PRIMARY KEY,v INT, KEY ix(v)) PARTITION BY RANGE(id)(PARTITION p0 VALUES LESS THAN(10),PARTITION p1 VALUES LESS THAN MAXVALUE)").unwrap();
    e.execute("CREATE TABLE x(id INT PRIMARY KEY,v INT, KEY ix(v))")
        .unwrap();
    e.execute("INSERT INTO t VALUES(1,10),(11,110)").unwrap();
    e.execute("INSERT INTO x VALUES(2,20)").unwrap();
}

#[test]
fn compound_exchange_copy_and_rename_publish_both_tables_and_restart() {
    let dir = task_dir();
    let e = open_strict_test_engine(dir.path());
    setup(&e);
    e.execute("ALTER TABLE t EXCHANGE PARTITION p0 WITH TABLE x, MODIFY v BIGINT, ADD COLUMN a INT DEFAULT 7, RENAME TO renamed, LOCK=NONE").unwrap();
    assert_eq!(
        super::support::query_rows(&e, "SELECT id,v,a FROM renamed FORCE INDEX(ix) ORDER BY v"),
        vec![
            vec![Value::Int(2), Value::Int(20), Value::Int(7)],
            vec![Value::Int(11), Value::Int(110), Value::Int(7)]
        ]
    );
    assert_eq!(
        super::support::query_rows(&e, "SELECT id,v FROM x FORCE INDEX(ix)"),
        vec![vec![Value::Int(1), Value::Int(10)]]
    );
    drop(e);
    let e = open_strict_test_engine(dir.path());
    assert_eq!(
        super::support::query_rows(&e, "SELECT id FROM renamed ORDER BY id"),
        vec![vec![Value::Int(2)], vec![Value::Int(11)]]
    );
    e.execute("INSERT INTO x VALUES(3,30)").unwrap();
    e.execute("INSERT INTO renamed VALUES(4,40,7)").unwrap();
}

#[test]
fn compound_multiple_exchanges_preserve_row_flow_and_late_failure_is_atomic() {
    let dir = task_dir();
    let e = open_strict_test_engine(dir.path());
    setup(&e);
    e.execute("CREATE TABLE y(id INT PRIMARY KEY,v INT,KEY ix(v))")
        .unwrap();
    e.execute("INSERT INTO y VALUES(12,120)").unwrap();
    assert!(e.execute("ALTER TABLE t EXCHANGE PARTITION p0 WITH TABLE x, EXCHANGE PARTITION p1 WITH TABLE y, ADD CONSTRAINT bad CHECK(v<100), LOCK=NONE").is_err());
    assert_eq!(
        super::support::query_rows(&e, "SELECT id FROM t ORDER BY id"),
        vec![vec![Value::Int(1)], vec![Value::Int(11)]]
    );
    assert_eq!(
        super::support::query_rows(&e, "SELECT id FROM x"),
        vec![vec![Value::Int(2)]]
    );
    assert_eq!(
        super::support::query_rows(&e, "SELECT id FROM y"),
        vec![vec![Value::Int(12)]]
    );
    e.execute("ALTER TABLE t EXCHANGE PARTITION p0 WITH TABLE x, EXCHANGE PARTITION p1 WITH TABLE y, MODIFY v BIGINT, LOCK=NONE").unwrap();
    assert_eq!(
        super::support::query_rows(&e, "SELECT id FROM t ORDER BY id"),
        vec![vec![Value::Int(2)], vec![Value::Int(12)]]
    );
    assert_eq!(
        super::support::query_rows(&e, "SELECT id FROM x"),
        vec![vec![Value::Int(1)]]
    );
    assert_eq!(
        super::support::query_rows(&e, "SELECT id FROM y"),
        vec![vec![Value::Int(11)]]
    );
}

#[test]
fn compound_exchange_without_validation_keeps_explicit_partition_attachment() {
    let dir = task_dir();
    let e = open_strict_test_engine(dir.path());
    setup(&e);
    e.execute("UPDATE x SET id=25").unwrap();
    assert_eq!(e.execute("ALTER TABLE t EXCHANGE PARTITION p0 WITH TABLE x WITH VALIDATION, COMMENT='invalid', LOCK=NONE").unwrap_err().code(),1737);
    e.execute("ALTER TABLE t EXCHANGE PARTITION p0 WITH TABLE x WITHOUT VALIDATION, ADD COLUMN a INT DEFAULT 7, COMMENT='attached', LOCK=NONE").unwrap();
    assert_eq!(
        super::support::query_rows(&e, "SELECT id,a FROM t PARTITION(p0)"),
        vec![vec![Value::Int(25), Value::Int(7)]]
    );
    drop(e);
    let e = open_strict_test_engine(dir.path());
    assert_eq!(
        super::support::query_rows(&e, "SELECT id FROM t PARTITION(p0)"),
        vec![vec![Value::Int(25)]]
    );
}

#[test]
fn compound_exchange_replays_both_inputs_and_transaction_rollback_online() {
    let dir = task_dir();
    let e = Arc::new(open_strict_test_engine(dir.path()));
    setup(&e);
    let hook = e.database().install_online_copy_publish_test_hook();
    let worker = e.clone();
    let ddl = std::thread::spawn(move || {
        worker
            .execute("ALTER TABLE t EXCHANGE PARTITION p0 WITH TABLE x, MODIFY v BIGINT, LOCK=NONE")
    });
    let reached = hook.wait_until_reached(Duration::from_secs(15));
    let mut session = SessionContext::default();
    session.connection_id = 39811;
    session.sysvars.lock_wait_timeout = Some(0);
    let writes = [
        "BEGIN",
        "UPDATE t SET id=3,v=30 WHERE id=1",
        "UPDATE x SET id=4,v=40 WHERE id=2",
        "SAVEPOINT s",
        "DELETE FROM x",
        "ROLLBACK TO s",
        "COMMIT",
        "INSERT INTO t VALUES(5,50)",
        "INSERT INTO x VALUES(6,60)",
    ]
    .map(|sql| e.execute_with_session(&mut session, sql));
    hook.release();
    let result = ddl.join().unwrap();
    assert!(reached, "{result:?}");
    for write in writes {
        write.unwrap();
    }
    result.unwrap();
    assert_eq!(
        super::support::query_rows(&e, "SELECT id,v FROM t ORDER BY id"),
        vec![
            vec![Value::Int(4), Value::Int(40)],
            vec![Value::Int(6), Value::Int(60)],
            vec![Value::Int(11), Value::Int(110)]
        ]
    );
    assert_eq!(
        super::support::query_rows(&e, "SELECT id,v FROM x ORDER BY id"),
        vec![
            vec![Value::Int(3), Value::Int(30)],
            vec![Value::Int(5), Value::Int(50)]
        ]
    );
}

#[test]
fn compound_exchange_crash_child() {
    let Ok(dir) = std::env::var("WB_COMPOUND_EXCHANGE_CRASH_DIR") else {
        return;
    };
    let e = open_strict_test_engine(std::path::Path::new(&dir));
    setup(&e);
    e.execute("ALTER TABLE t EXCHANGE PARTITION p0 WITH TABLE x, MODIFY v BIGINT, COMMENT='committed', LOCK=NONE").unwrap();
    panic!("crash boundary was not reached");
}

#[test]
fn compound_exchange_recovers_all_participants_at_every_commit_boundary() {
    for phase in 1..=6u8 {
        let dir = task_dir();
        let output=std::process::Command::new(std::env::current_exe().unwrap()).args(["--exact","engine::executor::tests::alter_combinations_exchange::compound_exchange_crash_child","--nocapture"]).env("WB_COMPOUND_EXCHANGE_CRASH_DIR",dir.path()).env("WB_COPY_PUBLISH_CRASH",phase.to_string()).output().unwrap();
        assert_eq!(
            output.status.code(),
            Some(86),
            "phase {phase}: {} {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let e = open_strict_test_engine(dir.path());
        let committed = phase >= 4;
        assert_eq!(
            e.database().table("test.t").unwrap().comment == "committed",
            committed,
            "phase {phase}"
        );
        assert_eq!(
            super::support::query_rows(&e, "SELECT id FROM t ORDER BY id"),
            vec![
                vec![Value::Int(if committed { 2 } else { 1 })],
                vec![Value::Int(11)]
            ],
            "phase {phase}"
        );
        assert_eq!(
            super::support::query_rows(&e, "SELECT id FROM x"),
            vec![vec![Value::Int(if committed { 1 } else { 2 })]],
            "phase {phase}"
        );
        e.execute("INSERT INTO t VALUES(3,30)").unwrap();
        e.execute("INSERT INTO x VALUES(4,40)").unwrap();
    }
}

#[test]
fn compound_exchange_final_foreign_key_uses_private_parent_rows_and_identity() {
    let dir = task_dir();
    let e = open_strict_test_engine(dir.path());
    e.execute("CREATE TABLE t(id INT PRIMARY KEY,pid INT) PARTITION BY RANGE(id)(PARTITION p0 VALUES LESS THAN(10),PARTITION p1 VALUES LESS THAN MAXVALUE)").unwrap();
    e.execute("CREATE TABLE x(id INT PRIMARY KEY,pid INT)")
        .unwrap();
    e.execute("INSERT INTO t VALUES(1,NULL),(11,1)").unwrap();
    e.execute("INSERT INTO x VALUES(2,1)").unwrap();
    // Final x contains id=1. Validating against the old x(id=2) fails.
    e.execute("ALTER TABLE t EXCHANGE PARTITION p0 WITH TABLE x, REMOVE PARTITIONING, ADD CONSTRAINT tx FOREIGN KEY(pid) REFERENCES x(id), LOCK=NONE").unwrap();
    assert_eq!(
        e.execute("DELETE FROM x WHERE id=1").unwrap_err().code(),
        1451
    );
    assert_eq!(
        e.execute("INSERT INTO t VALUES(12,99)").unwrap_err().code(),
        1452
    );
    drop(e);
    let e = open_strict_test_engine(dir.path());
    assert_eq!(
        e.execute("DELETE FROM x WHERE id=1").unwrap_err().code(),
        1451
    );
}

#[test]
fn compound_exchange_preserves_auto_increment_highwater_in_both_directions() {
    let dir = task_dir();
    let e = open_strict_test_engine(dir.path());
    e.execute("CREATE TABLE t(id INT AUTO_INCREMENT PRIMARY KEY,v INT) PARTITION BY RANGE(id)(PARTITION p0 VALUES LESS THAN(1000),PARTITION p1 VALUES LESS THAN MAXVALUE)").unwrap();
    e.execute("CREATE TABLE x(id INT AUTO_INCREMENT PRIMARY KEY,v INT)")
        .unwrap();
    e.execute("INSERT INTO t VALUES(1,7)").unwrap();
    e.execute("INSERT INTO x VALUES(500,8)").unwrap();
    e.execute("ALTER TABLE t EXCHANGE PARTITION p0 WITH TABLE x, COMMENT='auto', LOCK=NONE")
        .unwrap();
    e.execute("INSERT INTO t(v) VALUES(9)").unwrap();
    e.execute("INSERT INTO x(v) VALUES(10)").unwrap();
    assert_eq!(
        super::support::query_rows(&e, "SELECT id FROM t ORDER BY id"),
        vec![vec![Value::Int(500)], vec![Value::Int(501)]]
    );
    assert_eq!(
        super::support::query_rows(&e, "SELECT id FROM x ORDER BY id"),
        vec![vec![Value::Int(1)], vec![Value::Int(501)]]
    );
    drop(e);
    let e = open_strict_test_engine(dir.path());
    e.execute("INSERT INTO t(v) VALUES(11)").unwrap();
    e.execute("INSERT INTO x(v) VALUES(12)").unwrap();
    assert_eq!(
        super::support::query_rows(&e, "SELECT MAX(id) FROM t"),
        vec![vec![Value::Int(502)]]
    );
    assert_eq!(
        super::support::query_rows(&e, "SELECT MAX(id) FROM x"),
        vec![vec![Value::Int(502)]]
    );
}

#[test]
fn compound_exchange_shared_blocks_writers_and_allows_readers_on_both_tables() {
    let dir = task_dir();
    let e = Arc::new(open_strict_test_engine(dir.path()));
    setup(&e);
    let hook = e.database().install_ddl_backfill_test_hook();
    let worker = e.clone();
    let ddl = std::thread::spawn(move || {
        worker.execute(
            "ALTER TABLE t EXCHANGE PARTITION p0 WITH TABLE x, COMMENT='shared', LOCK=SHARED",
        )
    });
    let reached = hook.wait_until_reached(Duration::from_secs(15));
    let mut session = SessionContext::default();
    session.connection_id = 39812;
    session.sysvars.lock_wait_timeout = Some(0);
    let operations = [
        "SELECT id FROM t",
        "SELECT id FROM x",
        "INSERT INTO t VALUES(3,30)",
        "INSERT INTO x VALUES(4,40)",
    ]
    .map(|sql| e.execute_with_session(&mut session, sql));
    hook.release();
    let result = ddl.join().unwrap();
    assert!(reached, "{result:?}");
    result.unwrap();
    assert!(operations[0].is_ok());
    assert!(operations[1].is_ok());
    assert_eq!(operations[2].as_ref().unwrap_err().code(), 1205);
    assert_eq!(operations[3].as_ref().unwrap_err().code(), 1205);
}

#[test]
fn compound_exchange_cancellation_preserves_both_original_definitions_and_commits() {
    let dir = task_dir();
    let e = Arc::new(open_strict_test_engine(dir.path()));
    setup(&e);
    let hook = e.database().install_ddl_backfill_test_hook();
    let worker = e.clone();
    let ddl = std::thread::spawn(move || {
        worker.execute("ALTER TABLE t EXCHANGE PARTITION p0 WITH TABLE x, MODIFY v BIGINT, COMMENT='cancelled', LOCK=NONE")
    });
    let reached = hook.wait_until_reached(Duration::from_secs(15));
    let mut session = SessionContext::default();
    session.connection_id = 39815;
    session.sysvars.lock_wait_timeout = Some(0);
    let write = e.execute_with_session(&mut session, "INSERT INTO x VALUES(3,30)");
    let job = e
        .database()
        .alter_copy_job_snapshots()
        .into_iter()
        .find(|j| j.object_name == "compound_exchange");
    let cancelled = job.as_ref().map(|j| e.database().cancel_ddl_job(j.job_id));
    hook.release();
    let result = ddl.join().unwrap();
    assert!(reached, "{result:?}");
    write.unwrap();
    cancelled.expect("cohort job").unwrap();
    assert_eq!(result.unwrap_err().code(), 1317);
    assert_eq!(e.database().table("test.t").unwrap().comment, "");
    assert_eq!(
        super::support::query_rows(&e, "SELECT id FROM t ORDER BY id"),
        vec![vec![Value::Int(1)], vec![Value::Int(11)]]
    );
    assert_eq!(
        super::support::query_rows(&e, "SELECT id FROM x ORDER BY id"),
        vec![vec![Value::Int(2)], vec![Value::Int(3)]]
    );
    drop(e);
    let e = open_strict_test_engine(dir.path());
    assert_eq!(
        super::support::query_rows(&e, "SELECT id FROM x ORDER BY id"),
        vec![vec![Value::Int(2)], vec![Value::Int(3)]]
    );
}
