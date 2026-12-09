use super::*;
fn task_dir() -> tempfile::TempDir {
    std::fs::create_dir_all("/tmp/mydb/alter-combinations-online").unwrap();
    tempfile::tempdir_in("/tmp/mydb/alter-combinations-online").unwrap()
}

#[test]
fn compound_partition_filter_precedes_later_conversion_and_failure_is_atomic() {
    for truncate_first in [false, true] {
        let dir = task_dir();
        let e = open_strict_test_engine(dir.path());
        e.execute("CREATE TABLE t(id INT PRIMARY KEY,v VARCHAR(20)) PARTITION BY RANGE(id)(PARTITION p0 VALUES LESS THAN(10),PARTITION p1 VALUES LESS THAN MAXVALUE)").unwrap();
        e.execute("INSERT INTO t VALUES(1,'bad'),(11,'7')").unwrap();
        let actions = if truncate_first {
            "TRUNCATE PARTITION p0, MODIFY v INT"
        } else {
            "MODIFY v INT, TRUNCATE PARTITION p0"
        };
        let result = e.execute(&format!(
            "ALTER TABLE t {actions}, COMMENT='converted', ADD INDEX ix(v), LOCK=NONE"
        ));
        if truncate_first {
            result.unwrap();
            assert_eq!(
                super::support::query_rows(&e, "SELECT id,v FROM t FORCE INDEX(ix) ORDER BY id"),
                vec![vec![Value::Int(11), Value::Int(7)]]
            );
            drop(e);
            let e = open_strict_test_engine(dir.path());
            assert_eq!(e.database().table("test.t").unwrap().comment, "converted");
            e.execute("INSERT INTO t VALUES(2,9)").unwrap();
        } else {
            assert!(result.is_err());
            let table = e.database().table("test.t").unwrap();
            assert_eq!(table.comment, "");
            assert!(!table.indexes.iter().any(|i| i.name == "ix"));
            assert_eq!(
                super::support::query_rows(&e, "SELECT v FROM t ORDER BY id"),
                vec![
                    vec![Value::String("bad".into())],
                    vec![Value::String("7".into())]
                ]
            );
        }
    }
}

#[test]
fn compound_drop_add_partition_and_column_share_one_generation() {
    let dir = task_dir();
    let e = open_strict_test_engine(dir.path());
    e.execute("CREATE TABLE t(id INT PRIMARY KEY,v INT) PARTITION BY RANGE(id)(PARTITION p0 VALUES LESS THAN(10),PARTITION p1 VALUES LESS THAN(20))").unwrap();
    e.execute("INSERT INTO t VALUES(1,1),(11,2)").unwrap();
    e.execute("ALTER TABLE t DROP PARTITION p0, ADD PARTITION(PARTITION p2 VALUES LESS THAN(30)), ADD COLUMN x INT DEFAULT 7, ADD CONSTRAINT cx CHECK(x=7), LOCK=NONE").unwrap();
    assert_eq!(
        super::support::query_rows(&e, "SELECT id,x FROM t ORDER BY id"),
        vec![vec![Value::Int(11), Value::Int(7)]]
    );
    e.execute("INSERT INTO t(id,v) VALUES(21,3)").unwrap();
    assert_eq!(
        super::support::query_rows(&e, "SELECT id FROM t PARTITION(p2)"),
        vec![vec![Value::Int(21)]]
    );
    assert!(e.execute("SELECT id FROM t PARTITION(p0)").is_err());
}

#[test]
fn compound_hash_topology_and_column_copy_replay_cross_leaf_updates() {
    let dir = task_dir();
    let e = Arc::new(open_strict_test_engine(dir.path()));
    e.execute("CREATE TABLE t(id INT PRIMARY KEY,v INT) PARTITION BY HASH(id) PARTITIONS 2")
        .unwrap();
    e.execute("INSERT INTO t VALUES(1,7),(2,8)").unwrap();
    let hook = e.database().install_ddl_backfill_test_hook();
    let worker = e.clone();
    let ddl = std::thread::spawn(move || {
        worker.execute("ALTER TABLE t ADD PARTITION PARTITIONS 2, MODIFY v BIGINT, COALESCE PARTITION 1, ADD COLUMN x INT DEFAULT 3, LOCK=NONE")
    });
    let reached = hook.wait_until_reached(Duration::from_secs(15));
    let mut session = SessionContext::default();
    session.connection_id = 39804;
    session.sysvars.lock_wait_timeout = Some(0);
    let writes = [
        "BEGIN",
        "UPDATE t SET id=5,v=9 WHERE id=1",
        "SAVEPOINT s",
        "DELETE FROM t WHERE id=2",
        "ROLLBACK TO s",
        "COMMIT",
        "INSERT INTO t VALUES(6,10)",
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
        super::support::query_rows(&e, "SELECT id,v,x FROM t ORDER BY id"),
        vec![
            vec![Value::Int(2), Value::Int(8), Value::Int(3)],
            vec![Value::Int(5), Value::Int(9), Value::Int(3)],
            vec![Value::Int(6), Value::Int(10), Value::Int(3)]
        ]
    );
    assert_eq!(
        e.database()
            .table("test.t")
            .unwrap()
            .partitioning
            .as_ref()
            .unwrap()
            .partitions
            .len(),
        3
    );
}

#[test]
fn compound_remove_partitioning_and_add_foreign_key_publish_parent_edges() {
    let dir = task_dir();
    let e = open_strict_test_engine(dir.path());
    e.execute("CREATE TABLE p(id INT PRIMARY KEY)").unwrap();
    e.execute("INSERT INTO p VALUES(1)").unwrap();
    e.execute("CREATE TABLE t(id INT PRIMARY KEY,pid INT) PARTITION BY HASH(id) PARTITIONS 2")
        .unwrap();
    e.execute("INSERT INTO t VALUES(1,1),(2,NULL)").unwrap();
    e.execute("ALTER TABLE t REMOVE PARTITIONING, ADD CONSTRAINT tp FOREIGN KEY(pid) REFERENCES p(id), COMMENT='plain', LOCK=NONE").unwrap();
    assert!(e.database().table("test.t").unwrap().partitioning.is_none());
    assert_eq!(
        e.execute("DELETE FROM p WHERE id=1").unwrap_err().code(),
        1451
    );
    drop(e);
    let e = open_strict_test_engine(dir.path());
    assert_eq!(
        e.execute("INSERT INTO t VALUES(3,99)").unwrap_err().code(),
        1452
    );
}

#[test]
fn compound_partition_maintenance_builds_real_statistics_and_checks() {
    let dir = task_dir();
    let e = open_strict_test_engine(dir.path());
    e.execute("CREATE TABLE t(id INT PRIMARY KEY,v INT) PARTITION BY HASH(id) PARTITIONS 2")
        .unwrap();
    e.execute("INSERT INTO t VALUES(1,7),(2,8),(3,9)").unwrap();
    e.execute("ALTER TABLE t MODIFY v BIGINT, REBUILD PARTITION ALL, ANALYZE PARTITION ALL, CHECK PARTITION ALL, COMMENT='maintained', LOCK=NONE").unwrap();
    let table = e.database().table("test.t").unwrap();
    assert!(table.stats.analyzed_at_unix_ms.is_some());
    assert!(!table.stats.columns.is_empty());
    assert!(table
        .stats
        .partition_stats
        .values()
        .all(|s| s.check_ok == Some(true)));
    assert_eq!(
        super::support::query_rows(&e, "SELECT SUM(v) FROM t")[0][0].to_display_string(),
        "24"
    );
}
