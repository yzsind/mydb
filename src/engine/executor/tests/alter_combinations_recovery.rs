use super::*;

fn task_dir() -> tempfile::TempDir {
    std::fs::create_dir_all("/tmp/mydb/alter-combinations-online").unwrap();
    tempfile::tempdir_in("/tmp/mydb/alter-combinations-online").unwrap()
}

fn apply_new(
    source: &StorageQueryEngine,
    replica: &StorageQueryEngine,
    dir: &std::path::Path,
    after: &mut u64,
) {
    source.database().wal_log().lock().flush().unwrap();
    use std::io::{Read, Seek, SeekFrom};
    // Native apply consumes frames that the receiver has already appended.
    // Keep the real durability frontier ahead of any index flush during redo.
    for prefix in source
        .database()
        .wal_log()
        .lock()
        .pin_prefix_after(*after, None)
        .unwrap()
    {
        let mut file = prefix.file.open().unwrap().try_clone().unwrap();
        file.seek(SeekFrom::Start(prefix.start_offset)).unwrap();
        let mut bytes = Vec::new();
        file.take(prefix.len - prefix.start_offset)
            .read_to_end(&mut bytes)
            .unwrap();
        let mut offset = 0;
        while offset < bytes.len() {
            let frame = crate::wal::decode_frame_for_replication(&bytes[offset..]).unwrap();
            if frame.header.lsn > replica.database().wal_log().lock().last_lsn() {
                replica
                    .database()
                    .wal_log()
                    .lock()
                    .append_replication_frame(&bytes[offset..offset + frame.frame_len], &frame)
                    .unwrap();
            }
            offset += frame.frame_len;
        }
    }
    replica.database().wal_log().lock().flush().unwrap();
    let scan = crate::wal::LogManager::scan(dir).unwrap();
    for record in scan.records.iter().filter(|r| r.lsn > *after) {
        replica.database().apply_wal_record(record).unwrap();
    }
    *after = source.database().wal_log().lock().last_lsn();
}

#[test]
fn compound_counter_and_schema_replicate_over_a_warm_auto_increment_runtime() {
    let dir = task_dir();
    let replica_dir = task_dir();
    let source = open_strict_test_engine(dir.path());
    source
        .execute("CREATE TABLE t(id BIGINT AUTO_INCREMENT PRIMARY KEY,a INT)")
        .unwrap();
    source.checkpoint().unwrap();
    let mut after = source.database().wal_log().lock().last_lsn();
    crate::util::file::copy_fixture_tree(dir.path(), replica_dir.path()).unwrap();
    let replica = open_strict_test_engine(replica_dir.path());
    source.execute("INSERT INTO t(a) VALUES(7)").unwrap();
    apply_new(&source, &replica, dir.path(), &mut after);
    let table = replica.database().table("test.t").unwrap();
    assert_eq!(
        replica
            .database()
            .auto_increment_next_value(&table)
            .unwrap(),
        Some(2)
    );
    source.execute("ALTER TABLE t AUTO_INCREMENT=1000000, ADD INDEX ix(a), COMMENT='replicated counter', LOCK=NONE").unwrap();
    apply_new(&source, &replica, dir.path(), &mut after);
    let table = replica.database().table("test.t").unwrap();
    assert_eq!(table.comment, "replicated counter");
    assert_eq!(
        replica
            .database()
            .auto_increment_next_value(&table)
            .unwrap(),
        Some(1000000)
    );
    assert_eq!(
        super::support::query_rows(&replica, "SELECT a FROM t FORCE INDEX(ix) WHERE id=1"),
        vec![vec![Value::Int(7)]]
    );
}

#[test]
fn compound_copy_crash_child() {
    let Ok(dir) = std::env::var("WB_COMPOUND_ALTER_CRASH_DIR") else {
        return;
    };
    let e = open_strict_test_engine(std::path::Path::new(&dir));
    e.execute("CREATE TABLE p(id INT PRIMARY KEY)").unwrap();
    e.execute("CREATE TABLE c(id BIGINT AUTO_INCREMENT PRIMARY KEY,pid INT,a INT)")
        .unwrap();
    e.execute("INSERT INTO p VALUES(1)").unwrap();
    e.execute("INSERT INTO c(pid,a) VALUES(1,7)").unwrap();
    e.execute("ALTER TABLE c MODIFY a BIGINT, AUTO_INCREMENT=1000000, ADD CONSTRAINT cp FOREIGN KEY(pid) REFERENCES p(id), ADD INDEX ix(a), COMMENT='committed', LOCK=NONE").unwrap();
    panic!("the requested crash boundary was not reached");
}

#[test]
fn compound_copy_recovers_schema_constraints_and_counter_at_every_commit_boundary() {
    for phase in 1..=6u8 {
        let dir = task_dir();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "engine::executor::tests::alter_combinations_recovery::compound_copy_crash_child",
                "--nocapture",
            ])
            .env("WB_COMPOUND_ALTER_CRASH_DIR", dir.path())
            .env("WB_COPY_PUBLISH_CRASH", phase.to_string())
            .output()
            .unwrap();
        assert_eq!(
            output.status.code(),
            Some(86),
            "phase {phase}: {}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let e = open_strict_test_engine(dir.path());
        let table = e.database().table("test.c").unwrap();
        let committed = phase >= 4;
        assert_eq!(table.comment == "committed", committed, "phase {phase}");
        assert_eq!(
            table.foreign_keys.len(),
            usize::from(committed),
            "phase {phase}"
        );
        assert_eq!(
            table.indexes.iter().any(|i| i.name == "ix"),
            committed,
            "phase {phase}"
        );
        assert_eq!(
            e.database().auto_increment_next_value(&table).unwrap(),
            Some(if committed { 1000000 } else { 2 }),
            "phase {phase}"
        );
        assert_eq!(
            super::support::query_rows(&e, "SELECT pid,a FROM c WHERE id=1"),
            vec![vec![Value::Int(1), Value::Int(7)]]
        );
        if committed {
            assert_eq!(
                e.execute("DELETE FROM p WHERE id=1").unwrap_err().code(),
                1451,
                "phase {phase}"
            );
        } else {
            e.execute("DELETE FROM p WHERE id=1").unwrap();
            e.execute("INSERT INTO c(pid,a) VALUES(99,8)").unwrap();
        }
    }
}

#[test]
fn compound_exchange_native_apply_publishes_both_generations_and_new_name() {
    let dir = task_dir();
    let replica_dir = task_dir();
    let source = open_strict_test_engine(dir.path());
    source.execute("CREATE TABLE t(id INT PRIMARY KEY,v INT) PARTITION BY RANGE(id)(PARTITION p0 VALUES LESS THAN(10),PARTITION p1 VALUES LESS THAN MAXVALUE)").unwrap();
    source
        .execute("CREATE TABLE x(id INT PRIMARY KEY,v INT)")
        .unwrap();
    source.execute("INSERT INTO t VALUES(1,7),(11,8)").unwrap();
    source.execute("INSERT INTO x VALUES(2,9)").unwrap();
    source.checkpoint().unwrap();
    let mut after = source.database().wal_log().lock().last_lsn();
    crate::util::file::copy_fixture_tree(dir.path(), replica_dir.path()).unwrap();
    let replica = open_strict_test_engine(replica_dir.path());
    source.execute("ALTER TABLE t EXCHANGE PARTITION p0 WITH TABLE x, MODIFY v BIGINT, ADD INDEX ix(v), RENAME TO renamed, LOCK=NONE").unwrap();
    apply_new(&source, &replica, dir.path(), &mut after);
    assert!(replica.database().table("test.t").is_err());
    assert_eq!(
        super::support::query_rows(
            &replica,
            "SELECT id,v FROM renamed FORCE INDEX(ix) ORDER BY id"
        ),
        vec![
            vec![Value::Int(2), Value::Int(9)],
            vec![Value::Int(11), Value::Int(8)]
        ]
    );
    assert_eq!(
        super::support::query_rows(&replica, "SELECT id,v FROM x"),
        vec![vec![Value::Int(1), Value::Int(7)]]
    );
    drop(replica);
    let replica = open_strict_test_engine(replica_dir.path());
    assert_eq!(
        super::support::query_rows(&replica, "SELECT id FROM renamed ORDER BY id"),
        vec![vec![Value::Int(2)], vec![Value::Int(11)]]
    );
}
