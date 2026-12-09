use super::*;

#[test]
fn compound_prepare_keeps_existing_readers_and_releases_writers_for_backfill() {
    std::fs::create_dir_all("/tmp/mydb/alter-combinations-online").unwrap();
    for exchange in [false, true] {
        let dir = tempfile::tempdir_in("/tmp/mydb/alter-combinations-online").unwrap();
        let e = Arc::new(open_strict_test_engine(dir.path()));
        let sql = if exchange {
            e.execute("CREATE TABLE t(id INT PRIMARY KEY,v INT) PARTITION BY RANGE(id)(PARTITION p0 VALUES LESS THAN(10),PARTITION p1 VALUES LESS THAN MAXVALUE)").unwrap();
            e.execute("CREATE TABLE x(id INT PRIMARY KEY,v INT)")
                .unwrap();
            e.execute("INSERT INTO t VALUES(1,7)").unwrap();
            e.execute("INSERT INTO x VALUES(2,8)").unwrap();
            "ALTER TABLE t EXCHANGE PARTITION p0 WITH TABLE x, MODIFY v BIGINT, LOCK=NONE"
        } else {
            e.execute("CREATE TABLE p(id INT PRIMARY KEY)").unwrap();
            e.execute("INSERT INTO p VALUES(1)").unwrap();
            e.execute("CREATE TABLE t(id INT PRIMARY KEY,pid INT,v INT,CONSTRAINT tp FOREIGN KEY(pid) REFERENCES p(id))").unwrap();
            e.execute("INSERT INTO t VALUES(1,1,7)").unwrap();
            "ALTER TABLE t RENAME TO renamed, MODIFY v BIGINT, LOCK=NONE"
        };
        let mut reader = SessionContext::default();
        reader.connection_id = 39823;
        e.execute_with_session(&mut reader, "BEGIN").unwrap();
        e.execute_with_session(&mut reader, "SELECT id FROM t")
            .unwrap();
        let hook = e.database().install_ddl_backfill_test_hook();
        let worker = e.clone();
        let ddl = std::thread::spawn(move || worker.execute(sql));
        let reached = hook.wait_until_reached(Duration::from_secs(10));
        let mut writer = SessionContext::default();
        writer.connection_id = 39824;
        writer.sysvars.lock_wait_timeout = Some(0);
        let write = e.execute_with_session(
            &mut writer,
            if exchange {
                "INSERT INTO x VALUES(3,9)"
            } else {
                "INSERT INTO t VALUES(2,1,8)"
            },
        );
        let commit = e.execute_with_session(&mut reader, "COMMIT");
        hook.release();
        let result = ddl.join().unwrap();
        assert!(
            reached,
            "backfill waited for an existing reader: {sql}: {result:?}"
        );
        write.unwrap();
        commit.unwrap();
        result.unwrap();
        let final_table = if exchange { "t" } else { "renamed" };
        assert_eq!(
            super::support::query_rows(&e, &format!("SELECT COUNT(*) FROM {final_table}")),
            vec![vec![Value::Int(2)]]
        );
    }
}
