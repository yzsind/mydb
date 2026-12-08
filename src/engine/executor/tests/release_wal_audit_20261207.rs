use super::*;

fn fixture() -> (tempfile::TempDir, StorageQueryEngine) {
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_test_engine(dir.path());
    (dir, engine)
}

fn rows(engine: &StorageQueryEngine, sql: &str) -> Vec<Vec<Value>> {
    let QueryResponse::ResultSet(result) = engine.execute(sql).unwrap() else {
        panic!("expected rows: {sql}");
    };
    result.rows
}

#[test]
fn release_wal_audit_20261207_deep_trigger_cascade_has_independent_budget() {
    let (_dir, engine) = fixture();
    for i in 0..40 {
        engine
            .execute(&format!("CREATE TABLE cascade_{i}(id INT)"))
            .unwrap();
    }
    for i in 0..39 {
        engine.execute(&format!("CREATE TRIGGER cascade_tr_{i} AFTER INSERT ON cascade_{i} FOR EACH ROW INSERT INTO cascade_{} VALUES(NEW.id)", i + 1)).unwrap();
    }
    engine
        .execute("CREATE PROCEDURE cascade_call() INSERT INTO cascade_0 VALUES(42)")
        .unwrap();
    engine.execute("CALL cascade_call()").unwrap();
    assert_eq!(
        rows(&engine, "SELECT id FROM cascade_39"),
        vec![vec![Value::Int(42)]]
    );
    engine.execute("CREATE TRIGGER cascade_cycle AFTER INSERT ON cascade_39 FOR EACH ROW INSERT INTO cascade_0 VALUES(NEW.id)").unwrap();
    assert!(engine.execute("INSERT INTO cascade_0 VALUES(43)").is_err());
    assert_eq!(
        rows(&engine, "SELECT id FROM cascade_0"),
        vec![vec![Value::Int(42)]]
    );
}

#[test]
fn release_wal_audit_20261207_charset_statements_track_subscriptions() {
    let (_dir, engine) = fixture();
    let mut session = SessionContext::default();
    session.session_track_system_variables = "*".into();
    for sql in ["SET NAMES latin1", "SET CHARACTER SET utf8mb4"] {
        engine.execute_with_session(&mut session, sql).unwrap();
        for name in [
            "character_set_client",
            "character_set_connection",
            "character_set_results",
            "collation_connection",
        ] {
            assert!(
                session
                    .pending_session_track_sysvars
                    .iter()
                    .any(|(key, _)| key == name),
                "{sql}: missing {name}"
            );
        }
        let (payload, changed) = session.take_session_track_payload();
        assert!(changed && !payload.is_empty());
    }
    session.session_track_system_variables = "character_set_results".into();
    engine
        .execute_with_session(&mut session, "SET NAMES latin1")
        .unwrap();
    assert_eq!(
        session.pending_session_track_sysvars,
        vec![("character_set_results".into(), "latin1".into())]
    );
    session.take_session_track_payload();
    assert!(engine
        .execute_with_session(&mut session, "SET NAMES unknown_charset")
        .is_err());
    assert!(session.pending_session_track_sysvars.is_empty());
}

#[test]
fn release_wal_audit_20261207_relay_parser_respects_quoted_channel_words() {
    let (_dir, engine) = fixture();
    for sql in [
        "SHOW RELAYLOG EVENTS IN 'for channel test'",
        "SHOW RELAYLOG EVENTS IN 'a FOR CHANNEL b' FOR CHANNEL 'for channel test'",
    ] {
        engine.execute(sql).unwrap();
    }
}

#[test]
fn release_wal_audit_20261207_auto_increment_modify_and_reset() {
    let (_dir, engine) = fixture();
    engine.execute("CREATE TABLE counter(id INT)").unwrap();
    engine
        .execute("INSERT INTO counter VALUES(10),(20)")
        .unwrap();
    engine
        .execute("ALTER TABLE counter MODIFY id INT NOT NULL AUTO_INCREMENT, ADD PRIMARY KEY(id)")
        .unwrap();
    engine.execute("DELETE FROM counter WHERE id=20").unwrap();
    engine
        .execute("ALTER TABLE counter AUTO_INCREMENT=0")
        .unwrap();
    engine.execute("INSERT INTO counter VALUES(NULL)").unwrap();
    assert_eq!(
        rows(&engine, "SELECT id FROM counter ORDER BY id"),
        vec![vec![Value::Int(10)], vec![Value::Int(11)]]
    );
    assert!(engine
        .execute("ALTER TABLE counter MODIFY id BIGINT, ADD UNIQUE KEY invalid_index(missing)")
        .is_err());
    engine.execute("INSERT INTO counter VALUES(NULL)").unwrap();
    assert_eq!(
        rows(&engine, "SELECT MAX(id) FROM counter"),
        vec![vec![Value::Int(12)]]
    );
}

#[test]
fn release_wal_audit_20261207_nested_charset_and_wide_decimal() {
    let (_dir, engine) = fixture();
    assert_eq!(rows(&engine, "SELECT HEX(CONVERT(CONVERT('é' USING latin1) USING utf8mb4)), HEX(CONVERT(CONVERT('€' USING utf8mb4) USING latin1)), HEX(CONVERT(NULL USING latin1))"), vec![vec![Value::String("C3A9".into()), Value::String("80".into()), Value::Null]]);
    let numerator = format!("1{}.0", "0".repeat(65));
    let result = rows(&engine, &format!("SELECT {numerator}/3"));
    assert_eq!(
        result[0][0].to_display_string(),
        format!("{}.33333", "3".repeat(65))
    );
    engine
        .execute("CREATE TABLE assigned(d DECIMAL(65,0))")
        .unwrap();
    assert!(engine
        .execute(&format!("INSERT INTO assigned VALUES({numerator})"))
        .is_err());
}

#[test]
fn release_wal_audit_20261207_show_create_dangling_view() {
    let (_dir, engine) = fixture();
    engine.execute("CREATE TABLE view_base(id INT)").unwrap();
    engine
        .execute("CREATE VIEW dangling AS SELECT id FROM view_base")
        .unwrap();
    let before = rows(&engine, "SHOW CREATE VIEW dangling");
    engine.execute("DROP TABLE view_base").unwrap();
    assert_eq!(rows(&engine, "SHOW CREATE VIEW dangling"), before);
    assert_eq!(
        engine.execute("SELECT * FROM dangling").unwrap_err().code(),
        1356
    );
}

#[test]
fn release_wal_audit_20261207_load_rejects_multibyte_separators() {
    let (dir, engine) = fixture();
    engine
        .execute("CREATE TABLE separators(a INT,b INT)")
        .unwrap();
    let file = dir.path().join("separators.csv");
    std::fs::write(&file, "1,2\n").unwrap();
    for clause in ["ENCLOSED BY '中'", "ESCAPED BY 'é'"] {
        let sql = format!(
            "LOAD DATA INFILE '{}' INTO TABLE separators FIELDS TERMINATED BY ',' {clause}",
            file.display()
        );
        assert_eq!(engine.execute(&sql).unwrap_err().code(), 1083);
    }
    assert!(rows(&engine, "SELECT * FROM separators").is_empty());
}

#[test]
fn release_wal_audit_20261207_time_parsing_and_precision() {
    let (_dir, engine) = fixture();
    let actual = rows(
        &engine,
        "SELECT CAST(CAST('1 1' AS TIME) AS CHAR), TIME'00:00:00.7'+0",
    );
    assert_eq!(actual[0][0].to_display_string(), "00:00:01");
    assert_eq!(actual[0][1].to_display_string(), "0.7");
}

#[test]
fn release_wal_audit_20261207_promotion_scan_cannot_truncate_live_wal() {
    let (dir, engine) = fixture();
    let db = engine.db_handle();
    let log = db.wal_log();
    let target = log.lock().next_lsn().saturating_sub(1);
    crate::wal::LogManager::sync_durable_to(&log, target).unwrap();
    db.set_physical_replica_mode(true).unwrap();
    let path = log.lock().segment_snapshot().last().unwrap().path.clone();
    let valid = log.lock().segment_snapshot().last().unwrap().size_bytes;
    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_len(valid + 4096)
        .unwrap();
    let racing_log = log.clone();
    crate::wal::BEFORE_RECOVERY_TAIL_TRUNCATE.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(move || {
            let lsn = racing_log
                .lock()
                .append(0, crate::wal::WalPayload::EndTxn)
                .unwrap();
            crate::wal::LogManager::sync_durable_to(&racing_log, lsn).unwrap();
        }))
    });
    let result = db.set_physical_replica_mode(false);
    crate::wal::BEFORE_RECOVERY_TAIL_TRUNCATE.with(|hook| {
        hook.borrow_mut().take();
    });
    result.unwrap();
    let lsn = log
        .lock()
        .append(0, crate::wal::WalPayload::EndTxn)
        .unwrap();
    crate::wal::LogManager::sync_durable_to(&log, lsn).unwrap();
    let scan = crate::wal::LogManager::scan_with_mode(dir.path(), crate::wal::WalReadMode::Strict)
        .unwrap();
    assert_eq!(scan.next_lsn, lsn + 1);
}

#[test]
fn release_wal_audit_20261207_statistics_count_excludes_building_and_include_parts() {
    let (_dir, engine) = fixture();
    let engine = std::sync::Arc::new(engine);
    engine
        .execute("CREATE TABLE building_stats(id INT PRIMARY KEY,v INT,extra INT)")
        .unwrap();
    engine
        .execute("INSERT INTO building_stats VALUES(1,2,3)")
        .unwrap();
    let hook = engine.database().install_ddl_backfill_test_hook();
    let worker = engine.clone();
    let ddl = std::thread::spawn(move || {
        worker.execute("CREATE INDEX stats_idx ON building_stats(v) INCLUDE(extra)")
    });
    let reached = hook.wait_until_reached(Duration::from_secs(10));
    let predicate = " FROM information_schema.STATISTICS WHERE TABLE_SCHEMA='test' AND TABLE_NAME='building_stats'";
    let count = rows(&engine, &format!("SELECT COUNT(*){predicate}"));
    let listed = rows(&engine, &format!("SELECT INDEX_NAME{predicate}"));
    hook.release();
    ddl.join().unwrap().unwrap();
    assert!(reached);
    assert_eq!(count[0][0].to_display_string(), listed.len().to_string());
    let count = rows(&engine, &format!("SELECT COUNT(*){predicate}"));
    let listed = rows(&engine, &format!("SELECT INDEX_NAME{predicate}"));
    assert_eq!(listed.len(), 2);
    assert_eq!(count[0][0].to_display_string(), listed.len().to_string());
}
