#[test]
fn release_audit_binlog_none_fde_keeps_checksum_descriptor_and_trailer() {
    use mysql_common::binlog::{consts::BinlogVersion, events::EventData, EventStreamReader};
    let config = BinlogConfig {
        checksum: BinlogChecksum::None,
        ..Default::default()
    };
    let bytes = encode_format_description_event(&config, 4);
    assert_eq!(bytes[bytes.len() - 5], 0);
    assert_eq!(
        crc32fast::hash(&bytes[..bytes.len() - 4]),
        u32::from_le_bytes(bytes[bytes.len() - 4..].try_into().unwrap())
    );
    let mut reader = EventStreamReader::new(BinlogVersion::Version4);
    let event = reader.read(std::io::Cursor::new(bytes)).unwrap().unwrap();
    let EventData::FormatDescriptionEvent(fde) = event.read_data().unwrap().unwrap() else {
        panic!()
    };
    assert_eq!(fde.event_type_header_lengths().len(), 41);
    let query = encode_event(
        &config,
        QUERY_EVENT,
        126,
        &encode_query_payload_with("test", "CREATE TABLE t(id INT)", &Default::default()).unwrap(),
        false,
    );
    let event = reader.read(std::io::Cursor::new(query)).unwrap().unwrap();
    assert!(matches!(
        event.read_data().unwrap(),
        Some(EventData::QueryEvent(_))
    ));
    assert!(event.checksum().is_none());
}

#[test]
fn release_audit_binlog_row_chunks_keep_foreign_key_flags_after_session_ends() {
    let table = {
        let _fk = crate::storage::FkChecksGuard::new(false);
        binlog_table_from_schema(&test_table()).unwrap()
    };
    assert!(crate::storage::fk_checks_enabled());
    let rows: Vec<_> = (0..5)
        .map(|id| vec![Value::Int(id), Value::String("x".repeat(700))])
        .collect();
    for kind in [RowsPayload::Write(&rows), RowsPayload::Delete(&rows)] {
        let payloads = encode_rows_payloads(&table, kind, 1024).unwrap();
        assert!(payloads.len() > 1);
        for (index, payload) in payloads.iter().enumerate() {
            assert_eq!(
                u16::from_le_bytes(payload[6..8].try_into().unwrap()),
                2 | u16::from(index + 1 == payloads.len())
            );
        }
    }
    let map = encode_table_map_payload(&table);
    assert_eq!(u16::from_le_bytes(map[6..8].try_into().unwrap()), 0);
}

#[tokio::test]
async fn release_audit_binlog_replacement_cancels_only_previous_registration() {
    std::fs::create_dir_all("/tmp/mydb/audit-fixes/tests").unwrap();
    let dir = tempfile::tempdir_in("/tmp/mydb/audit-fixes/tests").unwrap();
    let manager =
        Arc::new(BinlogSourceManager::open(dir.path().into(), test_config(dir.path())).unwrap());
    let first = manager.register_replica(semi_sync_replica(42)).unwrap();
    let notify = first.cancellation();
    assert!(!first.is_replaced());
    let second = manager.register_replica(semi_sync_replica(42)).unwrap();
    assert!(first.is_replaced());
    assert!(!second.is_replaced());
    tokio::time::timeout(Duration::from_millis(100), notify.notified())
        .await
        .unwrap();
    drop(first);
    assert_eq!(manager.registered_replicas().len(), 1);
    assert!(
        tokio::time::timeout(Duration::from_millis(10), second.cancellation().notified())
            .await
            .is_err()
    );
    drop(second);
    assert!(manager.registered_replicas().is_empty());
}

#[test]
fn release1202_purge_before_only_removes_a_contiguous_prefix() {
    let tmp=tempfile::tempdir().unwrap();
    let manager=Arc::new(BinlogSourceManager::open(tmp.path().into(),test_config(tmp.path())).unwrap());
    manager.rotate().unwrap();manager.rotate().unwrap();
    let before=manager.binary_logs().unwrap();assert_eq!(before.len(),3);
    let old=std::time::UNIX_EPOCH+Duration::from_secs(86400*2);
    std::fs::File::open(manager.dir.join(&before[1].name)).unwrap().set_times(std::fs::FileTimes::new().set_modified(old)).unwrap();
    manager.purge_before("2000-01-01 00:00:00").unwrap();
    assert_eq!(manager.binary_logs().unwrap().len(),3);
    std::fs::File::open(manager.dir.join(&before[0].name)).unwrap().set_times(std::fs::FileTimes::new().set_modified(old)).unwrap();
    manager.purge_before("2000-01-01 00:00:00").unwrap();
    assert_eq!(manager.binary_logs().unwrap().len(),1);
}

#[test]
fn release1202_reset_master_clears_semi_sync_generation() {
    let tmp=tempfile::tempdir().unwrap();
    let manager=Arc::new(BinlogSourceManager::open(tmp.path().into(),test_config(tmp.path())).unwrap());
    *manager.semi_sync.degraded_at.lock().unwrap()=Some(("wodenbase-bin.000002".into(),100));
    manager.reset_master(|| test_reset_wal_boundary(&manager)).unwrap();
    assert!(manager.semi_sync.degraded_at.lock().unwrap().is_none());
}

#[test]
fn release1202_dump_refuses_an_interior_file_gap() {
    let tmp=tempfile::tempdir().unwrap();
    let manager=Arc::new(BinlogSourceManager::open(tmp.path().into(),test_config(tmp.path())).unwrap());
    manager.rotate().unwrap();manager.rotate().unwrap();
    let first=manager.binary_logs().unwrap()[0].name.clone();
    manager.state.lock().files.remove(1);
    let err = manager.events_after(&first, 4).unwrap_err();
    assert_eq!(err.code(), 1236);
}

#[test]
fn release_report_explicit_purge_preserves_dump_pins() {
    for before in [false, true] {
        let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
        let manager =
            BinlogSourceManager::open(dir.path().into(), test_config(dir.path())).unwrap();
        manager.rotate().unwrap();
        manager.rotate().unwrap();
        let files = manager.binary_logs().unwrap();
        assert!(manager.dir.join(&files[1].name).exists());
        let pin = manager.pin_dump_file(&files[1].name);
        if before {
            manager.purge_before("2099-01-01").unwrap();
        } else {
            manager.purge_to(&files[2].name).unwrap();
        }
        assert!(
            manager.dir.join(&files[1].name).exists(),
            "pinned binlog must survive"
        );
        assert!(
            !manager.dir.join(&files[0].name).exists(),
            "unprotected prefix may be purged"
        );
        drop(pin);
        manager.purge_to(&files[2].name).unwrap();
        assert_eq!(manager.binary_logs().unwrap().len(), 1);
    }
}

#[test]
fn release_report_byte_retention_preserves_dump_pin_and_active_file() {
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let mut manager =
        BinlogSourceManager::open(dir.path().into(), test_config(dir.path())).unwrap();
    manager.rotate().unwrap();
    manager.rotate().unwrap();
    let files = manager.binary_logs().unwrap();
    manager.config.retention_bytes = Some(1);
    let pin = manager.pin_dump_file(&files[1].name);
    manager
        .apply_retention_locked(&mut manager.state.lock())
        .unwrap();
    let retained = manager.binary_logs().unwrap();
    assert_eq!(retained.len(), 2);
    assert_eq!(retained[0].name, files[1].name);
    assert_eq!(retained[1].name, files[2].name);
    drop(pin);
    manager
        .apply_retention_locked(&mut manager.state.lock())
        .unwrap();
    assert_eq!(manager.binary_logs().unwrap().len(), 1);
}
