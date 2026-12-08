use super::*;
use crate::engine::executor::StorageQueryEngine;
use mysql::prelude::Queryable;

#[tokio::test]
async fn issue256_insert_id_sysvars_text_binary_and_connection_reset() {
    std::fs::create_dir_all("/tmp/mydb").unwrap();
    let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
    let engine = Arc::new(
        StorageQueryEngine::open_with_storage_config_without_background_workers(
            dir.path(),
            crate::storage::StorageConfig {
                durability: crate::storage::DurabilityMode::Memory,
                checkpoint_interval: std::time::Duration::from_secs(60),
                checkpoint_wal_bytes: 64 * 1024 * 1024,
                lock_wait: std::time::Duration::from_secs(1),
                group_commit_window: std::time::Duration::ZERO,
                wal_segment_bytes: 64 * 1024 * 1024,
                buffer_pool_pages: 2048,
                buffer_pool_io_threads: 1,
                buffer_pool_prefetch_pages: 0,
                undo_retention: std::time::Duration::from_secs(60),
                heap_update_reserve_bytes: 2048,
                startup_validation: crate::storage::StartupValidationMode::Off,
                startup_validate_indexes: false,
            },
        )
        .unwrap(),
    );
    let mut root = SessionContext::default();
    for sql in [
        "CREATE USER 'insert_id_client'@'%' IDENTIFIED WITH mysql_native_password BY ''",
        "CREATE TABLE test.issue256_ids(id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,v INT)",
        "GRANT SELECT,INSERT,UPDATE ON test.* TO 'insert_id_client'@'%'",
    ] {
        engine.execute_with_session(&mut root, sql).unwrap();
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let registry = Arc::new(SessionRegistry::new());
    let server_registry = registry.clone();
    let server = tokio::spawn(async move {
        let (stream, peer) = listener.accept().await.unwrap();
        Session::new(1, peer, stream, None, engine, server_registry)
            .run()
            .await
    });
    tokio::task::spawn_blocking(move || {
        let assert_published = |id: u64| {
            let processes = registry.snapshot();
            let process = processes.iter().find(|process| process.id == 1).unwrap();
            for name in ["identity", "last_insert_id"] {
                assert_eq!(
                    process
                        .session_variables
                        .iter()
                        .find(|(key, _)| key == name)
                        .map(|(_, value)| value.as_str()),
                    Some(id.to_string().as_str()),
                    "{name}"
                );
            }
        };
        let mut client = mysql::Conn::new(
            mysql::OptsBuilder::default()
                .ip_or_hostname(Some("127.0.0.1"))
                .tcp_port(address.port())
                .user(Some("insert_id_client"))
                .db_name(Some("test"))
                .prefer_socket(false)
                .read_timeout(Some(std::time::Duration::from_secs(5)))
                .write_timeout(Some(std::time::Duration::from_secs(5))),
        )
        .unwrap();
        let select = client
            .prep("SELECT @@identity,@@session.last_insert_id,LAST_INSERT_ID()")
            .unwrap();
        for column in &select.columns()[..2] {
            assert_eq!(
                column.column_type(),
                mysql::consts::ColumnType::MYSQL_TYPE_LONGLONG
            );
            assert!(column
                .flags()
                .contains(mysql::consts::ColumnFlags::UNSIGNED_FLAG));
        }
        let setter = client.prep("SET @@last_insert_id=?").unwrap();
        for id in [0, 42, u64::MAX] {
            client.exec_drop(&setter, (id,)).unwrap();
            assert_eq!(
                client.last_insert_id(),
                0,
                "SET must not publish an OK-packet insert ID"
            );
            assert_eq!(client.affected_rows(), 0);
            assert_published(id);
            assert_eq!(
                client
                    .exec_first::<(u64, u64, u64), _, _>(&select, ())
                    .unwrap(),
                Some((id, id, id))
            );
            assert_eq!(
                client
                    .query_first::<(u64, u64, u64), _>(
                        "SELECT @@identity,@@last_insert_id,LAST_INSERT_ID()"
                    )
                    .unwrap(),
                Some((id, id, id))
            );
        }
        for error in [
            client.exec_drop(&setter, ("42",)).unwrap_err(),
            client
                .exec_drop(&setter, (Option::<u64>::None,))
                .unwrap_err(),
        ] {
            let mysql::Error::MySqlError(error) = error else {
                panic!("expected a server type error");
            };
            assert_eq!(error.code, 1232);
        }
        assert_eq!(
            client
                .exec_first::<(u64, u64, u64), _, _>(&select, ())
                .unwrap(),
            Some((u64::MAX, u64::MAX, u64::MAX))
        );
        client
            .query_drop("INSERT INTO issue256_ids(v) VALUES(10),(20)")
            .unwrap();
        assert_eq!(client.last_insert_id(), 1);
        assert_published(1);
        assert_eq!(
            client
                .exec_first::<(u64, u64, u64), _, _>(&select, ())
                .unwrap(),
            Some((1, 1, 1))
        );
        client.query_drop("SET identity=73").unwrap();
        assert_eq!(client.last_insert_id(), 0);
        assert_published(73);
        assert_eq!(
            client
                .exec_first::<(u64, u64, u64), _, _>(&select, ())
                .unwrap(),
            Some((73, 73, 73))
        );
        let insert = client
            .prep("INSERT INTO issue256_ids(v) VALUES(?)")
            .unwrap();
        client.exec_drop(&insert, (30,)).unwrap();
        assert_eq!(client.last_insert_id(), 3);
        assert_published(3);
        assert_eq!(
            client
                .exec_first::<(u64, u64, u64), _, _>(&select, ())
                .unwrap(),
            Some((3, 3, 3))
        );
        client.reset().unwrap();
        assert_eq!(
            client
                .query_first::<(u64, u64, u64), _>(
                    "SELECT @@identity,@@last_insert_id,LAST_INSERT_ID()"
                )
                .unwrap(),
            Some((0, 0, 0))
        );
        assert_published(0);
        client.query_drop("SELECT LAST_INSERT_ID(99)").unwrap();
        assert_published(99);
        client.query_drop("SET identity=88").unwrap();
        client
            .change_user(mysql::ChangeUserOpts::default())
            .unwrap();
        assert_eq!(
            client
                .query_first::<(u64, u64, u64), _>(
                    "SELECT @@identity,@@last_insert_id,LAST_INSERT_ID()"
                )
                .unwrap(),
            Some((0, 0, 0))
        );
    })
    .await
    .unwrap();
    assert!(server.await.unwrap().is_ok());
}
