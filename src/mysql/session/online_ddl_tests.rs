use super::*;
use crate::mysql::packet::read_packet;
use crate::storage::{DurabilityMode, StartupValidationMode, StorageConfig};
use std::sync::mpsc;
use std::time::{Duration, Instant};

#[test]
fn inline_read_fallback_releases_catalog_admission_before_mdl_wait() {
    read_fallback_releases_catalog_admission(false);
}

#[test]
fn prepared_read_fallback_releases_catalog_admission_before_mdl_wait() {
    read_fallback_releases_catalog_admission(true);
}

fn read_fallback_releases_catalog_admission(prepared: bool) {
    for parameterize in ["off", "select"] {
        crate::util::env::with_vars(&[("MYDB_AUTO_PARAMETERIZE", Some(parameterize))], || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    for sql in [
                        "SELECT v FROM online_wait",
                        "SELECT v%10,COUNT(*) FROM online_wait GROUP BY v%10",
                        "SELECT a.id FROM online_wait a JOIN online_wait b ON a.id=b.id WHERE a.id>0 ORDER BY a.id",
                    ] {
                        let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
                        let engine = Arc::new(crate::engine::StorageQueryEngine::open_with_storage_config_without_background_workers(
                            dir.path(),
                            StorageConfig {
                                durability: DurabilityMode::Memory,
                                checkpoint_interval: Duration::from_secs(60),
                                checkpoint_wal_bytes: 64 * 1024 * 1024,
                                lock_wait: Duration::from_secs(1),
                                group_commit_window: Duration::ZERO,
                                wal_segment_bytes: 64 * 1024 * 1024,
                                buffer_pool_pages: 2048,
                                buffer_pool_io_threads: 1,
                                buffer_pool_prefetch_pages: 0,
                                undo_retention: Duration::ZERO,
                                heap_update_reserve_bytes: 2048,
                                startup_validation: StartupValidationMode::Auto,
                                startup_validate_indexes: true,
                            },
                        ).unwrap());
                        engine.execute("CREATE TABLE test.online_wait(id INT PRIMARY KEY,v INT)").unwrap();
                        engine.execute("INSERT INTO test.online_wait VALUES(1,10),(2,20)").unwrap();
                        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                        let mut client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
                        let (stream, peer) = listener.accept().await.unwrap();
                        let mut session = Session::new(48702, peer, stream, None, engine.clone(), Arc::new(SessionRegistry::new()));
                        session.authenticated = true;
                        session.context.current_database = "test".into();
                        session.context.sysvars.lock_wait_timeout = Some(1);
                        let prepared_sql = if sql == "SELECT v FROM online_wait" {
                            "SELECT v FROM online_wait WHERE id=?"
                        } else {
                            sql
                        };
                        let mut statement = parse_statement(prepared_sql).unwrap();
                        crate::parser::number_statement_placeholders(&mut statement, &mut 0);
                        let statement = engine.prepare_statement_template(
                            &mut session.context, prepared_sql, statement,
                        ).unwrap();
                        if prepared {
                            engine.execute("CREATE DATABASE elsewhere").unwrap();
                            engine.execute("CREATE TABLE elsewhere.online_wait(id INT PRIMARY KEY,v INT)").unwrap();
                            engine.execute("INSERT INTO elsewhere.online_wait VALUES(1,999)").unwrap();
                            session.context.current_database = "elsewhere".into();
                        }
                        let mut blocker = SessionContext::default();
                        blocker.connection_id = 48701;
                        engine.execute_with_session(&mut blocker, "LOCK TABLES test.online_wait WRITE").unwrap();

                        let (sent, received) = mpsc::channel();
                        let worker = engine.clone();
                        let publisher = std::thread::spawn(move || {
                            let deadline = Instant::now() + Duration::from_secs(5);
                            while !worker.db_handle().metadata_lock_snapshot().iter().any(|row| {
                                row.owner_thread_id == Some(48702) && row.lock_status == "PENDING"
                            }) {
                                assert!(Instant::now() < deadline, "reader never requested MDL");
                                std::thread::yield_now();
                            }
                            // Reproduce the publication lock order: MDL is held
                            // until this catalog writer can finish. The reader's
                            // one-second timeout bounds cleanup on broken code.
                            {
                                let _catalog = worker.db_handle().catalog_admission().write();
                                sent.send(()).unwrap();
                            }
                            worker.execute_with_session(&mut blocker, "UNLOCK TABLES").unwrap();
                        });
                        let mut request = std::pin::pin!(async {
                            if prepared {
                                let result = session.execute_prepared_statement_blocking(
                                    Arc::from(prepared_sql),
                                    Arc::new(statement),
                                    if prepared_sql.contains('?') { vec![crate::types::Value::Int(1)] } else { Vec::new() },
                                    None,
                                    crate::engine::perf_events::prepared_statement_texts(sql),
                                    false,
                                ).await.unwrap().and_then(QueryResponse::materialize);
                                if let Ok(QueryResponse::ResultSet(rows)) = &result {
                                    let actual = rows.rows.iter().flatten().map(crate::types::Value::to_display_string).collect::<Vec<_>>();
                                    let expected = if prepared_sql.contains('?') { vec!["10"] }
                                        else if sql.contains("GROUP BY") { vec!["0","2"] }
                                        else { vec!["1","2"] };
                                    assert_eq!(actual, expected, "retry lost PREPARE binding or parameters");
                                }
                                session.write_stmt_execute_response(result).await
                            } else {
                                session.handle_single_query(sql.into()).await
                            }
                        });
                        let first = std::future::poll_fn(|cx| {
                            std::task::Poll::Ready(std::future::Future::poll(request.as_mut(), cx))
                        }).await;
                        let yielded = first.is_pending();
                        if yielded {
                            tokio::time::timeout(Duration::from_secs(5), request).await.unwrap().unwrap();
                        }
                        publisher.join().unwrap();
                        received.recv_timeout(Duration::from_secs(1)).unwrap();
                        let packet = read_packet(&mut client).await.unwrap().unwrap();
                        assert!(yielded, "inline MDL wait blocked the reactor: {parameterize}: {sql}");
                        assert_ne!(packet.payload[0], 0xff, "reader timed out behind catalog publication: {sql}: {:?}", packet.payload);
                    }
                });
        });
    }
}
