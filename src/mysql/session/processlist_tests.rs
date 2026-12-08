use super::*;
use crate::engine::api::ResultSet;
use crate::mysql::packet::read_packet;
use crate::util::catalog_admission::CatalogAdmission;
use std::sync::mpsc;
use std::time::Duration;

#[test]
fn direct_processlist_accepts_trivia_but_not_unparsed_sql() {
    let mode = crate::sql_lex::SqlLexMode::from_parser_bits(0);
    for (sql, expected) in [
        ("SHOW PROCESSLIST", Some(false)),
        (
            "/* note */ ShOw /* list */ FULL PROCESSLIST ; -- tail\n;",
            Some(true),
        ),
        ("SHOW # comment\n PROCESSLIST", Some(false)),
        ("SHOW FULL PROCESSLIST;;; SELECT 1", None),
        ("SHOW /* unterminated PROCESSLIST", None),
        ("SHOW FULL_PROCESSLIST", None),
        ("SHOW FULL PROCESSLIST WHERE 1", None),
    ] {
        assert_eq!(show_processlist_full(sql, mode), expected, "{sql}");
    }
}

#[derive(Default)]
struct ProcesslistEngine {
    catalog: CatalogAdmission,
}

impl QueryEngine for ProcesslistEngine {
    fn catalog_admission(&self) -> Option<&CatalogAdmission> {
        Some(&self.catalog)
    }

    fn execute(&self, _: &mut SessionContext, _: &str) -> Result<QueryResponse, QueryError> {
        panic!("processlist entered the ordinary executor")
    }

    fn processlist_result_columns(&self) -> Option<Vec<Column>> {
        Some(crate::engine::show::processlist_columns())
    }

    fn processlist_snapshot(
        &self,
        _: &mut SessionContext,
        _: &str,
        _: bool,
        diagnostics: bool,
    ) -> Option<Result<QueryResponse, QueryError>> {
        let mut columns = crate::engine::show::processlist_columns();
        if !diagnostics {
            columns.truncate(8);
        }
        Some(Ok(QueryResponse::ResultSet(ResultSet {
            columns,
            rows: Vec::new(),
        })))
    }
}

async fn assert_empty_result(client: &mut TcpStream, columns: u8) {
    let first = read_packet(client).await.unwrap().unwrap();
    assert_eq!(first.payload, [columns]);
    for _ in 0..columns {
        read_packet(client).await.unwrap().unwrap();
    }
    for _ in 0..2 {
        assert_eq!(read_packet(client).await.unwrap().unwrap().payload[0], 0xfe);
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn queued_peer_fin_is_detected_with_unread_bytes_without_consuming_commands() {
    use std::io::Write;
    use std::os::fd::AsRawFd;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let mut peer = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (connection, _) = listener.accept().unwrap();
    peer.write_all(b"unread command or TLS record").unwrap();
    let mut byte = [0];
    assert_eq!(connection.peek(&mut byte).unwrap(), 1);
    assert!(!super::queued_peer_closed(connection.as_raw_fd()));
    peer.shutdown(std::net::Shutdown::Write).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while !super::queued_peer_closed(connection.as_raw_fd()) {
        assert!(
            std::time::Instant::now() < deadline,
            "unread bytes concealed peer FIN"
        );
        std::thread::yield_now();
    }
    assert_eq!(connection.peek(&mut byte).unwrap(), 1);
    assert_eq!(
        byte,
        [b'u'],
        "EOF detection must not consume protocol bytes"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn processlist_protocol_routes_bypass_catalog_writer_and_blocking_worker() {
    let _limits = crate::util::env::scoped_vars(&[
        ("MYDB_BLOCKING_POOL_SIZE", Some("1")),
        ("MYDB_BLOCKING_POOL_MAX", Some("1")),
    ]);
    let engine = Arc::new(ProcesslistEngine::default());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (client, accepted) = tokio::join!(
        TcpStream::connect(listener.local_addr().unwrap()),
        listener.accept(),
    );
    let mut client = client.unwrap();
    let (stream, peer) = accepted.unwrap();
    let mut session = Session::new(
        1,
        peer,
        stream,
        None,
        engine.clone(),
        Arc::new(SessionRegistry::new()),
    );
    session.authenticated = true;

    let (entered, running) = mpsc::channel();
    let (release, stop) = mpsc::channel::<()>();
    let blocker = crate::util::blocking_pool::spawn(move || {
        entered.send(()).unwrap();
        let _ = stop.recv_timeout(Duration::from_secs(5));
    });
    running.recv_timeout(Duration::from_secs(2)).unwrap();
    let catalog = engine.catalog.write();
    let observed = tokio::time::timeout(Duration::from_secs(2), async {
        session
            .handle_single_query("SHOW /* note */ FULL PROCESSLIST; ;".into())
            .await
            .unwrap();
        assert_empty_result(&mut client, 21).await;
        session.handle_process_info(&[]).await.unwrap();
        assert_empty_result(&mut client, 8).await;

        session
            .handle_stmt_prepare(b"/* admin */ SHOW FULL PROCESSLIST")
            .await
            .unwrap();
        let ok = read_packet(&mut client).await.unwrap().unwrap();
        assert_eq!(ok.payload[0], 0);
        let id = u32::from_le_bytes(ok.payload[1..5].try_into().unwrap());
        assert_eq!(u16::from_le_bytes(ok.payload[5..7].try_into().unwrap()), 21);
        for _ in 0..22 {
            read_packet(&mut client).await.unwrap().unwrap();
        }
        let mut execute = id.to_le_bytes().to_vec();
        execute.push(0);
        execute.extend_from_slice(&1_u32.to_le_bytes());
        session.handle_stmt_execute(&execute).await.unwrap();
        assert_empty_result(&mut client, 21).await;
    })
    .await;
    drop(catalog);
    drop(release);
    blocker.await.unwrap();
    observed.expect("processlist queued behind the catalog or blocking worker");
}
