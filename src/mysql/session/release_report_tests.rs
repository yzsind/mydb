use super::*;
struct FailingReset;
impl QueryEngine for FailingReset {
    fn execute(&self, _: &mut SessionContext, _: &str) -> Result<QueryResponse, QueryError> {
        Ok(QueryResponse::Ok)
    }
    fn reset_session(&self, session: &mut SessionContext) -> Result<(), QueryError> {
        session.current_database.clear();
        Err(crate::error::catalog::ER_GET_ERRNO.error("injected reset rollback failure"))
    }
}
#[tokio::test]
async fn release_report_reset_failure_retires_half_reset_connection() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (stream, peer) = listener.accept().await.unwrap();
    let mut session = Session::new(
        1,
        peer,
        stream,
        None,
        Arc::new(FailingReset),
        Arc::new(SessionRegistry::new()),
    );
    session.context.current_database = "test".into();
    session.handle_reset_connection(&[]).await.unwrap();
    assert_eq!(
        crate::mysql::packet::read_packet(&mut client)
            .await
            .unwrap()
            .unwrap()
            .payload[0],
        0xff
    );
    assert!(
        session.context.close_after_response,
        "failed reset must close before another command"
    );
}
