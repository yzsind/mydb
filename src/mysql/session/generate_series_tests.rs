//! Real-client coverage for table-function argument binding and wire metadata.
use super::*;
use crate::engine::executor::StorageQueryEngine;
use mysql::prelude::Queryable;
use tokio::net::TcpListener;

#[tokio::test]
async fn series_argument_binary_prepare_rebinds_and_checks_privileges() {
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = Arc::new(StorageQueryEngine::open(dir.path()).unwrap());
    for sql in [
        "CREATE TABLE series_wire_bounds(v INT)",
        "INSERT INTO series_wire_bounds VALUES (2)",
        "CREATE TABLE series_wire_private(v INT)",
        "INSERT INTO series_wire_private VALUES (2)",
        "CREATE USER 'series_client'@'%' IDENTIFIED WITH mysql_native_password BY 'secret'",
        "GRANT SELECT ON test.series_wire_bounds TO 'series_client'@'%'",
    ] {
        engine.execute(sql).unwrap();
    }
    let admin = Arc::clone(&engine);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (stream, peer) = listener.accept().await.unwrap();
        Session::new(
            1,
            peer,
            stream,
            None,
            engine,
            Arc::new(SessionRegistry::new()),
        )
        .run()
        .await
    });
    tokio::task::spawn_blocking(move || {
        let mut client=mysql::Conn::new(mysql::OptsBuilder::default()
            .ip_or_hostname(Some("127.0.0.1")).tcp_port(address.port())
            .user(Some("series_client")).pass(Some("secret")).db_name(Some("test"))
            .prefer_socket(false)).unwrap();
        let statement=client.prep("SELECT n FROM generate_series(1,(SELECT MAX(v) FROM series_wire_bounds)+?) g(n) ORDER BY n").unwrap();
        assert_eq!(statement.columns()[0].column_type(),mysql::consts::ColumnType::MYSQL_TYPE_LONGLONG);
        assert_eq!(client.exec::<i64,_,_>(&statement,(0,)).unwrap(),[1,2]);
        admin.execute("UPDATE series_wire_bounds SET v=3").unwrap();
        assert_eq!(client.exec::<i64,_,_>(&statement,(1,)).unwrap(),[1,2,3,4]);
        let lateral=client.prep("SELECT t.v,g.n FROM series_wire_bounds t LEFT JOIN LATERAL generate_series(1,t.v) g(n) ON TRUE ORDER BY g.n").unwrap();
        assert_eq!(client.exec::<(i64,Option<i64>),_,_>(&lateral,()).unwrap(),[(3,Some(1)),(3,Some(2)),(3,Some(3))]);
        let denied=client.prep("SELECT * FROM generate_series(1,(SELECT v FROM series_wire_private))").unwrap_err();
        assert!(matches!(denied,mysql::Error::MySqlError(ref e) if e.code==1142),"{denied}");
        let multirow=client.prep("SELECT * FROM generate_series(1,(SELECT v FROM series_wire_bounds))").unwrap();
        admin.execute("INSERT INTO series_wire_bounds VALUES (4)").unwrap();
        let error=client.exec::<i64,_,_>(&multirow,()).unwrap_err();
        assert!(matches!(error,mysql::Error::MySqlError(ref e) if e.code==1242),"{error}");
        assert_eq!(client.query_first::<i64,_>("SELECT 7").unwrap(),Some(7));
        client.query_drop("SET @series_wire_counter=0").unwrap();
        let once=client.prep("SELECT COUNT(*) FROM generate_series(1,(SELECT @series_wire_counter:=@series_wire_counter+1))").unwrap();
        assert_eq!(client.query_first::<i64,_>("SELECT @series_wire_counter").unwrap(),Some(0));
        assert_eq!(client.exec_first::<i64,_,_>(&once,()).unwrap(),Some(1));
        assert_eq!(client.exec_first::<i64,_,_>(&once,()).unwrap(),Some(2));
    }).await.unwrap();
    assert!(server.await.unwrap().is_ok());
}
