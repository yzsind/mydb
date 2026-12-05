//! Prime extensions through real text and binary protocol clients.
use super::*;
use crate::engine::executor::StorageQueryEngine;
use mysql::prelude::Queryable;

#[tokio::test]
async fn prime_wire_metadata_rebinding_errors_and_cancellation() {
    std::fs::create_dir_all("/tmp/mydb/prime-functions").unwrap();
    let dir = tempfile::tempdir_in("/tmp/mydb/prime-functions").unwrap();
    let engine = Arc::new(StorageQueryEngine::open(dir.path()).unwrap());
    engine
        .execute("CREATE USER 'prime_client'@'%' IDENTIFIED WITH mysql_native_password BY 'secret'")
        .unwrap();
    engine
        .execute("GRANT SELECT ON test.* TO 'prime_client'@'%'")
        .unwrap();
    let registry = Arc::new(SessionRegistry::new());
    let observer = registry.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (stream, peer) = listener.accept().await.unwrap();
        Session::new(614, peer, stream, None, engine, registry)
            .run()
            .await
    });
    tokio::task::spawn_blocking(move || {
        let mut client = mysql::Conn::new(
            mysql::OptsBuilder::default()
                .ip_or_hostname(Some("127.0.0.1"))
                .tcp_port(address.port())
                .user(Some("prime_client"))
                .pass(Some("secret"))
                .db_name(Some("test"))
                .prefer_socket(false),
        )
        .unwrap();
        let statement = client
            .prep("SELECT IS_PRIME(?), PRIME(?), PRIME_FACTORS(?)")
            .unwrap();
        use mysql::consts::ColumnType::*;
        assert_eq!(
            statement
                .columns()
                .iter()
                .map(|c| c.column_type())
                .collect::<Vec<_>>(),
            [
                MYSQL_TYPE_LONGLONG,
                MYSQL_TYPE_VAR_STRING,
                MYSQL_TYPE_VAR_STRING
            ]
        );
        let row: (i64, String, String) = client
            .exec_first(&statement, (23, 13, 12))
            .unwrap()
            .unwrap();
        assert_eq!((&row.0, row.1.as_str()), (&2, "17"));
        assert_eq!(row.2, "2,2,3");
        let large = "170141183460469231731687303715884105727";
        let row: (i64, String, String) = client
            .exec_first(&statement, (large, large, large))
            .unwrap()
            .unwrap();
        assert_eq!(row.0, 1);
        let row: (Option<i64>, Option<String>, Option<String>) = client
            .exec_first(
                &statement,
                (mysql::Value::NULL, mysql::Value::NULL, mysql::Value::NULL),
            )
            .unwrap()
            .unwrap();
        assert_eq!(row, (None, None, None));
        let empty = client
            .prep("SELECT IS_PRIME(NULL), PRIME(NULL), PRIME_FACTORS(NULL) WHERE FALSE")
            .unwrap();
        assert_eq!(
            empty
                .columns()
                .iter()
                .map(|c| c.column_type())
                .collect::<Vec<_>>(),
            [
                MYSQL_TYPE_LONGLONG,
                MYSQL_TYPE_VAR_STRING,
                MYSQL_TYPE_VAR_STRING
            ]
        );
        assert!(client
            .exec::<mysql::Row, _, _>(&empty, ())
            .unwrap()
            .is_empty());
        let plain: (i64, String) = client
            .query_first("SELECT IS_PRIME(23), PRIME(13)")
            .unwrap()
            .unwrap();
        assert_eq!(plain, (2, "17".into()));
        let error = client
            .exec_first::<mysql::Row, _, _>(&statement, ("12x", 2, 2))
            .unwrap_err();
        assert!(matches!(error, mysql::Error::MySqlError(ref e) if e.code == 1210));
        assert_eq!(client.query_first::<i64, _>("SELECT 7").unwrap(), Some(7));
        let factor_statement = client.prep("SELECT PRIME_FACTORS(?,?)").unwrap();
        assert_eq!(
            factor_statement.columns()[0].column_type(),
            MYSQL_TYPE_VAR_STRING
        );
        for method in ["auto", "trial", "rho", "siqs", "gnfs"] {
            let factors: String = client
                .exec_first(&factor_statement, ("8051", method))
                .unwrap()
                .unwrap();
            assert_eq!(factors, "83,97");
        }
        for (method, p, q) in [
            ("fermat", "1000000007", "1000000103"),
            ("pm1", "91974502621", "1267650600228229401496703235413"),
            ("pp1", "10007", "5192296858534827628530496329230221"),
            ("ecm", "10007", "5192296858534827628530496329230221"),
        ] {
            let n = p.parse::<num_bigint::BigUint>().unwrap()
                * q.parse::<num_bigint::BigUint>().unwrap();
            let factors: String = client
                .exec_first(&factor_statement, (n.to_str_radix(10), method))
                .unwrap()
                .unwrap();
            assert_eq!(factors, format!("{p},{q}"));
        }
        let bound = num_bigint::BigUint::from(1u8) << 4095usize;
        let text: String = client
            .exec_first(&factor_statement, (bound.to_string(), "auto"))
            .unwrap()
            .unwrap();
        assert_eq!(text, vec!["2"; 4095].join(","));
        assert!(factor_statement.columns()[0].column_length() >= text.len() as u32);
        for method in ["gmp-ecm", "nfs"] {
            let error = client
                .exec_drop(&factor_statement, ("12", method))
                .unwrap_err();
            assert!(
                matches!(error,mysql::Error::MySqlError(ref e) if e.code==1210),
                "{error}"
            );
        }
        client.query_drop("SET max_execution_time=1").unwrap();
        let error = client
            .query_drop("SELECT PRIME(1000000,'nth')")
            .unwrap_err();
        assert!(
            matches!(error, mysql::Error::MySqlError(ref e) if e.code == 3024),
            "{error}"
        );
        let hard = num_bigint::BigUint::parse_bytes(large.as_bytes(), 10).unwrap()
            * num_bigint::BigUint::parse_bytes(b"162259276829213363391578010288127", 10).unwrap();
        let error = client
            .exec_drop(&factor_statement, (hard.to_str_radix(10), "rho"))
            .unwrap_err();
        assert!(
            matches!(error,mysql::Error::MySqlError(ref e) if e.code==3024),
            "{error}"
        );
        client.query_drop("SET max_execution_time=0").unwrap();

        let p = num_bigint::BigUint::parse_bytes(large.as_bytes(), 10).unwrap();
        let q = num_bigint::BigUint::parse_bytes(b"162259276829213363391578010288127", 10).unwrap();
        let sql = format!("SELECT PRIME_FACTORS('{}','rho')", p * q);
        let active_sql = sql.clone();
        let killer = std::thread::spawn(move || {
            let until = std::time::Instant::now() + std::time::Duration::from_secs(10);
            loop {
                if observer
                    .snapshot()
                    .iter()
                    .any(|entry| entry.info.as_deref() == Some(active_sql.as_str()))
                {
                    observer.kill_query(614).unwrap();
                    return;
                }
                assert!(
                    std::time::Instant::now() < until,
                    "prime query never became active"
                );
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
        });
        let error = client.query_drop(sql).unwrap_err();
        killer.join().unwrap();
        assert!(
            matches!(error, mysql::Error::MySqlError(ref e) if e.code == 1317),
            "{error}"
        );
        assert_eq!(
            client.query_first::<i64, _>("SELECT IS_PRIME(23)").unwrap(),
            Some(2)
        );
    })
    .await
    .unwrap();
    assert!(server.await.unwrap().is_ok());
}
