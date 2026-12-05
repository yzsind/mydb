use super::*;

fn fixture() -> (tempfile::TempDir, StorageQueryEngine) {
    std::fs::create_dir_all("/tmp/mydb/prime-functions").unwrap();
    let dir = tempfile::tempdir_in("/tmp/mydb/prime-functions").unwrap();
    let engine = open_test_engine(dir.path());
    (dir, engine)
}

fn result(engine: &StorageQueryEngine, sql: &str) -> crate::engine::api::ResultSet {
    match engine.execute(sql).unwrap().materialize().unwrap() {
        QueryResponse::ResultSet(result) => result,
        other => panic!("{sql}: {other:?}"),
    }
}

#[test]
fn prime_regression_qualified_random_runs_per_row_and_execution() {
    let (_dir, engine) = fixture();
    engine
        .execute("CREATE TABLE prime_random_inputs(n INT)")
        .unwrap();
    engine
        .execute("INSERT INTO prime_random_inputs VALUES (1),(2),(3)")
        .unwrap();
    let sql = "SELECT SyS.PrImE(128,'random') FROM prime_random_inputs";
    let assert_fresh = |rs: crate::engine::api::ResultSet| {
        assert_eq!(rs.rows.len(), 3);
        let values: std::collections::HashSet<_> = rs
            .rows
            .iter()
            .map(|row| row[0].to_display_string())
            .collect();
        assert_eq!(values.len(), 3, "random results were reused across rows");
        values
    };
    assert_fresh(result(&engine, sql));

    let mut session = SessionContext::default();
    engine
        .execute_with_session(
            &mut session,
            "PREPARE prime_random FROM 'SELECT sys.PRIME(128,''random'') FROM prime_random_inputs'",
        )
        .unwrap();
    let mut all_values = std::collections::HashSet::new();
    for _ in 0..3 {
        let QueryResponse::ResultSet(rs) = engine
            .execute_with_session(&mut session, "EXECUTE prime_random")
            .unwrap()
            .materialize()
            .unwrap()
        else {
            panic!("expected rows")
        };
        for value in assert_fresh(rs) {
            assert!(
                all_values.insert(value),
                "random result was reused across executions"
            );
        }
    }
}

#[test]
fn prime_sql_types_nulls_ctas_and_prepared_rebinding() {
    let (_dir, engine) = fixture();
    let sql = "SELECT IS_PRIME(23) AS p, PRIME(13) AS n, PRIME_FACTORS(12) AS f";
    let rs = result(&engine, sql);
    assert_eq!(
        rs.columns.iter().map(|c| c.column_type).collect::<Vec<_>>(),
        [
            ColumnType::LongLong,
            ColumnType::VarString,
            ColumnType::VarString
        ]
    );
    assert_eq!(rs.rows[0][0], Value::Int(2));
    assert_eq!(rs.rows[0][1], Value::String("17".into()));
    assert_eq!(rs.rows[0][2].to_display_string(), "2,2,3");
    assert_eq!(
        result(
            &engine,
            "SELECT IS_PRIME(NULL), PRIME(NULL), PRIME_FACTORS(NULL)"
        )
        .rows[0],
        vec![Value::Null; 3]
    );
    assert_eq!(result(&engine, "SELECT IS_PRIME(CAST('23.000' AS DECIMAL(65,3))), IS_PRIME(X'3233'), is_prime (23, 'BpSw')").rows[0],
        vec![Value::Int(2); 3]);
    let empty = result(&engine, &format!("{sql} WHERE FALSE"));
    assert!(empty.rows.is_empty());
    assert_eq!(empty.columns, rs.columns);
    engine
        .execute(&format!("CREATE TABLE prime_ctas AS {sql} WHERE FALSE"))
        .unwrap();
    assert_eq!(
        result(&engine, "SELECT * FROM prime_ctas")
            .columns
            .iter()
            .map(|c| c.column_type)
            .collect::<Vec<_>>(),
        [
            ColumnType::LongLong,
            ColumnType::VarString,
            ColumnType::VarString
        ]
    );

    let bound = num_bigint::BigUint::from(1u8) << 1279usize;
    engine
        .execute(&format!(
            "CREATE TABLE prime_long_ctas AS SELECT PRIME('{bound}','prev','bpsw') AS n"
        ))
        .unwrap();
    assert_eq!(
        result(&engine, "SELECT n FROM prime_long_ctas").rows[0],
        [Value::String((bound - 1u8).to_str_radix(10))]
    );
    let bound = num_bigint::BigUint::from(1u8) << 4095usize;
    engine
        .execute(&format!(
            "CREATE TABLE prime_factor_long_ctas AS SELECT PRIME_FACTORS('{bound}') AS factors"
        ))
        .unwrap();
    let expected = Value::String(vec!["2"; 4095].join(","));
    assert_eq!(
        result(&engine, "SELECT factors FROM prime_factor_long_ctas").rows[0],
        [expected]
    );

    let mut session = SessionContext::default();
    for sql in [
        "PREPARE p FROM 'SELECT IS_PRIME(?), PRIME(?), PRIME_FACTORS(?)'",
        "SET @n='23'",
    ] {
        engine.execute_with_session(&mut session, sql).unwrap();
    }
    let mut prepared = |n: &str| {
        engine
            .execute_with_session(&mut session, &format!("SET @n='{n}'"))
            .unwrap();
        let QueryResponse::ResultSet(rs) = engine
            .execute_with_session(&mut session, "EXECUTE p USING @n,@n,@n")
            .unwrap()
            .materialize()
            .unwrap()
        else {
            panic!("rows");
        };
        rs
    };
    assert_eq!(prepared("23").rows[0][0], Value::Int(2));
    let large = prepared("170141183460469231731687303715884105727");
    assert_eq!(large.rows[0][0], Value::Int(1));
    assert_eq!(
        large
            .columns
            .iter()
            .map(|c| c.column_type)
            .collect::<Vec<_>>(),
        [
            ColumnType::LongLong,
            ColumnType::VarString,
            ColumnType::VarString
        ]
    );
    assert_eq!(prepared("1").rows[0][0], Value::Int(0));

    for sql in [
        "SELECT IS_PRIME()",
        "SELECT IS_PRIME(2,'unknown')",
        "SELECT IS_PRIME(2,'mr',0)",
        "SELECT IS_PRIME(2,'bpsw',32)",
        "SELECT PRIME(2,'nth','auto')",
        "SELECT PRIME_FACTORS(0)",
        "SELECT PRIME_FACTORS(12,'unknown')",
        "SELECT IS_PRIME(23.1)",
        "SELECT IS_PRIME(CAST(23 AS DOUBLE))",
    ] {
        assert!(
            engine
                .execute(sql)
                .and_then(QueryResponse::materialize)
                .is_err(),
            "{sql}"
        );
        assert_eq!(result(&engine, "SELECT 7").rows[0], [Value::Int(7)]);
    }
}

#[test]
fn prime_sql_table_projection_filter_and_parallel_agree() {
    let (_dir, engine) = fixture();
    engine
        .execute("CREATE TABLE prime_inputs(n BIGINT UNSIGNED, s VARCHAR(64))")
        .unwrap();
    engine.execute("INSERT INTO prime_inputs VALUES (1,'1'),(2,'2'),(12,'12'),(23,'23'),(18446744073709551557,'18446744073709551557'),(NULL,NULL)").unwrap();
    let sql =
        "SELECT n,IS_PRIME(n),IS_PRIME(s),PRIME(n),PRIME_FACTORS(n+1) FROM prime_inputs ORDER BY n";
    let serial = with_test_env(&[("MYDB_PARALLEL_DISABLE", Some("1"))], || {
        result(&engine, sql)
    });
    assert!(engine
        .execute("CREATE INDEX prime_volatile ON prime_inputs((IS_PRIME(n)))")
        .is_err());
    let parallel = with_test_env(
        &[
            ("MYDB_PARALLEL_DISABLE", None),
            ("MYDB_PARALLEL_DEGREE", Some("4")),
            ("MYDB_PARALLEL_THRESHOLD_ROWS", Some("1")),
            ("MYDB_PARALLEL_MIN_PAGES", Some("1")),
        ],
        || result(&engine, sql),
    );
    assert_eq!(serial.columns, parallel.columns);
    assert_eq!(serial.rows, parallel.rows);
    for row in serial.rows {
        assert_eq!(row[1], row[2]);
    }
    assert_eq!(
        result(
            &engine,
            "SELECT n FROM prime_inputs WHERE IS_PRIME(n)>0 ORDER BY n"
        )
        .rows,
        vec![
            vec![Value::UInt(2)],
            vec![Value::UInt(23)],
            vec![Value::UInt(18446744073709551557)]
        ]
    );
}

#[test]
fn prime_sql_component_algorithms_keep_text_metadata_and_bind_options() {
    let (_dir, engine) = fixture();
    let mut session = SessionContext::default();
    engine
        .execute_with_session(
            &mut session,
            "PREPARE factors FROM 'SELECT PRIME_FACTORS(?,?) AS factors'",
        )
        .unwrap();
    for method in ["auto", "trial", "RhO", "SiQs", "GnFs"] {
        engine
            .execute_with_session(&mut session, &format!("SET @n='8051', @method='{method}'"))
            .unwrap();
        let QueryResponse::ResultSet(rs) = engine
            .execute_with_session(&mut session, "EXECUTE factors USING @n,@method")
            .unwrap()
            .materialize()
            .unwrap()
        else {
            panic!("factor rows");
        };
        assert_eq!(rs.columns[0].column_type, ColumnType::VarString);
        assert_eq!(rs.rows[0][0].to_display_string(), "83,97");
    }
    for method in ["gmp-ecm", "nfs"] {
        assert_eq!(
            engine
                .execute(&format!("SELECT PRIME_FACTORS(12,'{method}')"))
                .and_then(QueryResponse::materialize)
                .unwrap_err()
                .code(),
            1210
        );
    }
}

#[test]
fn prime_sql_light_algorithms_bind_options_and_keep_text_metadata() {
    let (_dir, engine) = fixture();
    for (method, p, q) in [
        ("fermat", "1000000007", "1000000103"),
        ("pm1", "91974502621", "1267650600228229401496703235413"),
        ("pp1", "10007", "5192296858534827628530496329230221"),
        ("ecm", "10007", "5192296858534827628530496329230221"),
    ] {
        let n =
            p.parse::<num_bigint::BigUint>().unwrap() * q.parse::<num_bigint::BigUint>().unwrap();
        let rs = result(&engine, &format!("SELECT PRIME_FACTORS('{n}','{method}')"));
        assert_eq!(rs.columns[0].column_type, ColumnType::VarString);
        assert_eq!(rs.rows[0][0].to_display_string(), format!("{p},{q}"));
    }
}

#[test]
fn prime_sql_native_sieves_split_balanced_integers_with_prepared_parameters() {
    let (_dir, engine) = fixture();
    let mut session = SessionContext::default();
    engine
        .execute_with_session(
            &mut session,
            "PREPARE native_sieve FROM 'SELECT PRIME_FACTORS(?,?) AS factors'",
        )
        .unwrap();
    for method in ["siqs", "gnfs"] {
        engine
            .execute_with_session(
                &mut session,
                &format!("SET @n='604977671281541509235833', @method='{method}'"),
            )
            .unwrap();
        let rs = engine
            .execute_with_session(&mut session, "EXECUTE native_sieve USING @n,@method")
            .and_then(QueryResponse::materialize)
            .unwrap();
        let QueryResponse::ResultSet(rs) = rs else {
            panic!("expected factors")
        };
        assert_eq!(rs.columns[0].column_type, ColumnType::VarString);
        assert_eq!(
            rs.rows[0][0].to_display_string(),
            "550223813911,1099511973103"
        );
    }
}
