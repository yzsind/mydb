use super::*;

fn root() -> tempfile::TempDir {
    std::fs::create_dir_all("/tmp/mydb/sm-crypto").unwrap();
    tempfile::tempdir_in("/tmp/mydb/sm-crypto").unwrap()
}
fn rows(engine: &StorageQueryEngine, sql: &str) -> Vec<Vec<Value>> {
    let QueryResponse::ResultSet(result) = engine
        .execute(sql)
        .and_then(QueryResponse::materialize)
        .unwrap()
    else {
        panic!("expected rows: {sql}")
    };
    result.rows
}
fn fixture() -> serde_json::Value {
    serde_json::from_str(include_str!(
        "../../../../tests/fixtures/sm-crypto-bc180.json"
    ))
    .unwrap()
}

#[test]
fn sm_crypto_sql_hash_and_binary_metadata() {
    let dir = root();
    let engine = open_test_engine(dir.path());
    assert_eq!(
        rows(
            &engine,
            "SELECT SM3('abc'),SM3(NULL),LENGTH(SM3('')),SM3(123)=SM3('123')"
        ),
        vec![vec![
            Value::String(
                "66c7f0f462eeedd9d1f2d46bdc10e4e24167c4875cf2f7a2297da02b8f4ba8e0".into()
            ),
            Value::Null,
            Value::Int(64),
            Value::Int(1)
        ]]
    );
    let QueryResponse::ResultSet(rs)=engine.execute("SELECT SM3('abc'),SM4_ENCRYPT('x',X'00000000000000000000000000000000','ecb'),SM4_GCM_ENCRYPT('',X'00000000000000000000000000000000',X'000000000000000000000000')").unwrap() else {panic!()};
    assert_eq!(rs.columns[0].column_type, ColumnType::VarString);
    for column in &rs.columns[1..] {
        assert_eq!(column.column_type, ColumnType::Blob);
        assert_eq!(column.source.collation_id, Some(63));
    }
    for sql in [
        "SELECT SM3()",
        "SELECT SM3(1,2)",
        "SELECT SM4_ENCRYPT('x','key','ecb')",
        "SELECT SM4_GCM_ENCRYPT('x',123,'bad')",
    ] {
        assert!(engine.execute(sql).is_err(), "{sql}");
    }
}

#[test]
fn sm_crypto_sql_modes_nulls_and_charset_source_octets() {
    let dir = root();
    let engine = open_test_engine(dir.path());
    engine.execute("CREATE TABLE smbytes(id INT PRIMARY KEY,s VARCHAR(20) CHARACTER SET latin1,b VARBINARY(32),k VARCHAR(16) CHARACTER SET latin1)").unwrap();
    engine.execute("INSERT INTO smbytes VALUES(1,_latin1 X'E9616263',X'E9616263',_latin1 X'E9000000000000000000000000000000'),(2,NULL,NULL,NULL)").unwrap();
    for hint in ["NO_PARALLEL", "PARALLEL(2)"] {
        assert_eq!(rows(&engine,&format!("SELECT /*+ {hint} FULL_SCAN(smbytes) */ id,SM3(s)=SM3(b),SM4_ENCRYPT(s,k,'ecb')=SM4_ENCRYPT(b,CAST(k AS BINARY),'ecb'),SM4_DECRYPT(SM4_ENCRYPT(b,k,'ecb'),k,'ecb')=b FROM smbytes ORDER BY id")),vec![vec![Value::Int(1),Value::Int(1),Value::Int(1),Value::Int(1)],vec![Value::Int(2),Value::Null,Value::Null,Value::Null]]);
    }
    for mode in ["ecb", "cbc", "ctr", "cfb128", "ofb"] {
        let iv = if mode == "ecb" {
            ""
        } else {
            ",X'000102030405060708090A0B0C0D0E0F'"
        };
        let key = "X'0123456789ABCDEFFEDCBA9876543210'";
        assert_eq!(rows(&engine,&format!("SELECT HEX(SM4_DECRYPT(SM4_ENCRYPT(X'0000FF00',{key},'{mode}'{iv}),{key},'{mode}'{iv})),SM4_ENCRYPT(NULL,{key},'{mode}'{iv})")),vec![vec![Value::String("0000FF00".into()),Value::Null]]);
    }
    assert_eq!(rows(&engine,"SELECT SM4_GCM_ENCRYPT('x',NULL,'bad'),SM4_GCM_DECRYPT(NULL,'bad','bad'),SM2_VERIFY(NULL,'bad','bad'),SM2_SIGN(NULL,'bad'),SM2_ENCRYPT(NULL,'bad'),SM2_DECRYPT(NULL,'bad')"),vec![vec![Value::Null;6]]);
    assert_eq!(rows(&engine,"SELECT SM3(_latin1 X'E9')=SM3(CONVERT('é' USING latin1)),SM3(_utf16 X'006500E9')=SM3(X'006500E9')"),vec![vec![Value::Int(1),Value::Int(1)]]);
}

#[test]
fn sm_crypto_sql_sm2_randomness_signatures_and_index_restriction() {
    let dir = root();
    let engine = open_test_engine(dir.path());
    let f = fixture();
    let private = f["private_key_der"].as_str().unwrap();
    let public = f["public_key_der"].as_str().unwrap();
    let signatures = rows(
        &engine,
        &format!("SELECT HEX(SM2_SIGN('m',X'{private}')) FROM generate_series(1,8) AS s(n)"),
    );
    assert_eq!(signatures.len(), 8);
    assert!(signatures.windows(2).all(|w| w[0] != w[1]));
    assert_eq!(rows(&engine,&format!("SELECT SM2_VERIFY('m',SM2_SIGN('m',X'{private}'),X'{public}'),SM2_VERIFY('m',SM2_SIGN('m',X'{private}','custom'),X'{public}','custom'),SM2_VERIFY('m',SM2_SIGN('m',X'{private}','custom'),X'{public}'),HEX(SM2_DECRYPT(SM2_ENCRYPT(X'00FF',X'{public}'),X'{private}'))")),vec![vec![Value::Int(1),Value::Int(1),Value::Int(0),Value::String("00FF".into())]]);
    let ciphertexts = rows(
        &engine,
        &format!("SELECT HEX(SM2_ENCRYPT('m',X'{public}')) FROM generate_series(1,8) AS s(n)"),
    );
    assert!(ciphertexts.windows(2).all(|w| w[0] != w[1]));
    engine
        .execute("CREATE TABLE sm_index(id INT PRIMARY KEY,s VARBINARY(20))")
        .unwrap();
    for expression in [
        format!("SM2_SIGN(s,X'{private}')"),
        format!("SM2_ENCRYPT(s,X'{public}')"),
    ] {
        assert!(engine
            .execute(&format!("CREATE INDEX sm_bad ON sm_index(({expression}))"))
            .is_err());
    }
    assert!(crate::storage::schema::is_nondeterministic_function(
        "sys.SM2_SIGN"
    ));
    assert!(!crate::planner::expr_is_deterministic(
        &crate::parser::parse_expr_fragment(&format!("SM2_SIGN('m',X'{private}')")).unwrap()
    ));
}

#[test]
fn sm_crypto_sql_prepared_rebinds_values_and_errors_do_not_poison_session() {
    use crate::engine::api::QueryEngine;
    let dir = root();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();
    let sql = "SELECT SM3(?),SM4_GCM_ENCRYPT(?,?,?,?)";
    let parsed = engine.prepare_cached(&mut session, sql, 5).unwrap();
    let mut encrypted = Vec::new();
    for n in [1, 2, 1] {
        let params = vec![
            Value::String(format!("message{n}")),
            Value::Bytes(vec![0, 255, n]),
            Value::Bytes(vec![n; 16]),
            Value::Bytes(vec![n; 12]),
            Value::Bytes(vec![n]),
        ];
        let response = crate::engine::params::with_params(params, || {
            engine
                .execute_prepared_statement(&mut session, sql, (*parsed).clone())
                .unwrap()
        })
        .unwrap()
        .materialize()
        .unwrap();
        let QueryResponse::ResultSet(rs) = response else {
            panic!()
        };
        assert_eq!(rs.columns[1].source.collation_id, Some(63));
        encrypted.push(rs.rows[0][1].clone());
    }
    assert_ne!(encrypted[0], encrypted[1]);
    assert_eq!(encrypted[0], encrypted[2]);
    assert!(engine.execute_with_session(&mut session,"SELECT SM4_GCM_DECRYPT(X'00000000000000000000000000000000',X'00000000000000000000000000000000',X'000000000000000000000000')").is_err());
    assert!(engine
        .execute_with_session(&mut session, "SELECT 1")
        .is_ok());
}

#[test]
fn sm_crypto_sql_blob_transactions_and_restart() {
    let dir = root();
    let key = "X'0123456789ABCDEFFEDCBA9876543210'";
    let nonce = "X'000102030405060708090A0B'";
    {
        let engine = open_strict_test_engine(dir.path());
        engine
            .execute("CREATE TABLE sm_persist(id INT PRIMARY KEY,c BLOB,n VARBINARY(12))")
            .unwrap();
        engine
            .execute(&format!(
                "INSERT INTO sm_persist VALUES(1,SM4_GCM_ENCRYPT(X'00FF00',{key},{nonce}),{nonce})"
            ))
            .unwrap();
        let mut session = SessionContext::default();
        engine.execute_with_session(&mut session, "BEGIN").unwrap();
        engine
            .execute_with_session(
                &mut session,
                &format!("UPDATE sm_persist SET c=SM4_GCM_ENCRYPT('other',{key},n)"),
            )
            .unwrap();
        engine
            .execute_with_session(&mut session, "ROLLBACK")
            .unwrap();
        assert_eq!(
            rows(
                &engine,
                &format!("SELECT HEX(SM4_GCM_DECRYPT(c,{key},n)) FROM sm_persist")
            ),
            vec![vec![Value::String("00FF00".into())]]
        );
        engine.db_for_tests().check_consistency().unwrap();
    }
    let engine = open_strict_test_engine(dir.path());
    assert_eq!(
        rows(
            &engine,
            &format!("SELECT HEX(SM4_GCM_DECRYPT(c,{key},n)) FROM sm_persist")
        ),
        vec![vec![Value::String("00FF00".into())]]
    );
}

#[test]
fn sm_crypto_sql_sensitive_observability_and_resource_budget() {
    let dir = root();
    let engine = open_test_engine(dir.path());
    for sql in [
        "SELECT SM2_SIGN('SensitiveMessage','SensitiveKey')",
        "SELECT /* comment */ sys.sm4_encrypt('SensitiveMessage','SensitiveKey','ecb')",
        "SELECT `SM4_ENCRYPT`('SensitiveMessage','SensitiveKey','ecb')",
    ] {
        assert!(
            crate::engine::logging::is_credential_statement(sql),
            "{sql}"
        );
        assert!(!crate::engine::logging::redact_sql_for_log(sql).contains("Sensitive"));
    }
    crate::engine::executor::mem_budget::with_test_effective_memory_limit(1024, || {
        assert!(engine
            .execute("SELECT SM4_ENCRYPT('x',X'00000000000000000000000000000000','ecb')")
            .is_err());
    });
    assert!(engine
        .execute("SELECT SM4_ENCRYPT('x',X'00000000000000000000000000000000','ecb')")
        .is_ok());
}

#[test]
fn sm_crypto_sql_scalar_vector_parallel_parity_and_diagnostic_redaction() {
    let dir = root();
    let engine = open_test_engine(dir.path());
    engine
        .execute("CREATE TABLE sm_paths(id INT PRIMARY KEY,b VARBINARY(32))")
        .unwrap();
    engine.execute("INSERT INTO sm_paths SELECT n,IF(n%7=0,NULL,CONCAT('payload',n)) FROM generate_series(1,257) AS s(n)").unwrap();
    let expression="id,SM3(b),HEX(SM4_ENCRYPT(b,X'0123456789ABCDEFFEDCBA9876543210','cbc',X'000102030405060708090A0B0C0D0E0F')),HEX(SM4_GCM_ENCRYPT(b,X'0123456789ABCDEFFEDCBA9876543210',X'000102030405060708090A0B','aad'))";
    let oracle = rows(
        &engine,
        &format!("SELECT /*+ NO_PARALLEL */ {expression} FROM sm_paths ORDER BY id"),
    );
    for mode in [
        crate::engine::executor::vec::config::VecMode::Off,
        crate::engine::executor::vec::config::VecMode::On,
    ] {
        crate::engine::executor::vec::config::with_vec_mode(mode, || {
            for hint in ["NO_PARALLEL", "PARALLEL(2)"] {
                assert_eq!(rows(&engine,&format!("SELECT /*+ {hint} FULL_SCAN(sm_paths) */ {expression} FROM sm_paths WHERE SM3(b) IS NOT NULL OR b IS NULL ORDER BY id")),oracle);
            }
        });
    }
    for format in ["TREE", "JSON"] {
        let result=rows(&engine,&format!("EXPLAIN FORMAT={format} SELECT id FROM sm_paths WHERE SM4_ENCRYPT(b,'SensitiveKey1234','ecb')=X'00'"));
        assert!(!format!("{result:?}").contains("SensitiveKey"));
    }
    let mut session = SessionContext::default();
    engine
        .execute_with_session(&mut session, "SET optimizer_trace='enabled=on'")
        .unwrap();
    engine
        .execute_with_session(
            &mut session,
            "SELECT SM4_ENCRYPT('SensitiveMessage',X'0123456789ABCDEFFEDCBA9876543210','ecb')",
        )
        .unwrap()
        .materialize()
        .unwrap();
    let trace = engine
        .execute_with_session(
            &mut session,
            "SELECT QUERY,TRACE FROM information_schema.optimizer_trace",
        )
        .unwrap()
        .materialize()
        .unwrap();
    assert!(!format!("{trace:?}").contains("SensitiveMessage"));
}

#[test]
fn sm_crypto_sql_names_are_case_insensitive_and_qualified() {
    let dir = root();
    let engine = open_test_engine(dir.path());
    for name in [
        "sm4_encrypt",
        "Sm4_Encrypt",
        "sys.SM4_ENCRYPT",
        "`SM4_ENCRYPT`",
    ] {
        assert_eq!(
            rows(
                &engine,
                &format!("SELECT LENGTH({name}('x',X'0123456789ABCDEFFEDCBA9876543210','eCb'))")
            ),
            vec![vec![Value::Int(16)]]
        );
    }
    assert_eq!(
        rows(&engine, "SELECT sys.sm3('abc')=SM3('abc')"),
        vec![vec![Value::Int(1)]]
    );
}

#[test]
fn sm_crypto_sql_numeric_key_columns_remain_invalid() {
    let dir = root();
    let engine = open_test_engine(dir.path());
    engine
        .execute("CREATE TABLE sm_numeric(n BIGINT(16) UNSIGNED ZEROFILL)")
        .unwrap();
    engine
        .execute("INSERT INTO sm_numeric VALUES(123)")
        .unwrap();
    assert!(engine
        .execute("SELECT SM4_ENCRYPT('x',n,'ecb') FROM sm_numeric")
        .is_err());
    assert_eq!(rows(&engine,"SELECT SM4_ENCRYPT(n,X'0123456789ABCDEFFEDCBA9876543210','ecb')=SM4_ENCRYPT(123,X'0123456789ABCDEFFEDCBA9876543210','ecb') FROM sm_numeric"),vec![vec![Value::Int(1)]]);
}
