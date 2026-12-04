use super::support::execute_materialized;
use super::*;

fn directory() -> tempfile::TempDir {
    let root = std::path::Path::new("/tmp/mydb/remaining-issues/tests");
    std::fs::create_dir_all(root).unwrap();
    tempfile::tempdir_in(root).unwrap()
}

fn rows(engine: &StorageQueryEngine, session: &mut SessionContext, sql: &str) -> Vec<Vec<String>> {
    let response = execute_materialized(engine, session, sql)
        .unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    let QueryResponse::ResultSet(result) = response else {
        panic!("expected rows: {sql}")
    };
    result
        .rows
        .iter()
        .map(|row| row.iter().map(Value::to_display_string).collect())
        .collect()
}

fn run(engine: &StorageQueryEngine, session: &mut SessionContext, sql: &str) {
    execute_materialized(engine, session, sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
}

#[test]
fn remaining_issue_181_real_cast_overflow_is_an_error() {
    let dir = directory();
    let engine = open_strict_test_engine(dir.path());
    let mut session = SessionContext::default();
    for sql in [
        "SELECT CAST(POW(2,63) AS SIGNED)",
        "SELECT CAST(-POW(2,64) AS SIGNED)",
        "SELECT CAST(POW(2,64) AS UNSIGNED)",
    ] {
        assert_eq!(
            execute_materialized(&engine, &mut session, sql)
                .unwrap_err()
                .code(),
            1690,
            "{sql}"
        );
    }
    assert_eq!(
        rows(
            &engine,
            &mut session,
            "SELECT CAST(-POW(2,63) AS SIGNED),CAST(3.7e0 AS SIGNED),CAST(-2e0 AS UNSIGNED)"
        ),
        vec![vec!["-9223372036854775808", "4", "18446744073709551614"]]
    );
}

#[test]
fn remaining_issue_181_cast_preserves_literal_and_parameter_real_conversion() {
    let dir = directory();
    let engine = open_strict_test_engine(dir.path());
    let mut session = SessionContext::default();
    for _ in 0..3 {
        assert_eq!(
            rows(
                &engine,
                &mut session,
                "SELECT CAST(1e20 AS SIGNED),CAST(18446744073709551616e0 AS UNSIGNED)"
            ),
            vec![vec!["9223372036854775807", "9223372036854775807"]]
        );
    }
    run(&engine, &mut session, "SET @v=1e20");
    run(
        &engine,
        &mut session,
        "PREPARE p FROM 'SELECT CAST(? AS SIGNED)'",
    );
    assert_eq!(
        rows(&engine, &mut session, "EXECUTE p USING @v"),
        vec![vec!["9223372036854775807"]]
    );
    assert_eq!(
        execute_materialized(&engine, &mut session, "SELECT CAST(1e20+0e0 AS SIGNED)")
            .unwrap_err()
            .code(),
        1690
    );
}

#[test]
fn remaining_issue_183_binary_bitwise_types_survive_empty_ctas() {
    let dir = directory();
    let engine = open_strict_test_engine(dir.path());
    let mut session = SessionContext::default();
    run(
        &engine,
        &mut session,
        "CREATE TABLE t0(a VARBINARY(6),b VARBINARY(6))",
    );
    run(
        &engine,
        &mut session,
        "CREATE TABLE t SELECT a&b AS ab,a|b AS ob,a^b AS xb,a<<2 AS sh FROM t0",
    );
    let create = &rows(&engine, &mut session, "SHOW CREATE TABLE t")[0][1];
    assert_eq!(create.matches("varbinary(6)").count(), 4, "{create}");
    assert_eq!(
        rows(
            &engine,
            &mut session,
            "SELECT 0xFF&0x0F,0xFF<<2,HEX(CAST(0xFF AS BINARY)&0x0F)"
        ),
        vec![vec!["15", "1020", "0F"]]
    );
}

#[test]
fn remaining_issue_200_year_function_is_signed() {
    let dir = directory();
    let engine = open_strict_test_engine(dir.path());
    let mut session = SessionContext::default();
    run(
        &engine,
        &mut session,
        "CREATE TABLE t(d DATE,ts DATETIME,y YEAR)",
    );
    run(
        &engine,
        &mut session,
        "INSERT INTO t VALUES('1999-12-31','2000-01-01',1999)",
    );
    assert_eq!(
        rows(
            &engine,
            &mut session,
            "SELECT YEAR(d)-YEAR(ts),YEAR(d)-2000 FROM t"
        ),
        vec![vec!["-1", "-1"]]
    );
    assert_eq!(
        execute_materialized(&engine, &mut session, "SELECT y-2000 FROM t")
            .unwrap_err()
            .code(),
        1690
    );
}

#[test]
fn remaining_issue_217_invalid_decimal_exponent_is_not_overflow() {
    let dir = directory();
    let engine = open_strict_test_engine(dir.path());
    let mut session = SessionContext::default();
    run(&engine, &mut session, "SET sql_mode=''");
    run(&engine, &mut session, "CREATE TABLE t(a DECIMAL(10,2))");
    run(
        &engine,
        &mut session,
        "INSERT INTO t VALUES('1e+18446744073709551616')",
    );
    assert_eq!(rows(&engine, &mut session, "SHOW WARNINGS")[0][1], "1366");
    assert_eq!(
        rows(&engine, &mut session, "SELECT a FROM t"),
        vec![vec!["0.00"]]
    );
    run(&engine, &mut session, "INSERT INTO t VALUES('1e1000')");
    assert_eq!(rows(&engine, &mut session, "SHOW WARNINGS")[0][1], "1264");
    run(&engine, &mut session, "SET sql_mode='STRICT_TRANS_TABLES'");
    run(&engine, &mut session, "INSERT INTO t VALUES('1e-1000')");
    assert_eq!(rows(&engine, &mut session, "SHOW WARNINGS")[0][1], "1265");
    assert_eq!(
        execute_materialized(&engine, &mut session, "INSERT INTO t VALUES('1e1000')")
            .unwrap_err()
            .code(),
        1264
    );
    assert_eq!(
        execute_materialized(
            &engine,
            &mut session,
            "INSERT INTO t VALUES('1e18446744073709551616')"
        )
        .unwrap_err()
        .code(),
        1366
    );
}

#[test]
fn remaining_issue_218_decimal_user_variable_has_full_domain() {
    let dir = directory();
    let engine = open_strict_test_engine(dir.path());
    let mut session = SessionContext::default();
    run(&engine, &mut session, "SET @decimal=1.1");
    run(
        &engine,
        &mut session,
        "CREATE TABLE t SELECT @decimal AS c1",
    );
    assert!(rows(&engine, &mut session, "SHOW CREATE TABLE t")[0][1].contains("decimal(65,30)"));
    assert_eq!(
        rows(&engine, &mut session, "SELECT c1 FROM t"),
        vec![vec!["1.100000000000000000000000000000"]]
    );
}

#[test]
fn remaining_issue_219_fixed_string_functions_have_bounded_types() {
    let dir = directory();
    let engine = open_strict_test_engine(dir.path());
    let mut session = SessionContext::default();
    run(&engine, &mut session, "CREATE TABLE t0(a BINARY(16))");
    run(
        &engine,
        &mut session,
        "CREATE TABLE t AS SELECT BIN_TO_UUID(a) AS uuid,INET6_NTOA(a) AS ip,USER() AS u FROM t0",
    );
    let create = &rows(&engine, &mut session, "SHOW CREATE TABLE t")[0][1];
    for ty in ["varchar(36)", "varchar(39)", "varchar(288)"] {
        assert!(create.contains(ty), "{create}");
    }
}

#[test]
fn remaining_issue_227_ctas_overrides_follow_projection_order() {
    let dir = directory();
    let engine = open_strict_test_engine(dir.path());
    let mut session = SessionContext::default();
    run(
        &engine,
        &mut session,
        "CREATE TABLE t(extra INT DEFAULT 7,b CHAR(10),a BIGINT) SELECT 12 AS a,'value' AS b",
    );
    assert_eq!(
        rows(&engine, &mut session, "SELECT * FROM t"),
        vec![vec!["7", "12", "value"]]
    );
    let result = execute_materialized(&engine, &mut session, "SELECT * FROM t").unwrap();
    let QueryResponse::ResultSet(result) = result else {
        panic!()
    };
    assert_eq!(
        result
            .columns
            .iter()
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>(),
        vec!["extra", "a", "b"]
    );
}

#[test]
fn remaining_issue_228_decimal_rounding_scale_matches_metadata() {
    let dir = directory();
    let engine = open_strict_test_engine(dir.path());
    let mut session = SessionContext::default();
    assert_eq!(
        rows(
            &engine,
            &mut session,
            "SELECT TRUNCATE(99.999999999999999999999999999999999999,31)"
        ),
        vec![vec!["99.999999999999999999999999999999"]]
    );
    assert_eq!(
        rows(
            &engine,
            &mut session,
            "SELECT ROUND(99.999999999999999999999999999999999999,31)"
        ),
        vec![vec!["100.000000000000000000000000000000"]]
    );
}

#[test]
fn remaining_issue_229_ctas_preserves_decimal_literal_scale() {
    let dir = directory();
    let engine = open_strict_test_engine(dir.path());
    let mut session = SessionContext::default();
    run(&engine, &mut session, "SET sql_mode=''");
    run(&engine, &mut session, "CREATE TABLE t SELECT 123456789012345678901234567890123456789012345.123456789012345678901234567890123456789012345 AS v");
    assert!(rows(&engine, &mut session, "SHOW CREATE TABLE t")[0][1].contains("decimal(65,30)"));
    assert_eq!(
        rows(&engine, &mut session, "SELECT * FROM t"),
        vec![vec![
            "99999999999999999999999999999999999.999999999999999999999999999999"
        ]]
    );
}

#[test]
fn remaining_issue_180_timestamp_literal_timezone_preserves_source_kind() {
    let dir = directory();
    let engine = open_strict_test_engine(dir.path());
    let mut s = SessionContext::default();
    run(&engine, &mut s, "SET time_zone='+01:00'");
    assert_eq!(
        rows(
            &engine,
            &mut s,
            "SELECT CAST(TIMESTAMP'2019-10-10 10:11:12' AT TIME ZONE '+00:00' AS DATETIME)"
        ),
        vec![vec!["2019-10-10 09:11:12"]]
    );
    assert_eq!(execute_materialized(&engine, &mut s, "SELECT CAST(CAST('2019-10-10 10:11:12' AS DATETIME) AT TIME ZONE '+00:00' AS DATETIME)").unwrap_err().code(), 3998);
}

#[test]
fn remaining_issue_192_identity_collate_preserves_view_writability() {
    let dir = directory();
    let engine = open_strict_test_engine(dir.path());
    let mut s = SessionContext::default();
    run(&engine, &mut s, "SET NAMES latin1");
    run(
        &engine,
        &mut s,
        "CREATE TABLE t(a TIMESTAMP(6),c VARCHAR(10))",
    );
    run(
        &engine,
        &mut s,
        "CREATE VIEW v AS SELECT a COLLATE latin1_german1_ci AS b FROM t",
    );
    run(
        &engine,
        &mut s,
        "INSERT INTO v(b) VALUES('2007-10-24 00:03:34.010203')",
    );
    assert_eq!(
        rows(&engine, &mut s, "SELECT a FROM t"),
        vec![vec!["2007-10-24 00:03:34.010203"]]
    );
    run(
        &engine,
        &mut s,
        "CREATE VIEW c AS SELECT c COLLATE latin1_german1_ci AS b FROM t",
    );
    assert!(execute_materialized(&engine, &mut s, "INSERT INTO c VALUES('changed')").is_err());
}

#[test]
fn remaining_issue_195_incomplete_date_index_and_scan_agree() {
    let dir = directory();
    let engine = open_strict_test_engine(dir.path());
    let mut s = SessionContext::default();
    run(&engine, &mut s, "SET sql_mode='ALLOW_INVALID_DATES'");
    run(&engine, &mut s, "CREATE TABLE t(a DATE,KEY idx(a))");
    run(
        &engine,
        &mut s,
        "INSERT INTO t VALUES('1000-00-00'),('1000-00-00'),('2014-02-31')",
    );
    for hint in ["", " IGNORE INDEX(idx)"] {
        assert_eq!(
            rows(
                &engine,
                &mut s,
                &format!("SELECT COUNT(*) FROM t{hint} WHERE a='1000-00-00'")
            ),
            vec![vec!["2"]]
        );
        assert_eq!(
            rows(
                &engine,
                &mut s,
                &format!("SELECT COUNT(*) FROM t{hint} WHERE a='2014-02-31'")
            ),
            vec![vec!["1"]]
        );
    }
}

#[test]
fn remaining_issue_196_zero_default_obeys_strict_mode() {
    let dir = directory();
    let engine = open_strict_test_engine(dir.path());
    let mut s = SessionContext::default();
    run(&engine, &mut s, "SET sql_mode='NO_ZERO_DATE'");
    run(
        &engine,
        &mut s,
        "CREATE TABLE t(a DATETIME DEFAULT 0,b DATE DEFAULT 0)",
    );
    assert!(rows(&engine, &mut s, "SHOW WARNINGS")
        .iter()
        .all(|row| row[1] == "1264"));
    run(&engine, &mut s, "INSERT INTO t VALUES(DEFAULT,DEFAULT)");
    assert_eq!(
        rows(&engine, &mut s, "SELECT * FROM t"),
        vec![vec!["0000-00-00 00:00:00", "0000-00-00"]]
    );
    run(
        &engine,
        &mut s,
        "SET sql_mode='STRICT_TRANS_TABLES,NO_ZERO_DATE'",
    );
    assert_eq!(
        execute_materialized(&engine, &mut s, "CREATE TABLE bad(a DATETIME DEFAULT 0)")
            .unwrap_err()
            .code(),
        1067
    );
}

#[test]
fn remaining_issue_199_time_column_conversion_uses_statement_date() {
    let dir = directory();
    let engine = open_strict_test_engine(dir.path());
    let mut s = SessionContext::default();
    run(&engine, &mut s, "SET time_zone='+00:00'");
    run(
        &engine,
        &mut s,
        "SET timestamp=UNIX_TIMESTAMP('2001-01-01 00:00:00')",
    );
    run(
        &engine,
        &mut s,
        "CREATE TABLE t(a TIME(6),b TIME(6),c TIME(6))",
    );
    run(&engine, &mut s, "INSERT INTO t VALUES('34:10:10.1','34:10:10.1','34:10:10.1'),('-01:00:00','-01:00:00','-01:00:00')");
    run(
        &engine,
        &mut s,
        "ALTER TABLE t MODIFY a DATETIME(6),MODIFY b TIMESTAMP(6),MODIFY c DATE",
    );
    assert_eq!(
        rows(&engine, &mut s, "SELECT * FROM t ORDER BY a"),
        vec![
            vec!["2000-12-31 23:00:00", "2000-12-31 23:00:00", "2000-12-31"],
            vec![
                "2001-01-02 10:10:10.1",
                "2001-01-02 10:10:10.1",
                "2001-01-02"
            ]
        ]
    );
}

#[test]
fn remaining_issue_203_view_literal_names_preserve_legal_spelling() {
    let dir = directory();
    let engine = open_strict_test_engine(dir.path());
    let mut s = SessionContext::default();
    run(
        &engine,
        &mut s,
        "CREATE VIEW v AS SELECT 'c1','c2 ',' c3',' c4 '",
    );
    let QueryResponse::ResultSet(result) =
        execute_materialized(&engine, &mut s, "SELECT * FROM v").unwrap()
    else {
        panic!()
    };
    assert_eq!(
        result
            .columns
            .iter()
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>(),
        vec!["c1", "Name_exp_2", "c3", "Name_exp_4"]
    );
}

#[test]
fn remaining_issue_205_json_paths_reject_binary_charset() {
    let dir = directory();
    let engine = open_strict_test_engine(dir.path());
    let mut s = SessionContext::default();
    for sql in [
        "SELECT JSON_CONTAINS_PATH('{\"a\":1}','one',_binary'$.a')",
        "SELECT JSON_EXTRACT('{\"a\":1}',_binary'$.a')",
        "SELECT JSON_SET('{}',_binary'$.a',1)",
        "SELECT JSON_LENGTH('{}',_binary'$')",
    ] {
        assert_eq!(
            execute_materialized(&engine, &mut s, sql)
                .unwrap_err()
                .code(),
            3144,
            "{sql}"
        );
    }
    assert_eq!(rows(&engine, &mut s, "SELECT JSON_CONTAINS_PATH('{\"a\":1}','one','$.a'),JSON_CONTAINS_PATH('{}','all',NULL)"), vec![vec!["1", "NULL"]]);
}

#[test]
fn remaining_issues_207_208_json_schema_diagnostics_and_unknown_types() {
    let dir = directory();
    let engine = open_strict_test_engine(dir.path());
    let mut s = SessionContext::default();
    assert_eq!(
        execute_materialized(
            &engine,
            &mut s,
            "SELECT JSON_SCHEMA_VALID('{\"properties\":{\"$ref\":\"http://example.com\"}}','{}')"
        )
        .unwrap_err()
        .code(),
        1235
    );
    assert_eq!(rows(&engine, &mut s, "SELECT JSON_SCHEMA_VALID('{\"type\":\"object-object\"}','{}'),JSON_SCHEMA_VALID('{\"type\":[\"object\",\"unknown\"]}','{}'),JSON_SCHEMA_VALID('{\"type\":\"object\",\"properties\":{\"a\":{\"type\":\"integer\"}}}','{\"a\":\"s\"}')"), vec![vec!["0", "1", "0"]]);
    let report = rows(
        &engine,
        &mut s,
        "SELECT JSON_SCHEMA_VALIDATION_REPORT('{\"type\":\"object-object\"}','{}')",
    );
    let report: serde_json::Value = serde_json::from_str(&report[0][0]).unwrap();
    assert_eq!(report["valid"], false);
    assert_eq!(report["schema-failed-keyword"], "type");
    assert_eq!(report["schema-location"], "#");
}

#[test]
fn remaining_issues_215_216_time_prefix_and_lexical_overflow() {
    let dir = directory();
    let engine = open_strict_test_engine(dir.path());
    let mut s = SessionContext::default();
    run(&engine, &mut s, "SET sql_mode=''");
    run(&engine, &mut s, "CREATE TABLE t(id INT,t TIME)");
    run(
        &engine,
        &mut s,
        "INSERT INTO t VALUES(1,'10.22.22'),(2,'1234567'),(3,'123456789'),(4,'12.45a')",
    );
    assert_eq!(
        rows(&engine, &mut s, "SELECT t FROM t ORDER BY id"),
        vec![
            vec!["00:00:10"],
            vec!["00:00:00"],
            vec!["00:00:00"],
            vec!["00:00:12"]
        ]
    );
    assert_eq!(
        rows(
            &engine,
            &mut s,
            "SELECT TIME('10000090000:10:10'),TIME('4294967296:00:00'),TIME('839:00:00')"
        ),
        vec![vec!["NULL", "NULL", "838:59:59"]]
    );
    assert_eq!(
        rows(&engine, &mut s, "SELECT TIME('42949672960000')"),
        vec![vec!["NULL"]]
    );
    run(
        &engine,
        &mut s,
        "INSERT INTO t VALUES(5,'4294967296:00:00'),(6,'42949672960000')",
    );
    assert_eq!(
        rows(&engine, &mut s, "SELECT t FROM t WHERE id>=5 ORDER BY id"),
        vec![vec!["00:00:00"], vec!["00:00:00"]]
    );
    assert_eq!(
        rows(
            &engine,
            &mut s,
            "SELECT JSON_ARRAY(0) IS TRUE,JSON_ARRAY(0) IS FALSE"
        ),
        vec![vec!["1", "0"]]
    );
    run(&engine, &mut s, "SET sql_mode='STRICT_TRANS_TABLES'");
    assert_eq!(
        execute_materialized(&engine, &mut s, "INSERT INTO t VALUES(7,'10.22.22')")
            .unwrap_err()
            .code(),
        1292
    );
}

#[test]
fn remaining_issues_186_194_221_222_231_diagnostics() {
    let dir = directory();
    let engine = open_strict_test_engine(dir.path());
    let mut s = SessionContext::default();
    for (sql, code, text) in [
        (
            "SELECT STATEMENT_DIGEST(POINT(1,2))",
            3677,
            "Could not parse argument",
        ),
        (
            "SELECT ATAN2(POINT(1,2))",
            1210,
            "Incorrect arguments to atan",
        ),
        (
            "SELECT RANDOM_BYTES(0)",
            1690,
            "length value is out of range in 'random_bytes'",
        ),
        (
            "SELECT UUID_TO_BIN('not-a-uuid')",
            1411,
            "Incorrect string value: 'not-a-uuid' for function uuid_to_bin",
        ),
        ("SELECT BIN_TO_UUID('a')", 1411, "for function bin_to_uuid"),
    ] {
        let error = execute_materialized(&engine, &mut s, sql).unwrap_err();
        assert_eq!(error.code(), code, "{sql}");
        assert!(error.to_string().contains(text), "{error:?}");
    }
    assert_eq!(
        rows(&engine, &mut s, "SELECT ATAN2(1)=ATAN(1)"),
        vec![vec!["1"]]
    );
    run(&engine, &mut s, "CREATE TABLE t(b BINARY(5) PRIMARY KEY)");
    run(&engine, &mut s, "INSERT INTO t VALUES(0x010002)");
    let error =
        execute_materialized(&engine, &mut s, "INSERT INTO t VALUES(0x010002)").unwrap_err();
    assert_eq!(error.code(), 1062);
    assert!(
        error
            .to_string()
            .contains("\\x01\\x00\\x02' for key 't.PRIMARY'"),
        "{error:?}"
    );
    assert!(!error.to_string().contains('\0'));
}

#[test]
fn remaining_issue_182_ordered_aggregate_subquery_preflight() {
    let dir = directory();
    let engine = open_strict_test_engine(dir.path());
    let mut s = SessionContext::default();
    run(&engine, &mut s, "CREATE TABLE t(a INT,v VARCHAR(10))");
    run(&engine, &mut s, "CREATE TABLE u(a INT)");
    run(
        &engine,
        &mut s,
        "INSERT INTO t VALUES(0,'b'),(0,'a'),(1,'c')",
    );
    run(&engine, &mut s, "INSERT INTO u VALUES(1),(2)");
    assert_eq!(
        rows(
            &engine,
            &mut s,
            "SELECT GROUP_CONCAT(v ORDER BY (t.a IN(SELECT a FROM u)),v) FROM t"
        ),
        vec![vec!["a,b,c"]]
    );
}

#[test]
fn remaining_issue_184_binary_function_comparison_never_decodes_payload() {
    let dir = directory();
    let engine = open_strict_test_engine(dir.path());
    let mut s = SessionContext::default();
    run(
        &engine,
        &mut s,
        "SET @iva=REPEAT('a',16),@ivb=REPEAT('b',16),@k=REPEAT('c',16)",
    );
    run(&engine, &mut s, "SET block_encryption_mode='aes-128-cfb1'");
    assert_eq!(rows(&engine, &mut s, "SELECT 'a'=AES_DECRYPT(AES_ENCRYPT('a',@k,@iva),@k,@ivb),AES_DECRYPT(AES_ENCRYPT('a',@k,@iva),@k,@ivb)='a'"), vec![vec!["0", "0"]]);
    run(&engine, &mut s, "CREATE TABLE t(b VARBINARY(4))");
    run(&engine, &mut s, "INSERT INTO t VALUES(0xFFFF)");
    assert_eq!(
        rows(&engine, &mut s, "SELECT b='a','a'=b FROM t"),
        vec![vec!["0", "0"]]
    );
}

#[test]
fn remaining_issue_189_regexp_retains_explicit_coercibility() {
    let dir = directory();
    let engine = open_strict_test_engine(dir.path());
    let mut s = SessionContext::default();
    assert_eq!(rows(&engine, &mut s, "SELECT _latin1'a' REGEXP _latin1'A' COLLATE latin1_general_ci,REGEXP_LIKE(_latin1'a',_latin1'A' COLLATE latin1_general_ci)"), vec![vec!["1", "1"]]);
}

#[test]
fn remaining_issue_201_join_size_limit_controls_execution_and_rebind() {
    let dir = directory();
    let engine = open_strict_test_engine(dir.path());
    let mut s = SessionContext::default();
    run(&engine, &mut s, "CREATE TABLE t(a INT PRIMARY KEY)");
    run(&engine, &mut s, "INSERT INTO t VALUES(1),(2)");
    run(&engine, &mut s, "SET max_join_size=8");
    assert_eq!(
        rows(&engine, &mut s, "SELECT @@sql_big_selects,@@max_join_size"),
        vec![vec!["0", "8"]]
    );
    let sql = "SELECT COUNT(*) FROM t,t t2,t t3,t t4,t t5,t t6";
    assert_eq!(
        execute_materialized(&engine, &mut s, sql)
            .unwrap_err()
            .code(),
        1104
    );
    run(&engine, &mut s, "SET sql_big_selects=1");
    assert_eq!(rows(&engine, &mut s, sql), vec![vec!["64"]]);
    run(
        &engine,
        &mut s,
        "PREPARE q FROM 'SELECT COUNT(*) FROM t,t t2,t t3,t t4,t t5,t t6'",
    );
    assert_eq!(rows(&engine, &mut s, "EXECUTE q"), vec![vec!["64"]]);
    run(&engine, &mut s, "SET sql_big_selects=0");
    assert_eq!(
        execute_materialized(&engine, &mut s, "EXECUTE q")
            .unwrap_err()
            .code(),
        1104
    );
    assert_eq!(
        rows(&engine, &mut s, "SELECT a FROM t WHERE a=1"),
        vec![vec!["1"]]
    );
}

#[test]
fn remaining_issue_202_nested_using_exposes_real_column_provenance() {
    let dir = directory();
    let engine = open_strict_test_engine(dir.path());
    let mut s = SessionContext::default();
    for sql in [
        "CREATE TABLE t1(a INT,b INT)",
        "CREATE TABLE t2(a INT)",
        "CREATE TABLE t3(a INT,c INT)",
        "CREATE TABLE t4(a INT,c INT)",
        "CREATE TABLE t5(a INT,c INT)",
        "INSERT INTO t1 VALUES(1,10),(2,20)",
        "INSERT INTO t2 VALUES(1),(2)",
        "INSERT INTO t3 VALUES(1,30)",
        "INSERT INTO t4 VALUES(2,40)",
    ] {
        run(&engine, &mut s, sql);
    }
    assert_eq!(rows(&engine, &mut s, "SELECT b,t2.a FROM t1 JOIN (t2 LEFT JOIN t3 USING(a) LEFT JOIN t4 USING(a) LEFT JOIN t5 USING(a)) USING(a) ORDER BY b"), vec![vec!["10", "1"],vec!["20", "2"]]);
}

#[test]
fn remaining_issues_220_230_result_labels_preserve_sql_and_byte_limits() {
    let dir = directory();
    let engine = open_strict_test_engine(dir.path());
    let mut s = SessionContext::default();
    run(&engine, &mut s, "CREATE TABLE t(a INT DEFAULT 7)");
    run(&engine, &mut s, "INSERT INTO t VALUES(1)");
    let QueryResponse::ResultSet(result) =
        execute_materialized(&engine, &mut s, "SELECT default(a) FROM t").unwrap()
    else {
        panic!()
    };
    assert_eq!(result.columns[0].name, "default(a)");
    let expr = vec!["1"; 180].join("+");
    let QueryResponse::ResultSet(result) =
        execute_materialized(&engine, &mut s, &format!("SELECT {expr}")).unwrap()
    else {
        panic!()
    };
    assert_eq!(result.columns[0].name.len(), 255);
}

#[test]
fn remaining_issue_223_explain_reports_bound_rewrite_and_honors_sql_notes() {
    let dir = directory();
    let engine = open_strict_test_engine(dir.path());
    let mut s = SessionContext::default();
    run(&engine, &mut s, "EXPLAIN SELECT 1+1");
    let warnings = rows(&engine, &mut s, "SHOW WARNINGS");
    assert!(
        warnings
            .iter()
            .any(|row| row[0] == "Note" && row[1] == "1003" && row[2].contains("SELECT")),
        "{warnings:?}"
    );
    run(
        &engine,
        &mut s,
        "PREPARE explain_limit FROM 'EXPLAIN SELECT 1 LIMIT ?'",
    );
    run(&engine, &mut s, "SET @limit=1");
    run(&engine, &mut s, "EXECUTE explain_limit USING @limit");
    assert!(rows(&engine, &mut s, "SHOW WARNINGS")
        .iter()
        .any(|row| row[1] == "1003"));
    run(&engine, &mut s, "EXPLAIN SELECT * FROM ((SELECT 1 AS id ORDER BY id LIMIT 1) RRF (SELECT 1 AS id ORDER BY id LIMIT 1)) h");
    assert!(rows(&engine, &mut s, "SHOW WARNINGS")
        .iter()
        .any(|row| row[1] == "1003" && row[2].contains("RRF")));
    run(&engine, &mut s, "SET sql_notes=0");
    run(&engine, &mut s, "EXPLAIN SELECT 1+1");
    assert!(rows(&engine, &mut s, "SHOW WARNINGS")
        .iter()
        .all(|row| row[1] != "1003"));
}

#[test]
fn remaining_issue_226_string_repertoire_survives_aggregate_and_conditional() {
    let dir = directory();
    let engine = open_strict_test_engine(dir.path());
    let mut s = SessionContext::default();
    run(&engine, &mut s, "SET sql_mode=''");
    run(&engine, &mut s, "SET NAMES latin1");
    run(
        &engine,
        &mut s,
        "CREATE TABLE t(a VARCHAR(15) CHARACTER SET ascii NOT NULL)",
    );
    run(&engine, &mut s, "INSERT INTO t VALUES('070514-000000')");
    run(&engine, &mut s, "SET NAMES swe7");
    assert_eq!(
        execute_materialized(
            &engine,
            &mut s,
            "SELECT CONCAT(a,IFNULL(MIN(DATE_FORMAT(NOW(),'%Y-%m-%d')),' ull')) FROM t"
        )
        .unwrap_err()
        .code(),
        1267
    );
    assert_eq!(
        rows(&engine, &mut s, "SELECT CONCAT(a,_swe7'b') FROM t"),
        vec![vec!["070514-000000b"]]
    );
}

#[test]
fn remaining_issue_206_nested_where_aggregates_have_query_block_ownership() {
    let dir = directory();
    let engine = open_strict_test_engine(dir.path());
    let mut s = SessionContext::default();
    run(&engine, &mut s, "CREATE TABLE t(a INT)");
    let sql = "SELECT (SELECT 1 FROM t WHERE JSON_ARRAYAGG(1 IN(SELECT 1 FROM t))) AS v";
    assert_eq!(rows(&engine, &mut s, sql), vec![vec!["NULL"]]);
    run(&engine, &mut s, "INSERT INTO t VALUES(1)");
    assert_eq!(rows(&engine, &mut s, sql), vec![vec!["1"]]);
    assert_eq!(
        execute_materialized(
            &engine,
            &mut s,
            "SELECT (SELECT 1 FROM t WHERE JSON_ARRAYAGG(a IN(SELECT 1 FROM t)))"
        )
        .unwrap_err()
        .code(),
        1111
    );
    run(&engine, &mut s, "INSERT INTO t VALUES(2)");
    assert_eq!(
        execute_materialized(&engine, &mut s, sql)
            .unwrap_err()
            .code(),
        1242
    );
    assert_eq!(
        execute_materialized(&engine, &mut s, "SELECT a FROM t WHERE SUM(1)")
            .unwrap_err()
            .code(),
        1111
    );
    assert_eq!(
        rows(&engine, &mut s, "SELECT SUM(1),(SELECT SUM(1) FROM t)"),
        vec![vec!["1", "2"]]
    );
    assert_eq!(
        rows(&engine, &mut s, "SELECT 1 WHERE JSON_ARRAY(0)"),
        vec![vec!["1"]]
    );
    assert_eq!(
        rows(&engine, &mut s, "SELECT IF(JSON_ARRAY(1),1,0)"),
        vec![vec!["0"]]
    );
    assert_eq!(
        rows(
            &engine,
            &mut s,
            "SELECT JSON_ARRAY(0) AND 1,NOT JSON_ARRAY(0),JSON_ARRAY(0) XOR 1"
        ),
        vec![vec!["1", "0", "0"]]
    );
    run(&engine, &mut s, "CREATE TABLE j(id INT,j JSON)");
    run(
        &engine,
        &mut s,
        "INSERT INTO j VALUES(1,'false'),(2,'0'),(3,'null'),(4,'{}')",
    );
    assert_eq!(
        rows(&engine, &mut s, "SELECT id FROM j WHERE j ORDER BY id"),
        vec![vec!["1"], vec!["3"], vec!["4"]]
    );
}

#[test]
fn remaining_issue_213_prepared_date_interval_accepts_incomplete_components() {
    let dir = directory();
    let engine = open_strict_test_engine(dir.path());
    let mut s = SessionContext::default();
    run(&engine, &mut s, "SET sql_mode=''");
    for (unit, input, expected) in [
        ("DAY", "00:00:00", "0000-00-00"),
        ("DAY", "12:00:00", "2011-12-01"),
        ("MONTH", "00:00:00", "0000-01-00"),
        ("DAY", "01:02:03", "2001-02-04"),
        ("HOUR", "01:02:03", "2001-02-03 01:00:00"),
    ] {
        run(&engine, &mut s, &format!("SET @v='{input}'"));
        run(
            &engine,
            &mut s,
            &format!("PREPARE q FROM 'SELECT ADDDATE(?,INTERVAL 1 {unit})'"),
        );
        assert_eq!(
            rows(&engine, &mut s, "EXECUTE q USING @v"),
            vec![vec![expected]],
            "{unit} {input}"
        );
        run(&engine, &mut s, "DEALLOCATE PREPARE q");
    }
}

#[test]
fn remaining_issue_225_enum_octets_use_actual_ddl_target_charset() {
    let dir = directory();
    let engine = open_strict_test_engine(dir.path());
    let mut s = SessionContext::default();
    run(
        &engine,
        &mut s,
        "CREATE TABLE t(a ENUM(0x61FFFF62),b SET(0x61FFFF62,0x62))",
    );
    let create = &rows(&engine, &mut s, "SHOW CREATE TABLE t")[0][1];
    assert!(
        create.contains("enum('a')") && create.contains("set('a','b')"),
        "{create}"
    );
    run(&engine, &mut s, "ALTER TABLE t ADD c ENUM(0xFFFF)");
    assert!(rows(&engine, &mut s, "SHOW CREATE TABLE t")[0][1].contains("enum('')"));
    run(
        &engine,
        &mut s,
        "CREATE TABLE latin(a INT) CHARACTER SET latin1",
    );
    run(
        &engine,
        &mut s,
        "ALTER TABLE latin ADD b ENUM(0xE4),ADD c SET(0xE4,0x61)",
    );
    let create = &rows(&engine, &mut s, "SHOW CREATE TABLE latin")[0][1];
    assert!(
        create.contains("enum('ä')") && create.contains("set('ä','a')"),
        "{create}"
    );
    run(&engine, &mut s, "CREATE TABLE explicit(a ENUM(0xE4) CHARACTER SET latin1,b SET(0xE4,0x61) CHARACTER SET latin1 BINARY)");
}
