use super::*;

fn fixture() -> (tempfile::TempDir, StorageQueryEngine, SessionContext) {
    let root = std::path::Path::new("/tmp/mydb/release-audit-fix/tests");
    std::fs::create_dir_all(root).unwrap();
    let dir = tempfile::tempdir_in(root).unwrap();
    let engine = open_test_engine(dir.path());
    (dir, engine, SessionContext::default())
}

fn rows(engine: &StorageQueryEngine, session: &mut SessionContext, sql: &str) -> Vec<Vec<String>> {
    let QueryResponse::ResultSet(result) = engine
        .execute_with_session(session, sql)
        .unwrap_or_else(|err| panic!("{sql}: {err:?}"))
        .materialize()
        .unwrap()
    else {
        panic!("{sql}")
    };
    result
        .rows
        .iter()
        .map(|row| row.iter().map(Value::to_display_string).collect())
        .collect()
}

#[test]
fn release_audit_20261203_fraction_only_time() {
    let (_dir, e, mut s) = fixture();
    assert_eq!(
        rows(
            &e,
            &mut s,
            "SELECT CAST('.5' AS TIME),TIME_TO_SEC('.5'),CAST('-.5' AS TIME(6)),TIME_TO_SEC('0.5')"
        ),
        vec![vec!["00:00:01", "0", "-00:00:00.5", "0"]]
    );
}

#[test]
fn release_audit_20261203_numeric_zero_date_format() {
    let (_dir, e, mut s) = fixture();
    assert_eq!(
        rows(
            &e,
            &mut s,
            "SELECT DATE_FORMAT(0,'%j'),DATE_FORMAT(0.1,'%Y-%m-%d'),DATE_FORMAT(NULL,'%j')"
        ),
        vec![vec!["000", "0000-00-00", "NULL"]]
    );
}

#[test]
fn release_audit_20261203_numeric_time_cast_range() {
    let (_dir, e, mut s) = fixture();
    assert_eq!(rows(&e, &mut s, "SELECT CAST(2147483647 AS TIME),CAST(-2147483647 AS TIME),CAST('2147483647' AS TIME),CAST(8385959 AS TIME)"), vec![vec!["NULL", "NULL", "838:59:59", "838:59:59"]]);
}

#[test]
fn release_audit_20261203_hex_extrema() {
    let (_dir, e, mut s) = fixture();
    assert_eq!(rows(&e, &mut s, "SELECT LEAST(1,x'4D'),GREATEST(1,x'4D'),LEAST(1,'M'),GREATEST(1,'M'),LEAST(x'4D',x'41')"), vec![vec!["1", "M", "1", "M", "A"]]);
}

#[test]
fn release_audit_20261203_addtime_date_string_and_typed_date() {
    let (_dir, e, mut s) = fixture();
    assert_eq!(rows(&e, &mut s, "SELECT ADDTIME('2024-03-15',1),SUBTIME('2024-03-15',1),ADDTIME(DATE'2024-03-15',1),ADDTIME('2024-03-15 08:09:10',1)"), vec![vec!["00:20:25", "00:20:23", "2024-03-15 00:00:01", "2024-03-15 08:09:11"]]);
    let QueryResponse::ResultSet(result) = e
        .execute_with_session(&mut s, "SELECT ADDTIME(DATE'2024-03-15',1)")
        .unwrap()
        .materialize()
        .unwrap()
    else {
        panic!("expected rows")
    };
    assert_eq!(result.columns[0].column_type, ColumnType::DateTime);
}

#[test]
fn release_audit_20261203_invalid_unix_timestamp_precision() {
    let (_dir, e, mut s) = fixture();
    assert_eq!(rows(&e, &mut s, "SELECT UNIX_TIMESTAMP('aaa.bb.c'),UNIX_TIMESTAMP('aaa'),UNIX_TIMESTAMP(0),UNIX_TIMESTAMP(NULL)"), vec![vec!["0.000000", "0.000000", "0", "NULL"]]);
    let QueryResponse::ResultSet(result) = e
        .execute_with_session(&mut s, "SELECT UNIX_TIMESTAMP('aaa')")
        .unwrap()
        .materialize()
        .unwrap()
    else {
        panic!("expected rows")
    };
    assert!(matches!(
        result.columns[0].column_type,
        ColumnType::Decimal { scale: 6, .. }
    ));
    assert_eq!(rows(&e,&mut s,"SELECT UNIX_TIMESTAMP('0000-00-00'),UNIX_TIMESTAMP('2024-01-00'),UNIX_TIMESTAMP('2024-02-30'),UNIX_TIMESTAMP('10:20:30')"),vec![vec!["0","0","0.000000","0.000000"]]);
    assert_eq!(
        rows(&e, &mut s, "SELECT UNIX_TIMESTAMP(x'616263')"),
        vec![vec!["0"]]
    );
}

#[test]
fn release_audit_20261203_from_days_bounds() {
    let (_dir, e, mut s) = fixture();
    assert_eq!(rows(&e, &mut s, "SELECT FROM_DAYS(2147483647),FROM_DAYS(3652424),FROM_DAYS(3652425),FROM_DAYS(366),FROM_DAYS(-1)"), vec![vec!["NULL", "9999-12-31", "NULL", "0001-01-01", "0000-00-00"]]);
}

#[test]
fn release_audit_20261203_period_diff_rejects_invalid_short_string() {
    let (_dir, e, mut s) = fixture();
    for sql in ["SELECT PERIOD_DIFF(0,'[a-z]+')"] {
        assert_eq!(
            e.execute_with_session(&mut s, sql).unwrap_err().code(),
            1210,
            "{sql}"
        );
    }
    assert_eq!(
        rows(
            &e,
            &mut s,
            "SELECT PERIOD_DIFF(202401,202312),PERIOD_DIFF(NULL,202401)"
        ),
        vec![vec!["1", "NULL"]]
    );
    assert_eq!(
        rows(
            &e,
            &mut s,
            "SELECT PERIOD_DIFF(FROM_DAYS(SEC_TO_TIME('20240315')),'[a-z]+')"
        ),
        vec![vec!["NULL"]]
    );
}

#[test]
fn release_audit_20261203_audit_status_is_observable() {
    let (_dir, e, mut s) = fixture();
    for name in [
        "Audit_log_enabled",
        "Audit_log_dropped_events",
        "Audit_log_open_errors",
    ] {
        assert_eq!(
            rows(&e, &mut s, &format!("SHOW GLOBAL STATUS LIKE '{name}'")).len(),
            1
        );
    }
}

#[test]
fn release_audit_20261203_date_extractors_reject_time_only_strings() {
    let (_dir, e, mut s) = fixture();
    assert_eq!(rows(&e, &mut s, "SELECT MONTH('10:20:30'),YEAR('10:20:30'),DAY('12:34:56'),HOUR('10:20:30'),MONTH('2024-03-15 10:20:30')"), vec![vec!["NULL", "NULL", "NULL", "10", "3"]]);
}

#[test]
fn release_audit_20261203_quarter_numeric_zero() {
    let (_dir, e, mut s) = fixture();
    assert_eq!(
        rows(
            &e,
            &mut s,
            "SELECT QUARTER(0),QUARTER(0.1),QUARTER(NULL),QUARTER('2024-12-15')"
        ),
        vec![vec!["0", "0", "NULL", "4"]]
    );
}

#[test]
fn release_audit_20261203_addtime_rejects_datetime_second_argument() {
    let (_dir, e, mut s) = fixture();
    assert_eq!(rows(&e, &mut s, "SELECT ADDTIME('0.75','2024-03-15 08:09:10'),SUBTIME('0.75','2024-03-15 08:09:10'),ADDTIME('00:00:01','00:00:02')"), vec![vec!["NULL", "NULL", "00:00:03"]]);
}

#[test]
fn release_audit_20261203_addtime_second_argument_retains_native_temporal_rules() {
    let (_dir, e, mut s) = fixture();
    assert_eq!(rows(&e,&mut s,"SELECT ADDTIME('00:00:01',DATE'2024-03-15'),ADDTIME('00:00:01',TIMESTAMP'2024-03-15 08:09:10'),ADDTIME('00:00:01',20240315080910),ADDTIME('00:00:01','20240315080910'),ADDTIME('00:00:01',20240315),ADDTIME('2024/03/15',1)"),vec![vec!["00:00:01","08:09:11","NULL","NULL","NULL","00:20:25"]]);
}

#[test]
fn release_audit_20261203_time_numeric_fractional_precision() {
    let (_dir, e, mut s) = fixture();
    assert_eq!(rows(&e, &mut s, "SELECT SEC_TO_TIME('-05:08:09')+0,BIN(SEC_TO_TIME('-05:08:09')),CAST('-05:08:09' AS TIME)+0,SEC_TO_TIME('5')+0"), vec![vec!["-5.000000", "0", "-50809", "5.000000"]]);
    e.execute_with_session(&mut s, "CREATE TABLE clock_values(id INT,t TIME(6))")
        .unwrap();
    e.execute_with_session(
        &mut s,
        "INSERT INTO clock_values VALUES(1,'-00:00:05'),(2,'00:00:05.25'),(3,NULL)",
    )
    .unwrap();
    assert_eq!(
        rows(&e, &mut s, "SELECT t+0 FROM clock_values ORDER BY id"),
        vec![vec!["-5.000000"], vec!["5.250000"], vec!["NULL"]]
    );
}

#[test]
fn release_audit_20261203_time_prefix_parsing_matches_mysql() {
    let (_dir, e, mut s) = fixture();
    assert_eq!(
        rows(&e, &mut s, "SELECT ADDTIME('1_2_3','2'),TIME('1.2.3')"),
        vec![vec!["00:00:03", "00:00:01.2"]]
    );
}

#[test]
fn release_audit_20261203_fulltext_phrase_obeys_repeatable_read_snapshot() {
    let (_dir, e, mut writer) = fixture();
    e.execute_with_session(
        &mut writer,
        "CREATE TABLE phrase_snapshot(id INT PRIMARY KEY,body TEXT,FULLTEXT KEY ft(body))",
    )
    .unwrap();
    e.execute_with_session(
        &mut writer,
        "INSERT INTO phrase_snapshot VALUES(1,'alpha beta'),(2,'beta gamma')",
    )
    .unwrap();
    let mut reader = SessionContext {
        connection_id: 61204,
        ..SessionContext::default()
    };
    e.execute_with_session(
        &mut reader,
        "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ",
    )
    .unwrap();
    e.execute_with_session(&mut reader, "BEGIN").unwrap();
    let sql = "SELECT id FROM phrase_snapshot WHERE MATCH(body) AGAINST('\"alpha beta\"' IN BOOLEAN MODE) ORDER BY id";
    assert_eq!(rows(&e, &mut reader, sql), vec![vec!["1"]]);
    e.execute_with_session(
        &mut writer,
        "UPDATE phrase_snapshot SET body='beta alpha' WHERE id=1",
    )
    .unwrap();
    assert_eq!(rows(&e, &mut reader, sql), vec![vec!["1"]]);
    assert!(rows(&e, &mut writer, sql).is_empty());
    e.execute_with_session(&mut reader, "ROLLBACK").unwrap();
}

#[test]
fn release_audit_20261203_correlated_derived_dml_respects_shadowing() {
    let (_dir, e, mut s) = fixture();
    for sql in [
        "CREATE TABLE t(id INT PRIMARY KEY,a INT,y INT)",
        "INSERT INTO t VALUES(1,1,7),(2,2,9)",
        "UPDATE t SET a=(SELECT y FROM (SELECT 1 AS z) d) WHERE id=1",
    ] {
        e.execute_with_session(&mut s, sql)
            .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
    }
    assert_eq!(
        rows(&e, &mut s, "SELECT a FROM t ORDER BY id"),
        vec![vec!["7"], vec!["2"]]
    );
    e.execute_with_session(
        &mut s,
        "UPDATE t SET a=(SELECT y FROM (SELECT 42 AS y) d) WHERE id=2",
    )
    .unwrap();
    assert_eq!(
        rows(&e, &mut s, "SELECT a FROM t ORDER BY id"),
        vec![vec!["7"], vec!["42"]]
    );
    e.execute_with_session(
        &mut s,
        "DELETE FROM t WHERE (SELECT y FROM (SELECT 1 AS z) d)=7",
    )
    .unwrap();
    assert_eq!(rows(&e, &mut s, "SELECT id FROM t"), vec![vec!["2"]]);
}

#[test]
fn release_audit_20261203_json_arrow_rejects_parenthesized_expression() {
    let (_dir, e, mut s) = fixture();
    for sql in [
        "SELECT '{\"a\":1}' -> ('$.a'=1)",
        "SELECT '{\"a\":1}' ->> ('$.a'+1)",
    ] {
        assert_eq!(
            e.execute_with_session(&mut s, sql).unwrap_err().code(),
            1064,
            "{sql}"
        );
    }
    assert_eq!(
        rows(&e, &mut s, "SELECT '{\"a\":1}' -> '$.a'=1"),
        vec![vec!["1"]]
    );
}

#[test]
fn release_audit_20261203_dml_admission_precedes_expression_side_effects() {
    use std::sync::atomic::Ordering;
    let (_dir, e, mut s) = fixture();
    e.execute_with_session(&mut s, "CREATE TABLE admission(id INT)")
        .unwrap();
    let db = e.db_handle();
    db.capture.budget.enabled.store(true, Ordering::Release);
    db.capture.budget.limit.store(0, Ordering::Release);
    for sql in [
        "INSERT INTO admission VALUES(1)",
        "UPDATE admission SET id=(@seen:=1)",
        "DELETE FROM admission WHERE (@seen:=1)=1",
    ] {
        let err = e.execute_with_session(&mut s, sql).unwrap_err();
        assert!(
            err.message().contains("pending WAL budget exhausted"),
            "{sql}: {err:?}"
        );
        assert_eq!(rows(&e, &mut s, "SELECT @seen"), vec![vec!["NULL"]]);
    }
    db.capture.budget.enabled.store(false, Ordering::Release);
}
