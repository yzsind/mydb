use super::*;

fn fixture() -> (tempfile::TempDir, StorageQueryEngine, SessionContext) {
    std::fs::create_dir_all("/tmp/mydb/audit-repair-1210/tests").unwrap();
    let dir = tempfile::tempdir_in("/tmp/mydb/audit-repair-1210/tests").unwrap();
    let engine = open_test_engine(dir.path());
    (dir, engine, SessionContext::default())
}

fn run(
    e: &StorageQueryEngine,
    s: &mut SessionContext,
    sql: &str,
) -> Result<QueryResponse, QueryError> {
    e.execute_with_session(s, sql)
        .and_then(QueryResponse::materialize)
}

fn result(
    e: &StorageQueryEngine,
    s: &mut SessionContext,
    sql: &str,
) -> crate::engine::api::ResultSet {
    let QueryResponse::ResultSet(result) =
        run(e, s, sql).unwrap_or_else(|err| panic!("{sql}: {err:?}"))
    else {
        panic!("{sql}")
    };
    result
}

#[test]
fn audit1209_generated_columns_reject_nested_volatile_functions() {
    let (_dir, e, mut s) = fixture();
    for storage in ["VIRTUAL", "STORED"] {
        for expr in [
            "NOW()",
            "CURRENT_TIMESTAMP",
            "UTC_TIMESTAMP()",
            "COALESCE(NOW(),CURRENT_TIMESTAMP)",
            "RAND()",
            "UUID()",
        ] {
            let sql = format!("CREATE TABLE bad(a INT, g VARCHAR(100) AS ({expr}) {storage})");
            assert_eq!(run(&e, &mut s, &sql).unwrap_err().code(), 3763, "{sql}");
        }
    }
    run(
        &e,
        &mut s,
        "CREATE TABLE good(a INT, g INT AS (ABS(a)) STORED)",
    )
    .unwrap();
    run(&e, &mut s, "INSERT INTO good(a) VALUES(-3),(NULL)").unwrap();
    assert_eq!(
        result(&e, &mut s, "SELECT g FROM good ORDER BY a").rows,
        vec![vec![Value::Null], vec![Value::Int(3)]]
    );
    assert_eq!(
        run(&e, &mut s, "ALTER TABLE good ADD h DATETIME AS (NOW())")
            .unwrap_err()
            .code(),
        3763
    );
}

#[test]
fn audit1209_metadata_depends_on_function_arguments_and_binary_domain() {
    let (_dir, e, mut s) = fixture();
    run(&e, &mut s, "CREATE TABLE t(a INT)").unwrap();
    run(&e, &mut s, "INSERT INTO t VALUES(1)").unwrap();
    for suffix in ["", " FROM t"] {
        let r=result(&e,&mut s,&format!("SELECT FROM_UNIXTIME(86400,'%Y'),'a' LIKE 'a%' ESCAPE NULL,~(BINARY(0x10 DIV b'101')){suffix}"));
        assert_eq!(
            r.rows[0],
            vec![
                Value::String("1970".into()),
                Value::Int(1),
                Value::Bytes(vec![0xcc])
            ]
        );
        assert_eq!(r.columns[0].column_type, ColumnType::VarString);
        assert_eq!(r.columns[1].column_type, ColumnType::LongLong);
        assert_eq!(r.columns[2].source.collation_id, Some(63));
    }
}

#[test]
fn audit1209_time_literals_reject_range_without_changing_cast() {
    let (_dir, e, mut s) = fixture();
    for text in [
        "839:00:00",
        "-839:00:00",
        "838:59:59.5",
        "9999999",
        "12:34:56junk",
    ] {
        assert_eq!(
            run(&e, &mut s, &format!("SELECT TIME'{text}'"))
                .unwrap_err()
                .code(),
            1525,
            "{text}"
        );
    }
    for text in ["838:59:59", "-838:59:59", "12:34:56.123456"] {
        result(&e, &mut s, &format!("SELECT TIME'{text}'"));
    }
    assert_eq!(
        result(&e, &mut s, "SELECT CAST('839:00:00' AS TIME)").rows[0][0].to_display_string(),
        "838:59:59"
    );
}

#[test]
fn audit1209_hexbit_expressions_match_across_execution_contexts() {
    let (_dir, e, mut s) = fixture();
    run(&e, &mut s, "CREATE TABLE t(a INT)").unwrap();
    run(&e, &mut s, "INSERT INTO t VALUES(5),(0),(NULL)").unwrap();
    for suffix in ["", " FROM t LIMIT 1"] {
        let r=result(&e,&mut s,&format!("SELECT CAST(5 AS DOUBLE) IN (b'101'),CAST(0 AS SIGNED) IN (b'101'),5 NOT IN (b'101',NULL),(1,5) IN ((1,b'101'),(2,3)),INTERVAL(0x10,1,100),CASE 0x41 WHEN 65 THEN 'num' WHEN 'A' THEN 'str' ELSE 'no' END{suffix}"));
        assert_eq!(
            r.rows[0],
            vec![
                Value::Int(1),
                Value::Int(0),
                Value::Int(0),
                Value::Int(1),
                Value::Int(1),
                Value::String("num".into())
            ]
        );
    }
    for sql in [
        "SELECT CASE WHEN 0 THEN 1 ELSE (0x10 + -9223372036854775808) END",
        "SELECT MAX(0x10 + -9223372036854775808) FROM t",
        "SELECT (0x10 + -9223372036854775808) LIKE '%'",
        "SELECT CASE 0x10 + -9223372036854775808 WHEN 0 THEN 0 ELSE 1 END",
    ] {
        assert_eq!(run(&e, &mut s, sql).unwrap_err().code(), 1690, "{sql}");
    }
    for aggregate in ["MIN", "MAX", "SUM", "AVG", "STDDEV", "BIT_OR"] {
        assert_eq!(
            run(
                &e,
                &mut s,
                &format!("SELECT {aggregate}(0x10 + -9223372036854775808) FROM t")
            )
            .unwrap_err()
            .code(),
            1690
        );
    }
    assert_eq!(result(&e,&mut s,"SELECT 5 IN(SELECT b'101' UNION ALL SELECT NULL),b'101' IN(SELECT 5),5 IN(0x35,3,NULL),CAST('5' AS CHAR) IN(0x35)").rows[0],vec![Value::Int(1),Value::Int(1),Value::Null,Value::Int(1)]);
    run(&e, &mut s, "PREPARE ps FROM 'SELECT ? IN (b''101'',NULL)'").unwrap();
    for (value, expected) in [
        ("5", Value::Int(1)),
        ("0", Value::Null),
        ("'5'", Value::Null),
    ] {
        run(&e, &mut s, &format!("SET @v={value}")).unwrap();
        assert_eq!(
            result(&e, &mut s, "EXECUTE ps USING @v").rows[0][0],
            expected
        );
    }
}

#[test]
fn audit1209_in_union_preserves_branch_literal_domains() {
    let (_dir, e, mut s) = fixture();
    for (query, expected) in [
        ("5 IN (SELECT b'101' UNION SELECT 7)", Value::Int(1)),
        ("5 IN (SELECT b'101' UNION ALL SELECT 7)", Value::Int(1)),
        ("5 NOT IN (SELECT b'101' UNION SELECT 7)", Value::Int(0)),
        (
            "5 IN (SELECT b'101' UNION SELECT 7 UNION SELECT NULL)",
            Value::Int(1),
        ),
        (
            "6 IN (SELECT b'101' UNION SELECT 7 UNION SELECT NULL)",
            Value::Null,
        ),
        ("0 IN (SELECT b'101' UNION SELECT '7')", Value::Int(0)),
        ("0 IN (SELECT b'101' UNION SELECT 'abc')", Value::Int(1)),
        ("'5' IN (SELECT b'101' UNION SELECT 7)", Value::Int(0)),
        ("NULL IN (SELECT b'101' UNION SELECT 7)", Value::Null),
    ] {
        assert_eq!(
            result(&e, &mut s, &format!("SELECT {query}")).rows,
            vec![vec![expected]],
            "{query}"
        );
    }
    for (sql, expected) in [
        (
            "SELECT 5 IN (SELECT b'101' a HAVING HEX(a)='05' UNION SELECT 7)",
            Value::Int(1),
        ),
        (
            "SELECT 0 IN (SELECT b'101' UNION SELECT _binary X'05')",
            Value::Int(1),
        ),
        (
            "SELECT 5 IN (WITH c AS (SELECT 7 a) SELECT b'101' UNION SELECT a FROM c)",
            Value::Int(1),
        ),
        (
            "SELECT 5 IN (SELECT b'101' INTERSECT SELECT 5)",
            Value::Int(0),
        ),
        (
            "SELECT 5 IN (SELECT b'101' INTERSECT SELECT b'101')",
            Value::Int(1),
        ),
        (
            "SELECT 5 IN (SELECT b'101' EXCEPT SELECT b'101')",
            Value::Int(0),
        ),
    ] {
        assert_eq!(result(&e, &mut s, sql).rows, vec![vec![expected]], "{sql}");
    }
    run(&e, &mut s, "CREATE TABLE t(id INT, a INT, b VARBINARY(4))").unwrap();
    run(
        &e,
        &mut s,
        "INSERT INTO t VALUES(3,NULL,NULL),(1,5,X'05'),(2,0,X'00')",
    )
    .unwrap();
    assert_eq!(result(&e,&mut s,"SELECT a IN (SELECT b'101' UNION SELECT 7),a NOT IN (SELECT b'101' UNION SELECT 7),a IN (SELECT b'101' WHERE t.id=1 UNION SELECT 7) FROM t ORDER BY id").rows,
        vec![vec![Value::Int(1),Value::Int(0),Value::Int(1)],vec![Value::Int(0),Value::Int(1),Value::Int(0)],vec![Value::Null,Value::Null,Value::Null]]);
    assert_eq!(result(&e,&mut s,"SELECT 5 IN (SELECT b'101' UNION SELECT b FROM t WHERE id=1),0 IN (SELECT b'101' UNION SELECT b FROM t WHERE id=1)").rows,
        vec![vec![Value::Int(1),Value::Int(1)]]);
    run(&e, &mut s, "CREATE INDEX ix_a ON t(a)").unwrap();
    for hint in ["FORCE INDEX(ix_a)", "IGNORE INDEX(ix_a)"] {
        let sql = format!(
            "SELECT id FROM t {hint} WHERE a IN (SELECT b'101' UNION SELECT 7) ORDER BY id"
        );
        assert_eq!(
            result(&e, &mut s, &sql).rows,
            vec![vec![Value::Int(1)]],
            "{sql}"
        );
        let sql = format!(
            "SELECT id FROM t {hint} WHERE a IN (SELECT * FROM (SELECT b'101' z) d) ORDER BY id"
        );
        assert_eq!(
            result(&e, &mut s, &sql).rows,
            vec![vec![Value::Int(2)]],
            "{sql}"
        );
    }
    run(
        &e,
        &mut s,
        "PREPARE pu FROM 'SELECT ? IN (SELECT b''101'' UNION SELECT 7)'",
    )
    .unwrap();
    for (value, expected) in [
        ("5", Value::Int(1)),
        ("'5'", Value::Int(0)),
        ("NULL", Value::Null),
    ] {
        run(&e, &mut s, &format!("SET @v={value}")).unwrap();
        assert_eq!(
            result(&e, &mut s, "EXECUTE pu USING @v").rows,
            vec![vec![expected]]
        );
    }
}

#[test]
fn audit1209_in_derived_columns_do_not_regain_literal_provenance() {
    let (_dir, e, mut s) = fixture();
    for projection in ["*", "z", "d.z", "d.*"] {
        for (probe, expected) in [
            ("5", Value::Int(0)),
            ("0", Value::Int(1)),
            ("'5'", Value::Int(0)),
            ("b'101'", Value::Int(1)),
        ] {
            let sql=format!("SELECT {probe} IN (SELECT {projection} FROM (SELECT b'101' z) d),{probe} NOT IN (SELECT {projection} FROM (SELECT b'101' z) d)");
            let inverse = match &expected {
                Value::Int(v) => Value::Int(1 - v),
                _ => unreachable!(),
            };
            assert_eq!(
                result(&e, &mut s, &sql).rows,
                vec![vec![expected, inverse]],
                "{sql}"
            );
        }
    }
    assert_eq!(
        result(
            &e,
            &mut s,
            "WITH c AS (SELECT b'101' z) SELECT 5 IN (SELECT z FROM c),0 IN (SELECT z FROM c)"
        )
        .rows,
        vec![vec![Value::Int(0), Value::Int(1)]]
    );
}

#[test]
fn audit1209_tuple_in_subqueries_preserve_each_comparison_domain() {
    let (_dir, e, mut s) = fixture();
    for (query, expected) in [
        ("(1,5) IN (SELECT 1,b'101')", Value::Int(1)),
        ("(1,5) NOT IN (SELECT 1,b'101')", Value::Int(0)),
        ("(1,5) IN (SELECT 1,b'101' UNION SELECT 2,7)", Value::Int(1)),
        (
            "(1,6) IN (SELECT 1,b'101' UNION SELECT 1,NULL)",
            Value::Null,
        ),
        (
            "(2,6) IN (SELECT 1,b'101' UNION SELECT 1,NULL)",
            Value::Int(0),
        ),
        ("(1,5) IN (SELECT 1,b'101' WHERE FALSE)", Value::Int(0)),
        ("(1,'5') IN (SELECT 1,b'101')", Value::Int(0)),
        ("(1,b'101') IN (SELECT 1,5)", Value::Int(0)),
        (
            "(1,5) IN (SELECT * FROM (SELECT 1 a,b'101' z) d)",
            Value::Int(0),
        ),
    ] {
        assert_eq!(
            result(&e, &mut s, &format!("SELECT {query}")).rows,
            vec![vec![expected]],
            "{query}"
        );
    }
    run(&e, &mut s, "CREATE TABLE t(id INT, a INT)").unwrap();
    run(&e, &mut s, "INSERT INTO t VALUES(1,5),(1,0),(2,5),(1,NULL)").unwrap();
    assert_eq!(result(&e,&mut s,"SELECT (id,a) IN (SELECT 1,b'101'),(id,a) IN (SELECT 1,b'101' WHERE t.id=1 UNION SELECT 2,7) FROM t ORDER BY id,a").rows,
        vec![vec![Value::Null,Value::Null],vec![Value::Int(0),Value::Int(0)],vec![Value::Int(1),Value::Int(1)],vec![Value::Int(0),Value::Int(0)]]);
}

#[test]
fn audit1209_tuple_in_expands_wildcards_before_binding_literal_slots() {
    let (_dir, e, mut s) = fixture();
    run(&e, &mut s, "CREATE TABLE t(id INT, b VARBINARY(4))").unwrap();
    run(&e, &mut s, "INSERT INTO t VALUES(1,X'05')").unwrap();
    for sql in [
        "SELECT (1,0,5) IN (SELECT t.*,b'101' FROM t)",
        "SELECT (5,1,0) IN (SELECT b'101',t.* FROM t)",
        "SELECT (1,0,5) IN (SELECT *,b'101' FROM t)",
        "SELECT (1,0,5) IN (SELECT d.*,b'101' FROM (SELECT * FROM t) d)",
        "SELECT (1,0,5) IN (WITH c AS (SELECT * FROM t) SELECT c.*,b'101' FROM c)",
        "SELECT (1,0,5) IN (SELECT t.*,b'101' FROM t UNION SELECT 2,X'00',7)",
    ] {
        assert_eq!(
            result(&e, &mut s, sql).rows,
            vec![vec![Value::Int(1)]],
            "{sql}"
        );
    }
}

#[test]
fn audit1209_tuple_in_null_after_wildcard_keeps_binary_source_domain() {
    let (_dir, e, mut s) = fixture();
    run(&e, &mut s, "CREATE TABLE t(id INT,b VARBINARY(4))").unwrap();
    run(&e, &mut s, "INSERT INTO t VALUES(1,X'05')").unwrap();
    assert_eq!(
        result(
            &e,
            &mut s,
            "SELECT (1,0,5) IN (SELECT t.*,NULL FROM t UNION SELECT 2,b'101',7)"
        )
        .rows,
        vec![vec![Value::Null]]
    );
}

#[test]
fn audit1209_group_concat_accepts_hex_separator() {
    let (_dir, e, mut s) = fixture();
    run(&e, &mut s, "CREATE TABLE t(a INT)").unwrap();
    run(&e, &mut s, "INSERT INTO t VALUES(65),(10)").unwrap();
    for sep in ["0x2c", "X'2C'", "','"] {
        assert_eq!(
            result(
                &e,
                &mut s,
                &format!("SELECT GROUP_CONCAT(a ORDER BY a SEPARATOR {sep}) FROM t")
            )
            .rows[0][0]
                .to_display_string(),
            "10,65"
        );
    }
    run(&e, &mut s, "SET NAMES latin1").unwrap();
    assert_eq!(
        result(
            &e,
            &mut s,
            "SELECT GROUP_CONCAT(a ORDER BY a SEPARATOR X'E9') FROM t"
        )
        .rows[0][0]
            .to_display_string(),
        "10é65"
    );
}

#[test]
fn audit1209_hexbit_schema_expressions_are_enforced() {
    let (_dir, e, mut s) = fixture();
    for literals in ["0x41,0x42", "b'1000001',X'42'", "65,0x42"] {
        run(
            &e,
            &mut s,
            &format!(
                "CREATE TABLE t(a INT CHECK(a IN ({literals})),g INT AS(a IN ({literals})) STORED)"
            ),
        )
        .unwrap();
        run(&e, &mut s, "INSERT INTO t(a) VALUES(65),(66),(NULL)").unwrap();
        assert_eq!(
            run(&e, &mut s, "INSERT INTO t(a) VALUES(1)")
                .unwrap_err()
                .code(),
            3819
        );
        let rows = result(&e, &mut s, "SELECT g FROM t ORDER BY a").rows;
        assert_eq!(
            rows,
            vec![vec![Value::Null], vec![Value::Int(1)], vec![Value::Int(1)]]
        );
        run(&e, &mut s, "DROP TABLE t").unwrap();
    }
}

#[test]
fn audit1209_misc_scalar_domains_and_diagnostics() {
    let (_dir, e, mut s) = fixture();
    run(&e, &mut s, "CREATE TABLE t(a INT)").unwrap();
    run(&e, &mut s, "INSERT INTO t VALUES(1)").unwrap();
    run(
        &e,
        &mut s,
        "CREATE TABLE numeric_names(`1e3` INT,`0x1F` INT)",
    )
    .unwrap();
    run(&e, &mut s, "INSERT INTO numeric_names VALUES(10,20)").unwrap();
    assert_eq!(
        result(
            &e,
            &mut s,
            "SELECT t.1e3,t.0x1F,t.0X1f FROM numeric_names t"
        )
        .rows[0],
        vec![Value::Int(10), Value::Int(20), Value::Int(20)]
    );
    assert_eq!(
        run(&e, &mut s, "SELECT t.X'1F' FROM numeric_names t")
            .unwrap_err()
            .code(),
        1064
    );
    for sql in ["SELECT AS FROM t", "SELECT /*!99999 1 */ AS ungated"] {
        assert_eq!(run(&e, &mut s, sql).unwrap_err().code(), 1064);
    }
    let err = run(&e, &mut s, "SELECT a FROM t HAVING missing>0").unwrap_err();
    assert_eq!(err.code(), 1054);
    assert!(err.message().contains("having clause"));
    assert_eq!(
        result(&e, &mut s, "SELECT -(-9223372036854775808) FROM t").rows[0][0].to_display_string(),
        "9223372036854775808"
    );
    run(&e, &mut s, "CREATE TABLE n(a BIGINT)").unwrap();
    run(&e, &mut s, "INSERT INTO n VALUES(-9223372036854775808)").unwrap();
    assert_eq!(
        run(&e, &mut s, "SELECT -a FROM n").unwrap_err().code(),
        1690
    );
    assert_eq!(
        run(
            &e,
            &mut s,
            "SELECT -CAST(18446744073709551615 AS UNSIGNED) FROM n"
        )
        .unwrap_err()
        .code(),
        1690
    );
    assert_eq!(
        result(&e, &mut s, "SELECT NAME_CONST(5,5),5 IN(SELECT b'101')").rows[0],
        vec![Value::Int(5), Value::Int(1)]
    );
    assert_eq!(
        result(
            &e,
            &mut s,
            "SELECT CHARSET(CHAR(206,210 USING gbk)),HEX(CHAR(206,210 USING gbk))"
        )
        .rows[0],
        vec![Value::String("gbk".into()), Value::String("CED2".into())]
    );
}

#[test]
fn audit1209_failed_compensation_preserves_primary_and_transaction_state() {
    for autocommit in [true, false] {
        let (dir, _, mut s) = fixture();
        let e = StorageQueryEngine::open(dir.path().join("persistent")).unwrap();
        run(&e, &mut s, "CREATE TABLE t(a INT PRIMARY KEY)").unwrap();
        run(&e, &mut s, "INSERT INTO t VALUES(7)").unwrap();
        s.autocommit = autocommit;
        let error = crate::engine::executor::tx::execute_in_transaction_with_session(
            e.db_handle(),
            &mut s,
            |db, _, txn| {
                db.insert_rows(txn, "test.t", vec![vec![Value::Int(1)]])?;
                crate::wal::FAIL_NEXT_APPEND.with(|flag| flag.set(true));
                Err(crate::error::catalog::ER_DUP_ENTRY.error("primary statement failure"))
            },
        );
        crate::wal::FAIL_NEXT_APPEND.with(|flag| flag.set(false));
        let error = error.unwrap_err();
        assert_eq!(error.code(), 1062, "{autocommit}: {error:?}");
        assert!(
            !error.followup_errors().is_empty(),
            "{autocommit}: {error:?}"
        );
        assert!(e.db_handle().ensure_operational().is_err());
        assert!(
            s.current_txn
                .is_some_and(|id| e.db_handle().is_txn_active(id)),
            "a failed compensation must retain its owner"
        );
        drop(e);
        let recovered = StorageQueryEngine::open(dir.path().join("persistent")).unwrap();
        assert_eq!(
            result(
                &recovered,
                &mut SessionContext::default(),
                "SELECT a FROM t"
            )
            .rows,
            vec![vec![Value::Int(7)]]
        );
    }
}

#[test]
fn audit1209_commit_and_rollback_failure_preserve_both_conditions() {
    let (dir, _, mut s) = fixture();
    let e = StorageQueryEngine::open(dir.path().join("persistent")).unwrap();
    run(&e, &mut s, "CREATE TABLE t(a INT PRIMARY KEY)").unwrap();
    run(&e, &mut s, "INSERT INTO t VALUES(7)").unwrap();
    let outcome = crate::engine::executor::tx::execute_in_transaction_with_session(
        e.db_handle(),
        &mut s,
        |db, _, txn| {
            db.insert_rows(txn, "test.t", vec![vec![Value::Int(1)]])?;
            crate::wal::FAIL_APPEND_COUNT.with(|count| count.set(2));
            Ok(QueryResponse::Ok)
        },
    );
    let remaining = crate::wal::FAIL_APPEND_COUNT.with(|count| count.replace(0));
    let error = outcome.unwrap_err();
    assert_eq!(
        remaining, 0,
        "both commit and rollback must hit the injected failure"
    );
    assert!(
        error
            .diagnostic_detail()
            .is_some_and(|detail| detail.contains("injected WAL append failure")),
        "{error:?}"
    );
    assert_eq!(error.code(), 1030);
    assert_eq!(error.sql_state().as_str(), "HY000");
    assert_eq!(error.diagnostic_id(), Some("WB-DIAG-IO"));
    assert!(
        error
            .followup_errors()
            .iter()
            .any(|condition| condition.code() == 1053
                && condition.message().contains("fail-stopped")),
        "{error:?}"
    );
    assert!(e.db_handle().ensure_operational().is_err());
    assert!(s
        .current_txn
        .is_some_and(|id| e.db_handle().is_txn_active(id)));
    drop(e);
    let recovered = StorageQueryEngine::open(dir.path().join("persistent")).unwrap();
    assert_eq!(
        result(
            &recovered,
            &mut SessionContext::default(),
            "SELECT a FROM t"
        )
        .rows,
        vec![vec![Value::Int(7)]]
    );
}

#[test]
fn audit1209_load_file_column_keeps_statement_security_context() {
    let (_dir, e, mut s) = fixture();
    let path = _dir.path().join("input.txt");
    std::fs::write(&path, b"abc").unwrap();
    run(&e, &mut s, "CREATE TABLE t(p VARCHAR(200))").unwrap();
    run(
        &e,
        &mut s,
        &format!("INSERT INTO t VALUES('{}'),(NULL)", path.display()),
    )
    .unwrap();
    assert_eq!(
        result(&e, &mut s, "SELECT LENGTH(LOAD_FILE(p)) FROM t ORDER BY p").rows,
        vec![vec![Value::Null], vec![Value::Int(3)]]
    );
    assert_eq!(
        result(
            &e,
            &mut s,
            "SELECT COUNT(*) FROM t WHERE LOAD_FILE(p) IS NOT NULL"
        )
        .rows[0][0]
            .to_display_string(),
        "1"
    );
}
