use super::*;

fn engine() -> (tempfile::TempDir, StorageQueryEngine) {
    std::fs::create_dir_all("/tmp/mydb").unwrap();
    let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
    let engine = open_test_engine(dir.path());
    (dir, engine)
}

fn rows(engine: &StorageQueryEngine, session: &mut SessionContext, sql: &str) -> Vec<Vec<Value>> {
    let QueryResponse::ResultSet(result) = engine.execute_with_session(session, sql).unwrap()
    else {
        panic!("expected rows: {sql}")
    };
    result.rows
}

#[test]
fn audit_reports_large_repetition_preserves_pattern_phase() {
    let (_dir, engine) = engine();
    let mut session = SessionContext::default();
    for pattern in ["文", "a文", "中文a", "😀文", "ab", "a"] {
        let expected = pattern.repeat(60000);
        let sql = format!("SELECT REPEAT('{pattern}',60000)");
        assert_eq!(
            rows(&engine, &mut session, &sql),
            vec![vec![Value::String(expected)]]
        );
    }
    for pattern in [
        vec![0, 0xff, 0x80],
        (0..65537).map(|index| (index % 251) as u8).collect(),
    ] {
        assert_eq!(
            crate::engine::expr::eval_repeat_core(&Value::Bytes(pattern.clone()), 3).unwrap(),
            Value::Bytes(pattern.repeat(3))
        );
    }
    for direction in ["LPAD", "RPAD"] {
        let padding = "中文".repeat(50000);
        let padding = padding.chars().take(99999).collect::<String>();
        let expected = if direction == "LPAD" {
            format!("{padding}x")
        } else {
            format!("x{padding}")
        };
        assert_eq!(
            rows(
                &engine,
                &mut session,
                &format!("SELECT {direction}('x',100000,'中文')")
            ),
            vec![vec![Value::String(expected)]]
        );
    }
}

#[test]
fn audit_reports_binary_functions_preserve_octets() {
    let (_dir, engine) = engine();
    let mut session = SessionContext::default();
    assert_eq!(
        rows(&engine, &mut session, "SELECT HEX(CHAR(128 USING binary))"),
        vec![vec![Value::String("80".into())]]
    );
    engine
        .execute_with_session(&mut session, "SET NAMES binary")
        .unwrap();
    let result = rows(
        &engine,
        &mut session,
        "SELECT HEX(CAST(0x80 AS CHAR)),HEX(QUOTE(0x80))",
    );
    assert_eq!(
        result[0]
            .iter()
            .map(Value::to_display_string)
            .collect::<Vec<_>>(),
        ["80", "278027"]
    );
}

#[test]
fn audit_reports_key_partitions_obey_pad_equality() {
    let (_dir, engine) = engine();
    let mut session = SessionContext::default();
    for collation in [
        "utf8mb4_bin",
        "utf8mb4_unicode_ci",
        "utf8_unicode_ci",
        "utf8mb4_general_ci",
    ] {
        for count in [3, 7] {
            engine.execute(&format!("CREATE TABLE p(s VARCHAR(20) COLLATE {collation}) PARTITION BY KEY(s) PARTITIONS {count}")).unwrap();
            engine
                .execute("INSERT INTO p VALUES('abc'),('abc '),('abc  ')")
                .unwrap();
            for literal in ["abc", "abc ", "abc  "] {
                assert_eq!(
                    rows(
                        &engine,
                        &mut session,
                        &format!("SELECT COUNT(*) FROM p WHERE s='{literal}'")
                    ),
                    vec![vec![Value::Int(3)]],
                    "{collation} {count}"
                );
            }
            engine.execute("DROP TABLE p").unwrap();
        }
    }
}

#[test]
fn audit_reports_repair_moves_rows_and_keeps_destination_rows() {
    let (_dir, engine) = engine();
    let mut session = SessionContext::default();
    engine.execute("CREATE TABLE p(id INT,k INT,PRIMARY KEY(id,k)) PARTITION BY RANGE(k)(PARTITION p0 VALUES LESS THAN(10),PARTITION p1 VALUES LESS THAN MAXVALUE)").unwrap();
    engine
        .execute("CREATE TABLE stage(id INT,k INT,PRIMARY KEY(id,k))")
        .unwrap();
    engine.execute("INSERT INTO p VALUES(1,5)").unwrap();
    engine.execute("INSERT INTO stage VALUES(9,1)").unwrap();
    engine
        .execute("ALTER TABLE p EXCHANGE PARTITION p1 WITH TABLE stage WITHOUT VALIDATION")
        .unwrap();
    let check = rows(&engine, &mut session, "ALTER TABLE p CHECK PARTITION p1");
    assert!(check
        .iter()
        .any(|row| row[2].to_display_string() == "error"));
    engine.execute("ALTER TABLE p REPAIR PARTITION p1").unwrap();
    assert_eq!(
        rows(
            &engine,
            &mut session,
            "SELECT id FROM p PARTITION(p0) ORDER BY id"
        ),
        vec![vec![Value::Int(1)], vec![Value::Int(9)]]
    );
    let check = rows(&engine, &mut session, "ALTER TABLE p CHECK PARTITION ALL");
    assert_eq!(
        check,
        vec![vec![
            Value::String("test.p".into()),
            Value::String("check".into()),
            Value::String("status".into()),
            Value::String("OK".into())
        ]]
    );
}

#[test]
fn audit_reports_decimal_partition_result_types() {
    let (_dir, engine) = engine();
    let mut session = SessionContext::default();
    for expression in ["CEILING(k)", "FLOOR(k)", "k DIV 1", "CEILING(ABS(k))"] {
        engine
            .execute(&format!(
                "CREATE TABLE p(k DECIMAL(10,2)) PARTITION BY HASH({expression}) PARTITIONS 3"
            ))
            .unwrap();
        engine
            .execute("INSERT INTO p VALUES(-2.7),(-0.1),(0),(2.7),(NULL)")
            .unwrap();
        assert_eq!(
            rows(&engine, &mut session, "SELECT COUNT(*) FROM p"),
            vec![vec![Value::Int(5)]]
        );
        engine.execute("DROP TABLE p").unwrap();
    }
    for expression in ["k", "ABS(k)", "CEILING(k)+k", "YEAR(k)"] {
        assert!(engine
            .execute(&format!(
                "CREATE TABLE p(k DECIMAL(10,2)) PARTITION BY HASH({expression}) PARTITIONS 3"
            ))
            .is_err());
    }
}

#[test]
fn audit_reports_no_database_grants_fail_without_catalog_mutation() {
    let (_dir, engine) = engine();
    let mut session = SessionContext::default();
    engine.execute("CREATE USER 'audit_grant'@'%'").unwrap();
    session.current_database.clear();
    for action in [
        "GRANT SELECT ON t TO",
        "GRANT SELECT ON * TO",
        "REVOKE SELECT ON t FROM",
        "REVOKE SELECT ON * FROM",
    ] {
        let err = engine
            .execute_with_session(&mut session, &format!("{action} 'audit_grant'@'%'"))
            .unwrap_err();
        assert_eq!(err.code(), 1046, "{action}");
    }
}

#[test]
fn audit_reports_charset_search_codecs_and_wide_ord() {
    let (_dir, engine) = engine();
    let mut session = SessionContext::default();
    assert_eq!(
        rows(
            &engine,
            &mut session,
            "SELECT ORD(CONVERT('中' USING utf16)), ORD(CONVERT('中' USING utf32))"
        ),
        vec![vec![Value::Int(20013), Value::Int(20013)]]
    );
    assert_eq!(rows(&engine, &mut session, "SELECT LOCATE(CHAR(0),'abc'),INSTR(CONCAT('a',CHAR(0),'b'),CHAR(0)),LOCATE(0x00,CONCAT('a',CHAR(0),'b'))"),vec![vec![Value::Int(0),Value::Int(2),Value::Int(2)]]);
    assert_eq!(rows(&engine, &mut session, "SELECT HEX(CONVERT('é' USING cp850)),HEX(CONVERT(_cp866 0xD0F2E8E2E5F2 USING utf8mb4))"),vec![vec![Value::String("82".into()),Value::String("E295A8D084D188D182D185D084".into())]]);
    assert_eq!(
        rows(
            &engine,
            &mut session,
            "SELECT HEX(_ucs2 0x41),HEX(_utf32 0x41)"
        ),
        vec![vec![
            Value::String("0041".into()),
            Value::String("00000041".into())
        ]]
    );
    assert!(engine.execute("SELECT HEX(_gb2312 0x8140)").is_err());
    engine
        .execute("CREATE TABLE wide(s VARCHAR(20) CHARSET utf16)")
        .unwrap();
    engine
        .execute("INSERT INTO wide VALUES('中'),('😀')")
        .unwrap();
    assert_eq!(
        rows(
            &engine,
            &mut session,
            "SELECT ORD(s) FROM wide ORDER BY ORD(s)"
        ),
        vec![vec![Value::Int(20013)], vec![Value::Int(0xD83DDE00)]]
    );
}

#[test]
fn audit_reports_cjk_binary_order_matches_index_and_scan() {
    for charset in ["gbk", "gb2312", "gb18030", "sjis", "cp932", "euckr"] {
        assert!(crate::charset::decode_bytes(charset, &[0xff]).is_err());
    }
    let id = crate::charset::collation_id("gb2312_bin");
    assert_ne!(
        crate::charset::collation_key_by_id(id, "榫ラ茎"),
        crate::charset::collation_key_by_id(id, "龥龥")
    );
    assert!(!crate::charset::strings_equal_for_info(
        crate::charset::resolve_collation_id(id).unwrap(),
        "榫ラ茎",
        "龥龥"
    ));
    let (_dir, engine) = engine();
    let mut session = SessionContext::default();
    for (collation, values, expected) in [
        ("gbk_bin", "('一'),('文'),('啊')", vec!["啊", "文", "一"]),
        ("gb2312_bin", "('一'),('文'),('啊')", vec!["啊", "文", "一"]),
    ] {
        engine
            .execute(&format!(
                "CREATE TABLE cjk(s VARCHAR(20) COLLATE {collation},INDEX ix(s))"
            ))
            .unwrap();
        engine
            .execute(&format!("INSERT INTO cjk VALUES {values}"))
            .unwrap();
        for access in ["FORCE INDEX(ix)", "IGNORE INDEX(ix)"] {
            let actual = rows(
                &engine,
                &mut session,
                &format!("SELECT s FROM cjk {access} ORDER BY s"),
            );
            assert_eq!(
                actual
                    .iter()
                    .map(|row| row[0].to_display_string())
                    .collect::<Vec<_>>(),
                expected,
                "{collation} {access}"
            );
            assert_eq!(
                rows(
                    &engine,
                    &mut session,
                    &format!("SELECT COUNT(*) FROM cjk {access} WHERE s > '文'")
                ),
                vec![vec![Value::Int(1)]]
            );
        }
        engine.execute("DROP TABLE cjk").unwrap();
    }
}

#[test]
fn audit_reports_charset_assignments_and_load_default() {
    let (_dir, engine) = engine();
    let mut session = SessionContext::default();
    engine
        .execute_with_session(
            &mut session,
            "SET character_set_results=binary,collation_connection=binary",
        )
        .unwrap();
    assert_eq!(session.character_set_results.as_deref(), Some("binary"));
    assert_eq!(session.collation_connection, "binary");
    engine
        .execute_with_session(&mut session, "SET character_set_results=utf16")
        .unwrap();
    assert_eq!(session.character_set_results.as_deref(), Some("utf16"));
    engine
        .execute_with_session(&mut session, "SET NAMES utf8mb4")
        .unwrap();
    engine
        .execute_with_session(&mut session, "CREATE DATABASE latin_load CHARSET latin1")
        .unwrap();
    engine
        .execute_with_session(&mut session, "USE latin_load")
        .unwrap();
    engine
        .execute_with_session(&mut session, "SET CHARACTER SET latin1")
        .unwrap();
    assert_eq!(session.character_set_connection, "latin1");
    let path = _dir.path().join("input.csv");
    std::fs::write(&path, b"\xe9\n").unwrap();
    engine
        .execute_with_session(&mut session, "CREATE TABLE t(s VARCHAR(20))")
        .unwrap();
    engine
        .execute_with_session(
            &mut session,
            &format!("LOAD DATA INFILE '{}' INTO TABLE t", path.display()),
        )
        .unwrap();
    assert_eq!(
        rows(&engine, &mut session, "SELECT HEX(s) FROM t"),
        vec![vec![Value::String("E9".into())]]
    );
}

#[test]
fn audit_reports_binlog_context_keeps_database_collation_independent() {
    assert_eq!(crate::charset::client_charset_id("gbk").unwrap(), 28);
    assert_eq!(
        crate::charset::resolve_client_charset_id(28).unwrap().name,
        "gbk"
    );
    assert_eq!(
        crate::charset::resolve_collation("gbk_chinese_ci")
            .unwrap()
            .id,
        28
    );
    let (_dir, engine) = engine();
    let mut session = SessionContext::default();
    session.current_database.clear();
    session.character_set_client = "latin1".into();
    session.collation_connection = "utf8mb4_bin".into();
    session.sysvars.collation_server = "latin1_bin".into();
    session.sysvars.collation_database = None;
    let context = super::super::binlog_ctx_from_session(engine.db_handle(), &session);
    assert_eq!(context.client_charset_id, 8);
    assert_eq!(context.connection_collation_id, 46);
    assert_eq!(context.server_collation_id, 47);
    assert_eq!(context.charset_database_id, 255);
    engine
        .execute("CREATE DATABASE context_db CHARSET ascii COLLATE ascii_bin")
        .unwrap();
    session.current_database = "context_db".into();
    assert_eq!(
        super::super::binlog_ctx_from_session(engine.db_handle(), &session).charset_database_id,
        65
    );
    session.sysvars.collation_database = Some("latin1_swedish_ci".into());
    assert_eq!(
        super::super::binlog_ctx_from_session(engine.db_handle(), &session).charset_database_id,
        8
    );
}
