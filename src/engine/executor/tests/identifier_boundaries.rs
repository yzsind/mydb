use super::*;

#[test]
fn read_scheduling_reuses_canonical_keys_and_preserves_temporary_shadowing() {
    use std::borrow::Cow;

    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();
    assert!(matches!(
        super::super::qualification::table_lookup_key(&session, "test.t"),
        Cow::Borrowed("test.t")
    ));
    let encoded = crate::storage::table_key("Space.Db", "Mixed.Table");
    for name in ["TEST.T", " t ", "test.t.third", "test. t", &encoded] {
        assert_eq!(
            super::super::qualification::table_lookup_key(&session, name).as_ref(),
            super::super::qualification::qualify_table_name(&session, name),
        );
    }
    run(
        &engine,
        &mut session,
        "CREATE TEMPORARY TABLE t(id INT PRIMARY KEY)",
    );
    let expected = session.resolve_temp_table_name("test.t").unwrap();
    assert_eq!(
        super::super::qualification::table_lookup_key(&session, "test.t").as_ref(),
        expected,
    );
}

fn fixture() -> (tempfile::TempDir, StorageQueryEngine, SessionContext) {
    let root = std::path::Path::new("/tmp/mydb/issue-265-fix/tests");
    std::fs::create_dir_all(root).unwrap();
    let dir = tempfile::tempdir_in(root).unwrap();
    let engine = open_test_engine(dir.path());
    (dir, engine, SessionContext::default())
}

fn run(engine: &StorageQueryEngine, session: &mut SessionContext, sql: &str) {
    engine
        .execute_with_session(session, sql)
        .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
}

fn rows(engine: &StorageQueryEngine, session: &mut SessionContext, sql: &str) -> Vec<Vec<String>> {
    let response = engine
        .execute_with_session(session, sql)
        .unwrap()
        .materialize()
        .unwrap();
    let QueryResponse::ResultSet(result) = response else {
        panic!("{sql}")
    };
    result
        .rows
        .iter()
        .map(|row| row.iter().map(Value::to_display_string).collect())
        .collect()
}

#[test]
fn quoted_lock_tables_resolves_schema_alias_and_lock_mode() {
    let (_dir, e, mut s) = fixture();
    for sql in [
        "CREATE DATABASE d",
        "CREATE TABLE d.t(id INT)",
        "CREATE TABLE test.d(id INT)",
    ] {
        run(&e, &mut s, sql);
    }
    for name in ["`d`.`t`", "d.`t`", "`d`.t", "d . t", "d./*gap*/t"] {
        run(&e, &mut s, &format!("LOCK TABLES {name} WRITE"));
        run(&e, &mut s, "INSERT INTO d.t VALUES(1)");
        assert_eq!(
            e.execute_with_session(&mut s, "SELECT * FROM test.d")
                .unwrap_err()
                .code(),
            1100
        );
        run(&e, &mut s, "UNLOCK TABLES");
        run(&e, &mut s, &format!("LOCK TABLES {name} `READ` READ LOCAL"));
        run(&e, &mut s, "SELECT * FROM d.t AS `READ`");
        assert_eq!(
            e.execute_with_session(&mut s, "UPDATE d.t AS `READ` SET id=2")
                .unwrap_err()
                .code(),
            1099
        );
        run(&e, &mut s, "UNLOCK TABLES");
    }
    for sql in [
        "LOCK TABLES 'd.t' WRITE",
        "LOCK TABLES `d.t` WRITE",
        "LOCK TABLES d.t AS 'a' WRITE",
        "LOCK TABLES d.t `WRITE`",
    ] {
        assert!(e.execute_with_session(&mut s, sql).is_err(), "{sql}");
    }
}

#[test]
fn invalid_object_segments_never_write_or_maintain_another_table() {
    let (_dir, e, mut s) = fixture();
    run(&e, &mut s, "CREATE TABLE t(id INT PRIMARY KEY,v INT)");
    run(&e, &mut s, "INSERT INTO t VALUES(1,10)");
    for name in ["test.t.extra", "`test`.`t`.`extra`", "test.t.extra.more"] {
        for tail in ["VALUES(1,99)", "VALUES(1,ABS(-99))", "SELECT 1,99"] {
            for verb in ["INSERT", "REPLACE"] {
                let tail = if verb == "INSERT" {
                    tail.replace("(1,", "(2,").replace("SELECT 1,", "SELECT 2,")
                } else {
                    tail.to_string()
                };
                let sql = format!("{verb} INTO {name} {tail}");
                assert!(e.execute_with_session(&mut s, &sql).is_err(), "{sql}");
                assert_eq!(rows(&e, &mut s, "SELECT * FROM t"), vec![vec!["1", "10"]]);
            }
        }
        for verb in [
            "ANALYZE", "CHECK", "REPAIR", "CHECKSUM", "FLUSH", "OPTIMIZE", "LOCK",
        ] {
            let sql = format!(
                "{verb} TABLES {name}{}",
                if verb == "LOCK" { " WRITE" } else { "" }
            );
            // Maintenance statements use TABLE; LOCK/FLUSH also accept TABLES.
            let sql = if matches!(verb, "LOCK" | "FLUSH") {
                sql
            } else {
                sql.replacen("TABLES", "TABLE", 1)
            };
            assert!(e.execute_with_session(&mut s, &sql).is_err(), "{sql}");
        }
    }
}

#[test]
fn alter_keeps_object_and_keyword_quote_identity() {
    let (_dir, e, mut s) = fixture();
    run(
        &e,
        &mut s,
        "CREATE TABLE t(id INT PRIMARY KEY,v INT) COMMENT='safe'",
    );
    run(&e, &mut s, "INSERT INTO t VALUES(1,10)");
    for name in ["'t'", "`test.t`"] {
        for tail in ["COMMENT='wrong'", "FORCE", "DISABLE KEYS"] {
            let sql = format!("ALTER TABLE {name} {tail}");
            assert!(e.execute_with_session(&mut s, &sql).is_err(), "{sql}");
        }
    }
    for sql in [
        "ALTER TABLE t `ALTER` `COLUMN` v `SET` `INVISIBLE`",
        "ALTER TABLE t ALTER COLUMN v SET `INVISIBLE`",
    ] {
        assert!(e.execute_with_session(&mut s, sql).is_err(), "{sql}");
    }
    assert_eq!(rows(&e, &mut s, "SELECT * FROM t"), vec![vec!["1", "10"]]);
    assert_eq!(rows(&e, &mut s, "SELECT TABLE_COMMENT FROM information_schema.TABLES WHERE TABLE_SCHEMA='test' AND TABLE_NAME='t'"), vec![vec!["safe"]]);
    run(&e, &mut s, "ALTER TABLE `test`.`t` COMMENT='valid'");
}

#[test]
fn histograms_preserve_column_identity_on_update_and_drop() {
    let (_dir, e, mut s) = fixture();
    run(
        &e,
        &mut s,
        "CREATE TABLE h(a INT,b INT,`a,b` INT,`x with y` INT,```edge``` INT)",
    );
    run(&e, &mut s, "INSERT INTO h VALUES(1,2,3,4,5)");
    let query = "SELECT COLUMN_NAME FROM information_schema.COLUMN_STATISTICS WHERE SCHEMA_NAME='test' AND TABLE_NAME='h' ORDER BY COLUMN_NAME";
    run(
        &e,
        &mut s,
        "ANALYZE TABLE h UPDATE HISTOGRAM ON `a,b` WITH 4 BUCKETS",
    );
    assert_eq!(rows(&e, &mut s, query), vec![vec!["a,b"]]);
    run(
        &e,
        &mut s,
        "ANALYZE TABLE h UPDATE HISTOGRAM ON a,b,`x with y`,```edge``` WITH 4 BUCKETS",
    );
    run(&e, &mut s, "ANALYZE TABLE h DROP HISTOGRAM ON `a,b`");
    assert_eq!(
        rows(&e, &mut s, query),
        vec![vec!["`edge`"], vec!["a"], vec!["b"], vec!["x with y"]]
    );
    for columns in ["'a'", "a,", ",a", "a,,b"] {
        let sql = format!("ANALYZE TABLE h UPDATE HISTOGRAM ON {columns} WITH 4 BUCKETS");
        assert!(e.execute_with_session(&mut s, &sql).is_err(), "{sql}");
    }
}

#[test]
fn routine_targets_decode_each_identifier_once() {
    let (_dir, e, mut s) = fixture();
    run(&e, &mut s, "CREATE TABLE t(id INT,v INT)");
    for (i, target) in ["NEW.`v`", "`NEW`.`v`"].iter().enumerate() {
        run(
            &e,
            &mut s,
            &format!("CREATE TRIGGER tr{i} BEFORE INSERT ON t FOR EACH ROW SET {target}=42"),
        );
        run(&e, &mut s, &format!("INSERT INTO t VALUES({i},10)"));
        run(&e, &mut s, &format!("DROP TRIGGER tr{i}"));
    }
    assert_eq!(
        rows(&e, &mut s, "SELECT v FROM t ORDER BY id"),
        vec![vec!["42"], vec!["42"]]
    );
    run(
        &e,
        &mut s,
        "CREATE PROCEDURE p() BEGIN SET @`tick``x`=42; SET @```edge```=43; END",
    );
    run(&e, &mut s, "CALL p()");
    assert_eq!(
        rows(
            &e,
            &mut s,
            "SELECT @`tick``x`,@`tick````x`,@```edge```,@edge"
        ),
        vec![vec!["42", "NULL", "43", "NULL"]]
    );
}

#[test]
fn routine_parameter_modes_and_names_keep_quote_identity() {
    let (_dir, e, mut s) = fixture();
    run(&e, &mut s, "CREATE PROCEDURE p(`in` INT,`out` INT,`inout` INT,edge INT,```edge``` INT) BEGIN SET @result=CONCAT(`in`,',',`out`,',',`inout`,',',edge,',',```edge```); END");
    run(&e, &mut s, "CALL p(1,2,3,4,5)");
    run(&e, &mut s, "CREATE PROCEDURE bound_names(edge INT,```edge``` INT) SELECT edge,```edge``` INTO @plain,@quoted");
    run(&e, &mut s, "CALL bound_names(11,22)");
    assert_eq!(
        rows(&e, &mut s, "SELECT @plain,@quoted"),
        vec![vec!["11", "22"]]
    );
    for (i, name) in ["1abc", "1e", "0xzz", "1a_b"].iter().enumerate() {
        run(
            &e,
            &mut s,
            &format!("CREATE PROCEDURE digit{i}({name} INT) SET @digit={name}"),
        );
        run(&e, &mut s, &format!("CALL digit{i}(42)"));
        assert_eq!(rows(&e, &mut s, "SELECT @digit"), vec![vec!["42"]]);
    }
    for name in ["123", "1e3", "0xff"] {
        assert!(e
            .execute_with_session(
                &mut s,
                &format!("CREATE PROCEDURE invalid_digit({name} INT) SELECT 1")
            )
            .is_err());
    }

    assert_eq!(rows(&e, &mut s, "SELECT @result"), vec![vec!["1,2,3,4,5"]]);
    run(&e, &mut s, "CREATE PROCEDURE q() BEGIN DECLARE edge INT DEFAULT 11; DECLARE ```edge``` INT DEFAULT 22; SET @locals=CONCAT(edge,',',```edge```); END");
    run(&e, &mut s, "CALL q()");
    assert_eq!(rows(&e, &mut s, "SELECT @locals"), vec![vec!["11,22"]]);
    for sql in [
        "CREATE PROCEDURE bad('p' INT) SELECT 1",
        "CREATE PROCEDURE bad() BEGIN DECLARE 'p' INT; END",
    ] {
        assert!(e.execute_with_session(&mut s, sql).is_err(), "{sql}");
    }
}

#[test]
fn load_data_and_xml_share_qualified_identifier_rules() {
    let (dir, e, mut s) = fixture();
    run(&e, &mut s, "CREATE DATABASE d");
    run(&e, &mut s, "CREATE TABLE d.t(id INT,v INT)");
    run(&e, &mut s, "CREATE TABLE d.`中文`(id INT,v INT)");
    run(
        &e,
        &mut s,
        &format!("SET GLOBAL secure_file_priv='{}'", dir.path().display()),
    );
    let data = dir.path().join("rows.tsv");
    let xml = dir.path().join("rows.xml");
    std::fs::write(&data, "7\t70\n").unwrap();
    std::fs::write(&xml,"<resultset><row><field name=\"id\">7</field><field name=\"v\">70</field></row></resultset>").unwrap();
    for (kind, path) in [("DATA", data), ("XML", xml)] {
        for name in [
            "d.t",
            "`d`.`t`",
            "d.`t`",
            "`d`.t",
            "d . t",
            "d./*gap*/t",
            "d.中文",
        ] {
            run(&e, &mut s, "TRUNCATE d.t");
            run(&e, &mut s, "TRUNCATE d.`中文`");
            run(
                &e,
                &mut s,
                &format!("LOAD {kind} INFILE '{}' INTO TABLE {name}", path.display()),
            );
            let table = if name.contains("中文") {
                "d.`中文`"
            } else {
                "d.t"
            };
            assert_eq!(
                rows(&e, &mut s, &format!("SELECT * FROM {table}")),
                vec![vec!["7", "70"]]
            );
        }
        assert!(e
            .execute_with_session(
                &mut s,
                &format!(
                    "LOAD {kind} INFILE '{}' INTO TABLE d.t.extra",
                    path.display()
                )
            )
            .is_err());
        run(&e, &mut s, "SET sql_mode='ANSI_QUOTES'");
        run(&e, &mut s, "TRUNCATE d.t");
        run(
            &e,
            &mut s,
            &format!(
                "LOAD {kind} INFILE '{}' INTO TABLE \"d\".\"t\"",
                path.display()
            ),
        );
        assert_eq!(rows(&e, &mut s, "SELECT * FROM d.t"), vec![vec!["7", "70"]]);
        run(&e, &mut s, "SET sql_mode=''");
    }
}

#[test]
fn returning_aliases_preserve_spaces_commas_and_escaped_quotes() {
    let (_dir, e, mut s) = fixture();
    run(&e, &mut s, "CREATE TABLE t(id INT PRIMARY KEY,v INT)");
    for alias in ["`x y`", "`x,y`", "`tick``x`", "```edge```"] {
        run(&e, &mut s, "TRUNCATE t");
        assert_eq!(
            rows(
                &e,
                &mut s,
                &format!("INSERT INTO t VALUES(1,10) RETURNING WITH (NEW AS {alias}) {alias}.v")
            ),
            vec![vec!["10"]]
        );
        assert_eq!(
            rows(
                &e,
                &mut s,
                &format!("UPDATE t SET v=20 RETURNING WITH (NEW AS {alias}) {alias}.v")
            ),
            vec![vec!["20"]]
        );
        assert_eq!(
            rows(
                &e,
                &mut s,
                &format!("DELETE FROM t RETURNING WITH (OLD AS {alias}) {alias}.v")
            ),
            vec![vec!["20"]]
        );
    }
}

#[test]
fn numeric_names_after_qualifiers_work_in_queries_and_maintenance() {
    let (_dir, e, mut s) = fixture();
    run(&e, &mut s, "CREATE TABLE `123`(id INT)");
    run(&e, &mut s, "INSERT INTO `123` VALUES(7)");
    for name in ["test.123", "test . 123", "`test`.123"] {
        assert_eq!(
            rows(&e, &mut s, &format!("SELECT * FROM {name}")),
            vec![vec!["7"]]
        );
        for verb in [
            "ANALYZE TABLE",
            "CHECK TABLE",
            "CHECKSUM TABLE",
            "FLUSH TABLES",
        ] {
            run(&e, &mut s, &format!("{verb} {name}"));
        }
        run(&e, &mut s, &format!("LOCK TABLES {name} READ"));
        run(&e, &mut s, "UNLOCK TABLES");
    }
    assert_eq!(
        rows(&e, &mut s, "SELECT .123,1.25,1e3"),
        vec![vec!["0.123", "1.25", "1000"]]
    );
}
