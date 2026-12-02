use super::*;

fn fixture() -> (tempfile::TempDir, StorageQueryEngine) {
    let root = std::path::Path::new("/tmp/mydb/release-fixes-1202/tests");
    std::fs::create_dir_all(root).unwrap();
    let dir = tempfile::tempdir_in(root).unwrap();
    let engine = open_test_engine(dir.path());
    (dir, engine)
}
fn rows(e: &StorageQueryEngine, sql: &str) -> Vec<Vec<String>> {
    let response = e
        .execute(sql)
        .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
    let QueryResponse::ResultSet(result) = response.materialize().unwrap() else {
        panic!("{sql}")
    };
    result
        .rows
        .iter()
        .map(|r| r.iter().map(Value::to_display_string).collect())
        .collect()
}
fn run(e: &StorageQueryEngine, s: &mut SessionContext, sql: &str) {
    e.execute_with_session(s, sql)
        .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
}

#[test]
fn release1202_temporary_drop_preserves_permanent_rollback_and_savepoints() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    for sql in [
        "CREATE TABLE p(id INT PRIMARY KEY, v INT)",
        "CREATE TEMPORARY TABLE t(id INT PRIMARY KEY,v INT)",
        "INSERT INTO t VALUES(1,10)",
        "BEGIN",
        "INSERT INTO p VALUES(1,100)",
        "SAVEPOINT a",
        "UPDATE t SET v=99",
        "DROP TEMPORARY TABLE t",
        "ROLLBACK TO a",
        "ROLLBACK",
    ] {
        run(&e, &mut s, sql);
    }
    assert_eq!(rows(&e, "SELECT COUNT(*) FROM p"), vec![vec!["0"]]);
    assert_eq!(rows(&e, "SELECT 1"), vec![vec!["1"]]);
}

#[test]
fn release1202_xa_rejects_temporary_tables_before_mutation() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    run(&e, &mut s, "CREATE TEMPORARY TABLE t(id INT PRIMARY KEY)");
    run(&e, &mut s, "XA START 'temp'");
    for sql in [
        "CREATE TEMPORARY TABLE u(id INT)",
        "INSERT INTO t VALUES(1)",
        "SELECT * FROM t",
        "SELECT (SELECT COUNT(*) FROM t)",
        "DROP TEMPORARY TABLE t",
    ] {
        let err = e.execute_with_session(&mut s, sql).unwrap_err();
        assert_eq!(err.code(), 4091, "{sql}: {err:?}");
    }
    run(&e, &mut s, "XA END 'temp'");
    run(&e, &mut s, "XA ROLLBACK 'temp'");
    run(&e, &mut s, "INSERT INTO t VALUES(2)");
}

#[test]
fn release1202_detached_xa_cannot_complete_inside_local_transaction() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    for command in ["COMMIT", "ROLLBACK"] {
        for sql in [
            "XA START 'branch'",
            "XA END 'branch'",
            "XA PREPARE 'branch'",
            "BEGIN",
        ] {
            run(&e, &mut s, sql);
        }
        let err = e
            .execute_with_session(&mut s, &format!("XA {command} 'branch'"))
            .unwrap_err();
        assert_eq!(err.code(), 1399);
        run(&e, &mut s, "ROLLBACK");
        run(&e, &mut s, &format!("XA {command} 'branch'"));
    }
    e.execute("CREATE TABLE lazy_guard(id INT)").unwrap();
    for command in ["COMMIT", "ROLLBACK"] {
        for sql in [
            "XA START 'lazy'",
            "XA END 'lazy'",
            "XA PREPARE 'lazy'",
            "SET autocommit=0",
            "SELECT * FROM lazy_guard",
        ] {
            run(&e, &mut s, sql);
        }
        assert_eq!(
            e.execute_with_session(&mut s, &format!("XA {command} 'lazy'"))
                .unwrap_err()
                .code(),
            1399
        );
        run(&e, &mut s, "ROLLBACK");
        run(&e, &mut s, &format!("XA {command} 'lazy'"));
        run(&e, &mut s, "SET autocommit=1");
    }
}

#[test]
fn release1202_malformed_utf8_json_paths_and_expanded_regex_return_errors() {
    let (_dir, e) = fixture();
    for path in ["中", "😀", "  $.中.1", " $.😀.1"] {
        let err = e
            .execute(&format!("SELECT JSON_EXTRACT('{{}}','{path}')"))
            .unwrap_err();
        assert_eq!(err.code(), 3143);
    }
    let pattern = format!("{}.{}", "(?:".repeat(248), ")".repeat(248));
    let err = e
        .execute(&format!(
            "SELECT REGEXP_LIKE(CONCAT('a',CHAR(10 USING utf8mb4),'b'),'{pattern}','n')"
        ))
        .unwrap_err();
    assert_eq!(err.code(), 3687);
    assert_eq!(rows(&e, "SELECT 1"), vec![vec!["1"]]);
}

#[test]
fn release1202_vector_regex_json_reads_match_point_reads() {
    let (_dir, e) = fixture();
    e.execute("CREATE TABLE t(id INT PRIMARY KEY,s VARCHAR(20),j JSON)")
        .unwrap();
    e.execute("INSERT INTO t VALUES(1,'abc','{\"a\":1}'),(2,'b','[1]'),(3,NULL,NULL)")
        .unwrap();
    for id in 1..=3 {
        let projection = "REGEXP_SUBSTR(s,'^b',2),JSON_KEYS(j,'$[0]')";
        let point = rows(&e, &format!("SELECT {projection} FROM t WHERE id={id}"));
        let scan = rows(
            &e,
            &format!("SELECT {projection} FROM t IGNORE INDEX(PRIMARY) WHERE id={id}"),
        );
        assert_eq!(scan, point);
    }
    assert_eq!(
        rows(
            &e,
            "SELECT REGEXP_SUBSTR(s,'^b',2),JSON_KEYS(j,'$[0]') FROM t WHERE id=1"
        ),
        vec![vec!["NULL", "NULL"]]
    );
}

#[test]
fn release1202_exact_intervals_gis_and_numeric_network_arguments() {
    let (_dir, e) = fixture();
    assert_eq!(rows(&e,"SELECT INTERVAL(9007199254740992,9007199254740993),INTERVAL(18446744073709551614,18446744073709551615),INTERVAL(NULL,1)"),vec![vec!["0","0","-1"]]);
    e.execute("CREATE TABLE ints(v BIGINT UNSIGNED)").unwrap();
    e.execute("INSERT INTO ints VALUES(9007199254740992),(18446744073709551614),(NULL)")
        .unwrap();
    assert_eq!(
        rows(&e, "SELECT INTERVAL(v,18446744073709551615) FROM ints"),
        vec![vec!["0"], vec!["0"], vec!["-1"]]
    );
    for line in ["0 0,0 0,10 0", "0 0,5 0,5 0,10 0", "0 0,10 0,10 0"] {
        assert_eq!(rows(&e,&format!("SELECT ST_AsText(ST_LineInterpolatePoint(ST_GeomFromText('LINESTRING({line})'),0.5))")),vec![vec!["POINT(5 0)"]]);
    }
    assert_eq!(rows(&e,"SELECT INET_NTOA('167772161'),INET_NTOA(CAST(167772161 AS DECIMAL(20,2))),INET_NTOA(167772161e0),INET_NTOA(NULL)"),vec![vec!["10.0.0.1","10.0.0.1","10.0.0.1","NULL"]]);
}

#[test]
fn release1202_json_patch_null_reset_and_search_path_round_trip() {
    let (_dir, e) = fixture();
    assert_eq!(rows(&e,"SELECT JSON_MERGE_PATCH(NULL,'1'),JSON_MERGE_PATCH(NULL,'{}'),JSON_MERGE_PATCH('1',NULL,'[2]'),JSON_MERGE_PRESERVE(NULL,'1')"),vec![vec!["1","NULL","[2]","NULL"]]);
    assert_eq!(rows(&e,"SELECT JSON_EXTRACT(JSON_OBJECT(CONCAT('a',CHAR(10 USING utf8mb4),'b'),'hello'),JSON_UNQUOTE(JSON_SEARCH(JSON_OBJECT(CONCAT('a',CHAR(10 USING utf8mb4),'b'),'hello'),'one','hello')))"),vec![vec!["\"hello\""]]);
}

#[test]
fn release1202_index_join_temporal_and_decimal_probes_match_hash_join() {
    let (_dir, e) = fixture();
    for sql in [
        "CREATE TABLE d(id INT PRIMARY KEY,v DATETIME)",
        "CREATE TABLE i(id INT PRIMARY KEY,v DATE)",
        "INSERT INTO d VALUES(1,'2024-01-02 00:00:00'),(2,'2024-01-02 12:00:00'),(3,NULL)",
        "INSERT INTO i VALUES(10,'2024-01-02')",
    ] {
        e.execute(sql).unwrap();
    }
    let query = "SELECT d.id,i.id FROM d LEFT JOIN i ON d.v=i.v ORDER BY d.id";
    let expected = rows(&e, query);
    assert_eq!(
        expected,
        vec![vec!["1", "10"], vec!["2", "NULL"], vec!["3", "NULL"]]
    );
    e.execute("CREATE INDEX iv ON i(v)").unwrap();
    assert_eq!(rows(&e, query), expected);
    for sql in [
        "CREATE TABLE x(id INT PRIMARY KEY,v DECIMAL(24,2))",
        "CREATE TABLE y(v BIGINT UNSIGNED,KEY(v))",
        "INSERT INTO x VALUES(1,1),(2,-1),(3,99999999999999999999),(4,1.25),(5,18446744073709551615)",
        "INSERT INTO y VALUES(1),(18446744073709551615)",
    ] {
        e.execute(sql).unwrap();
    }
    assert_eq!(
        rows(
            &e,
            "SELECT x.id,y.v FROM x LEFT JOIN y ON x.v=y.v ORDER BY x.id"
        ),
        vec![
            vec!["1", "1"],
            vec!["2", "NULL"],
            vec!["3", "NULL"],
            vec!["4", "NULL"],
            vec!["5", "18446744073709551615"]
        ]
    );
}

#[test]
fn release1202_row_ordering_and_rollup_respect_binary_collation() {
    let (_dir, e) = fixture();
    e.execute("CREATE TABLE t(id INT PRIMARY KEY,s VARCHAR(20) COLLATE utf8mb4_bin,g INT,v INT)")
        .unwrap();
    e.execute("INSERT INTO t VALUES(1,'a',1,10),(2,'B',1,20),(3,'A',2,30),(4,'Z',2,40)")
        .unwrap();
    assert_eq!(
        rows(&e, "SELECT s,@a:=id FROM t ORDER BY s LIMIT 3")
            .iter()
            .map(|r| r[0].as_str())
            .collect::<Vec<_>>(),
        vec!["A", "B", "Z"]
    );
    assert_eq!(
        rows(
            &e,
            "SELECT s,id FROM t ORDER BY s LIMIT 2 OFFSET 1 FOR UPDATE"
        ),
        vec![vec!["B", "2"], vec!["Z", "4"]]
    );
    assert_eq!(
        rows(&e, "SELECT DISTINCT s,@a:=1 FROM t ORDER BY s LIMIT 4")
            .iter()
            .map(|r| r[0].as_str())
            .collect::<Vec<_>>(),
        vec!["A", "B", "Z", "a"]
    );
    assert_eq!(
        rows(&e, "SELECT s,id FROM t ORDER BY s FOR UPDATE"),
        vec![
            vec!["A", "3"],
            vec!["B", "2"],
            vec!["Z", "4"],
            vec!["a", "1"]
        ]
    );
    let totals = rows(&e, "SELECT g,MIN(s),MAX(s) FROM t GROUP BY g WITH ROLLUP");
    assert!(totals.contains(&vec!["NULL".into(), "A".into(), "a".into()]));
}

#[test]
fn release1202_window_variance_excludes_out_of_frame_rounding() {
    let (_dir, e) = fixture();
    e.execute("CREATE TABLE t(id INT PRIMARY KEY,x DOUBLE)")
        .unwrap();
    e.execute("INSERT INTO t VALUES(1,1000000000000),(2,1),(3,2),(4,3),(5,NULL)")
        .unwrap();
    let actual=rows(&e,"SELECT id,VAR_POP(x) OVER(ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t ORDER BY id");
    assert_eq!(actual[2][1], "0.25");
    assert_eq!(actual[3][1], "0.25");
    assert_eq!(actual[4][1], "0");
    e.execute("UPDATE t SET x=1700000000+id").unwrap();
    let actual = rows(&e, "SELECT VAR_SAMP(x) OVER() FROM t");
    assert!(actual
        .iter()
        .all(|r| (r[0].parse::<f64>().unwrap() - 2.5).abs() < 1e-12));
}

#[test]
fn release1202_insert_ignore_odku_continues_after_secondary_duplicate() {
    let (_dir, e) = fixture();
    e.execute("CREATE TABLE t(a INT PRIMARY KEY,b INT UNIQUE)")
        .unwrap();
    e.execute("INSERT INTO t VALUES(1,1),(2,2)").unwrap();
    e.execute("INSERT IGNORE INTO t VALUES(1,3),(3,3) ON DUPLICATE KEY UPDATE b=2")
        .unwrap();
    assert_eq!(
        rows(&e, "SELECT * FROM t ORDER BY a"),
        vec![vec!["1", "1"], vec!["2", "2"], vec!["3", "3"]]
    );
}

#[test]
fn release1202_json_value_ctas_preserves_explicit_domains() {
    let (_dir, e) = fixture();
    e.execute("CREATE TABLE t AS SELECT JSON_VALUE('{\"a\":1}','$.a' RETURNING DECIMAL(10,2)) d,JSON_VALUE('{\"a\":1}','$.a' RETURNING SIGNED) i,JSON_VALUE('{\"a\":18446744073709551615}','$.a' RETURNING UNSIGNED) u").unwrap();
    e.execute("INSERT INTO t VALUES(12345.67,3000000000,18446744073709551615)")
        .unwrap();
    assert_eq!(
        rows(&e, "SELECT d,i,u FROM t ORDER BY d")[1],
        vec!["12345.67", "3000000000", "18446744073709551615"]
    );
}

#[test]
fn release1202_year_zero_calendar_functions_agree() {
    let (_dir, e) = fixture();
    assert_eq!(rows(&e,"SELECT TO_SECONDS('0000-01-01'),DAYNAME('0000-01-01'),DATE_FORMAT('0000-01-01','%w %W'),TO_SECONDS('0000-02-28')"),vec![vec!["86400","Sunday","0 Sunday","5097600"]]);
}

#[test]
fn release1202_typed_vector_bytes_match_assignment_and_comparison() {
    let (_dir, e) = fixture();
    e.execute("CREATE TABLE t(id INT PRIMARY KEY,v VECTOR(16,BINARY))")
        .unwrap();
    e.execute("INSERT INTO t VALUES(1,X'A555')").unwrap();
    assert_eq!(
        rows(
            &e,
            "SELECT HAMMING_DISTANCE(v,X'A555'),v=X'A555',HAMMING_DISTANCE(X'A555',v) FROM t"
        ),
        vec![vec!["0", "1", "0"]]
    );
    assert_eq!(
        rows(&e, "SELECT VECTOR_DIM(TO_VECTOR(X'A555','BINARY'))"),
        vec![vec!["16"]]
    );
}

#[test]
fn release1202_fk_compound_rename_is_atomic_and_recovers() {
    let root = std::path::Path::new("/tmp/mydb/release-fixes-1202/tests");
    std::fs::create_dir_all(root).unwrap();
    let dir = tempfile::tempdir_in(root).unwrap();
    let e = open_strict_test_engine(dir.path());
    for sql in [
        "CREATE TABLE p(id INT PRIMARY KEY)",
        "CREATE TABLE c(id INT PRIMARY KEY,pid INT,v INT,FOREIGN KEY(pid) REFERENCES p(id))",
        "INSERT INTO p VALUES(1)",
        "INSERT INTO c VALUES(1,1,5)",
        "ALTER TABLE c RENAME COLUMN pid TO parent_id,ADD COLUMN w INT DEFAULT 7",
        "ALTER TABLE p RENAME COLUMN id TO parent_id,ADD COLUMN v INT DEFAULT 9",
    ] {
        e.execute(sql)
            .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
    }
    assert_eq!(rows(&e, "SELECT parent_id,w FROM c"), vec![vec!["1", "7"]]);
    assert_eq!(
        e.execute("INSERT INTO c VALUES(2,99,1,7)")
            .unwrap_err()
            .code(),
        1452
    );
    assert!(e
        .execute("ALTER TABLE p RENAME COLUMN parent_id TO renamed,ADD CHECK(renamed<0)")
        .is_err());
    e.execute("INSERT INTO c VALUES(2,1,1,7)").unwrap();
    assert_eq!(rows(&e, "SELECT parent_id FROM p"), vec![vec!["1"]]);
    e.shutdown().unwrap();
    drop(e);
    let e = open_strict_test_engine(dir.path());
    assert_eq!(
        e.execute("DELETE FROM p WHERE parent_id=1")
            .unwrap_err()
            .code(),
        1451
    );
    e.execute("ALTER TABLE c CHANGE COLUMN parent_id pid2 INT,ADD COLUMN z INT DEFAULT 8")
        .unwrap();
    assert_eq!(
        rows(&e, "SELECT pid2,z FROM c ORDER BY id"),
        vec![vec!["1", "8"], vec!["1", "8"]]
    );
}

#[test]
fn release1202_lob_fk_reconstructs_committed_before_image() {
    let (_dir, e) = fixture();
    e.execute("CREATE TABLE p(k VARCHAR(3000) CHARACTER SET ascii PRIMARY KEY)")
        .unwrap();
    e.execute("CREATE TABLE c(id INT PRIMARY KEY,k VARCHAR(3000) CHARACTER SET ascii,a VARCHAR(2900) CHARACTER SET ascii,b VARCHAR(2900) CHARACTER SET ascii,c VARCHAR(2900) CHARACTER SET ascii,d VARCHAR(2900) CHARACTER SET ascii,e VARCHAR(2900) CHARACTER SET ascii,FOREIGN KEY(k) REFERENCES p(k))").unwrap();
    let key = "K".repeat(3000);
    let filler = "a".repeat(2900);
    e.execute(&format!("INSERT INTO p VALUES('{key}')"))
        .unwrap();
    e.execute(&format!(
        "INSERT INTO c VALUES(1,'{key}','{filler}','{filler}','{filler}','{filler}','{filler}')"
    ))
    .unwrap();
    let mut writer = SessionContext::default();
    run(&e, &mut writer, "BEGIN");
    run(&e, &mut writer, "DELETE FROM c WHERE id=1");
    let err = e.execute("DELETE FROM p").unwrap_err();
    assert_eq!(err.code(), 1451);
    run(&e, &mut writer, "ROLLBACK");
    assert_eq!(
        rows(
            &e,
            "SELECT COUNT(*) FROM c LEFT JOIN p ON c.k=p.k WHERE p.k IS NULL"
        ),
        vec![vec!["0"]]
    );
}

#[test]
fn release1202_routine_roles_parse_and_execute_through_normal_dispatch() {
    let (_dir, e) = fixture();
    e.execute("CREATE PROCEDURE role_reset() BEGIN SET ROLE NONE; END")
        .unwrap();
    e.execute("CALL role_reset()").unwrap();
    e.execute("CREATE PROCEDURE default_roles() BEGIN SET DEFAULT ROLE NONE TO 'root'@'%'; END")
        .unwrap();
}

#[test]
fn release1202_recycle_restore_preserves_documented_check_name_contract() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    run(&e, &mut s, "CREATE TABLE t(id INT CHECK(id>0))");
    run(&e, &mut s, "INSERT INTO t VALUES(1)");
    run(&e, &mut s, "TRUNCATE TABLE t");
    let entries = e.db_handle().recyclebin_entries().unwrap();
    let entry = entries.iter().find(|e| e.origin_table == "t").unwrap();
    let name = entry.name();
    assert_eq!(
        e.execute(&format!("RESTORE TABLE {name} TO t_old"))
            .unwrap_err()
            .code(),
        3822
    );
    e.execute("CREATE DATABASE recovered").unwrap();
    e.execute(&format!("RESTORE TABLE {name} TO recovered.t_old"))
        .unwrap();
    assert_eq!(rows(&e, "SELECT * FROM recovered.t_old"), vec![vec!["1"]]);
    assert_eq!(
        e.execute("INSERT INTO recovered.t_old VALUES(-1)")
            .unwrap_err()
            .code(),
        3819
    );
}

#[test]
fn release1202_keyring_metadata_functions_read_current_state_and_byte_units() {
    let (_dir, e) = fixture();
    assert_eq!(
        rows(&e, "SELECT KEYRING_KEY_LENGTH_FETCH('release1202_key')"),
        vec![vec!["NULL"]]
    );
    e.execute("SELECT KEYRING_KEY_STORE('release1202_key','AES','ab')")
        .unwrap();
    assert_eq!(rows(&e,"SELECT KEYRING_KEY_LENGTH_FETCH('release1202_key'),KEYRING_KEY_LENGTH('release1202_key'),KEYRING_KEY_TYPE_FETCH('release1202_key')"),vec![vec!["2","16","AES"]]);
    e.execute("SELECT KEYRING_KEY_REMOVE('release1202_key')")
        .unwrap();
    assert_eq!(
        rows(&e, "SELECT KEYRING_KEY_LENGTH_FETCH('release1202_key')"),
        vec![vec!["NULL"]]
    );
}

#[test]
fn release1202_keyring_authorization_covers_the_constant_operator() {
    let (_dir, e) = fixture();
    e.execute("CREATE USER 'release1202_low'@'%'").unwrap();
    e.execute("SELECT KEYRING_KEY_STORE('release1202_secret','AES','secret')")
        .unwrap();
    let mut low = SessionContext::default();
    low.user = "release1202_low".into();
    low.authenticated_as = crate::engine::auth::AccountKey::new("release1202_low", "%");
    for sql in [
        "SELECT KEYRING_KEY_FETCH('release1202_secret')",
        "SELECT KEYRING_KEY_REMOVE('release1202_secret')",
        "SELECT KEYRING_KEY_LENGTH_FETCH('release1202_secret')",
        "SELECT KEYRING_KEY_TYPE_FETCH('release1202_secret')",
        "SELECT KEYRING_KEY_FETCH('release1202_secret') FROM (SELECT 1) d",
        "SELECT KEYRING_KEY_FETCH('release1202_secret') UNION ALL SELECT NULL",
    ] {
        assert_eq!(
            e.execute_with_session(&mut low, sql).unwrap_err().code(),
            1227,
            "{sql}"
        );
    }
    assert_eq!(
        rows(&e, "SELECT KEYRING_KEY_FETCH('release1202_secret')"),
        vec![vec!["secret"]]
    );
    e.execute("SELECT KEYRING_KEY_REMOVE('release1202_secret')")
        .unwrap();
}

#[test]
fn release1202_find_in_set_native_binary_set_uses_exact_member_names() {
    let (_dir, e) = fixture();
    e.execute("CREATE TABLE native_sets(id INT PRIMARY KEY,b SET('a','b') COLLATE utf8mb4_bin,v VARCHAR(20) COLLATE utf8mb4_general_ci)").unwrap();
    e.execute("INSERT INTO native_sets VALUES(1,'a','s'),(2,NULL,NULL)")
        .unwrap();
    assert_eq!(rows(&e,"SELECT FIND_IN_SET('a',b),FIND_IN_SET('A',b),FIND_IN_SET('ä',b),FIND_IN_SET(NULL,b),FIND_IN_SET('ß',v) FROM native_sets ORDER BY id"),vec![vec!["1","0","0","NULL","1"],vec!["NULL","NULL","NULL","NULL","NULL"]]);
}
