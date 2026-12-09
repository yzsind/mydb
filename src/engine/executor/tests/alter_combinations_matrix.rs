use super::*;

#[test]
fn compound_copy_accepts_every_existing_action_family_in_both_clause_orders() {
    std::fs::create_dir_all("/tmp/mydb/alter-combinations-online").unwrap();
    let dir = tempfile::tempdir_in("/tmp/mydb/alter-combinations-online").unwrap();
    let e = open_complete_memory_test_engine(dir.path());
    e.execute("CREATE TABLE p(id INT PRIMARY KEY)").unwrap();
    e.execute("INSERT INTO p VALUES(1)").unwrap();
    let companions = [
        "ADD COLUMN extra INT DEFAULT 3",
        "DROP COLUMN b",
        "MODIFY a BIGINT",
        "CHANGE a renamed_a INT",
        "RENAME COLUMN a TO renamed_a",
        "ADD INDEX extra_index(v)",
        "DROP INDEX ia",
        "DROP PRIMARY KEY, ADD PRIMARY KEY(id)",
        "CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_bin",
        "MODIFY a INT FIRST",
        "MODIFY a INT COMMENT 'column comment'",
        "ALTER COLUMN a SET DEFAULT 42",
        "ALTER COLUMN a SET INVISIBLE",
        "COMMENT='table comment', ROW_FORMAT=DYNAMIC",
        "PCTFREE=20, PCTUSED=30",
        "RENAME INDEX ia TO renamed_ia",
        "ALTER INDEX ia INVISIBLE",
        "ADD CONSTRAINT extra_fk FOREIGN KEY(pid) REFERENCES p(id)",
        "DROP FOREIGN KEY fk",
        "ADD CONSTRAINT extra_check CHECK(a>0)",
        "ALTER CHECK ck NOT ENFORCED",
        "DROP CHECK ck",
        "AUTO_INCREMENT=100",
        "FORCE",
        "RENAME TO renamed",
        "ENABLE KEYS",
    ];
    for companion in companions {
        for physical_first in [false, true] {
            e.execute("CREATE TABLE t(id INT AUTO_INCREMENT PRIMARY KEY,v VARCHAR(10),a INT,b INT,pid INT,KEY ia(a),CONSTRAINT fk FOREIGN KEY(pid) REFERENCES p(id),CONSTRAINT ck CHECK(v IS NOT NULL))").unwrap();
            e.execute("INSERT INTO t VALUES(1,'7',2,3,1)").unwrap();
            let actions = if physical_first {
                format!("MODIFY v INT, {companion}")
            } else {
                format!("{companion}, MODIFY v INT")
            };
            let sql = format!("ALTER TABLE t {actions}, LOCK=NONE");
            e.execute(&sql)
                .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
            let table = if companion == "RENAME TO renamed" {
                "renamed"
            } else {
                "t"
            };
            assert_eq!(
                super::support::query_rows(&e, &format!("SELECT v FROM {table}")),
                vec![vec![Value::Int(7)]],
                "{sql}"
            );
            assert_eq!(
                e.execute("DELETE FROM p WHERE id=1").is_err(),
                companion != "DROP FOREIGN KEY fk",
                "{sql}"
            );
            // Keep the parent fixture populated after the intentional FK drop.
            if companion == "DROP FOREIGN KEY fk" {
                e.execute("INSERT INTO p VALUES(1)").unwrap();
            }
            e.execute(&format!("DROP TABLE {table}")).unwrap();
        }
    }
}

#[test]
fn compound_new_primary_key_never_coerces_null_to_zero_in_non_strict_mode() {
    std::fs::create_dir_all("/tmp/mydb/alter-combinations-online").unwrap();
    let dir = tempfile::tempdir_in("/tmp/mydb/alter-combinations-online").unwrap();
    let e = open_complete_memory_test_engine(dir.path());
    let mut session = SessionContext::default();
    session.connection_id = 39814;
    e.execute_with_session(&mut session, "SET sql_mode=''")
        .unwrap();
    for actions in [
        "ADD PRIMARY KEY(id), MODIFY id BIGINT, COMMENT='invalid'",
        "MODIFY id BIGINT, ADD PRIMARY KEY(id), RENAME TO renamed",
    ] {
        e.execute_with_session(&mut session, "CREATE TABLE t(id INT,v INT)")
            .unwrap();
        e.execute_with_session(&mut session, "INSERT INTO t VALUES(NULL,7)")
            .unwrap();
        assert_eq!(
            e.execute_with_session(&mut session, &format!("ALTER TABLE t {actions}, LOCK=NONE"))
                .unwrap_err()
                .code(),
            1138,
            "{actions}"
        );
        assert!(e.database().table("test.t").unwrap().primary_key.is_empty());
        assert_eq!(
            super::support::query_rows(&e, "SELECT id,v FROM t"),
            vec![vec![Value::Null, Value::Int(7)]]
        );
        e.execute_with_session(&mut session, "DROP TABLE t")
            .unwrap();
    }
}
