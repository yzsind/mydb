use super::*;

fn task_dir() -> tempfile::TempDir {
    std::fs::create_dir_all("/tmp/mydb/alter-combinations-online").unwrap();
    tempfile::tempdir_in("/tmp/mydb/alter-combinations-online").unwrap()
}

#[test]
fn compound_copy_adds_global_indexes_with_metadata_and_checks() {
    let dir = task_dir();
    let e = open_strict_test_engine(dir.path());
    e.execute("CREATE TABLE t(id INT PRIMARY KEY,a INT) PARTITION BY HASH(id) PARTITIONS 2")
        .unwrap();
    e.execute("INSERT INTO t VALUES(1,7),(2,8)").unwrap();
    e.execute("ALTER TABLE t MODIFY a BIGINT, ADD INDEX ga(a) GLOBAL, COMMENT='global combo', ADD CONSTRAINT positive CHECK(a>0), LOCK=NONE").unwrap();
    assert_eq!(
        super::support::query_rows(&e, "SELECT id FROM t FORCE INDEX(ga) WHERE a=7"),
        vec![vec![Value::Int(1)]]
    );
    let before = e.database().table("test.t").unwrap();
    let result = e.execute("ALTER TABLE t MODIFY a DECIMAL(20,0), COMMENT='failed', ADD CONSTRAINT bad CHECK(a<0), LOCK=NONE");
    assert_eq!(result.unwrap_err().code(), 3819);
    let after = e.database().table("test.t").unwrap();
    assert_eq!(before.id, after.id);
    assert_eq!(before.schema_version, after.schema_version);
    assert_eq!(before.active_generation, after.active_generation);
    drop(e);
    let e = open_strict_test_engine(dir.path());
    assert_eq!(
        e.database().table("test.t").unwrap().comment,
        "global combo"
    );
    assert_eq!(
        super::support::query_rows(&e, "SELECT id FROM t FORCE INDEX(ga) WHERE a=8"),
        vec![vec![Value::Int(2)]]
    );
}

#[test]
fn compound_copy_global_primary_key_and_table_options_publish_together() {
    let dir = task_dir();
    let e = open_strict_test_engine(dir.path());
    e.execute("CREATE TABLE t(id INT PRIMARY KEY,a INT) PARTITION BY HASH(id) PARTITIONS 2")
        .unwrap();
    e.execute("INSERT INTO t VALUES(1,7),(2,8)").unwrap();
    e.execute("ALTER TABLE t DROP PRIMARY KEY, ADD PRIMARY KEY(id) GLOBAL, COMMENT='global primary', LOCK=NONE").unwrap();
    let table = e.database().table("test.t").unwrap();
    assert!(table.indexes.iter().any(|i| i.primary && i.is_global()));
    assert_eq!(table.comment, "global primary");
    assert_eq!(
        e.execute("INSERT INTO t VALUES(1,9)").unwrap_err().code(),
        1062
    );
    assert_eq!(
        super::support::query_rows(&e, "SELECT a FROM t FORCE INDEX(PRIMARY) WHERE id=2"),
        vec![vec![Value::Int(8)]]
    );
}
