use super::*;

fn fixture() -> tempfile::TempDir {
    std::fs::create_dir_all("/tmp/mydb/alter-combinations-online").unwrap();
    let dir = tempfile::tempdir_in("/tmp/mydb/alter-combinations-online").unwrap();
    let e = open_strict_test_engine(dir.path());
    e.execute("CREATE TABLE t(id INT PRIMARY KEY,v VARCHAR(10)) PARTITION BY RANGE(id)(PARTITION p0 VALUES LESS THAN(10),PARTITION p1 VALUES LESS THAN MAXVALUE)").unwrap();
    e.execute("CREATE TABLE x(id INT PRIMARY KEY,v VARCHAR(10))")
        .unwrap();
    e.execute("INSERT INTO t VALUES(1,'7'),(11,'8')").unwrap();
    e.execute("INSERT INTO x VALUES(25,'bad')").unwrap();
    e.execute("ALTER TABLE t EXCHANGE PARTITION p0 WITH TABLE x WITHOUT VALIDATION")
        .unwrap();
    assert_eq!(
        super::support::query_rows(&e, "SELECT id FROM t PARTITION(p0)"),
        vec![vec![Value::Int(25)]]
    );
    dir
}

#[test]
fn compound_exchange_uses_physical_input_placement_after_without_validation() {
    let dir = fixture();
    let e = open_strict_test_engine(dir.path());
    e.execute("ALTER TABLE t EXCHANGE PARTITION p0 WITH TABLE x WITHOUT VALIDATION, COMMENT='returned', LOCK=NONE").unwrap();
    assert_eq!(
        super::support::query_rows(&e, "SELECT id FROM t ORDER BY id"),
        vec![vec![Value::Int(1)], vec![Value::Int(11)]]
    );
    assert_eq!(
        super::support::query_rows(&e, "SELECT id FROM x"),
        vec![vec![Value::Int(25)]]
    );
    drop(e);
    let e = open_strict_test_engine(dir.path());
    assert_eq!(
        super::support::query_rows(&e, "SELECT id FROM x"),
        vec![vec![Value::Int(25)]]
    );
}

#[test]
fn compound_drop_filters_actual_partition_before_converting_previously_unvalidated_rows() {
    let dir = fixture();
    let e = open_strict_test_engine(dir.path());
    e.execute("ALTER TABLE t DROP PARTITION p0, MODIFY v INT, ADD INDEX ix(v), LOCK=NONE")
        .unwrap();
    assert_eq!(
        super::support::query_rows(&e, "SELECT id,v FROM t FORCE INDEX(ix)"),
        vec![vec![Value::Int(11), Value::Int(8)]]
    );
    assert_eq!(
        super::support::query_rows(&e, "SELECT id,v FROM x"),
        vec![vec![Value::Int(1), Value::String("7".into())]]
    );
    drop(e);
    let e = open_strict_test_engine(dir.path());
    assert_eq!(
        super::support::query_rows(&e, "SELECT id FROM t"),
        vec![vec![Value::Int(11)]]
    );
}
