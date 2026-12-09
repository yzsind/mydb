use super::*;

fn task_dir() -> tempfile::TempDir {
    std::fs::create_dir_all("/tmp/mydb/alter-combinations-online").unwrap();
    tempfile::tempdir_in("/tmp/mydb/alter-combinations-online").unwrap()
}

#[test]
fn compound_exchange_global_primary_key_advances_auto_from_incoming_rows() {
    let dir = task_dir();
    let e = open_strict_test_engine(dir.path());
    e.execute("CREATE TABLE t(id INT AUTO_INCREMENT,v INT,PRIMARY KEY(id) GLOBAL) PARTITION BY RANGE(id)(PARTITION p0 VALUES LESS THAN(1000),PARTITION p1 VALUES LESS THAN MAXVALUE)").unwrap();
    e.execute("CREATE TABLE x(id INT AUTO_INCREMENT PRIMARY KEY,v INT)")
        .unwrap();
    e.execute("INSERT INTO t VALUES(1,7),(1001,8)").unwrap();
    e.execute("INSERT INTO x VALUES(1500,9)").unwrap();
    e.execute("ALTER TABLE t EXCHANGE PARTITION p1 WITH TABLE x, ADD INDEX ix(v) GLOBAL, COMMENT='global', LOCK=NONE").unwrap();
    e.execute("INSERT INTO t(v) VALUES(10)").unwrap();
    assert_eq!(
        super::support::query_rows(&e, "SELECT id FROM t FORCE INDEX(ix) WHERE v=10"),
        vec![vec![Value::Int(1501)]]
    );
    assert_eq!(
        e.execute("INSERT INTO t VALUES(1,11)").unwrap_err().code(),
        1062
    );
    assert_eq!(
        super::support::query_rows(&e, "SELECT id FROM x"),
        vec![vec![Value::Int(1001)]]
    );
    drop(e);
    let e = open_strict_test_engine(dir.path());
    e.execute("INSERT INTO t(v) VALUES(12)").unwrap();
    assert_eq!(
        super::support::query_rows(&e, "SELECT id FROM t FORCE INDEX(ix) WHERE v=12"),
        vec![vec![Value::Int(1502)]]
    );
}

#[test]
fn compound_exchange_rebuilds_fulltext_corpora_for_both_outputs() {
    let dir = task_dir();
    let e = open_strict_test_engine(dir.path());
    e.execute("CREATE TABLE t(id INT PRIMARY KEY,body TEXT,FULLTEXT KEY ft(body)) PARTITION BY RANGE(id)(PARTITION p0 VALUES LESS THAN(10),PARTITION p1 VALUES LESS THAN MAXVALUE)").unwrap();
    e.execute("CREATE TABLE x(id INT PRIMARY KEY,body TEXT,FULLTEXT KEY ft(body))")
        .unwrap();
    e.execute("INSERT INTO t VALUES(1,'banana'),(11,'apple')")
        .unwrap();
    e.execute("INSERT INTO x VALUES(2,'orange')").unwrap();
    e.execute("ALTER TABLE t EXCHANGE PARTITION p0 WITH TABLE x, ADD COLUMN a INT DEFAULT 7, COMMENT='fulltext', LOCK=NONE").unwrap();
    for (table, term, id) in [("t", "orange", 2), ("x", "banana", 1)] {
        assert_eq!(
            super::support::query_rows(
                &e,
                &format!(
                    "SELECT id FROM {table} WHERE MATCH(body) AGAINST('{term}' IN BOOLEAN MODE)"
                )
            ),
            vec![vec![Value::Int(id)]]
        );
    }
    drop(e);
    let e = open_strict_test_engine(dir.path());
    assert_eq!(
        super::support::query_rows(
            &e,
            "SELECT id FROM t WHERE MATCH(body) AGAINST('orange' IN BOOLEAN MODE)"
        ),
        vec![vec![Value::Int(2)]]
    );
}

#[test]
fn compound_exchange_rebuilds_vector_registries_for_both_outputs() {
    let dir = task_dir();
    let e = open_strict_test_engine(dir.path());
    e.execute("CREATE TABLE t(id INT PRIMARY KEY,emb VECTOR(2) NOT NULL) PARTITION BY RANGE(id)(PARTITION p0 VALUES LESS THAN(10),PARTITION p1 VALUES LESS THAN MAXVALUE)").unwrap();
    e.execute("CREATE TABLE x(id INT PRIMARY KEY,emb VECTOR(2) NOT NULL)")
        .unwrap();
    e.execute("CREATE INDEX vx ON t(emb) USING HNSW").unwrap();
    e.execute("CREATE INDEX vx ON x(emb) USING HNSW").unwrap();
    e.execute("INSERT INTO t VALUES(1,STRING_TO_VECTOR('[1,0]')),(11,STRING_TO_VECTOR('[0,1]'))")
        .unwrap();
    e.execute("INSERT INTO x VALUES(2,STRING_TO_VECTOR('[2,0]'))")
        .unwrap();
    e.execute("ALTER TABLE t EXCHANGE PARTITION p0 WITH TABLE x, ADD COLUMN a INT DEFAULT 7, COMMENT='vectors', LOCK=NONE").unwrap();
    for table in ["t", "x"] {
        e.execute(&format!("CHECK TABLE {table}")).unwrap();
    }
    assert_eq!(
        super::support::query_rows(
            &e,
            "SELECT id FROM t ORDER BY DISTANCE(emb,STRING_TO_VECTOR('[2,0]'),'L2') LIMIT 1"
        ),
        vec![vec![Value::Int(2)]]
    );
    assert_eq!(
        super::support::query_rows(
            &e,
            "SELECT id FROM x ORDER BY DISTANCE(emb,STRING_TO_VECTOR('[1,0]'),'L2') LIMIT 1"
        ),
        vec![vec![Value::Int(1)]]
    );
    drop(e);
    let e = open_strict_test_engine(dir.path());
    assert_eq!(
        super::support::query_rows(
            &e,
            "SELECT id FROM t ORDER BY DISTANCE(emb,STRING_TO_VECTOR('[2,0]'),'L2') LIMIT 1"
        ),
        vec![vec![Value::Int(2)]]
    );
}
