use super::*;

fn fixture() -> (tempfile::TempDir, StorageQueryEngine) {
    let root = std::path::Path::new("/tmp/mydb/audit-fixes/tests");
    std::fs::create_dir_all(root).unwrap();
    let dir = tempfile::tempdir_in(root).unwrap();
    let engine = open_test_engine(dir.path());
    (dir, engine)
}
fn durable_engine(path: &std::path::Path) -> StorageQueryEngine {
    let mut config = memory_test_storage_config();
    config.durability = crate::storage::DurabilityMode::Strict;
    StorageQueryEngine::open_with_storage_config_without_background_workers(path, config).unwrap()
}

fn run(e: &StorageQueryEngine, s: &mut SessionContext, sql: &str) {
    e.execute_with_session(s, sql)
        .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
}
fn rows(e: &StorageQueryEngine, s: &mut SessionContext, sql: &str) -> Vec<Vec<String>> {
    let result = e
        .execute_with_session(s, sql)
        .unwrap_or_else(|err| panic!("{sql}: {err:?}"))
        .materialize()
        .unwrap();
    let QueryResponse::ResultSet(result) = result else {
        panic!("{sql}")
    };
    result
        .rows
        .iter()
        .map(|row| row.iter().map(Value::to_display_string).collect())
        .collect()
}
fn user(name: &str) -> SessionContext {
    SessionContext {
        user: name.into(),
        login_user: name.into(),
        authenticated_as: AccountKey::new(name, "%"),
        connection_id: 60601,
        ..SessionContext::default()
    }
}

#[test]
fn pre_release_audit_dml_authorizes_order_subqueries_and_system_tables() {
    let (_dir, e) = fixture();
    let mut root = SessionContext::default();
    for sql in [
        "CREATE USER low",
        "CREATE TABLE a(id INT PRIMARY KEY,v VARCHAR(256))",
        "CREATE TABLE b(id INT)",
        "INSERT INTO a VALUES(1,'safe')",
        "INSERT INTO b VALUES(1)",
        "GRANT SELECT,UPDATE,DELETE ON test.a TO low",
        "GRANT SELECT ON test.b TO low",
    ] {
        run(&e, &mut root, sql);
    }
    let mut low = user("low");
    for sql in [
        "UPDATE a SET v=v ORDER BY (@leak := (SELECT authentication_string FROM mysql.user LIMIT 1))",
        "DELETE FROM a ORDER BY (@leak := (SELECT authentication_string FROM mysql.user LIMIT 1))",
        "UPDATE a JOIN b ON a.id=b.id SET a.v=(SELECT authentication_string FROM mysql.user LIMIT 1)",
        "DELETE a FROM a JOIN b ON a.id=b.id WHERE (SELECT COUNT(*) FROM mysql.user)>0",
    ] { assert_eq!(e.execute_with_session(&mut low,sql).unwrap_err().code(),1142,"{sql}"); }
    assert_eq!(rows(&e, &mut root, "SELECT v FROM a"), vec![vec!["safe"]]);
    assert_eq!(rows(&e, &mut low, "SELECT @leak"), vec![vec!["NULL"]]);
}

#[test]
fn pre_release_audit_exchange_requires_both_tables_and_preserves_rows() {
    let (_dir, e) = fixture();
    let mut root = SessionContext::default();
    for sql in [
        "CREATE DATABASE victim",
        "CREATE DATABASE app",
        "CREATE TABLE victim.secret(id INT)",
        "INSERT INTO victim.secret VALUES(7)",
        "CREATE TABLE app.p(id INT) PARTITION BY HASH(id) PARTITIONS 1",
        "CREATE USER low",
        "GRANT ALL ON app.* TO low",
    ] {
        run(&e, &mut root, sql);
    }
    let err = e
        .execute_with_session(
            &mut user("low"),
            "ALTER TABLE app.p EXCHANGE PARTITION p0 WITH TABLE victim.secret WITHOUT VALIDATION",
        )
        .unwrap_err();
    assert_eq!(err.code(), 1142);
    assert_eq!(
        rows(&e, &mut root, "SELECT * FROM victim.secret"),
        vec![vec!["7"]]
    );
    assert!(rows(&e, &mut root, "SELECT * FROM app.p").is_empty());
}

#[test]
fn pre_release_audit_alter_view_uses_current_definer_and_locking_view_retains_identity() {
    let (_dir, e) = fixture();
    let mut root = SessionContext::default();
    for sql in [
        "CREATE USER low",
        "CREATE TABLE t(id INT PRIMARY KEY)",
        "INSERT INTO t VALUES(1),(2)",
        "ALTER TABLE t ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY p ON t USING(id=1)",
        "CREATE VIEW v AS SELECT 1 AS x",
        "CREATE VIEW locked AS SELECT * FROM t",
        "GRANT CREATE VIEW,DROP,SELECT,UPDATE ON test.* TO low",
    ] {
        run(&e, &mut root, sql);
    }
    let mut low = user("low");
    assert_eq!(
        rows(&e, &mut low, "SELECT * FROM locked FOR UPDATE"),
        vec![vec!["1"], vec!["2"]]
    );
    run(&e, &mut low, "ALTER VIEW v AS SELECT * FROM t");
    assert_eq!(rows(&e, &mut low, "SELECT * FROM v"), vec![vec!["1"]]);
}

#[test]
fn pre_release_audit_rls_aliases_cannot_capture_correlations() {
    let (_dir, e) = fixture();
    let mut root = SessionContext::default();
    for sql in ["CREATE USER low", "CREATE TABLE orders(id INT,tenant_id INT)", "CREATE TABLE acl(tenant_id INT)",
        "INSERT INTO orders VALUES(1,1),(2,2)", "INSERT INTO acl VALUES(1)", "GRANT SELECT ON test.* TO low",
        "ALTER TABLE orders ENABLE ROW LEVEL SECURITY", "CREATE POLICY p ON orders USING(EXISTS(SELECT 1 FROM acl a WHERE a.tenant_id=orders.tenant_id))"] {run(&e,&mut root,sql);}
    for alias in ["orders", "a", "__mydb_rls_inner_1"] {
        assert_eq!(
            rows(
                &e,
                &mut user("low"),
                &format!("SELECT id FROM orders AS {alias} ORDER BY id")
            ),
            vec![vec!["1"]]
        );
    }
}

#[test]
fn pre_release_audit_hidden_rows_are_not_evaluated_by_odku_or_delete_order() {
    let (_dir, e) = fixture();
    let mut root = SessionContext::default();
    for sql in [
        "CREATE USER low",
        "CREATE TABLE t(id INT PRIMARY KEY,secret VARCHAR(20))",
        "INSERT INTO t VALUES(1,'hidden')",
        "GRANT SELECT,INSERT,UPDATE,DELETE ON test.t TO low",
        "ALTER TABLE t ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY ins ON t FOR INSERT WITH CHECK(TRUE)",
        "CREATE POLICY upd ON t FOR UPDATE USING(TRUE) WITH CHECK(TRUE)",
        "CREATE POLICY del ON t FOR DELETE USING(TRUE)",
        "CREATE POLICY sel ON t FOR SELECT USING(FALSE)",
    ] {
        run(&e, &mut root, sql);
    }
    let mut low = user("low");
    assert!(e
        .execute_with_session(
            &mut low,
            "INSERT INTO t VALUES(1,'probe') ON DUPLICATE KEY UPDATE secret=(@leak:=secret)"
        )
        .is_err());
    assert_eq!(rows(&e, &mut low, "SELECT @leak"), vec![vec!["NULL"]]);
    run(
        &e,
        &mut low,
        "DELETE FROM t ORDER BY (@leak:=secret) LIMIT 1",
    );
    assert_eq!(rows(&e, &mut low, "SELECT @leak"), vec![vec!["NULL"]]);
    assert_eq!(
        rows(&e, &mut root, "SELECT secret FROM t"),
        vec![vec!["hidden"]]
    );
}

#[test]
fn pre_release_audit_reset_restores_default_roles() {
    use crate::engine::api::QueryEngine;
    let (_dir, e) = fixture();
    let mut root = SessionContext::default();
    for sql in [
        "CREATE USER low",
        "CREATE ROLE admin",
        "GRANT ALL ON *.* TO admin",
        "GRANT admin TO low",
    ] {
        run(&e, &mut root, sql);
    }
    let mut low = user("low");
    run(&e, &mut low, "SET ROLE admin");
    let mut fresh = e.fresh_connection_context(&low).unwrap();
    assert_eq!(
        rows(&e, &mut fresh, "SELECT CURRENT_ROLE()"),
        vec![vec!["NONE"]]
    );
    assert!(e
        .execute_with_session(&mut fresh, "CREATE DATABASE leaked")
        .is_err());
    run(&e, &mut root, "SET DEFAULT ROLE admin TO low");
    let mut fresh = e.fresh_connection_context(&low).unwrap();
    assert_ne!(
        rows(&e, &mut fresh, "SELECT CURRENT_ROLE()"),
        vec![vec!["NONE"]]
    );
}

#[test]
fn pre_release_audit_lob_undo_does_not_restore_uncommitted_external_value() {
    let (_dir, e) = fixture();
    let mut a = SessionContext::default();
    let mut b = SessionContext::default();
    b.connection_id = 60602;
    for sql in ["CREATE TABLE t(id INT PRIMARY KEY,c1 TEXT,c2 TEXT,c3 TEXT,c4 TEXT,c5 TEXT)",
        "INSERT INTO t VALUES(1,REPEAT('a',3500),REPEAT('b',3500),REPEAT('c',3500),REPEAT('d',3500),'')", "BEGIN",
        "UPDATE t SET c5=REPEAT('z',3800) WHERE id=1", "UPDATE t SET c5='short' WHERE id=1"] {run(&e,&mut a,sql);}
    assert_eq!(
        rows(&e, &mut b, "SELECT LENGTH(c5) FROM t WHERE id=1"),
        vec![vec!["0"]]
    );
    run(&e, &mut a, "ROLLBACK");
    assert_eq!(
        rows(&e, &mut b, "SELECT LENGTH(c5) FROM t"),
        vec![vec!["0"]]
    );
}

#[test]
fn pre_release_audit_ignore_fk_error_preserves_parent_and_prior_transaction() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    for sql in [
        "CREATE TABLE p(id INT PRIMARY KEY)",
        "CREATE TABLE c(id INT,pid INT,FOREIGN KEY(pid) REFERENCES p(id))",
        "INSERT INTO p VALUES(1)",
        "INSERT INTO c VALUES(10,1)",
        "BEGIN",
        "INSERT INTO p VALUES(2)",
        "UPDATE IGNORE p SET id=99 WHERE id=1",
    ] {
        run(&e, &mut s, sql);
    }
    assert_eq!(
        rows(&e, &mut s, "SELECT id FROM p ORDER BY id"),
        vec![vec!["1"], vec!["2"]]
    );
    run(&e, &mut s, "COMMIT");
}

#[test]
fn pre_release_audit_partial_index_survives_copy_and_auto_increment_uses_full_domain() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    for sql in [
        "CREATE TABLE t(id INT PRIMARY KEY,a INT,b INT,c INT)",
        "CREATE UNIQUE INDEX uq ON t(a) WHERE b>0",
        "INSERT INTO t VALUES(1,100,1,10)",
        "ALTER TABLE t MODIFY c BIGINT",
    ] {
        run(&e, &mut s, sql);
    }
    assert_eq!(
        rows(
            &e,
            &mut s,
            "SELECT a FROM t FORCE INDEX(uq) WHERE a=100 AND b>0"
        ),
        vec![vec!["100"]]
    );
    assert_eq!(
        e.execute_with_session(&mut s, "INSERT INTO t VALUES(2,100,1,20)")
            .unwrap_err()
            .code(),
        1062
    );
    for sql in ["CREATE TABLE ai(id INT NOT NULL,active INT,KEY part(id) WHERE active=1,UNIQUE KEY full_id(id))", "INSERT INTO ai VALUES(1,1),(2,0),(3,0)", "ALTER TABLE ai MODIFY id INT NOT NULL AUTO_INCREMENT", "INSERT INTO ai(active) VALUES(0)"] {run(&e,&mut s,sql);}
    assert_eq!(rows(&e, &mut s, "SELECT MAX(id) FROM ai"), vec![vec!["4"]]);
}

#[test]
fn pre_release_audit_generated_dependencies_follow_logical_order() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    assert!(e
        .execute_with_session(
            &mut s,
            "CREATE TABLE cycle(g1 INT AS(g2+1),g2 INT AS(g1+1))"
        )
        .is_err());
    for sql in [
        "CREATE TABLE t(a INT,g2 INT AS(a+1) STORED)",
        "ALTER TABLE t ADD g1 INT AS(a*2) STORED FIRST",
        "ALTER TABLE t MODIFY g2 INT AS(g1+1) STORED",
        "INSERT INTO t(a) VALUES(5)",
        "UPDATE t SET a=20",
    ] {
        run(&e, &mut s, sql);
    }
    assert_eq!(
        rows(&e, &mut s, "SELECT a,g1,g2 FROM t"),
        vec![vec!["20", "40", "41"]]
    );
}

#[test]
fn pre_release_audit_shadowed_tables_do_not_supply_not_null_proofs() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    for sql in [
        "CREATE TABLE a(id INT NOT NULL)",
        "CREATE TABLE b(id INT NOT NULL)",
        "INSERT INTO a VALUES(1),(2)",
        "INSERT INTO b VALUES(1)",
        "CREATE TABLE dt(d DATE NOT NULL)",
    ] {
        run(&e, &mut s, sql);
    }
    assert!(rows(
        &e,
        &mut s,
        "WITH b AS(SELECT NULL AS id) SELECT a.id FROM a WHERE a.id NOT IN(SELECT id FROM b)"
    )
    .is_empty());
    assert!(rows(
        &e,
        &mut s,
        "WITH a AS(SELECT NULL AS id) SELECT a.id FROM a WHERE a.id NOT IN(SELECT id FROM b)"
    )
    .is_empty());
    for sql in [
        "WITH dt AS(SELECT CAST(NULL AS DATE) AS d) SELECT d FROM dt WHERE d IS NULL",
        "SELECT d FROM(SELECT CAST(NULL AS DATE) AS d) dt WHERE d IS NULL",
    ] {
        assert_eq!(rows(&e, &mut s, sql), vec![vec!["NULL"]]);
    }
}

#[test]
fn pre_release_audit_grouping_sets_preserve_empty_group_and_scalar_cardinality() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    for sql in [
        "CREATE TABLE a(id INT PRIMARY KEY)",
        "CREATE TABLE b(id INT)",
        "INSERT INTO a VALUES(1),(2)",
    ] {
        run(&e, &mut s, sql);
    }
    assert_eq!(rows(&e,&mut s,"SELECT a.id FROM a WHERE EXISTS(SELECT 1 FROM b WHERE b.id=a.id GROUP BY GROUPING SETS(())) ORDER BY a.id"),vec![vec!["1"],vec!["2"]]);
    assert!(rows(&e,&mut s,"SELECT a.id FROM a WHERE NOT EXISTS(SELECT 1 FROM b WHERE b.id=a.id GROUP BY GROUPING SETS(()))").is_empty());
    assert_eq!(rows(&e,&mut s,"SELECT a.id,(SELECT COUNT(*) FROM b WHERE b.id=a.id GROUP BY GROUPING SETS(())) FROM a ORDER BY a.id"),vec![vec!["1","0"],vec!["2","0"]]);
    assert_eq!(
        e.execute_with_session(
            &mut s,
            "SELECT (SELECT COUNT(*) FROM b WHERE b.id=a.id GROUP BY GROUPING SETS((),())) FROM a"
        )
        .unwrap_err()
        .code(),
        1242
    );
}

#[test]
fn pre_release_audit_having_aggregate_arguments_resolve_in_input_scope() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    for sql in [
        "CREATE TABLE t(a INT,b INT)",
        "INSERT INTO t VALUES(1,100),(2,100)",
    ] {
        run(&e, &mut s, sql);
    }
    assert_eq!(
        rows(
            &e,
            &mut s,
            "SELECT a AS b FROM t GROUP BY a HAVING SUM(b)>50 ORDER BY a"
        ),
        vec![vec!["1"], vec!["2"]]
    );
    assert_eq!(
        rows(
            &e,
            &mut s,
            "SELECT SUM(b) AS b FROM t GROUP BY a HAVING SUM(b)>50"
        ),
        vec![vec!["100"], vec!["100"]]
    );
    assert!(rows(
        &e,
        &mut s,
        "SELECT SUM(b) AS a FROM t GROUP BY a HAVING a>50"
    )
    .is_empty());
}

#[test]
fn pre_release_audit_prepared_delete_covers_numeric_string_comparison_domain() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    for sql in [
        "CREATE TABLE t(k VARCHAR(20) PRIMARY KEY)",
        "INSERT INTO t VALUES('01'),('1')",
        "PREPARE d FROM 'DELETE FROM t WHERE k=?'",
        "SET @p=1",
        "EXECUTE d USING @p",
    ] {
        run(&e, &mut s, sql);
    }
    assert!(rows(&e, &mut s, "SELECT * FROM t").is_empty());
}

#[test]
fn pre_release_audit_statistics_require_column_access_and_rls_bypass() {
    let (_dir, e) = fixture();
    let mut root = SessionContext::default();
    for sql in [
        "CREATE USER low",
        "CREATE TABLE t(id INT PRIMARY KEY,secret VARCHAR(32))",
        "INSERT INTO t VALUES(1,'hidden')",
        "GRANT SELECT(id) ON test.t TO low",
        "ANALYZE TABLE t",
    ] {
        run(&e, &mut root, sql);
    }
    let values=rows(&e,&mut user("low"),"SELECT COLUMN_NAME FROM information_schema.MYDB_ZONE_MAPS WHERE TABLE_SCHEMA='test' AND TABLE_NAME='t'");
    assert!(values.iter().all(|row| row[0] == "id"));
    for sql in [
        "GRANT SELECT ON test.t TO low",
        "ALTER TABLE t ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY p ON t USING(FALSE)",
        "ANALYZE TABLE t UPDATE HISTOGRAM ON secret",
    ] {
        run(&e, &mut root, sql);
    }
    let mut low = user("low");
    assert!(rows(
        &e,
        &mut low,
        "SELECT * FROM information_schema.COLUMN_STATISTICS WHERE TABLE_NAME='t'"
    )
    .is_empty());
    assert!(rows(
        &e,
        &mut low,
        "SELECT * FROM information_schema.MYDB_ZONE_MAPS WHERE TABLE_NAME='t'"
    )
    .is_empty());
}

#[test]
fn pre_release_audit_copy_rejects_primary_drop_and_incompatible_fk_domains() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    for sql in [
        "CREATE TABLE p(id INT PRIMARY KEY)",
        "CREATE TABLE c(pid INT,FOREIGN KEY(pid) REFERENCES p(id) ON DELETE SET NULL)",
        "INSERT INTO p VALUES(1)",
        "INSERT INTO c VALUES(1)",
    ] {
        run(&e, &mut s, sql);
    }
    assert!(e
        .execute_with_session(&mut s, "ALTER TABLE p DROP INDEX `PRIMARY`,ALGORITHM=COPY")
        .is_err());
    assert_eq!(
        e.execute_with_session(&mut s, "ALTER TABLE c ADD PRIMARY KEY(pid),ALGORITHM=COPY")
            .unwrap_err()
            .code(),
        1830
    );
    run(&e, &mut s, "DELETE FROM p");
    assert_eq!(rows(&e, &mut s, "SELECT * FROM c"), vec![vec!["NULL"]]);
    for sql in [
        "CREATE TABLE sp(k VARCHAR(10) PRIMARY KEY) COLLATE=utf8mb4_0900_ai_ci",
        "CREATE TABLE sc(k VARCHAR(10),FOREIGN KEY(k) REFERENCES sp(k)) COLLATE=utf8mb4_0900_ai_ci",
    ] {
        run(&e, &mut s, sql);
    }
    assert_eq!(
        e.execute_with_session(
            &mut s,
            "ALTER TABLE sp CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_bin"
        )
        .unwrap_err()
        .code(),
        3780
    );
}

#[test]
fn pre_release_audit_cold_constraints_are_visible_and_names_remain_unique() {
    std::fs::create_dir_all("/tmp/mydb/audit-fixes/tests").unwrap();
    let dir = tempfile::tempdir_in("/tmp/mydb/audit-fixes/tests").unwrap();
    let e = durable_engine(dir.path());
    let mut s = SessionContext::default();
    run(
        &e,
        &mut s,
        "CREATE TABLE cold(a INT,CONSTRAINT unique_check CHECK(a>0))",
    );
    e.shutdown().unwrap();
    drop(e);
    let e = durable_engine(dir.path());
    let mut s = SessionContext::default();
    assert_eq!(rows(&e,&mut s,"SELECT TABLE_NAME FROM information_schema.TABLE_CONSTRAINTS WHERE CONSTRAINT_NAME='unique_check'"),vec![vec!["cold"]]);
    e.shutdown().unwrap();
    drop(e);
    let e = durable_engine(dir.path());
    assert_eq!(
        e.execute_with_session(
            &mut s,
            "CREATE TABLE other(b INT,CONSTRAINT unique_check CHECK(b>0))"
        )
        .unwrap_err()
        .code(),
        3822
    );
}

#[test]
fn pre_release_audit_rename_like_rebind_columns_and_failed_default_is_atomic() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    for sql in [
        "CREATE TABLE t(a INT,g INT AS(t.a*2) STORED)",
        "CREATE TABLE copied LIKE t",
        "ALTER TABLE copied ADD b INT",
        "RENAME TABLE t TO renamed",
        "ALTER TABLE renamed ADD b INT",
        "INSERT INTO renamed(a) VALUES(5)",
    ] {
        run(&e, &mut s, sql);
    }
    assert_eq!(rows(&e, &mut s, "SELECT g FROM renamed"), vec![vec!["10"]]);
    for sql in [
        "ALTER TABLE renamed ALTER a SET DEFAULT(a+1)",
        "ALTER TABLE renamed ALTER b SET DEFAULT(no_such_column+1)",
    ] {
        assert!(e.execute_with_session(&mut s, sql).is_err(), "{sql}");
    }
    run(&e, &mut s, "INSERT INTO renamed(a) VALUES(6)");
    assert_eq!(
        rows(&e, &mut s, "SELECT g FROM renamed ORDER BY g"),
        vec![vec!["10"], vec!["12"]]
    );
}

#[test]
fn pre_release_audit_fk_expression_indexes_and_deferred_rename() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    for sql in ["CREATE TABLE p(id INT PRIMARY KEY)", "CREATE TABLE c(id INT,pid INT,k INT,KEY expr(pid,(k+1)),FOREIGN KEY(pid) REFERENCES p(id))", "INSERT INTO p VALUES(1)", "DELETE FROM p WHERE id=1", "SET FOREIGN_KEY_CHECKS=0", "CREATE TABLE deferred(id INT,pid INT,FOREIGN KEY(pid) REFERENCES absent(id))", "RENAME TABLE deferred TO deferred_new"] {run(&e,&mut s,sql);}
}

#[test]
fn pre_release_audit_partition_ignore_skips_only_unroutable_rows() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    for sql in ["CREATE TABLE p(k INT,v INT) PARTITION BY RANGE(k)(PARTITION p0 VALUES LESS THAN(10),PARTITION p1 VALUES LESS THAN(20))", "INSERT INTO p VALUES(5,1),(15,2)", "UPDATE IGNORE p SET k=k+10"] {run(&e,&mut s,sql);}
    assert_eq!(
        rows(&e, &mut s, "SELECT k,v FROM p ORDER BY v"),
        vec![vec!["15", "1"], vec!["15", "2"]]
    );
}

#[test]
fn pre_release_audit_exchange_rejects_incompatible_historical_defaults() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    for sql in [
        "CREATE TABLE p(id INT) PARTITION BY HASH(id) PARTITIONS 1",
        "CREATE TABLE t(id INT)",
        "INSERT INTO p VALUES(1)",
        "INSERT INTO t VALUES(2)",
        "ALTER TABLE p ADD x INT DEFAULT 100",
        "ALTER TABLE t ADD x INT DEFAULT 999",
    ] {
        run(&e, &mut s, sql);
    }
    assert_eq!(
        e.execute_with_session(
            &mut s,
            "ALTER TABLE p EXCHANGE PARTITION p0 WITH TABLE t WITHOUT VALIDATION"
        )
        .unwrap_err()
        .code(),
        1736
    );
    assert_eq!(rows(&e, &mut s, "SELECT * FROM p"), vec![vec!["1", "100"]]);
    assert_eq!(rows(&e, &mut s, "SELECT * FROM t"), vec![vec!["2", "999"]]);
}

#[test]
fn pre_release_audit_nontransitive_equalities_keep_all_join_conditions() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    for sql in [
        "CREATE TABLE a(s VARCHAR(10))",
        "CREATE TABLE b(d DECIMAL(10,0))",
        "CREATE TABLE c(s VARCHAR(10))",
        "INSERT INTO a VALUES('01')",
        "INSERT INTO b VALUES(1)",
        "INSERT INTO c VALUES('1')",
    ] {
        run(&e, &mut s, sql);
    }
    assert!(rows(
        &e,
        &mut s,
        "SELECT a.s,b.d,c.s FROM a JOIN b ON a.s=b.d JOIN c ON b.d=c.s AND a.s=c.s"
    )
    .is_empty());
}

#[test]
fn pre_release_audit_union_wildcards_do_not_supply_unexpanded_column_positions() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    for sql in [
        "CREATE TABLE a(c1 INT,c2 INT)",
        "CREATE TABLE b(c1 INT,c2 INT,c3 INT)",
        "CREATE TABLE d(c3 INT,flag INT)",
        "INSERT INTO b VALUES(1,999,5)",
        "INSERT INTO d VALUES(5,1)",
    ] {
        run(&e, &mut s, sql);
    }
    assert_eq!(rows(&e,&mut s,"SELECT u.c1,u.c2,u.x,d.c3 FROM(SELECT *,c1 AS x FROM a UNION ALL SELECT c1,c2,c3 FROM b) u JOIN d ON u.x=d.c3 WHERE d.flag=1"),vec![vec!["1","999","5","5"]]);
}

#[test]
fn pre_release_audit_comma_dml_preserves_right_join_precedence() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    for sql in [
        "CREATE TABLE a(id INT PRIMARY KEY,v INT)",
        "CREATE TABLE b(id INT)",
        "CREATE TABLE c(id INT)",
        "INSERT INTO a VALUES(1,10)",
        "INSERT INTO c VALUES(1)",
        "UPDATE a,b RIGHT JOIN c ON b.id=c.id SET a.v=99",
    ] {
        run(&e, &mut s, sql);
    }
    assert_eq!(rows(&e, &mut s, "SELECT v FROM a"), vec![vec!["99"]]);
    run(&e, &mut s, "DELETE a FROM a,b RIGHT JOIN c ON b.id=c.id");
    assert!(rows(&e, &mut s, "SELECT * FROM a").is_empty());
}

#[test]
fn pre_release_audit_tuple_join_dependencies_and_variable_side_effects() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    for sql in [
        "CREATE TABLE a(id INT,x INT)",
        "CREATE TABLE b(id INT,x INT)",
        "CREATE TABLE c(id INT,z INT)",
        "INSERT INTO a VALUES(1,10)",
        "INSERT INTO b VALUES(1,10)",
        "INSERT INTO c VALUES(1,20)",
    ] {
        run(&e, &mut s, sql);
    }
    for sql in ["SELECT a.id,b.id,c.id FROM a JOIN b ON a.id=b.id JOIN c ON b.id=c.id WHERE (a.id=b.id+1) OR (a.x,c.z)=(b.x,20)", "SELECT a.id,b.id,c.id FROM a LEFT JOIN b ON a.id=b.id JOIN c ON a.id=c.id AND (b.x,c.z)=(10,20)"] {assert_eq!(rows(&e,&mut s,sql),vec![vec!["1","1","1"]]);}
    for sql in [
        "CREATE TABLE uv(id INT PRIMARY KEY)",
        "INSERT INTO uv VALUES(1),(2),(3)",
        "SET @n=0",
    ] {
        run(&e, &mut s, sql);
    }
    assert_eq!(
        rows(
            &e,
            &mut s,
            "SELECT * FROM(SELECT id,(@n:=@n+1) AS rn FROM uv ORDER BY id) d WHERE d.id=3"
        ),
        vec![vec!["3", "3"]]
    );
}

#[test]
fn pre_release_audit_lazy_union_keeps_permutations_and_exact_sum() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    for sql in [
        "CREATE TABLE a(k INT,v BIGINT,d DECIMAL(20,2))",
        "CREATE TABLE b(k INT,v BIGINT,d DECIMAL(20,2))",
        "INSERT INTO a VALUES(1,5000000000000000001,50000000000000000.01)",
        "INSERT INTO b VALUES(1,5000000000000000001,50000000000000000.01)",
    ] {
        run(&e, &mut s, sql);
    }
    assert_eq!(rows(&e,&mut s,"WITH u AS(SELECT k,v,d FROM a UNION ALL SELECT k,v,d FROM b),agg AS(SELECT k,SUM(v) AS sv,SUM(d) AS sd FROM u GROUP BY k) SELECT x.k,x.sv,x.sd FROM agg x JOIN agg y ON x.k=y.k"),vec![vec!["1","10000000000000000002","100000000000000000.02"]]);
    assert_eq!(rows(&e,&mut s,"WITH u(x,y) AS(SELECT v,k FROM(SELECT k,v FROM a UNION ALL SELECT k,v FROM b) d),agg AS(SELECT x,SUM(y) AS s FROM u GROUP BY x) SELECT x.s FROM agg x JOIN agg y ON x.x=y.x"),vec![vec!["2"]]);
}

#[test]
fn pre_release_audit_setop_filters_before_coercion_and_unifies_temporals() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    for sql in [
        "CREATE TABLE d(d DATE)",
        "CREATE TABLE dt(d DATETIME)",
        "INSERT INTO d VALUES('2024-01-01')",
        "INSERT INTO dt VALUES('2024-01-01 00:00:00')",
    ] {
        run(&e, &mut s, sql);
    }
    assert_eq!(
        rows(
            &e,
            &mut s,
            "(SELECT d FROM d FOR UPDATE) UNION(SELECT d FROM dt FOR UPDATE)"
        )
        .len(),
        1
    );
    assert_eq!(rows(&e,&mut s,"(SELECT d FROM d ORDER BY ROW_NUMBER() OVER() LIMIT 10) INTERSECT(SELECT d FROM dt ORDER BY ROW_NUMBER() OVER() LIMIT 10)").len(),1);
    for sql in [
        "CREATE TABLE b1(id INT,s VARCHAR(20),k INT,lim INT)",
        "CREATE TABLE b2(id INT,b VARBINARY(20))",
        "CREATE TABLE d3(id INT,lim INT)",
        "INSERT INTO b1 VALUES(1,'ok',1,1)",
        "INSERT INTO b2 VALUES(1,0x6162),(2,0xFFFF)",
        "INSERT INTO d3 VALUES(1,1),(2,1)",
    ] {
        run(&e, &mut s, sql);
    }
    assert_eq!(rows(&e,&mut s,"SELECT id,s COLLATE utf8mb4_0900_ai_ci,k,lim FROM b1 UNION ALL SELECT * FROM b2 JOIN d3 ON b2.id=d3.id AND b2.id<=d3.lim").len(),2);
}

#[test]
fn pre_release_audit_aggregate_overflow_and_empty_windows() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    for sql in [
        "CREATE TABLE t(g INT,d DOUBLE)",
        "INSERT INTO t VALUES(1,1e308),(1,1e308)",
    ] {
        run(&e, &mut s, sql);
    }
    for sql in [
        "SELECT SUM(d) FROM t",
        "SELECT g,SUM(d),AVG(d),GROUP_CONCAT(g) FROM t GROUP BY g",
        "SELECT g,SUM(d) OVER(),AVG(d) OVER() FROM t",
        "SELECT g,SUM(d) FROM t GROUP BY g WITH ROLLUP",
    ] {
        let result = e
            .execute_with_session(&mut s, sql)
            .and_then(|response| response.materialize());
        assert_eq!(result.unwrap_err().code(), 1690, "{sql}");
    }
    for sql in [
        "SELECT SUM(g) FROM t LIMIT 0",
        "SELECT MAX(g) FROM t LIMIT 0",
        "SELECT SUM(g) FROM t LIMIT 1 OFFSET 1",
    ] {
        assert!(rows(&e, &mut s, sql).is_empty(), "{sql}");
    }
}

#[test]
fn pre_release_audit_insert_alias_and_subquery_collation() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    for sql in [
        "CREATE TABLE t(id INT PRIMARY KEY,v INT)",
        "INSERT INTO t VALUES(1,10)",
        "INSERT INTO t VALUES(1,20) AS new_row ON DUPLICATE KEY UPDATE v=v+new_row.v",
    ] {
        run(&e, &mut s, sql);
    }
    assert_eq!(rows(&e, &mut s, "SELECT v FROM t"), vec![vec!["30"]]);
    for sql in [
        "CREATE TABLE bin(s VARCHAR(10) COLLATE utf8mb4_bin)",
        "CREATE TABLE ci(id INT,s VARCHAR(10) COLLATE utf8mb4_0900_ai_ci)",
        "INSERT INTO bin VALUES('a')",
        "INSERT INTO ci VALUES(1,'A'),(2,'a')",
    ] {
        run(&e, &mut s, sql);
    }
    assert_eq!(
        rows(
            &e,
            &mut s,
            "SELECT id,s IN(SELECT s COLLATE utf8mb4_bin FROM bin) FROM ci ORDER BY id"
        ),
        vec![vec!["1", "0"], vec!["2", "1"]]
    );
}

#[test]
fn pre_release_audit_decimal_temporal_and_xml_boundaries() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    assert_eq!(
        rows(
            &e,
            &mut s,
            "SELECT FROM_DAYS(CAST(0 AS DECIMAL(30,30))/CAST(1 AS DECIMAL(30,30)))"
        ),
        vec![vec!["0000-00-00"]]
    );
    for sql in [
        "CREATE TABLE t(s VARCHAR(30))",
        "INSERT INTO t VALUES('12345678901234567890')",
    ] {
        run(&e, &mut s, sql);
    }
    assert_eq!(
        rows(&e, &mut s, "SELECT CAST(s AS DECIMAL(50,20)) FROM t"),
        vec![vec!["12345678901234567890.00000000000000000000"]]
    );
    assert_eq!(rows(&e,&mut s,"SELECT DATE_ADD('2020-01-10',INTERVAL CAST(18446744073709551615 AS UNSIGNED) DAY),DATE_ADD('9999-12-31 23:59:59',INTERVAL 1.5 SECOND)"),vec![vec!["NULL","NULL"]]);
    assert_eq!(rows(&e,&mut s,"SELECT DATE_ADD('2020-01-01 00:00:00',INTERVAL CAST('1.5000000000000000000' AS DECIMAL(25,19)) SECOND)"),vec![vec!["2020-01-01 00:00:01.500000"]]);
    assert_eq!(rows(&e,&mut s,"SELECT EXTRACTVALUE('<a/>',\"concat('a','b','c')\"),UPDATEXML('<a>x</a  >','/a','<b/>')"),vec![vec!["abc","<b/>"]]);
    assert!(e
        .execute_with_session(
            &mut s,
            "SELECT EXTRACTVALUE('<a><b>1</b></a>','/a/following-sibling::b')"
        )
        .is_err());
}

#[test]
fn pre_release_audit_gis_numeric_boundaries_and_long_ai_comments() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    assert_eq!(rows(&e,&mut s,"SELECT ST_NumGeometries(ST_LineInterpolatePoints(ST_GeomFromText('LINESTRING(0 0,3 0)'),0.1))"),vec![vec!["10"]]);
    run(
        &e,
        &mut s,
        "SELECT ST_LineInterpolatePoints(ST_GeomFromText('LINESTRING(0 0,0 0)'),0.5)",
    );
    let values=rows(&e,&mut s,"SELECT ST_Distance(ST_GeomFromText('POINT(0 0)'),ST_GeomFromText('LINESTRING(1e200 0,2e200 0)'))");
    assert_eq!(values[0][0].parse::<f64>().unwrap(), 1e200);
    assert!(e.execute_with_session(&mut s,"SELECT ST_MakeEnvelope(ST_GeomFromText('POINT(0 0)',4326),ST_GeomFromText('POINT(1 1)',4326))").is_err());
    run(
        &e,
        &mut s,
        &format!("SHOW /* {} */ AI CONNECTIONS", "a".repeat(200)),
    );
}

#[test]
fn pre_release_audit_unsupported_parser_modifiers_are_explicit_errors() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    run(&e, &mut s, "CREATE TABLE t(a INT)");
    for sql in [
        "SELECT CEIL(1.5 TO YEAR)",
        "SELECT FLOOR(1.9 TO MONTH)",
        "SELECT * FROM t AS x(renamed)",
        "SELECT * FROM JSON_TABLE('[1]','$[*]' COLUMNS(v INT PATH '$')) AS jt(renamed)",
        "EXPLAIN VERBOSE SELECT 1",
        "DROP INDEX IF EXISTS missing ON t",
    ] {
        assert!(e.execute_with_session(&mut s, sql).is_err(), "{sql}");
    }
}

#[test]
fn pre_release_audit_ngram_prefix_preserves_collation_weight_boundaries() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    for sql in ["CREATE TABLE t(id INT PRIMARY KEY,body TEXT COLLATE utf8mb4_general_ci,FULLTEXT KEY ft(body) WITH PARSER ngram)", "INSERT INTO t VALUES(1,'一个'),(2,'一天'),(3,'一年'),(4,'一起')"] {run(&e,&mut s,sql);}
    assert_eq!(
        rows(
            &e,
            &mut s,
            "SELECT id FROM t WHERE MATCH(body) AGAINST('一*' IN BOOLEAN MODE) ORDER BY id"
        ),
        vec![vec!["1"], vec!["2"], vec!["3"], vec!["4"]]
    );
}

#[test]
fn pre_release_audit_temporary_spatial_drop_removes_index_sidecar() {
    fn spatial_files(path: &std::path::Path) -> usize {
        std::fs::read_dir(path)
            .unwrap()
            .map(|entry| {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    spatial_files(&path)
                } else {
                    usize::from(path.extension().is_some_and(|ext| ext == "rtree"))
                }
            })
            .sum()
    }
    std::fs::create_dir_all("/tmp/mydb/audit-fixes/tests").unwrap();
    let dir = tempfile::tempdir_in("/tmp/mydb/audit-fixes/tests").unwrap();
    let e = durable_engine(dir.path());
    let mut s = SessionContext::default();
    for sql in [
        "CREATE TEMPORARY TABLE t(id INT PRIMARY KEY,g GEOMETRY NOT NULL,SPATIAL KEY sp(g))",
        "INSERT INTO t VALUES(1,ST_GeomFromText('POINT(1 2)'))",
    ] {
        run(&e, &mut s, sql);
    }
    assert!(spatial_files(dir.path()) > 0);
    run(&e, &mut s, "DROP TEMPORARY TABLE t");
    assert_eq!(spatial_files(dir.path()), 0);
}

#[test]
fn pre_release_audit_trigger_commit_control_is_rejected_and_view_dml_stays_atomic() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    run(&e, &mut s, "CREATE TABLE t(id INT PRIMARY KEY,v INT)");
    assert_eq!(
        e.execute_with_session(
            &mut s,
            "CREATE TRIGGER bad BEFORE INSERT ON t FOR EACH ROW SET SESSION autocommit=(1)"
        )
        .unwrap_err()
        .code(),
        1422
    );
    for sql in [
        "CREATE VIEW v AS SELECT id,v FROM t",
        "CREATE FUNCTION f() RETURNS INT DETERMINISTIC RETURN 1",
        "CREATE TRIGGER good BEFORE INSERT ON t FOR EACH ROW SET @x=f()",
    ] {
        run(&e, &mut s, sql);
    }
    assert_eq!(
        e.execute_with_session(&mut s, "INSERT INTO v VALUES(1,10),(1,20)")
            .unwrap_err()
            .code(),
        1062
    );
    assert!(rows(&e, &mut s, "SELECT * FROM t").is_empty());
}

#[test]
fn pre_release_audit_ignore_cannot_swallow_trigger_conditions() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    for sql in [
        "CREATE TABLE t(id INT PRIMARY KEY,v INT)",
        "CREATE TABLE audit(k INT PRIMARY KEY)",
        "INSERT INTO t VALUES(1,10)",
        "INSERT INTO audit VALUES(99)",
        "CREATE TRIGGER tr AFTER UPDATE ON t FOR EACH ROW INSERT INTO audit VALUES(99)",
    ] {
        run(&e, &mut s, sql);
    }
    assert_eq!(
        e.execute_with_session(
            &mut s,
            "INSERT IGNORE INTO t VALUES(1,20) ON DUPLICATE KEY UPDATE v=20"
        )
        .unwrap_err()
        .code(),
        1062
    );
    assert_eq!(rows(&e, &mut s, "SELECT * FROM t"), vec![vec!["1", "10"]]);
}

#[test]
fn pre_release_audit_case_and_nullif_keep_comparison_domains() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    assert_eq!(rows(&e,&mut s,"SELECT CASE 'a' COLLATE utf8mb4_bin WHEN 'A' THEN 'eq' ELSE 'neq' END,NULLIF('a' COLLATE utf8mb4_bin,'A')"),vec![vec!["neq","a"]]);
    for sql in ["PREPARE st FROM 'SELECT NULLIF(?,1.0)'", "SET @x=1"] {
        run(&e, &mut s, sql);
    }
    assert_eq!(rows(&e, &mut s, "EXECUTE st USING @x"), vec![vec!["NULL"]]);
}

#[test]
fn pre_release_audit_stored_execute_keeps_prepared_numeric_context() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    for sql in [
        "SET div_precision_increment=4",
        "PREPARE st FROM 'SELECT 2/9'",
        "SET div_precision_increment=8",
        "CREATE PROCEDURE p() EXECUTE st",
    ] {
        run(&e, &mut s, sql);
    }
    let expected = rows(&e, &mut s, "EXECUTE st");
    assert_eq!(expected, vec![vec!["0.2222"]]);
    let result = e
        .execute_with_session(&mut s, "CALL p()")
        .unwrap()
        .materialize()
        .unwrap();
    let results = match result {
        QueryResponse::MultiResult(results) => results,
        other => vec![other],
    };
    let result = results
        .into_iter()
        .find_map(|r| {
            if let QueryResponse::ResultSet(r) = r {
                Some(r)
            } else {
                None
            }
        })
        .unwrap();
    assert_eq!(result.rows[0][0].to_display_string(), "0.2222");
}

#[test]
fn pre_release_audit_explain_cte_dml_requires_write_permission() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    for sql in [
        "CREATE USER low",
        "CREATE TABLE t(id INT)",
        "GRANT SELECT ON test.t TO low",
    ] {
        run(&e, &mut s, sql);
    }
    assert_eq!(
        e.execute_with_session(
            &mut user("low"),
            "EXPLAIN WITH c AS(SELECT 1) UPDATE t SET id=2"
        )
        .unwrap_err()
        .code(),
        1142
    );
}

#[test]
fn pre_release_audit_temporal_prefix_upper_bounds_include_retired_suffixes() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    for sql in [
        "CREATE TABLE t(id INT PRIMARY KEY,a INT NOT NULL,b INT NOT NULL,KEY ab(a,b))",
        "INSERT INTO t VALUES(1,10,5),(2,8,3)",
    ] {
        run(&e, &mut s, sql);
    }
    let timestamp = rows(&e, &mut s, "SELECT NOW(6)")[0][0].clone();
    run(&e, &mut s, "DELETE FROM t WHERE id=1");
    for hint in ["FORCE INDEX(ab)", "IGNORE INDEX(ab)", ""] {
        assert_eq!(rows(&e,&mut s,&format!("SELECT id FROM t FOR SYSTEM_TIME AS OF '{timestamp}' {hint} WHERE a<=10 ORDER BY id")),vec![vec!["1"],vec!["2"]],"{hint}");
    }
}

#[test]
fn pre_release_audit_trace_and_fulltext_diagnostics_cannot_reveal_hidden_values() {
    let (_dir, e) = fixture();
    let mut root = SessionContext::default();
    for sql in [
        "CREATE USER low",
        "CREATE TABLE t(id INT,body TEXT,FULLTEXT KEY ft(body))",
        "INSERT INTO t VALUES(1,'secret material')",
        "ALTER TABLE t ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY p ON t USING(FALSE)",
        "GRANT SELECT ON test.t TO low",
        "GRANT PROCESS ON *.* TO low",
        "SET GLOBAL innodb_ft_aux_table='test/t'",
    ] {
        run(&e, &mut root, sql);
    }
    let mut low = user("low");
    run(&e, &mut low, "SET optimizer_trace='enabled=on'");
    assert!(rows(&e, &mut low, "SELECT * FROM t").is_empty());
    let trace = rows(
        &e,
        &mut low,
        "SELECT TRACE FROM information_schema.OPTIMIZER_TRACE",
    );
    assert!(!trace.is_empty());
    assert!(trace[0][0].contains("redacted"));
    assert!(!trace[0][0].contains("\"cost\""));
    assert!(rows(
        &e,
        &mut low,
        "SELECT * FROM information_schema.INNODB_FT_INDEX_TABLE"
    )
    .is_empty());
    run(&e, &mut root, "REVOKE SELECT ON test.t FROM low");
    run(&e, &mut root, "ALTER TABLE t DISABLE ROW LEVEL SECURITY");
    assert!(rows(
        &e,
        &mut low,
        "SELECT * FROM information_schema.INNODB_FT_INDEX_TABLE"
    )
    .is_empty());
}

#[test]
fn pre_release_audit_lazy_union_predicates_preserve_alias_and_subquery_scopes() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    for sql in [
        "CREATE TABLE a(k INT,b INT,v INT)",
        "CREATE TABLE b(k INT,d INT,v INT)",
        "CREATE TABLE f(x INT)",
        "INSERT INTO a VALUES(1,10,999),(2,10,10)",
        "INSERT INTO b VALUES(1,10,888)",
        "INSERT INTO f VALUES(10)",
    ] {
        run(&e, &mut s, sql);
    }
    for predicate in [
        "v IN(SELECT x FROM f)",
        "(v,k) IN((10,1),(10,2))",
        "v=ANY(SELECT x FROM f)",
    ] {
        let sql=format!("WITH u AS(SELECT k,b AS v FROM a UNION ALL SELECT k,d AS v FROM b),agg AS(SELECT k,SUM(v) AS s FROM u WHERE {predicate} GROUP BY k) SELECT x.k,x.s FROM agg x JOIN agg y ON x.k=y.k ORDER BY x.k");
        assert_eq!(
            rows(&e, &mut s, &sql),
            vec![vec!["1", "20"], vec!["2", "10"]],
            "{predicate}"
        );
    }
}

#[test]
fn pre_release_audit_trigger_event_detection_covers_non_insert_actions() {
    for (trigger, statement, expected) in [
        (
            "BEFORE UPDATE",
            "INSERT INTO t VALUES(1,20),(2,30) ON DUPLICATE KEY UPDATE v=VALUES(v)",
            vec![vec!["1", "20"], vec!["2", "30"]],
        ),
        (
            "BEFORE DELETE",
            "REPLACE INTO t VALUES(1,20),(2,30)",
            vec![vec!["1", "20"], vec!["2", "30"]],
        ),
        (
            "BEFORE UPDATE",
            "WITH c AS(SELECT 1) UPDATE t SET v=v+1",
            vec![vec!["1", "11"], vec!["2", "21"]],
        ),
        (
            "BEFORE UPDATE",
            "UPDATE probe JOIN t ON probe.id=t.id SET v=v+1",
            vec![vec!["1", "11"], vec!["2", "21"]],
        ),
    ] {
        let (_dir, e) = fixture();
        let mut s = SessionContext::default();
        for sql in [
            "CREATE TABLE t(id INT PRIMARY KEY,v INT)",
            "INSERT INTO t VALUES(1,10),(2,20)",
            "CREATE FUNCTION f() RETURNS INT DETERMINISTIC RETURN 1",
            "CREATE TABLE probe(id INT PRIMARY KEY)",
            "INSERT INTO probe VALUES(1),(2)",
        ] {
            run(&e, &mut s, sql);
        }
        run(
            &e,
            &mut s,
            &format!("CREATE TRIGGER tr {trigger} ON t FOR EACH ROW SET @called=f()"),
        );
        run(&e, &mut s, statement);
        assert_eq!(
            rows(&e, &mut s, "SELECT * FROM t ORDER BY id"),
            expected,
            "{statement}"
        );
    }
}

#[test]
fn pre_release_audit_unsigned_temporal_columns_match_scalar_evaluation() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    run(&e, &mut s, "CREATE TABLE ext(n DECIMAL(5,1))");
    run(&e, &mut s, "INSERT INTO ext VALUES(2.6)");
    assert_eq!(
        rows(
            &e,
            &mut s,
            "SELECT REPEAT('a',n),SPACE(n),LPAD('a',n,'x') FROM ext"
        ),
        vec![vec!["aaa", "   ", "xxa"]]
    );
    run(&e, &mut s, "CREATE TABLE t(u BIGINT UNSIGNED)");
    run(&e, &mut s, "INSERT INTO t VALUES(18446744073709551615)");
    for mode in [vec::config::VecMode::Off, vec::config::VecMode::On] {
        let _mode = vec::config::enter_mode(mode);
        assert_eq!(
            rows(&e, &mut s, "SELECT SPACE(u) FROM t"),
            vec![vec!["NULL"]]
        );
        assert_eq!(
            rows(&e, &mut s, "SELECT MAKETIME(u,0,0) FROM t"),
            vec![vec!["838:59:59"]]
        );
        assert_eq!(
            rows(&e, &mut s, "SELECT PERIOD_ADD(202001,u) FROM t"),
            vec![vec!["201912"]]
        );
    }
}

#[test]
fn pre_release_audit_dml_subqueries_generated_default_and_returning_precedence() {
    let (_dir, e) = fixture();
    let mut s = SessionContext::default();
    for sql in [
        "CREATE TABLE a(id INT PRIMARY KEY,x INT,g INT AS(x*2) STORED)",
        "CREATE TABLE b(id INT PRIMARY KEY,y INT)",
        "INSERT INTO a(id,x) VALUES(1,5),(2,6)",
        "INSERT INTO b VALUES(1,10),(2,20)",
        "UPDATE a JOIN b ON a.id=b.id AND (SELECT 1)=1 SET a.x=b.y,a.g=DEFAULT",
    ] {
        run(&e, &mut s, sql);
    }
    assert_eq!(
        rows(&e, &mut s, "SELECT g FROM a ORDER BY id"),
        vec![vec!["20"], vec!["40"]]
    );
    run(
        &e,
        &mut s,
        "DELETE a FROM a JOIN b ON a.id=b.id AND (SELECT 1)=1 WHERE a.id IN(SELECT 1)",
    );
    assert_eq!(rows(&e, &mut s, "SELECT id FROM a"), vec![vec!["2"]]);
    run(&e, &mut s, "DELETE FROM a ORDER BY (SELECT 1) LIMIT 1");
    assert!(rows(&e, &mut s, "SELECT * FROM a").is_empty());
    run(&e, &mut s, "CREATE TABLE t(t INT,b INT)");
    assert_eq!(
        rows(&e, &mut s, "INSERT INTO t VALUES(1,2) RETURNING t"),
        vec![vec!["1"]]
    );
    assert_eq!(
        rows(&e, &mut s, "SELECT HEX(BIT_OR(0x010203040506070809))"),
        vec![vec!["0"]]
    );
    assert!(rows(&e, &mut s, "SHOW WARNINGS")
        .iter()
        .any(|row| row[1] == "1292"));
    assert_eq!(
        rows(
            &e,
            &mut s,
            "SELECT HEX(BIT_OR(CAST(0x010203040506070809 AS BINARY)))"
        ),
        vec![vec!["010203040506070809"]]
    );
}
