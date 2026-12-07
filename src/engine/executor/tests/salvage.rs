use super::*;
use std::io::{Read, Seek, SeekFrom, Write};

fn config() -> StorageConfig {
    let mut config = memory_test_storage_config();
    config.durability = crate::storage::DurabilityMode::Relaxed;
    config
}

#[test]
fn salvage_session_skips_whole_heap_page_without_changing_default_reads_or_disk() {
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let (path, page, expected) = {
        let engine = StorageQueryEngine::open_with_storage_config_without_background_workers(
            dir.path(),
            config(),
        )
        .unwrap();
        engine
            .execute("SET GLOBAL mydb_lob_inline_max=16384")
            .unwrap();
        engine
            .execute("CREATE TABLE rescue(id INT PRIMARY KEY, body VARCHAR(12000), n INT NULL)")
            .unwrap();
        for id in 1..=8 {
            engine
                .execute(&format!(
                    "INSERT INTO rescue VALUES({id}, '{}', NULL)",
                    "x".repeat(9000)
                ))
                .unwrap();
        }
        let table = engine.db.table("test.rescue").unwrap();
        let rows = engine
            .db
            .scan_rows(
                "test.rescue",
                engine
                    .db
                    .read_only_statement_view(crate::storage::IsolationLevel::ReadCommitted, None),
            )
            .unwrap();
        let page = rows[rows.len() / 2].row_id.page_id;
        let expected: Vec<_> = rows
            .iter()
            .filter(|row| row.row_id.page_id != page)
            .map(|row| vec![row.values[0].clone(), row.values[2].clone()])
            .collect();
        assert!(!expected.is_empty() && expected.len() < rows.len());
        engine.db.checkpoint().unwrap();
        (
            crate::storage::naming::table_object_generation_path(
                dir.path(),
                table.id,
                table.active_generation.max(1),
                "heap",
            ),
            page,
            expected,
        )
    };
    {
        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        file.seek(SeekFrom::Start(u64::from(page) * 16384 + 1000))
            .unwrap();
        let mut byte = [0];
        file.read_exact(&mut byte).unwrap();
        byte[0] ^= 0x80;
        file.seek(SeekFrom::Current(-1)).unwrap();
        file.write_all(&byte).unwrap();
        file.sync_data().unwrap();
    }
    let before = std::fs::read(&path).unwrap();
    let engine = StorageQueryEngine::open_with_storage_config_without_background_workers(
        dir.path(),
        config(),
    )
    .unwrap();
    let mut normal = SessionContext::default();
    assert!(engine
        .execute_with_session(&mut normal, "SELECT id,n FROM rescue")
        .is_err());
    let mut salvage = SessionContext::default();
    engine
        .execute_with_session(&mut salvage, "SET SESSION mydb_skip_corrupt_pages=ON")
        .unwrap();
    let QueryResponse::ResultSet(result) = engine
        .execute_with_session(&mut salvage, "SELECT id,n FROM rescue")
        .unwrap()
    else {
        panic!("result");
    };
    assert_eq!(result.rows, expected);
    assert!(salvage
        .warnings
        .iter()
        .any(|w| w.message().contains(&format!("page_id={page}"))));
    assert!(salvage
        .warnings
        .iter()
        .any(|w| w.message().contains("skipped_pages=1")));
    let QueryResponse::ResultSet(result) = engine
        .execute_with_session(&mut salvage, "SELECT id,n FROM rescue LIMIT 2 OFFSET 1")
        .unwrap()
    else {
        panic!("result");
    };
    assert_eq!(result.rows, expected[1..3]);
    assert!(engine
        .execute_with_session(&mut normal, "SELECT id,n FROM rescue")
        .is_err());
    engine
        .execute_with_session(&mut salvage, "SET SESSION mydb_skip_corrupt_pages=OFF")
        .unwrap();
    assert!(engine
        .execute_with_session(&mut salvage, "SELECT id,n FROM rescue")
        .is_err());
    assert_eq!(std::fs::read(&path).unwrap(), before);
}

#[test]
fn salvage_rejects_writes_complex_queries_and_global_or_persistent_setting() {
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();
    engine
        .execute_with_session(&mut session, "CREATE TABLE t(id INT PRIMARY KEY, n INT)")
        .unwrap();
    engine
        .execute_with_session(&mut session, "INSERT INTO t VALUES(1,NULL),(2,20)")
        .unwrap();
    for sql in [
        "SET GLOBAL mydb_skip_corrupt_pages=ON",
        "SET PERSIST mydb_skip_corrupt_pages=ON",
    ] {
        assert!(
            engine.execute_with_session(&mut session, sql).is_err(),
            "{sql}"
        );
    }
    engine
        .execute_with_session(&mut session, "SET SESSION mydb_skip_corrupt_pages=ON")
        .unwrap();
    for sql in [
        "INSERT INTO t VALUES(3,30)",
        "UPDATE t SET n=0",
        "DELETE FROM t",
        "TRUNCATE TABLE t",
        "DROP TABLE t",
        "BEGIN",
        "SELECT * FROM t FOR UPDATE",
        "SELECT COUNT(*) FROM t",
        "SELECT * FROM t WHERE id=1",
        "SELECT * FROM t ORDER BY id",
        "SELECT * FROM t a JOIN t b ON a.id=b.id",
        "SELECT SLEEP(0)",
        "SELECT * FROM mysql.user",
    ] {
        assert!(
            engine.execute_with_session(&mut session, sql).is_err(),
            "{sql}"
        );
    }
    let QueryResponse::ResultSet(result) = engine
        .execute_with_session(&mut session, "SELECT t.n AS rescued, t.id FROM t LIMIT 1")
        .unwrap()
    else {
        panic!("result");
    };
    assert_eq!(result.columns[0].name, "rescued");
    assert_eq!(result.rows, vec![vec![Value::Null, Value::Int(1)]]);
    engine
        .execute_with_session(&mut session, "SET SESSION mydb_skip_corrupt_pages=OFF")
        .unwrap();
    engine
        .execute_with_session(&mut session, "INSERT INTO t VALUES(3,30)")
        .unwrap();
}

#[test]
fn salvage_setting_requires_privilege_and_no_transaction() {
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_test_engine(dir.path());
    let mut root = SessionContext::default();
    engine
        .execute_with_session(&mut root, "CREATE USER 'rescue_user'@'%' IDENTIFIED BY ''")
        .unwrap();
    let mut user = SessionContext::default();
    user.user = "rescue_user".into();
    user.login_user = "rescue_user".into();
    user.authenticated_as = crate::engine::auth::AccountKey::new("rescue_user", "%");
    user.current_user_is_system = false;
    assert_eq!(
        engine
            .execute_with_session(&mut user, "SET SESSION mydb_skip_corrupt_pages=ON")
            .unwrap_err()
            .code(),
        1227
    );
    assert!(!user.sysvars.mydb_skip_corrupt_pages);
    engine.execute_with_session(&mut root, "BEGIN").unwrap();
    assert!(engine
        .execute_with_session(&mut root, "SET SESSION mydb_skip_corrupt_pages=ON")
        .is_err());
    engine.execute_with_session(&mut root, "ROLLBACK").unwrap();
    assert!(engine
        .execute_with_session(&mut root, "SET mydb_skip_corrupt_pages=ON, @x=1")
        .is_err());
    assert!(!root.sysvars.mydb_skip_corrupt_pages);
    engine
        .execute_with_session(&mut root, "SET SESSION mydb_skip_corrupt_pages=ON")
        .unwrap();
    assert!(!SessionContext::default().sysvars.mydb_skip_corrupt_pages);
    engine
        .execute_with_session(&mut root, "SET SESSION mydb_skip_corrupt_pages=OFF")
        .unwrap();
}

#[test]
fn salvage_prepared_plan_is_not_reused_and_preserves_nulls_types_and_invisible_columns() {
    use crate::engine::api::PreparedSelectMemoState;
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();
    engine.execute_with_session(&mut session, "CREATE TABLE typed(id INT PRIMARY KEY, n DECIMAL(12,3), s VARCHAR(30), b VARBINARY(30), hidden INT INVISIBLE)").unwrap();
    engine.execute_with_session(&mut session, "INSERT INTO typed(id,n,s,b,hidden) VALUES(1,1.250,'hello',X'00FF',7),(2,NULL,NULL,NULL,8)").unwrap();
    let sql = "SELECT * FROM typed";
    let expected = engine.execute_with_session(&mut session, sql).unwrap();
    let parsed = Arc::new(crate::parser::parse_statement(sql).unwrap());
    let mut memo = PreparedSelectMemoState::default();
    if let Some(result) = <StorageQueryEngine as QueryEngine>::execute_prepared_select(
        &engine,
        &mut session,
        &mut memo,
        &parsed,
        sql,
        &[],
    ) {
        result.unwrap().materialize().unwrap();
    }
    engine
        .execute_with_session(&mut session, "SET SESSION mydb_skip_corrupt_pages=ON")
        .unwrap();
    assert!(
        <StorageQueryEngine as QueryEngine>::execute_prepared_select(
            &engine,
            &mut session,
            &mut memo,
            &parsed,
            sql,
            &[]
        )
        .is_none()
    );
    let actual = engine.execute_with_session(&mut session, sql).unwrap();
    let (QueryResponse::ResultSet(actual), QueryResponse::ResultSet(expected)) = (actual, expected)
    else {
        panic!("results");
    };
    assert_eq!(actual.columns, expected.columns);
    assert_eq!(actual.rows, expected.rows);
    let QueryResponse::ResultSet(hidden) = engine
        .execute_with_session(&mut session, "SELECT hidden FROM typed LIMIT 1")
        .unwrap()
    else {
        panic!("result");
    };
    assert_eq!(hidden.rows, vec![vec![Value::Int(7)]]);
}

#[test]
fn salvage_preserves_mvcc_and_rejects_prepared_writes_and_rls() {
    use crate::engine::api::PreparedDmlState;
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_test_engine(dir.path());
    engine
        .execute("CREATE TABLE versions(id INT PRIMARY KEY, n INT)")
        .unwrap();
    engine
        .execute("INSERT INTO versions VALUES(1,10),(2,NULL)")
        .unwrap();
    let mut writer = SessionContext::default();
    let sql = "UPDATE versions SET n=? WHERE id=?";
    let parsed = engine.prepare_cached(&mut writer, sql, 2).unwrap();
    let mut memo = PreparedDmlState::default();
    engine
        .execute_prepared_dml(
            &mut writer,
            &mut memo,
            &parsed,
            sql,
            &[Value::Int(10), Value::Int(1)],
        )
        .unwrap()
        .unwrap();
    let mut reader = SessionContext::default();
    engine
        .execute_with_session(&mut reader, "SET SESSION mydb_skip_corrupt_pages=ON")
        .unwrap();
    let outcome = engine.execute_prepared_dml(
        &mut reader,
        &mut memo,
        &parsed,
        sql,
        &[Value::Int(99), Value::Int(1)],
    );
    match outcome {
        Some(result) => {
            assert!(result.is_err());
        }
        None => {
            assert!(engine
                .execute_prepared_statement(&mut reader, sql, (*parsed).clone())
                .unwrap()
                .is_err());
        }
    }
    engine.execute_with_session(&mut writer, "BEGIN").unwrap();
    engine
        .execute_with_session(&mut writer, "UPDATE versions SET n=20 WHERE id=1")
        .unwrap();
    let QueryResponse::ResultSet(result) = engine
        .execute_with_session(&mut reader, "SELECT * FROM versions")
        .unwrap()
    else {
        panic!("result");
    };
    assert_eq!(
        result.rows,
        vec![
            vec![Value::Int(1), Value::Int(10)],
            vec![Value::Int(2), Value::Null]
        ]
    );
    engine
        .execute_with_session(&mut writer, "ROLLBACK")
        .unwrap();
    engine
        .execute("ALTER TABLE versions ENABLE ROW LEVEL SECURITY")
        .unwrap();
    assert!(engine
        .execute_with_session(&mut reader, "SELECT * FROM versions")
        .is_err());
}

#[test]
fn salvage_cursor_budget_failure_is_not_treated_as_a_bad_page() {
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_test_engine(dir.path());
    engine
        .execute("CREATE TABLE budgeted(id INT PRIMARY KEY, body VARCHAR(1000))")
        .unwrap();
    engine
        .execute("INSERT INTO budgeted VALUES(1, REPEAT('x',900))")
        .unwrap();
    let mut session = SessionContext::default();
    engine
        .execute_with_session(&mut session, "SET SESSION mydb_skip_corrupt_pages=ON")
        .unwrap();
    let Statement::Select(select) =
        crate::parser::parse_statement("SELECT * FROM test.budgeted").unwrap()
    else {
        panic!("select");
    };
    let budget = Arc::new(mem_budget::MemBudget::new(64));
    let response = mem_budget::with_query_budget(budget.clone(), || {
        super::super::salvage::execute_select(&engine.db, &mut session, &select)
    })
    .unwrap();
    let QueryResponse::StreamingResultSet(mut stream) = response else {
        panic!("stream");
    };
    assert_eq!(stream.cursor.next_row().unwrap_err().code(), 1037);
    assert!(!stream
        .cursor
        .take_warnings()
        .iter()
        .any(|w| w.message().contains("Skipped corrupt")));
    drop(stream);
    assert_eq!(budget.used(), 0);
    engine
        .execute_with_session(&mut session, "SET SESSION mydb_skip_corrupt_pages=OFF")
        .unwrap();
    assert_eq!(
        support::query_rows(&engine, "SELECT COUNT(*) FROM budgeted"),
        vec![vec![Value::Int(1)]]
    );
}

#[test]
fn salvage_only_skips_physical_corruption_not_versions_or_page_identity() {
    for damage in ["slot_bounds", "zero", "version", "identity"] {
        let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
        let (path, page) = {
            let engine = StorageQueryEngine::open_with_storage_config_without_background_workers(
                dir.path(),
                config(),
            )
            .unwrap();
            engine
                .execute("CREATE TABLE damaged(id INT PRIMARY KEY)")
                .unwrap();
            engine.execute("INSERT INTO damaged VALUES(1),(2)").unwrap();
            let table = engine.db.table("test.damaged").unwrap();
            let rows = engine
                .db
                .scan_rows(
                    "test.damaged",
                    engine.db.read_only_statement_view(
                        crate::storage::IsolationLevel::ReadCommitted,
                        None,
                    ),
                )
                .unwrap();
            assert_eq!(rows[0].row_id.page_id, rows[1].row_id.page_id);
            engine.db.checkpoint().unwrap();
            (
                crate::storage::naming::table_object_generation_path(
                    dir.path(),
                    table.id,
                    table.active_generation.max(1),
                    "heap",
                ),
                rows[0].row_id.page_id as usize,
            )
        };
        let mut bytes = std::fs::read(&path).unwrap();
        let image = &mut bytes[page * 16384..(page + 1) * 16384];
        match damage {
            "slot_bounds" => {
                // Preserve a valid checksum while corrupting a live slot's
                // length. The whole page must be rejected before any row.
                image[66..68].copy_from_slice(&u16::MAX.to_le_bytes());
                image[16..20].fill(0);
                let crc = crc32fast::hash(image);
                image[16..20].copy_from_slice(&crc.to_le_bytes());
            }
            "zero" => image.fill(0),
            "version" => image[4] ^= 0x40,
            "identity" => image[40] ^= 0x80,
            _ => unreachable!(),
        }
        std::fs::write(&path, &bytes).unwrap();
        let engine = StorageQueryEngine::open_with_storage_config_without_background_workers(
            dir.path(),
            config(),
        )
        .unwrap();
        let mut session = SessionContext::default();
        engine
            .execute_with_session(&mut session, "SET SESSION mydb_skip_corrupt_pages=ON")
            .unwrap();
        let result = engine.execute_with_session(&mut session, "SELECT * FROM damaged");
        if matches!(damage, "slot_bounds" | "zero") {
            let QueryResponse::ResultSet(result) = result.unwrap() else {
                panic!("result")
            };
            assert!(result.rows.is_empty(), "{damage}");
            assert!(
                session
                    .warnings
                    .iter()
                    .any(|w| w.message().contains("skipped_pages=1")),
                "{damage}"
            );
        } else {
            assert!(result.is_err(), "{damage}");
        }
    }
}
