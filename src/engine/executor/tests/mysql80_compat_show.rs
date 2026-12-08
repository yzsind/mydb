//! MySQL 8.0 SHOW compatibility coverage.
//!
//! Cover docs/show-mysql80-compat-design.md:
//! A1 SHOW PLUGINS: column shape and truthful built-in plugin listing.
//! A2 SHOW OPEN TABLES: FROM/LIKE/WHERE filters and column shape.
//! A3 SHOW MASTER LOGS aliases SHOW BINARY LOGS.
//! A5 SHOW ENGINE name STATUS/MUTEX: WB/INNODB monitor aliases and errors.
//! - A6/A7 `SHOW EXTENDED COLUMNS/TABLES`（accept+ignore）
//! Synonyms: SHOW FIELDS, SHOW INDEXES, SHOW KEYS, and SHOW SCHEMAS.
//! SHOW LOCAL VARIABLES/STATUS aliases SESSION.
//! B1 SHOW PRIVILEGES lists all static and dynamic privileges.
//! B2 SHOW STATUS distinguishes GLOBAL and SESSION.
//! B4 SHOW PROCEDURE STATUS populates Comment.
//! C1 SHOW BINARY LOGS includes Encrypted.
//!
//! Assert protocol-visible column names, ordering, and counts, which directly affect
//! JDBC, ORM, and monitoring metadata discovery.

use super::support::execute_materialized as exec;
use super::*;

fn column_names(rs: &ResultSet) -> Vec<String> {
    rs.columns.iter().map(|c| c.name.clone()).collect()
}

fn first_col_strings(rs: &ResultSet) -> Vec<String> {
    rs.rows.iter().map(|r| r[0].to_display_string()).collect()
}

// ---------------------------------------------------------------------------
// A1 SHOW PLUGINS
// ---------------------------------------------------------------------------

#[test]
fn show_plugins_returns_mysql_8_column_shape() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();

    let QueryResponse::ResultSet(rs) = exec(&engine, &mut session, "SHOW PLUGINS").unwrap() else {
        panic!("expected result set");
    };
    assert_eq!(
        column_names(&rs),
        vec!["Name", "Status", "Type", "Library", "License"],
        "MySQL 8.0 mandates these five column names in this order"
    );

    // wodenbase's compiled-in plugins surface here: the storage engine + the
    // three authentication plugins wodenbase actually implements.
    let names: Vec<String> = rs.rows.iter().map(|r| r[0].to_display_string()).collect();
    for required in [
        "wodenbase",
        "mysql_native_password",
        "sha256_password",
        "caching_sha2_password",
    ] {
        assert!(
            names.iter().any(|n| n == required),
            "SHOW PLUGINS missing {required}; got {names:?}"
        );
    }

    // Built-ins must report Library=NULL (cannot UNINSTALL) and Status=ACTIVE.
    for row in &rs.rows {
        assert_eq!(row[1], Value::String("ACTIVE".to_string()));
        assert!(
            matches!(row[3], Value::Null),
            "Library should be NULL for compiled-in plugins"
        );
        assert_eq!(row[4], Value::String("GPL".to_string()));
    }
}

// ---------------------------------------------------------------------------
// A2 SHOW OPEN TABLES
// ---------------------------------------------------------------------------

#[test]
fn show_open_tables_columns_and_filtering() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();

    exec(
        &engine,
        &mut session,
        "CREATE TABLE customers (id INT PRIMARY KEY)",
    )
    .unwrap();
    exec(
        &engine,
        &mut session,
        "CREATE TABLE products  (id INT PRIMARY KEY)",
    )
    .unwrap();

    let QueryResponse::ResultSet(rs) = exec(&engine, &mut session, "SHOW OPEN TABLES").unwrap()
    else {
        panic!("expected result set");
    };
    assert_eq!(
        column_names(&rs),
        vec!["Database", "Table", "In_use", "Name_locked"]
    );
    let tables: Vec<String> = rs.rows.iter().map(|r| r[1].to_display_string()).collect();
    assert!(tables.contains(&"customers".to_string()));
    assert!(tables.contains(&"products".to_string()));

    // LIKE filter on Table column.
    let QueryResponse::ResultSet(rs) =
        exec(&engine, &mut session, "SHOW OPEN TABLES LIKE 'cust%'").unwrap()
    else {
        panic!("expected result set");
    };
    let tables: Vec<String> = rs.rows.iter().map(|r| r[1].to_display_string()).collect();
    assert_eq!(tables, vec!["customers"]);

    // FROM db scoping returns the same rows when explicitly named.
    let QueryResponse::ResultSet(rs) = exec(
        &engine,
        &mut session,
        "SHOW OPEN TABLES FROM test LIKE 'prod%'",
    )
    .unwrap() else {
        panic!("expected result set");
    };
    assert_eq!(rs.rows.len(), 1);
    assert_eq!(rs.rows[0][1], Value::String("products".to_string()));
}

// ---------------------------------------------------------------------------
// A3 SHOW MASTER LOGS  (=  SHOW BINARY LOGS  synonym) + C1 Encrypted column
// ---------------------------------------------------------------------------

#[test]
fn show_master_logs_is_alias_of_show_binary_logs_and_carries_encrypted() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();

    // Both spellings must reach the same handler — even if binlog is
    // disabled (the manager reports 1235 in that case). What matters here
    // is that parsing accepts both and dispatches identically.
    let binary = exec(&engine, &mut session, "SHOW BINARY LOGS");
    let master = exec(&engine, &mut session, "SHOW MASTER LOGS");
    match (binary, master) {
        (Ok(QueryResponse::ResultSet(b)), Ok(QueryResponse::ResultSet(m))) => {
            // Both forms must surface the 8.0 column shape — three columns
            // ending in Encrypted.
            let want = vec!["Log_name", "File_size", "Encrypted"];
            assert_eq!(column_names(&b), want);
            assert_eq!(column_names(&m), want);
        }
        (Err(eb), Err(em)) => {
            // When binlog is off both return the same 1235 — accept that.
            assert_eq!(eb.code(), em.code());
        }
        other => panic!("BINARY LOGS / MASTER LOGS must dispatch alike; got {other:?}"),
    }
}

// ---------------------------------------------------------------------------
// A5 SHOW ENGINE <name> {STATUS | MUTEX}
// ---------------------------------------------------------------------------

#[test]
fn show_engine_wb_status_via_generalised_parse() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();

    // Both spellings (the dedicated fast path + the generalised parse) must
    // produce the same Type/Name/Status column shape.
    let QueryResponse::ResultSet(rs) =
        exec(&engine, &mut session, "SHOW ENGINE WB STATUS").unwrap()
    else {
        panic!("expected result set");
    };
    assert_eq!(column_names(&rs), vec!["Type", "Name", "Status"]);
    assert_eq!(rs.rows.len(), 1, "WB status must return one monitor report");
}

#[test]
fn show_engine_wb_mutex_returns_empty_three_column_shape() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();

    let QueryResponse::ResultSet(rs) = exec(&engine, &mut session, "SHOW ENGINE WB MUTEX").unwrap()
    else {
        panic!("expected result set");
    };
    assert_eq!(column_names(&rs), vec!["Type", "Name", "Status"]);
    // wodenbase does not produce per-latch counters — empty rather than fake.
    assert!(rs.rows.is_empty());
}

#[test]
fn show_engine_innodb_status_is_native_monitor_alias() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();
    for (sql, engine_type) in [
        ("SHOW ENGINE INNODB STATUS", "InnoDB"),
        ("show /* monitor */ engine `InnoDB` status;", "InnoDB"),
        ("show engine wodenbase status;", "wodenbase"),
        ("show engine wb status;", "wodenbase"),
        ("show /* monitor */ engine `WB` status;", "wodenbase"),
    ] {
        let QueryResponse::ResultSet(rs) = exec(&engine, &mut session, sql).unwrap() else {
            panic!("expected result set");
        };
        assert_eq!(column_names(&rs), vec!["Type", "Name", "Status"]);
        assert_eq!(rs.rows.len(), 1);
        assert_eq!(rs.rows[0][0], Value::String(engine_type.into()));
        assert_eq!(rs.rows[0][1], Value::String(String::new()));
        let report = rs.rows[0][2].to_display_string();
        assert!(report.contains("WB MONITOR OUTPUT"));
        assert!(report.contains("WAL AND CHECKPOINT"));
        assert!(report.contains("END OF WB MONITOR OUTPUT"));
    }
    let err = exec(&engine, &mut session, "SHOW ENGINE missing_engine STATUS").unwrap_err();
    assert_eq!(err.code(), 1286);
    assert!(err.message().contains("missing_engine"));
}

// ---------------------------------------------------------------------------
// A6/A7 EXTENDED COLUMNS/TABLES (accept + ignore)
// ---------------------------------------------------------------------------

#[test]
fn show_extended_columns_and_tables_are_accepted() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();
    exec(
        &engine,
        &mut session,
        "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)",
    )
    .unwrap();

    // EXTENDED on COLUMNS/TABLES is silently legal in MySQL — wodenbase has no
    // hidden columns/tables, so the shape matches the plain form.
    let QueryResponse::ResultSet(plain) =
        exec(&engine, &mut session, "SHOW COLUMNS FROM t").unwrap()
    else {
        panic!("expected result set");
    };
    let QueryResponse::ResultSet(ext) =
        exec(&engine, &mut session, "SHOW EXTENDED COLUMNS FROM t").unwrap()
    else {
        panic!("expected result set");
    };
    assert_eq!(column_names(&plain), column_names(&ext));
    assert_eq!(plain.rows.len(), ext.rows.len());

    let QueryResponse::ResultSet(plain) = exec(&engine, &mut session, "SHOW TABLES").unwrap()
    else {
        panic!("expected result set");
    };
    let QueryResponse::ResultSet(ext) =
        exec(&engine, &mut session, "SHOW EXTENDED TABLES").unwrap()
    else {
        panic!("expected result set");
    };
    assert_eq!(column_names(&plain), column_names(&ext));
    assert_eq!(plain.rows.len(), ext.rows.len());
}

// ---------------------------------------------------------------------------
// Synonyms: FIELDS/INDEXES/KEYS/SCHEMAS.
// ---------------------------------------------------------------------------

#[test]
fn show_fields_indexes_keys_schemas_are_normalised() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();
    exec(
        &engine,
        &mut session,
        "CREATE TABLE t (id INT PRIMARY KEY, v INT, KEY idx_v (v))",
    )
    .unwrap();

    // FIELDS = COLUMNS
    let QueryResponse::ResultSet(cols) =
        exec(&engine, &mut session, "SHOW COLUMNS FROM t").unwrap()
    else {
        panic!("expected result set");
    };
    let QueryResponse::ResultSet(fields) =
        exec(&engine, &mut session, "SHOW FIELDS FROM t").unwrap()
    else {
        panic!("expected result set");
    };
    assert_eq!(column_names(&cols), column_names(&fields));
    assert_eq!(cols.rows.len(), fields.rows.len());

    // INDEX / INDEXES / KEYS all alias.
    let QueryResponse::ResultSet(by_index) =
        exec(&engine, &mut session, "SHOW INDEX FROM t").unwrap()
    else {
        panic!("expected result set");
    };
    let QueryResponse::ResultSet(by_indexes) =
        exec(&engine, &mut session, "SHOW INDEXES FROM t").unwrap()
    else {
        panic!("expected result set");
    };
    let QueryResponse::ResultSet(by_keys) =
        exec(&engine, &mut session, "SHOW KEYS FROM t").unwrap()
    else {
        panic!("expected result set");
    };
    assert_eq!(column_names(&by_index), column_names(&by_indexes));
    assert_eq!(column_names(&by_index), column_names(&by_keys));
    assert_eq!(by_index.rows.len(), by_indexes.rows.len());
    assert_eq!(by_index.rows.len(), by_keys.rows.len());

    // SCHEMAS = DATABASES
    let QueryResponse::ResultSet(dbs) = exec(&engine, &mut session, "SHOW DATABASES").unwrap()
    else {
        panic!("expected result set");
    };
    let QueryResponse::ResultSet(schemas) = exec(&engine, &mut session, "SHOW SCHEMAS").unwrap()
    else {
        panic!("expected result set");
    };
    assert_eq!(column_names(&dbs), column_names(&schemas));
    assert_eq!(first_col_strings(&dbs), first_col_strings(&schemas));
}

// ---------------------------------------------------------------------------
// SHOW LOCAL VARIABLES/STATUS equals SHOW SESSION.
// ---------------------------------------------------------------------------

#[test]
fn show_local_variables_and_status_alias_session() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();

    let QueryResponse::ResultSet(session_vars) = exec(
        &engine,
        &mut session,
        "SHOW SESSION VARIABLES LIKE 'autocommit'",
    )
    .unwrap() else {
        panic!("expected result set");
    };
    let QueryResponse::ResultSet(local_vars) = exec(
        &engine,
        &mut session,
        "SHOW LOCAL VARIABLES LIKE 'autocommit'",
    )
    .unwrap() else {
        panic!("expected result set");
    };
    assert_eq!(column_names(&session_vars), column_names(&local_vars));
    assert_eq!(session_vars.rows, local_vars.rows);

    let QueryResponse::ResultSet(session_st) =
        exec(&engine, &mut session, "SHOW SESSION STATUS LIKE 'Uptime'").unwrap()
    else {
        panic!("expected result set");
    };
    let QueryResponse::ResultSet(local_st) =
        exec(&engine, &mut session, "SHOW LOCAL STATUS LIKE 'Uptime'").unwrap()
    else {
        panic!("expected result set");
    };
    assert_eq!(column_names(&session_st), column_names(&local_st));
    assert_eq!(session_st.rows, local_st.rows);
}

// ---------------------------------------------------------------------------
// B1 SHOW PRIVILEGES — full static + dynamic catalog
// ---------------------------------------------------------------------------

#[test]
fn show_privileges_lists_full_mysql_8_catalog() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();

    let QueryResponse::ResultSet(rs) = exec(&engine, &mut session, "SHOW PRIVILEGES").unwrap()
    else {
        panic!("expected result set");
    };
    assert_eq!(column_names(&rs), vec!["Privilege", "Context", "Comment"]);

    // MySQL 8.0 ships ~33 static privileges. wodenbase's catalogue must cover
    // every static name a client may match on; the dynamic privileges then
    // pad the row count further. Pin a representative subset.
    let names: Vec<String> = rs.rows.iter().map(|r| r[0].to_display_string()).collect();
    for required in [
        "Select",
        "Insert",
        "Update",
        "Delete",
        "Create",
        "Drop",
        "Alter",
        "Index",
        "Grant option",
        "References",
        "Execute",
        "Create routine",
        "Alter routine",
        "Create view",
        "Show view",
        "Trigger",
        "Event",
        "Lock tables",
        "Create temporary tables",
        "Create user",
        "Create role",
        "Drop role",
        "Create tablespace",
        "Replication client",
        "Replication slave",
        "Reload",
        "Shutdown",
        "Process",
        "File",
        "Super",
        "Show databases",
        "Usage",
        // Dynamic privileges — at least a few that orchestrator/pt-toolkit
        // commonly grep for.
        "BACKUP_ADMIN",
        "ROLE_ADMIN",
        "SYSTEM_VARIABLES_ADMIN",
        "REPLICATION_SLAVE_ADMIN",
        "XA_RECOVER_ADMIN",
    ] {
        assert!(
            names.iter().any(|n| n == required),
            "SHOW PRIVILEGES missing {required}; got {} rows",
            names.len()
        );
    }

    // The historical stub returned exactly 3 rows. Guard against any
    // future regression that would silently shrink the catalog.
    assert!(
        rs.rows.len() >= 60,
        "expected full catalog, got {}",
        rs.rows.len()
    );
}

// ---------------------------------------------------------------------------
// B2 SHOW STATUS — GLOBAL vs SESSION scope
// ---------------------------------------------------------------------------

#[test]
fn show_status_scope_differs_for_per_connection_variables() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();

    // MySQL 8.0.46 declares Ssl_cipher/Ssl_version with BOTH scope. GLOBAL
    // falls back to the current connection's value for these string fields.
    let QueryResponse::ResultSet(session_rs) = exec(
        &engine,
        &mut session,
        "SHOW SESSION STATUS LIKE 'Ssl_cipher'",
    )
    .unwrap() else {
        panic!("expected result set");
    };
    let QueryResponse::ResultSet(global_rs) = exec(
        &engine,
        &mut session,
        "SHOW GLOBAL STATUS LIKE 'Ssl_cipher'",
    )
    .unwrap() else {
        panic!("expected result set");
    };
    assert_eq!(session_rs.rows.len(), 1);
    assert_eq!(global_rs.rows.len(), 1);
    assert_eq!(session_rs.rows[0][1], global_rs.rows[0][1]);

    // A truly global counter (Uptime) appears under both scopes.
    let QueryResponse::ResultSet(session_up) =
        exec(&engine, &mut session, "SHOW SESSION STATUS LIKE 'Uptime'").unwrap()
    else {
        panic!("expected result set");
    };
    let QueryResponse::ResultSet(global_up) =
        exec(&engine, &mut session, "SHOW GLOBAL STATUS LIKE 'Uptime'").unwrap()
    else {
        panic!("expected result set");
    };
    assert_eq!(session_up.rows.len(), 1);
    assert_eq!(global_up.rows.len(), 1);
}

// ---------------------------------------------------------------------------
// B4 SHOW PROCEDURE STATUS — Comment column is no longer a stub
// ---------------------------------------------------------------------------

#[test]
fn show_procedure_status_returns_real_comment() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();

    exec(
        &engine,
        &mut session,
        "CREATE PROCEDURE meta_p(IN x INT) COMMENT 'audit log writer' SELECT x",
    )
    .unwrap();

    let QueryResponse::ResultSet(rs) =
        exec(&engine, &mut session, "SHOW PROCEDURE STATUS LIKE 'meta_p'").unwrap()
    else {
        panic!("expected result set");
    };
    assert_eq!(rs.rows.len(), 1);
    // Column order per MySQL 8.0 manual: Db, Name, Type, Definer, Modified,
    // Created, Security_type, Comment, character_set_client,
    // collation_connection, Database Collation — 11 columns.
    assert_eq!(rs.columns.len(), 11);
    assert_eq!(
        rs.columns[7].name, "Comment",
        "MySQL 8.0 column #8 must be Comment"
    );
    assert_eq!(
        rs.rows[0][7],
        Value::String("audit log writer".to_string()),
        "B4: Comment must round-trip from CREATE PROCEDURE ... COMMENT '...'"
    );
}

// ---------------------------------------------------------------------------
// C2 COMMENT escaping round trip: routine/event/partition SHOW CREATE must replay
// quotes and backslashes losslessly, doubling quotes and backslashes consistently.
// Use SHOW CREATE idempotence as the oracle: drop and replay its text,
// then require byte-identical SHOW CREATE output; lost escape bytes would cause drift.
// ---------------------------------------------------------------------------

/// Extract the "Create ..." statement cell from a single-row SHOW CREATE
/// result (the column whose name begins with "Create").
fn show_create_stmt(rs: &ResultSet) -> String {
    let col = rs
        .columns
        .iter()
        .position(|c| c.name.starts_with("Create"))
        .expect("SHOW CREATE result must have a `Create ...` column");
    match &rs.rows[0][col] {
        Value::String(s) => s.clone(),
        other => panic!("unexpected SHOW CREATE cell: {other:?}"),
    }
}

fn show_create(engine: &StorageQueryEngine, session: &mut SessionContext, sql: &str) -> String {
    let QueryResponse::ResultSet(rs) = exec(engine, session, sql).unwrap() else {
        panic!("expected result set for `{sql}`");
    };
    show_create_stmt(&rs)
}

#[test]
fn procedure_comment_escaping_roundtrips() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();

    // Comment literal carries an embedded quote (`''`) and backslashes (`\\`).
    exec(
        &engine,
        &mut session,
        "CREATE PROCEDURE esc_p() COMMENT 'a''b\\\\c\\\\' SELECT 1",
    )
    .unwrap();

    let s1 = show_create(&engine, &mut session, "SHOW CREATE PROCEDURE esc_p");
    exec(&engine, &mut session, "DROP PROCEDURE esc_p").unwrap();
    exec(&engine, &mut session, &s1).unwrap();
    let s2 = show_create(&engine, &mut session, "SHOW CREATE PROCEDURE esc_p");
    assert_eq!(s1, s2, "routine COMMENT must round-trip losslessly");
}

#[test]
fn event_comment_escaping_roundtrips() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();

    exec(
        &engine,
        &mut session,
        "CREATE EVENT esc_e ON SCHEDULE EVERY 1 DAY \
         COMMENT 'x''y\\\\z\\\\' DO SELECT 1",
    )
    .unwrap();

    let s1 = show_create(&engine, &mut session, "SHOW CREATE EVENT esc_e");
    // The emitted COMMENT must escape backslashes; otherwise re-parsing eats
    // them and the second SHOW CREATE drifts.
    assert!(
        s1.contains("\\\\"),
        "event SHOW CREATE must escape backslashes: {s1}"
    );
    exec(&engine, &mut session, "DROP EVENT esc_e").unwrap();
    exec(&engine, &mut session, &s1).unwrap();
    let s2 = show_create(&engine, &mut session, "SHOW CREATE EVENT esc_e");
    assert_eq!(s1, s2, "event COMMENT must round-trip losslessly");
}

#[test]
fn partition_comment_escaping_roundtrips() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();

    exec(
        &engine,
        &mut session,
        "CREATE TABLE esc_part (id INT) PARTITION BY RANGE (id) (\
         PARTITION p0 VALUES LESS THAN (10) COMMENT = 'q''r\\\\s\\\\', \
         PARTITION p1 VALUES LESS THAN (20))",
    )
    .unwrap();

    let s1 = show_create(&engine, &mut session, "SHOW CREATE TABLE esc_part");
    assert!(
        s1.contains("\\\\"),
        "partition SHOW CREATE must escape backslashes: {s1}"
    );
    exec(&engine, &mut session, "DROP TABLE esc_part").unwrap();
    exec(&engine, &mut session, &s1).unwrap();
    let s2 = show_create(&engine, &mut session, "SHOW CREATE TABLE esc_part");
    assert_eq!(s1, s2, "partition COMMENT must round-trip losslessly");
}

#[test]
fn subpartition_comment_escaping_roundtrips() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();

    exec(
        &engine,
        &mut session,
        "CREATE TABLE esc_sub (id INT) PARTITION BY RANGE (id) \
         SUBPARTITION BY HASH (id) SUBPARTITIONS 2 (\
         PARTITION p0 VALUES LESS THAN (10) (\
         SUBPARTITION sp0 COMMENT = 't''u\\\\v\\\\', SUBPARTITION sp1))",
    )
    .unwrap();

    let s1 = show_create(&engine, &mut session, "SHOW CREATE TABLE esc_sub");
    assert!(
        s1.contains("\\\\"),
        "subpartition SHOW CREATE must escape backslashes: {s1}"
    );
    exec(&engine, &mut session, "DROP TABLE esc_sub").unwrap();
    exec(&engine, &mut session, &s1).unwrap();
    let s2 = show_create(&engine, &mut session, "SHOW CREATE TABLE esc_sub");
    assert_eq!(s1, s2, "subpartition COMMENT must round-trip losslessly");
}

// ---------------------------------------------------------------------------
// M1 SHOW PROCESSLIST — PROCESS-privilege scoping + UTF-8-safe Info truncation
// ---------------------------------------------------------------------------

#[test]
fn show_processlist_scopes_by_process_privilege_and_truncates_info_safely() {
    use crate::engine::session_registry::SessionRegistry;
    use crate::engine::show::show_processlist_result;

    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    let mut root = SessionContext::default();
    exec(
        &engine,
        &mut root,
        "CREATE USER 'bob'@'%' IDENTIFIED BY 'pw'",
    )
    .unwrap();
    exec(
        &engine,
        &mut root,
        "CREATE USER 'eve'@'%' IDENTIFIED BY 'pw'",
    )
    .unwrap();

    // Three live connections: root, bob, eve. bob's Info is a long multi-byte
    // (3-byte UTF-8) string that would panic a byte-index slice at 100.
    let registry = SessionRegistry::new();
    let _root_h = registry.register(1, "root".into(), "localhost".into(), "test".into());
    let bob_h = registry.register(2, "bob".into(), "h2".into(), "test".into());
    let _eve_h = registry.register(3, "eve".into(), "h3:4567".into(), "".into());
    let _background = registry.register_background(
        "bob".into(),
        "localhost".into(),
        None,
        "Daemon",
        crate::engine::session_registry::ProcessState::WaitingForNextActivation,
        None,
    );
    use crate::engine::process_diagnostics::{WaitEvent, WaitTarget};
    let long_info = "中".repeat(150);
    bob_h.mark_busy("Query", Some(long_info.clone()), "test");

    bob_h.age_process_statement(std::time::Duration::from_secs(2));
    let statement = bob_h.process_statement();
    let mut progress = bob_h
        .enter_process_work(statement, "load_data", "rows_loaded", Some(4))
        .unwrap();
    progress.advance(2);
    let _wait = bob_h
        .enter_process_wait(
            statement,
            WaitEvent::UserLock,
            WaitTarget::Connection(3),
            std::time::Instant::now(),
        )
        .unwrap();

    // bob (no PROCESS privilege) sees only his own thread.
    let mut bob = SessionContext::default();
    bob.user = "bob".to_string();
    bob.login_user = "bob".to_string();
    bob.connection_id = 2;
    bob.authenticated_as = crate::engine::auth::AccountKey::new("bob", "%");
    bob.auth_epoch = engine.db.auth_catalog().epoch;

    let QueryResponse::ResultSet(rs) = show_processlist_result(&engine.db, &bob, &registry, false)
    else {
        panic!("expected result set");
    };
    let users: Vec<String> = rs.rows.iter().map(|r| r[1].to_display_string()).collect();
    assert!(
        users.iter().all(|u| u == "bob"),
        "without PROCESS, only own foreground threads are visible; got {users:?}"
    );
    // Non-FULL Info is truncated to 100 *characters* without panicking.
    let bob_row = rs.rows.iter().find(|r| r[0] == Value::UInt(2)).unwrap();
    assert_eq!(
        bob_row[7].to_display_string().chars().count(),
        100,
        "Info must be truncated to 100 chars"
    );

    assert_eq!(rs.columns.len(), 21);
    assert_eq!(rs.columns[20].name, "Workload_priority");
    assert_eq!(bob_row[20], Value::Null);
    assert_eq!(bob_row[8], Value::UInt(statement));
    assert_eq!(bob_row[10], Value::String("load_data".into()));
    assert_eq!(bob_row[12], Value::String("rows_loaded".into()));
    assert_eq!(bob_row[13], Value::UInt(2));
    assert_eq!(bob_row[14], Value::UInt(4));
    assert_eq!(bob_row[15], Value::UInt(50));
    assert_eq!(bob_row[16], Value::String("user_lock".into()));
    assert_eq!(bob_row[19], Value::Null);

    // FULL keeps the whole Info untruncated.
    let QueryResponse::ResultSet(full_rs) =
        show_processlist_result(&engine.db, &bob, &registry, true)
    else {
        panic!("expected result set");
    };
    let bob_full = full_rs
        .rows
        .iter()
        .find(|r| r[0] == Value::UInt(2))
        .unwrap();
    assert_eq!(bob_full[7], Value::String(long_info));

    // root (default session = full privileges) sees every thread.
    let QueryResponse::ResultSet(root_rs) =
        show_processlist_result(&engine.db, &root, &registry, false)
    else {
        panic!("expected result set");
    };
    let root_users: std::collections::BTreeSet<String> = root_rs
        .rows
        .iter()
        .map(|r| r[1].to_display_string())
        .collect();
    assert!(
        root_users.contains("bob") && root_users.contains("eve") && root_users.contains("root"),
        "with PROCESS, all threads are visible; got {root_users:?}"
    );
    let eve_row = root_rs
        .rows
        .iter()
        .find(|row| row[0] == Value::UInt(3))
        .unwrap();
    assert_eq!(eve_row[2], Value::String("h3:4567".into()));
    assert_eq!(eve_row[3], Value::Null);
    assert_eq!(eve_row[6], Value::Null);

    assert!(eve_row[8..].iter().all(|value| *value == Value::Null));
    let root_bob = root_rs
        .rows
        .iter()
        .find(|row| row[0] == Value::UInt(2))
        .unwrap();
    assert_eq!(root_bob[19], Value::UInt(3));

    let QueryResponse::ResultSet(legacy) =
        crate::engine::show::processlist_result(&engine.db, &root, &registry, false, false)
    else {
        panic!("expected legacy result set")
    };
    assert_eq!(legacy.columns.len(), 8);
    assert!(legacy.rows.iter().all(|row| row.len() == 8));

    // Granting PROCESS lifts the scoping for bob.
    exec(&engine, &mut root, "GRANT PROCESS ON *.* TO 'bob'@'%'").unwrap();
    bob.auth_epoch = engine.db.auth_catalog().epoch;
    let QueryResponse::ResultSet(bob2) =
        show_processlist_result(&engine.db, &bob, &registry, false)
    else {
        panic!("expected result set");
    };
    let bob2_users: std::collections::BTreeSet<String> =
        bob2.rows.iter().map(|r| r[1].to_display_string()).collect();
    assert!(
        bob2_users.contains("eve"),
        "after GRANT PROCESS, bob sees other users' threads; got {bob2_users:?}"
    );
}

#[test]
fn show_processlist_reports_live_row_blocker_without_catalog_admission() {
    use crate::engine::api::QueryEngine;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = Arc::new(open_test_engine(dir.path()));
    engine
        .execute("CREATE TABLE blocking_demo(id INT PRIMARY KEY, v INT)")
        .unwrap();
    engine
        .execute("INSERT INTO blocking_demo VALUES (1, 0)")
        .unwrap();

    let holder_handle =
        engine
            .registry()
            .register(71, "root".into(), "localhost".into(), "test".into());
    let mut holder = SessionContext::default();
    holder.connection_id = 71;
    holder.set_cancel_handle(Some(holder_handle.cancel_handle()));
    exec(&engine, &mut holder, "BEGIN").unwrap();
    exec(
        &engine,
        &mut holder,
        "UPDATE blocking_demo SET v=1 WHERE id=1",
    )
    .unwrap();

    let worker_handle =
        engine
            .registry()
            .register(72, "root".into(), "localhost".into(), "test".into());
    let sql = "UPDATE blocking_demo SET v=2 WHERE id=1";
    worker_handle.mark_busy("Query", Some(sql.into()), "test");
    worker_handle.age_process_statement(Duration::from_secs(2));
    let mut worker = SessionContext::default();
    worker.connection_id = 72;
    worker.set_cancel_handle(Some(worker_handle.cancel_handle()));
    let worker_engine = Arc::clone(&engine);
    let worker_thread =
        crate::util::thread_spawn::spawn(move || exec(&worker_engine, &mut worker, sql));

    // The catalog writer takes the same gate that ordinary connection
    // dispatch would await. Reading a selected wait must not need that gate.
    let deadline = Instant::now() + Duration::from_secs(4);
    let mut observer = SessionContext::default();
    observer.connection_id = 73;
    let observed = loop {
        let catalog = engine.db.catalog_admission().write();
        let response =
            engine.processlist_snapshot(&mut observer, "SHOW FULL PROCESSLIST", true, true);
        drop(catalog);
        let Some(Ok(QueryResponse::ResultSet(response))) = response else {
            panic!("expected live process snapshot")
        };
        let row = response
            .rows
            .into_iter()
            .find(|row| row[0] == Value::UInt(72))
            .unwrap();
        if row[16] == Value::String("row_lock".into()) && row[19] == Value::UInt(71) {
            break row;
        }
        if Instant::now() >= deadline {
            break row;
        }
        std::thread::sleep(Duration::from_millis(5));
    };
    exec(&engine, &mut holder, "ROLLBACK").unwrap();
    worker_thread.join().unwrap().unwrap();
    worker_handle.mark_idle("test");
    assert_eq!(observed[16], Value::String("row_lock".into()));
    assert_eq!(observed[18], Value::String("`test`.`blocking_demo`".into()));
    assert_eq!(observed[19], Value::UInt(71));
}

#[test]
fn show_processlist_keeps_conflict_details_across_lock_retries() {
    use crate::engine::api::QueryEngine;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    for (hold, blocked, event, object) in [
        (
            "INSERT INTO retry_demo VALUES (2, 22, 2)",
            "INSERT INTO retry_demo VALUES (3, 22, 3)",
            "unique_key_lock",
            "`test`.`retry_demo`",
        ),
        (
            "UPDATE retry_demo SET v=2 WHERE id=1",
            "ALTER TABLE retry_demo ADD CHECK(v>0),LOCK=NONE",
            "metadata_lock",
            "TABLE `test`.`retry_demo`",
        ),
        (
            "SELECT ROW_NUMBER() OVER (ORDER BY id) FROM retry_demo",
            "INSERT INTO retry_demo VALUES (4, 44, 4)",
            "table_lock",
            "`test`.`retry_demo`",
        ),
    ] {
        let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
        let engine = Arc::new(open_test_engine(dir.path()));
        engine
            .execute("CREATE TABLE retry_demo(id INT PRIMARY KEY, uk INT UNIQUE, v INT)")
            .unwrap();
        engine
            .execute("INSERT INTO retry_demo VALUES(1,11,1)")
            .unwrap();
        let register = |id| {
            engine
                .registry()
                .register(id, "root".into(), "localhost".into(), "test".into())
        };
        let holder_handle = register(71);
        let worker_handle = register(72);
        let mut holder = SessionContext::default();
        holder.connection_id = 71;
        holder.set_cancel_handle(Some(holder_handle.cancel_handle()));
        let mut second_holder = SessionContext::default();
        let second_handle = (event == "table_lock").then(|| register(74));
        if let Some(handle) = &second_handle {
            holder.isolation = crate::storage::IsolationLevel::Serializable;
            second_holder.isolation = holder.isolation;
            second_holder.connection_id = 74;
            second_holder.set_cancel_handle(Some(handle.cancel_handle()));
            exec(&engine, &mut second_holder, "BEGIN").unwrap();
            exec(&engine, &mut second_holder, hold).unwrap();
        }
        exec(&engine, &mut holder, "BEGIN").unwrap();
        exec(&engine, &mut holder, hold).unwrap();

        worker_handle.mark_busy("Query", Some(blocked.into()), "test");
        worker_handle.age_process_statement(Duration::from_secs(2));
        let mut worker = SessionContext::default();
        worker.connection_id = 72;
        worker.set_cancel_handle(Some(worker_handle.cancel_handle()));
        let worker_engine = engine.clone();
        let work =
            crate::util::thread_spawn::spawn(move || exec(&worker_engine, &mut worker, blocked));
        let mut observer = SessionContext::default();
        observer.connection_id = 73;
        let expected = Value::String(event.into());
        let deadline = Instant::now() + Duration::from_secs(3);
        let sample = |observer: &mut SessionContext| {
            let Some(Ok(QueryResponse::ResultSet(rs))) =
                engine.processlist_snapshot(observer, "SHOW PROCESSLIST", false, true)
            else {
                panic!("expected processlist result");
            };
            rs.rows
                .into_iter()
                .find(|row| row[0] == Value::UInt(72))
                .unwrap()
        };
        let multiple_blockers = second_handle.as_ref().map(|_| {
            let row = loop {
                let row = sample(&mut observer);
                if (row[16] == expected && row[18] == Value::String(object.into()))
                    || Instant::now() >= deadline
                {
                    break row;
                }
                std::thread::sleep(Duration::from_millis(5));
            };
            exec(&engine, &mut second_holder, "ROLLBACK").unwrap();
            row
        });
        let observed = loop {
            let row = sample(&mut observer);
            if (row[16] == expected && row[19] == Value::UInt(71)) || Instant::now() >= deadline {
                break row;
            }
            std::thread::sleep(Duration::from_millis(5));
        };
        let observed_ms = match observed[17] {
            Value::UInt(ms) => ms,
            _ => 0,
        };
        let retry_deadline = Instant::now() + Duration::from_millis(500);
        let during_retry = loop {
            let row = sample(&mut observer);
            if (row[16] == expected
                && matches!(row[17], Value::UInt(ms) if ms.saturating_sub(observed_ms) >= 30))
                || Instant::now() >= retry_deadline
            {
                break row;
            }
            std::thread::sleep(Duration::from_millis(5));
        };
        exec(&engine, &mut holder, "ROLLBACK").unwrap();
        work.join().unwrap().unwrap();
        worker_handle.mark_idle("test");
        if let Some(row) = multiple_blockers {
            assert_eq!(row[16], expected);
            assert_eq!(row[18], Value::String(object.into()));
            assert_eq!(row[19], Value::Null);
        }
        assert_eq!(observed[16], expected, "{blocked}");
        assert_eq!(observed[18], Value::String(object.into()), "{blocked}");
        assert_eq!(observed[19], Value::UInt(71), "{blocked}");
        let (Value::UInt(start), Value::UInt(later)) = (&observed[17], &during_retry[17]) else {
            panic!("continuous retry wait lost its duration: {during_retry:?}");
        };
        assert!(later.saturating_sub(*start) >= 30, "{blocked}");
        assert!(sample(&mut observer)[8..]
            .iter()
            .all(|value| *value == Value::Null));
    }
}

// ---------------------------------------------------------------------------
// M7-G10 SHOW {PROCEDURE|FUNCTION} CODE — clean 1235, not a raw 1064 syntax err
// ---------------------------------------------------------------------------

#[test]
fn show_procedure_and_function_code_report_unsupported_not_syntax_error() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();

    for sql in ["SHOW PROCEDURE CODE p", "SHOW FUNCTION CODE f"] {
        let err = exec(&engine, &mut session, sql).unwrap_err();
        assert_eq!(
            err.code(),
            1235,
            "{sql} should be a clean unsupported error"
        );
    }
}

// ---------------------------------------------------------------------------
// M6 SHOW TABLES / DATABASES — MySQL-style object visibility by privilege
// ---------------------------------------------------------------------------

#[test]
fn show_tables_and_databases_filter_by_account_privilege() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    let mut root = SessionContext::default();
    exec(
        &engine,
        &mut root,
        "CREATE TABLE visible_t (id INT PRIMARY KEY)",
    )
    .unwrap();
    exec(
        &engine,
        &mut root,
        "CREATE TABLE hidden_t (id INT PRIMARY KEY)",
    )
    .unwrap();
    exec(
        &engine,
        &mut root,
        "CREATE USER 'carol'@'%' IDENTIFIED BY 'pw'",
    )
    .unwrap();
    exec(
        &engine,
        &mut root,
        "GRANT SELECT ON test.visible_t TO 'carol'@'%'",
    )
    .unwrap();

    let mut carol = SessionContext::default();
    carol.user = "carol".to_string();
    carol.login_user = "carol".to_string();
    carol.current_database = "test".to_string();
    carol.authenticated_as = crate::engine::auth::AccountKey::new("carol", "%");
    carol.auth_epoch = engine.db.auth_catalog().epoch;

    let QueryResponse::ResultSet(tables) = exec(&engine, &mut carol, "SHOW TABLES").unwrap() else {
        panic!("expected result set");
    };
    let names = first_col_strings(&tables);
    assert!(
        names.contains(&"visible_t".to_string()),
        "carol sees the table she has SELECT on; got {names:?}"
    );
    assert!(
        !names.contains(&"hidden_t".to_string()),
        "carol must not see a table she has no privilege on; got {names:?}"
    );

    // root still sees both (full privileges).
    let QueryResponse::ResultSet(root_tables) = exec(&engine, &mut root, "SHOW TABLES").unwrap()
    else {
        panic!("expected result set");
    };
    let root_names = first_col_strings(&root_tables);
    assert!(root_names.contains(&"visible_t".to_string()));
    assert!(root_names.contains(&"hidden_t".to_string()));

    // SHOW DATABASES: carol sees `test` (has a grant there) but not a schema
    // she holds nothing on.
    exec(&engine, &mut root, "CREATE DATABASE secret_db").unwrap();
    let QueryResponse::ResultSet(dbs) = exec(&engine, &mut carol, "SHOW DATABASES").unwrap() else {
        panic!("expected result set");
    };
    let db_names = first_col_strings(&dbs);
    assert!(db_names.contains(&"test".to_string()));
    assert!(
        !db_names.contains(&"secret_db".to_string()),
        "carol must not see a schema she has no privilege on; got {db_names:?}"
    );
}

// ---------------------------------------------------------------------------
// M5a SHOW GLOBAL STATUS — exporter-facing counters present with real sources
// ---------------------------------------------------------------------------

#[test]
fn show_global_status_exposes_exporter_counter_set() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();

    let QueryResponse::ResultSet(rs) = exec(&engine, &mut session, "SHOW GLOBAL STATUS").unwrap()
    else {
        panic!("expected result set");
    };
    let names: std::collections::BTreeSet<String> =
        rs.rows.iter().map(|r| r[0].to_display_string()).collect();
    for required in [
        "Questions",
        "Queries",
        "Threads_connected",
        "Threads_running",
        "Threads_cached",
        "Uptime",
        "Uptime_since_flush_status",
        "Connections",
    ] {
        assert!(
            names.contains(required),
            "SHOW GLOBAL STATUS missing exporter counter {required}"
        );
    }
}

// MySQL 8.0-parity extended counter set — every new exporter-facing status
// variable must be present with a real name.
#[test]
fn show_global_status_exposes_extended_counter_set() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();

    let QueryResponse::ResultSet(rs) = exec(&engine, &mut session, "SHOW GLOBAL STATUS").unwrap()
    else {
        panic!("expected result set");
    };
    let names: std::collections::BTreeSet<String> =
        rs.rows.iter().map(|r| r[0].to_display_string()).collect();
    for required in [
        // Network throughput
        "Bytes_received",
        "Bytes_sent",
        // Command counters (statement-level + protocol-level)
        "Com_select",
        "Com_insert",
        "Com_update",
        "Com_delete",
        "Com_commit",
        "Com_rollback",
        "Com_begin",
        "Com_set_option",
        "Com_stmt_prepare",
        "Com_stmt_execute",
        "Com_stmt_close",
        "Com_ping",
        // Handler / row counters
        "Handler_write",
        "Handler_update",
        "Handler_delete",
        "Handler_commit",
        "Handler_rollback",
        "Handler_read_rnd_next",
        "Innodb_rows_inserted",
        "Innodb_rows_updated",
        "Innodb_rows_deleted",
        "Innodb_rows_read",
        // Query execution
        "Slow_queries",
        "Table_locks_immediate",
        "Prepared_stmt_count",
        "Wb_txn_admission_waits",
        "Wb_txn_admission_wait_us",
        "Wb_mixed_admission_waits",
        "Wb_mixed_admission_wait_us",
        "Wb_parallel_read_pressure_entries",
        "Wb_parallel_read_pressure_suppressed_rw_txn",
        "Wb_parallel_read_pressure_active",
    ] {
        assert!(
            names.contains(required),
            "SHOW GLOBAL STATUS missing exporter counter {required}"
        );
    }
}

#[test]
fn show_global_status_is_sorted_unique_and_fully_registered() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();
    let QueryResponse::ResultSet(rs) = exec(&engine, &mut session, "SHOW GLOBAL STATUS").unwrap()
    else {
        panic!("expected result set");
    };
    let names = rs
        .rows
        .iter()
        .map(|row| row[0].to_display_string())
        .collect::<Vec<_>>();
    assert!(names.windows(2).all(|pair| pair[0] < pair[1]));
    for name in &names {
        assert!(
            crate::engine::status_counters::status_var_def(name).is_some(),
            "SHOW GLOBAL STATUS emitted unregistered variable {name}"
        );
    }
}

#[test]
fn binlog_diagnostic_status_names_match_pfs_catalog() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();
    for name in [
        "Wb_binlog_cached_events",
        "Wb_binlog_cached_payload_bytes",
        "Wb_binlog_file_opens",
    ] {
        let definition = crate::engine::status_counters::status_var_def(name).unwrap();
        assert!(definition.pfs_visible);
        let sql = format!("SHOW GLOBAL STATUS LIKE '{name}'");
        let QueryResponse::ResultSet(shown) = exec(&engine, &mut session, &sql).unwrap() else {
            panic!("expected SHOW result set");
        };
        let sql = format!("SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME = '{name}'");
        let QueryResponse::ResultSet(pfs) = exec(&engine, &mut session, &sql).unwrap() else {
            panic!("expected PFS result set");
        };
        assert_eq!(shown.rows.len(), 1, "{name}");
        assert_eq!(pfs.rows.len(), 1, "{name}");
        assert_eq!(shown.rows[0][1], pfs.rows[0][0], "{name}");
    }
}

#[test]
fn innodb_row_lock_time_is_elapsed_time_not_timeout_setting() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();
    let value = global_status_value(&engine, &mut session, "Innodb_row_lock_time");
    assert_eq!(value, 0, "fresh engine has not waited for a row lock");
}

#[test]
fn exact_status_like_skips_storage_snapshot_for_session_counter() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();
    let before = crate::storage::mysql_status_snapshot_calls();
    let QueryResponse::ResultSet(rs) = exec(
        &engine,
        &mut session,
        "SHOW SESSION STATUS LIKE 'Questions'",
    )
    .unwrap() else {
        panic!("expected result set");
    };
    assert_eq!(rs.rows.len(), 1);
    assert_eq!(crate::storage::mysql_status_snapshot_calls(), before);
}

#[test]
fn show_status_where_errors_are_not_silently_filtered() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();
    let err = exec(
        &engine,
        &mut session,
        "SHOW STATUS WHERE definitely_not_a_column = 1",
    )
    .unwrap_err();
    assert_eq!(err.code(), 1054);
}

/// Read a single `SHOW GLOBAL STATUS` counter value (0 if absent).
fn global_status_value(
    engine: &StorageQueryEngine,
    session: &mut SessionContext,
    name: &str,
) -> u64 {
    let QueryResponse::ResultSet(rs) = exec(engine, session, "SHOW GLOBAL STATUS").unwrap() else {
        panic!("expected result set");
    };
    rs.rows
        .iter()
        .find(|r| r[0].to_display_string() == name)
        .map(|r| r[1].to_display_string().parse::<u64>().unwrap_or(0))
        .unwrap_or(0)
}

// Storage-sourced Handler_/Innodb_rows_ counters track real DML through the
// executor path. Counters are process-global, so assert monotonic deltas
// (parallel tests only ever add more), never absolute values.
#[test]
fn show_global_status_handler_counters_track_dml() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();

    exec(
        &engine,
        &mut session,
        "CREATE TABLE t_status (id INT PRIMARY KEY, v INT)",
    )
    .unwrap();

    let writes_before = global_status_value(&engine, &mut session, "Handler_write");
    let rows_ins_before = global_status_value(&engine, &mut session, "Innodb_rows_inserted");
    let commit_before = global_status_value(&engine, &mut session, "Handler_commit");

    exec(
        &engine,
        &mut session,
        "INSERT INTO t_status VALUES (1,10),(2,20),(3,30)",
    )
    .unwrap();

    let writes_after = global_status_value(&engine, &mut session, "Handler_write");
    let rows_ins_after = global_status_value(&engine, &mut session, "Innodb_rows_inserted");
    let commit_after = global_status_value(&engine, &mut session, "Handler_commit");

    assert!(
        writes_after >= writes_before + 3,
        "Handler_write should count 3 inserted rows ({writes_before} -> {writes_after})"
    );
    assert!(
        rows_ins_after >= rows_ins_before + 3,
        "Innodb_rows_inserted should count 3 rows ({rows_ins_before} -> {rows_ins_after})"
    );
    assert!(
        commit_after > commit_before,
        "Handler_commit should advance on the autocommit INSERT ({commit_before} -> {commit_after})"
    );
}

#[test]
fn show_audit_database_validation_preserves_empty_and_system_schemas() {
    std::fs::create_dir_all("/tmp/mydb").unwrap();
    let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();
    exec(&engine, &mut session, "CREATE DATABASE show_audit_empty").unwrap();
    for noun in [
        "TABLES",
        "FULL TABLES",
        "TABLE STATUS",
        "TRIGGERS",
        "SEQUENCES",
        "EVENTS",
    ] {
        let sql = format!("SHOW {noun} FROM no_such_show_audit_db");
        if noun == "EVENTS" {
            let QueryResponse::ResultSet(rs) = exec(&engine, &mut session, &sql).unwrap() else {
                panic!("{sql}");
            };
            assert!(rs.rows.is_empty());
        } else {
            let err = exec(&engine, &mut session, &sql).unwrap_err();
            assert_eq!(err.code(), 1049, "{sql}: {err:?}");
            assert!(err.message().contains("no_such_show_audit_db"));
        }
        let sql = format!("SHOW {noun} FROM SHOW_AUDIT_EMPTY LIKE '%'");
        let QueryResponse::ResultSet(rs) = exec(&engine, &mut session, &sql).unwrap() else {
            panic!("{sql}");
        };
        assert!(rs.rows.is_empty(), "{sql}");
        for database in ["information_schema", "performance_schema", "mysql", "sys"] {
            exec(
                &engine,
                &mut session,
                &format!("SHOW {noun} FROM {database}"),
            )
            .unwrap();
        }
        session.current_database.clear();
        let sql = format!("SHOW {noun}");
        assert_eq!(
            exec(&engine, &mut session, &sql).unwrap_err().code(),
            1046,
            "{sql}"
        );
        session.current_database = "test".into();
    }
    let QueryResponse::ResultSet(rs) = exec(
        &engine,
        &mut session,
        "SHOW OPEN TABLES FROM no_such_show_audit_db",
    )
    .unwrap() else {
        panic!("expected result set");
    };
    assert!(rs.rows.is_empty());
}

#[test]
fn show_audit_index_uses_second_database() {
    std::fs::create_dir_all("/tmp/mydb").unwrap();
    let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();
    for sql in [
        "CREATE DATABASE show_audit_first",
        "CREATE DATABASE show_audit_second",
        "CREATE TABLE show_audit_first.t (id INT PRIMARY KEY)",
        "CREATE TABLE show_audit_second.t (id INT, KEY idx_second (id))",
    ] {
        exec(&engine, &mut session, sql).unwrap();
    }
    for sql in [
        "SHOW INDEX FROM show_audit_first.t FROM show_audit_second",
        "SHOW KEYS IN missing_show_audit_db.t IN show_audit_second WHERE Key_name = 'idx_second'",
    ] {
        let QueryResponse::ResultSet(rs) = exec(&engine, &mut session, sql).unwrap() else {
            panic!("expected result set");
        };
        assert_eq!(rs.rows.len(), 1, "{sql}");
        assert_eq!(rs.rows[0][2], Value::String("idx_second".into()));
    }
}

#[test]
fn show_audit_profile_validates_execution_and_prepare() {
    std::fs::create_dir_all("/tmp/mydb").unwrap();
    let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();
    for sql in [
        "SHOW PROFILES",
        "SHOW PROFILE",
        "SHOW PROFILE CPU, BLOCK IO, CONTEXT SWITCHES, PAGE FAULTS, IPC, SWAPS, SOURCE, MEMORY, ALL FOR QUERY 1 LIMIT 2 OFFSET 1",
        "SHOW PROFILE FOR QUERY 0",
        "SHOW PROFILE FOR QUERY 2147483647",
        "SHOW PROFILE LIMIT 18446744073709551615",
        "SHOW PROFILE LIMIT 1, 2",
        "SHOW PROFILE CPU /* comment */ LIMIT 0",
        "SHOW/* comment */PROFILE CPU,IPC FOR/* comment */QUERY 1 LIMIT 0; /* tail */",
    ] {
        assert_eq!(exec(&engine, &mut session, sql).unwrap_err().code(),1235,"{sql}");
        assert_eq!(engine.describe_prepared_statement(&mut session,sql).unwrap_err().code(),1235,"{sql}");
    }
    for sql in [
        "SHOW PROFILE CPU BLKXJUNK",
        "SHOW PROFILE CPU MEMORY",
        "SHOW PROFILE CPU,",
        "SHOW PROFILE FOR QUERY",
        "SHOW PROFILE FOR QUERY -1",
        "SHOW PROFILE FOR QUERY 2147483648",
        "SHOW PROFILE LIMIT -1",
        "SHOW PROFILE LIMIT 1.5",
        "SHOW PROFILE LIMIT 18446744073709551616",
        "SHOW PROFILE OFFSET 1",
        "SHOW PROFILE LIMIT 1 OFFSET",
        "SHOW PROFILE LIMIT 1, 2 OFFSET 3",
        "SHOW PROFILE BLOCK",
        "SHOW PROFILE 'CPU'",
        "SHOW PROFILE ALL JUNK",
    ] {
        assert_eq!(
            exec(&engine, &mut session, sql).unwrap_err().code(),
            1064,
            "{sql}"
        );
        assert_eq!(
            engine
                .describe_prepared_statement(&mut session, sql)
                .unwrap_err()
                .code(),
            1064,
            "{sql}"
        );
    }
    for sql in ["SHOW PROFILEXYZ", "SHOW PROFILE2"] {
        assert!(exec(&engine, &mut session, sql).is_err(), "{sql}");
        assert!(
            engine
                .describe_prepared_statement(&mut session, sql)
                .is_err(),
            "{sql}"
        );
    }
}
