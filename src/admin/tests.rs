use super::*;
use crate::engine::auth::{account_id, verify_plaintext_auth_string};
use crate::engine::sysvar::{registry::registry, Scope, SetScope, SysVarValue};
use crate::engine::{SessionContext, StorageQueryEngine};

fn directory() -> tempfile::TempDir {
    let base = Path::new("/tmp/mydb/root-password-recovery");
    fs::create_dir_all(base).unwrap();
    tempfile::Builder::new()
        .prefix("unit-")
        .tempdir_in(base)
        .unwrap()
}
fn engine(path: &Path) -> StorageQueryEngine {
    let mut config = StorageConfig::from_env();
    config.durability = DurabilityMode::Strict;
    config.buffer_pool_pages = 512;
    StorageQueryEngine::open_with_storage_config_without_background_workers(path, config).unwrap()
}
fn sql(engine: &StorageQueryEngine, text: &str) {
    engine
        .execute_with_session(&mut SessionContext::system_default(), text)
        .unwrap();
}

#[test]
fn password_input_is_bounded_and_preserves_spaces() {
    for (input, expected) in [
        (b" secret \r\n".as_slice(), " secret "),
        ("密码\n".as_bytes(), "密码"),
        (b"no-newline", "no-newline"),
    ] {
        assert_eq!(read_secret(input).unwrap().as_str(), expected);
    }
    for input in [
        b"".as_slice(),
        b"\n",
        b"a\nb",
        b"a\0b",
        b"a\rb",
        &[255],
        &vec![b'x'; MAX_SECRET_BYTES + 1],
    ] {
        assert!(read_secret(input).is_err());
    }
    assert!(read_secret(vec![b'x'; MAX_SECRET_BYTES].as_slice()).is_ok());
    let args = |a: &[&str]| a.iter().map(OsString::from).collect();
    assert!(parse(args(&[
        "reset-root-password",
        "--data-dir",
        "/somewhere",
        "--password-stdin"
    ]))
    .is_err());
    assert!(parse(args(&[
        "reset-root-password",
        "--data-dir",
        "/somewhere",
        "--config",
        "x"
    ]))
    .is_err());
    assert!(parse(args(&[
        "reset-root-password",
        "--data-dir",
        "/somewhere",
        "--password-stdin",
        "--yes"
    ]))
    .is_ok());
    assert!(parse(args(&["reset-root-password"])).is_err());
}

#[test]
fn reset_all_plugins_discards_both_old_credentials_and_preserves_account_policy() {
    for plugin in [
        "mysql_native_password",
        "caching_sha2_password",
        "sha256_password",
    ] {
        let dir = directory();
        let engine = engine(dir.path());
        let db = engine.db_handle();
        let target = AccountKey::new("root", "localhost");
        sql(
            &engine,
            &format!("ALTER USER 'root'@'localhost' IDENTIFIED WITH {plugin} BY 'old-first'"),
        );
        sql(
            &engine,
            "ALTER USER 'root'@'localhost' IDENTIFIED BY 'old-second' RETAIN CURRENT PASSWORD",
        );
        sql(
            &engine,
            "CREATE USER 'root'@'%' IDENTIFIED BY 'remote-secret'",
        );
        db.mutate_auth_catalog(|auth| {
            let a = auth.accounts.get_mut(&account_id(&target)).unwrap();
            a.password_expired = true;
            a.password_require_current = Some(true);
            a.password_reuse_history = Some(5);
            a.max_questions = 17;
            a.max_user_connections = 7;
            a.failed_login_count = 3;
            a.locked_until_ms = Some(u64::MAX);
            a.ssl_type = crate::engine::auth::SslRequirement::Ssl;
            a.user_attributes_json = Some("{\"keep\":true}".into());
            Ok(())
        })
        .unwrap();
        let before = db.auth_catalog();
        crate::engine::executor::recover_root_password(db, &target, "new-secret-42", false)
            .unwrap();
        let after = db.auth_catalog();
        let a = after.accounts.get(&account_id(&target)).unwrap();
        assert!(verify_plaintext_auth_string(
            plugin,
            &a.authentication_string,
            "new-secret-42"
        ));
        for old in ["old-first", "old-second"] {
            assert!(!verify_plaintext_auth_string(
                plugin,
                &a.authentication_string,
                old
            ));
        }
        assert!(a.secondary_authentication_string.is_none());
        assert!(!a.password_expired);
        assert_eq!(a.failed_login_count, 0);
        assert_eq!(a.locked_until_ms, None);
        assert_eq!(a.password_require_current, Some(true));
        assert_eq!(a.password_reuse_history, Some(5));
        assert_eq!(a.ssl_type, crate::engine::auth::SslRequirement::Ssl);
        assert_eq!(a.max_questions, 17);
        assert_eq!(a.max_user_connections, 7);
        assert_eq!(a.user_attributes_json.as_deref(), Some("{\"keep\":true}"));
        assert_eq!(
            after
                .accounts
                .get(&account_id(&AccountKey::new("root", "%"))),
            before
                .accounts
                .get(&account_id(&AccountKey::new("root", "%")))
        );
        assert_eq!(
            serde_json::to_value(&after.grants).unwrap(),
            serde_json::to_value(&before.grants).unwrap()
        );
        assert!(
            crate::engine::executor::recover_root_password(db, &target, "old-second", false)
                .is_err()
        );
        assert!(
            crate::engine::executor::recover_root_password(db, &target, &"x".repeat(257), false)
                .is_err()
                || plugin == "mysql_native_password"
        );
    }
}

#[test]
fn recovery_unlock_is_explicit_and_missing_accounts_are_not_bootstrapped() {
    let dir = directory();
    let engine = engine(dir.path());
    let db = engine.db_handle();
    let target = AccountKey::new("root", "localhost");
    sql(&engine, "ALTER USER 'root'@'localhost' ACCOUNT LOCK");
    let before = db.auth_catalog();
    assert!(crate::engine::executor::recover_root_password(db, &target, "changed", false).is_err());
    assert!(Arc::ptr_eq(&before, &db.auth_catalog()));
    crate::engine::executor::recover_root_password(db, &target, "changed", true).unwrap();
    assert!(
        !db.auth_catalog()
            .accounts
            .get(&account_id(&target))
            .unwrap()
            .account_locked
    );
    sql(&engine, "DROP USER 'root'@'localhost'");
    assert!(
        crate::engine::executor::recover_root_password(db, &target, "changed-again", true).is_err()
    );
    assert!(!db
        .auth_catalog()
        .accounts
        .contains_key(&account_id(&target)));
}

#[test]
fn recovery_auth_rollback_and_restart_preserve_whole_credentials() {
    for stage in ["before_dd", "after_dd_rows"] {
        let dir = directory();
        let engine = engine(dir.path());
        let db = engine.db_handle();
        let target = AccountKey::new("root", "localhost");
        sql(
            &engine,
            "ALTER USER 'root'@'localhost' IDENTIFIED BY 'retained'",
        );
        sql(
            &engine,
            "ALTER USER 'root'@'localhost' IDENTIFIED BY 'primary' RETAIN CURRENT PASSWORD",
        );
        let before = db
            .auth_catalog()
            .accounts
            .get(&account_id(&target))
            .unwrap()
            .clone();
        crate::engine::auth::test_faults::with_failure(stage, || {
            assert!(
                crate::engine::executor::recover_root_password(db, &target, "new-pass", false)
                    .is_err()
            );
        });
        assert_eq!(
            *db.auth_catalog()
                .accounts
                .get(&account_id(&target))
                .unwrap(),
            before
        );
        drop(engine);
        let reopened = engine_for_reopen(dir.path());
        assert_eq!(
            *reopened
                .auth_catalog()
                .accounts
                .get(&account_id(&target))
                .unwrap(),
            before
        );
    }
}
fn engine_for_reopen(path: &Path) -> Database {
    let mut config = StorageConfig::from_env();
    config.durability = DurabilityMode::Strict;
    config.buffer_pool_pages = 512;
    Database::open_with_config(path, config).unwrap()
}

#[test]
fn recovery_binlog_sql_replays_password_and_secondary_removal_atomically() {
    let dir = directory();
    let source_engine = engine(dir.path());
    let db = source_engine.db_handle();
    let target = AccountKey::new("root", "localhost");
    sql(
        &source_engine,
        "ALTER USER 'root'@'localhost' IDENTIFIED BY 'before' RETAIN CURRENT PASSWORD",
    );
    crate::engine::executor::recover_root_password(db, &target, "after-secret", false).unwrap();
    let source = "ALTER USER 'root'@'localhost' IDENTIFIED BY 'placeholder', 'root'@'localhost' DISCARD OLD PASSWORD ACCOUNT UNLOCK";
    let replay = crate::engine::executor::credential_safe_binlog_sql_from_catalog(
        &db.auth_catalog(),
        &target,
        source,
    )
    .unwrap();
    assert!(!replay.contains("after-secret"));
    assert!(!replay.contains("placeholder"));
    let replica_dir = directory();
    let replica = engine(replica_dir.path());
    sql(
        &replica,
        "ALTER USER 'root'@'localhost' IDENTIFIED BY 'replica-old' RETAIN CURRENT PASSWORD",
    );
    sql(&replica, &replay);
    let auth = replica.db_handle().auth_catalog();
    let a = auth.accounts.get(&account_id(&target)).unwrap();
    assert!(verify_plaintext_auth_string(
        &a.plugin,
        &a.authentication_string,
        "after-secret"
    ));
    assert!(a.secondary_authentication_string.is_none());
    assert!(!a.account_locked);
}

#[test]
fn recovery_context_tracks_effective_global_changes_but_not_persist_only() {
    let dir = directory();
    let engine = engine(dir.path());
    let db = engine.db_handle();
    context::finish_startup(db, false).unwrap();
    let initial = context::load(dir.path()).unwrap();
    let mut sys = SessionContext::system_default();
    registry()
        .write(
            "password_history",
            SetScope::Global,
            &mut sys,
            Some(db),
            SysVarValue::UInt(7),
        )
        .unwrap();
    assert_eq!(
        context::load(dir.path()).unwrap().policy["password_history"],
        "7"
    );
    registry()
        .write(
            "password_history",
            SetScope::PersistOnly,
            &mut sys,
            Some(db),
            SysVarValue::UInt(12),
        )
        .unwrap();
    assert_eq!(
        context::load(dir.path()).unwrap().policy["password_history"],
        "7"
    );
    let pending = context::before_change(Some(db), "password_history")
        .unwrap()
        .unwrap();
    assert!(context::load(dir.path()).is_err());
    drop(pending);
    assert!(context::load(dir.path()).is_err());
    context::finish_startup(db, initial.native_remote_confirmation).unwrap();
    context::begin_startup(dir.path()).unwrap();
    assert!(context::load(dir.path()).is_err());
    context::finish_startup(db, false).unwrap();
    let bytes = fs::read(dir.path().join(context::PATH)).unwrap();
    let mut bad = bytes.clone();
    bad[0] = b'!';
    fs::write(dir.path().join(context::PATH), bad).unwrap();
    assert!(context::load(dir.path()).is_err());
    fs::write(dir.path().join(context::PATH), bytes).unwrap();
    assert!(context::load(dir.path()).is_ok());
    assert_eq!(
        registry()
            .read("password_history", Scope::Global, None, Some(db))
            .unwrap(),
        SysVarValue::UInt(7)
    );
}

#[test]
fn reset_enforces_installed_strength_policy_and_exact_root_host() {
    let dir = directory();
    let engine = engine(dir.path());
    let db = engine.db_handle();
    sql(
        &engine,
        "CREATE USER 'root'@'127.0.0.1' IDENTIFIED BY 'old-local'",
    );
    sql(
        &engine,
        "INSTALL COMPONENT 'file://component_validate_password'",
    );
    sql(&engine, "SET GLOBAL validate_password.policy = 'MEDIUM'");
    sql(&engine, "SET GLOBAL validate_password.length = 12");
    let target = AccountKey::new("root", "127.0.0.1");
    let before = db.auth_catalog();
    assert!(crate::engine::executor::recover_root_password(db, &target, "weak", false).is_err());
    assert!(Arc::ptr_eq(&before, &db.auth_catalog()));
    crate::engine::executor::recover_root_password(db, &target, "Strong-Changed42!", false)
        .unwrap();
    assert_eq!(
        before
            .accounts
            .get(&account_id(&AccountKey::new("root", "localhost"))),
        db.auth_catalog()
            .accounts
            .get(&account_id(&AccountKey::new("root", "localhost")))
    );
}

#[test]
fn unclean_exit_at_auth_commit_boundaries_recovers_atomic_old_or_new_state() {
    use std::process::Command;
    let target = AccountKey::new("root", "localhost");
    for (stage, committed) in [
        ("before_dd", false),
        ("after_dd_rows", false),
        ("after_durable", true),
        ("after_publish", true),
    ] {
        let dir = directory();
        {
            let engine = engine(dir.path());
            sql(
                &engine,
                "ALTER USER 'root'@'localhost' IDENTIFIED BY 'prior-retained'",
            );
            sql(&engine, "ALTER USER 'root'@'localhost' IDENTIFIED BY 'prior-primary' RETAIN CURRENT PASSWORD");
        }
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "admin::tests::auth_crash_child",
                "--ignored",
                "--nocapture",
            ])
            .env("WB_ADMIN_TEST_DIR", dir.path())
            .env("WB_AUTH_TEST_CRASH_STAGE", stage)
            .output()
            .unwrap();
        assert_eq!(
            output.status.code(),
            Some(73),
            "{stage}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let db = engine_for_reopen(dir.path());
        let auth = db.auth_catalog();
        let a = auth.accounts.get(&account_id(&target)).unwrap();
        assert_eq!(
            verify_plaintext_auth_string(&a.plugin, &a.authentication_string, "after-crash"),
            committed,
            "{stage}"
        );
        assert_eq!(
            verify_plaintext_auth_string(&a.plugin, &a.authentication_string, "prior-primary"),
            !committed,
            "{stage}"
        );
        assert_eq!(
            a.secondary_authentication_string.is_some(),
            !committed,
            "{stage}"
        );
    }
}

#[test]
#[ignore = "subprocess crash helper; invoked by unclean_exit_at_auth_commit_boundaries_recovers_atomic_old_or_new_state"]
fn auth_crash_child() {
    let path =
        std::env::var_os("WB_ADMIN_TEST_DIR").expect("parent supplies an isolated directory");
    let engine = engine(Path::new(&path));
    crate::engine::executor::recover_root_password(
        engine.db_handle(),
        &AccountKey::new("root", "localhost"),
        "after-crash",
        false,
    )
    .unwrap();
    panic!("crash hook did not fire");
}

#[test]
fn recovery_admission_rejects_replica_fences_channels_and_remote_commit_contracts() {
    let dir = directory();
    let engine = engine(dir.path());
    let db = engine.db_handle();
    let role = crate::repl::role::RoleState::new_standalone();
    crate::repl::role::save(dir.path(), &role).unwrap();
    context::finish_startup(db, false).unwrap();
    assert!(preflight(dir.path()).is_ok());
    let mut replica = role.clone();
    replica.role = crate::repl::role::Role::Replica;
    crate::repl::role::save(dir.path(), &replica).unwrap();
    assert_eq!(preflight(dir.path()).err().unwrap().code, 4);
    let mut fenced = role.clone();
    fenced.promotion_pending = true;
    crate::repl::role::save(dir.path(), &fenced).unwrap();
    assert_eq!(preflight(dir.path()).err().unwrap().code, 4);
    crate::repl::role::save(dir.path(), &role).unwrap();
    context::finish_startup(db, true).unwrap();
    assert_eq!(preflight(dir.path()).err().unwrap().code, 4);
    context::finish_startup(db, false).unwrap();
    let channels = dir.path().join("system/replication/channels");
    fs::create_dir_all(&channels).unwrap();
    fs::write(
        channels.join("stopped.json"),
        b"invalid channel still blocks local edits",
    )
    .unwrap();
    assert_eq!(preflight(dir.path()).err().unwrap().code, 4);
}

#[test]
fn recovery_context_rejects_foreign_identity_and_unknown_version() {
    let dir = directory();
    let engine = engine(dir.path());
    context::finish_startup(engine.db_handle(), false).unwrap();
    let path = dir.path().join(context::PATH);
    let record: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    let mut payload = record["payload"].clone();
    let old = payload["storage_uuid"][0].as_u64().unwrap();
    payload["storage_uuid"][0] = (old ^ 1).into();
    fs::write(
        &path,
        crate::storage::metadata::encode(crate::storage::metadata::ADMIN_RECOVERY, 1, &payload)
            .unwrap(),
    )
    .unwrap();
    assert!(context::load(dir.path()).is_err());
    fs::write(
        &path,
        crate::storage::metadata::encode(
            crate::storage::metadata::ADMIN_RECOVERY,
            2,
            &record["payload"],
        )
        .unwrap(),
    )
    .unwrap();
    assert!(context::load(dir.path()).is_err());
}

#[test]
fn recovery_requires_a_distinct_password_even_when_history_is_disabled() {
    let dir = directory();
    let engine = engine(dir.path());
    let db = engine.db_handle();
    sql(
        &engine,
        "ALTER USER 'root'@'localhost' IDENTIFIED BY 'retained-zero-history' PASSWORD HISTORY 0",
    );
    sql(&engine, "ALTER USER 'root'@'localhost' IDENTIFIED BY 'primary-zero-history' RETAIN CURRENT PASSWORD");
    let target = AccountKey::new("root", "localhost");
    let before = db.auth_catalog();
    for old in ["primary-zero-history", "retained-zero-history"] {
        assert!(crate::engine::executor::recover_root_password(db, &target, old, false).is_err());
        assert!(Arc::ptr_eq(&before, &db.auth_catalog()));
    }
    crate::engine::executor::recover_root_password(db, &target, "distinct-new-password", false)
        .unwrap();
}

#[test]
fn recovery_admits_completed_promotion_but_rejects_unrelated_progress() {
    let dir = directory();
    let engine = engine(dir.path());
    let mut role = crate::repl::role::RoleState::new_standalone();
    role.cluster_uuid = "known-cluster".into();
    role.timeline_uuid = "parent-timeline".into();
    role.role = crate::repl::role::Role::Replica;
    crate::repl::role::save(dir.path(), &role).unwrap();
    engine.db_handle().set_physical_replica_mode(true).unwrap();
    context::finish_startup(engine.db_handle(), false).unwrap();
    engine.db_handle().set_physical_replica_mode(false).unwrap();
    role.promote_to_master_at(40);
    crate::repl::role::save(dir.path(), &role).unwrap();
    let mut progress = crate::repl::ReplicaProgress {
        cluster_uuid: "known-cluster".into(),
        timeline_uuid: "parent-timeline".into(),
        received_lsn: 40,
        applied_lsn: 40,
        durable_lsn: 40,
        durable_applied_lsn: 40,
        ..Default::default()
    };
    crate::repl::replica::progress::save_progress(dir.path(), &progress).unwrap();
    assert!(preflight(dir.path()).is_ok());
    progress.timeline_uuid = "unrelated-timeline".into();
    crate::repl::replica::progress::save_progress(dir.path(), &progress).unwrap();
    assert_eq!(preflight(dir.path()).err().unwrap().code, 4);
}
