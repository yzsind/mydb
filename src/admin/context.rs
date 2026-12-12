//! Node-local, fail-closed recovery contract. Pending records never authorize writes.
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Mutex, MutexGuard};

use serde::{Deserialize, Serialize};

use crate::engine::sysvar::{registry::registry, Scope, SysVarValue};
use crate::storage::{control::Control, Database};
use crate::types::QueryError;

pub(crate) const PATH: &str = "system/admin-recovery.json";
const VERSION: u16 = 1;
static UPDATE: Mutex<()> = Mutex::new(());
const POLICY_NAMES: &[&str] = &[
    "password_history",
    "password_reuse_interval",
    "password_require_current",
    "validate_password.policy",
    "validate_password.length",
    "validate_password.mixed_case_count",
    "validate_password.number_count",
    "validate_password.special_char_count",
    "validate_password.check_user_name",
];

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Settings {
    pub binlog: crate::binlog::BinlogConfig,
    pub native_remote_confirmation: bool,
    pub writes_forbidden: bool,
    pub policy: BTreeMap<String, String>,
    pub undo_retention_ms: u64,
    pub undo_segment_bytes: u64,
    pub undo_tablespace_max_bytes: u64,
    pub wal_segment_bytes: u64,
    pub undo_retention_guarantee: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    storage_uuid: [u8; 16],
    settings: Option<Settings>,
}

pub(crate) fn failure(message: impl std::fmt::Display) -> QueryError {
    crate::error::catalog::ER_GET_ERRNO.error(format!("admin recovery: {message}"))
}

fn identity(path: &Path) -> Result<[u8; 16], QueryError> {
    let control = Control::validate_existing(path)?
        .filter(|c| c.initialized)
        .ok_or_else(|| failure("an initialized existing database is required"))?;
    Ok(control.uuid)
}

fn save(path: &Path, settings: Option<Settings>) -> Result<(), QueryError> {
    let record = Record {
        storage_uuid: identity(path)?,
        settings,
    };
    let bytes = crate::storage::metadata::encode(
        crate::storage::metadata::ADMIN_RECOVERY,
        VERSION,
        &record,
    )
    .map_err(|_| failure("cannot encode recovery context"))?;
    let target = path.join(PATH);
    crate::repl::durable::atomic_write_sync(&target, &target.with_extension("tmp"), &bytes)
        .map_err(|e| failure(format!("cannot persist recovery context: {e}")))
}

pub(crate) fn load(path: &Path) -> Result<Settings, QueryError> {
    let record: Record = crate::storage::metadata::read_file(
        &path.join(PATH), crate::storage::metadata::ADMIN_RECOVERY, VERSION,
    ).map_err(|_| failure("recovery context missing, corrupt or unsupported; start the server normally to regenerate it"))?;
    if record.storage_uuid != identity(path)? {
        return Err(failure("recovery context belongs to a different database"));
    }
    let settings = record.settings.ok_or_else(|| {
        failure(
            "recovery context update was interrupted; start the server normally to regenerate it",
        )
    })?;
    if settings.policy.len() != POLICY_NAMES.len()
        || POLICY_NAMES
            .iter()
            .any(|n| !settings.policy.contains_key(*n))
    {
        return Err(failure("incomplete password policy in recovery context"));
    }
    Ok(settings)
}

fn snapshot(db: &Database, native_remote_confirmation: bool) -> Result<Settings, QueryError> {
    let policy = POLICY_NAMES
        .iter()
        .map(|name| {
            registry()
                .read(name, Scope::Global, None, Some(db))
                .map(|v| ((*name).to_owned(), v.to_display_string()))
        })
        .collect::<Result<_, _>>()?;
    Ok(Settings {
        binlog: crate::binlog::config_snapshot(),
        // Role-derived read-only state is checked against authoritative role
        // metadata at admission, so a completed promotion cannot leave a stale
        // replica-only restriction in this node-local settings snapshot.
        writes_forbidden: crate::engine::sysvar::builtin::replication::super_read_only()
            || crate::replication::replica_read_only(),
        native_remote_confirmation,
        policy,
        undo_retention_ms: db.undo_retention_ms(),
        undo_segment_bytes: db.undo_segment_bytes(),
        undo_tablespace_max_bytes: db.undo_tablespace_max_bytes(),
        wal_segment_bytes: db.admin_wal_segment_bytes(),
        undo_retention_guarantee: db.undo_retention_guarantee(),
    })
}

/// Invalidate the old boot's settings before any new configuration can take effect.
pub fn begin_startup(path: &Path) -> Result<(), QueryError> {
    let _guard = UPDATE
        .lock()
        .map_err(|_| failure("context lock poisoned"))?;
    if Control::validate_existing(path)?.is_some_and(|c| c.initialized) {
        save(path, None)?;
    }
    Ok(())
}

/// Publish only after effective startup settings and local binlog identity are known.
pub fn finish_startup(db: &Database, native_remote_confirmation: bool) -> Result<(), QueryError> {
    let _guard = UPDATE
        .lock()
        .map_err(|_| failure("context lock poisoned"))?;
    save(
        db.data_dir(),
        Some(snapshot(db, native_remote_confirmation)?),
    )
}

pub(crate) fn restore_policy(db: &Database, settings: &Settings) -> Result<(), QueryError> {
    let mut session = crate::engine::SessionContext::system_default();
    for (name, value) in &settings.policy {
        registry().write(
            name,
            crate::engine::sysvar::SetScope::Global,
            &mut session,
            Some(db),
            SysVarValue::String(value.clone()),
        )?;
    }
    Ok(())
}

pub(crate) struct Change<'a> {
    _guard: MutexGuard<'static, ()>,
    db: &'a Database,
    native_remote_confirmation: Option<bool>,
}

impl Change<'_> {
    pub(crate) fn finish(self) -> Result<(), QueryError> {
        if let Some(remote) = self.native_remote_confirmation {
            save(self.db.data_dir(), Some(snapshot(self.db, remote)?))?;
        }
        Ok(())
    }
}

/// A durable pending record precedes activation. Failure leaves recovery disabled,
/// including a crash between a SET backend and the final context publication.
pub(crate) fn before_change<'a>(
    db: Option<&'a Database>,
    name: &str,
) -> Result<Option<Change<'a>>, QueryError> {
    let relevant = POLICY_NAMES.contains(&name)
        || name.starts_with("rpl_semi_sync_")
        || matches!(
            name,
            "sync_binlog"
                | "binlog_expire_logs_seconds"
                | "max_binlog_size"
                | "log_replica_updates"
                | "log_slave_updates"
                | "wb_undo_retention_ms"
                | "wb_undo_segment_bytes"
                | "wb_undo_tablespace_max_bytes"
                | "wb_undo_retention_guarantee"
                | "super_read_only"
                | "read_only"
                | "wb_replica_read_only"
        );
    let Some(db) =
        db.filter(|db| relevant && db.open_mode() == crate::storage::DatabaseOpenMode::ReadWrite)
    else {
        return Ok(None);
    };
    let guard = UPDATE
        .lock()
        .map_err(|_| failure("context lock poisoned"))?;
    // Serialize backend activation even during startup or after a failed update.
    // Final startup publication must not race an untracked global change.
    let native_remote_confirmation = if db.data_dir().join(PATH).try_exists().map_err(failure)? {
        if let Ok(settings) = load(db.data_dir()) {
            save(db.data_dir(), None)?;
            Some(settings.native_remote_confirmation)
        } else {
            None
        }
    } else {
        None
    };
    Ok(Some(Change {
        _guard: guard,
        db,
        native_remote_confirmation,
    }))
}
