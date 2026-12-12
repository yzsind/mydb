//! Offline administrator recovery. This entry point never constructs a server.
pub mod context;

use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use crate::engine::auth::AccountKey;
use crate::storage::{Database, DurabilityMode, StartupValidationMode, StorageConfig};
use zeroize::Zeroizing;

const MAX_SECRET_BYTES: usize = 4096;
const HELP: &str = "Usage: wodenbase admin reset-root-password --data-dir PATH [--account-host HOST] [--unlock] [--password-stdin --yes]\nStop the server first. Run as the database directory owner. Interactive input uses a hidden terminal prompt. No configuration files or WB_* settings are read.\n";

#[derive(Debug)]
struct Options {
    data_dir: PathBuf,
    host: String,
    unlock: bool,
    stdin: bool,
}

#[derive(Debug)]
struct Failure {
    code: i32,
    message: String,
}
type Result<T> = std::result::Result<T, Failure>;
fn fail(code: i32, message: impl std::fmt::Display) -> Failure {
    Failure {
        code,
        message: message.to_string(),
    }
}

fn parse(args: Vec<OsString>) -> Result<Option<Options>> {
    if args.len() == 1 && matches!(args[0].to_str(), Some("--help" | "-h")) {
        return Ok(None);
    }
    let mut args = args.into_iter();
    if args.next().as_deref() != Some(std::ffi::OsStr::new("reset-root-password")) {
        return Err(fail(2, HELP));
    }
    let mut data_dir = None;
    let mut host = None;
    let mut unlock = false;
    let mut stdin = false;
    let mut yes = false;
    while let Some(arg) = args.next() {
        match arg.to_str() {
            Some("--help" | "-h") => return Ok(None),
            Some("--data-dir") if data_dir.is_none() => {
                data_dir = Some(PathBuf::from(
                    args.next()
                        .ok_or_else(|| fail(2, "--data-dir requires a path"))?,
                ));
            }
            Some("--account-host") if host.is_none() => {
                host = Some(
                    args.next()
                        .and_then(|s| s.into_string().ok())
                        .ok_or_else(|| fail(2, "--account-host requires UTF-8 text"))?,
                );
            }
            Some("--unlock") if !unlock => unlock = true,
            Some("--password-stdin") if !stdin => stdin = true,
            Some("--yes") if !yes => yes = true,
            _ => {
                return Err(fail(
                    2,
                    "unknown, duplicate or unsupported admin option; use --help",
                ))
            }
        }
    }
    if stdin != yes {
        return Err(fail(
            2,
            "--password-stdin requires --yes; --yes is only valid with --password-stdin",
        ));
    }
    let host = host.unwrap_or_else(|| "localhost".into());
    if host.is_empty()
        || host.len() > 255
        || host.chars().any(char::is_control)
        || host.contains('\\')
    {
        return Err(fail(2, "invalid account host"));
    }
    Ok(Some(Options {
        data_dir: data_dir.ok_or_else(|| fail(2, "explicit --data-dir is required"))?,
        host,
        unlock,
        stdin,
    }))
}

/// Must be called before threads, configuration bootstrap or cached settings.
/// main.rs is the sole production caller; tests exercise pure helpers instead.
///
/// # Safety
/// The caller must not have started threads: this removes inherited environment variables.
pub unsafe fn cli_main(args: Vec<OsString>) -> i32 {
    let options = match parse(args) {
        Ok(Some(options)) => options,
        Ok(None) => {
            print!("{HELP}");
            return 0;
        }
        Err(err) => {
            eprintln!("wodenbase admin: {}", err.message);
            return err.code;
        }
    };
    let initial_password = std::env::var_os("WB_ROOT_PASSWORD").is_some();
    // SAFETY: main dispatches here before starting any threads. Clearing every
    // WB_* variable also excludes repair/salvage and inherited test switches.
    for (name, _) in std::env::vars_os().filter(|(k, _)| k.to_string_lossy().starts_with("WB_")) {
        unsafe {
            std::env::remove_var(name);
        }
    }
    // Fixed maintenance budgets, independent of the service's inherited settings.
    unsafe {
        std::env::set_var("WB_MEMORY_TARGET", "268435456");
        std::env::set_var("WB_EXECUTOR_MEMORY_TARGET", "67108864");
    }
    if initial_password {
        eprintln!("wodenbase admin: WB_ROOT_PASSWORD ignored (initialization only)");
    }
    match run(options) {
        Ok(()) => 0,
        Err(err) => {
            eprintln!("wodenbase admin: {}", err.message);
            err.code
        }
    }
}

#[cfg(unix)]
fn check_owned(path: &Path, private: bool) -> Result<()> {
    use std::os::unix::fs::MetadataExt;
    let meta = fs::symlink_metadata(path).map_err(|e| fail(3, e))?;
    if meta.file_type().is_symlink()
        || (!meta.is_file() && !meta.is_dir())
        || meta.uid() != unsafe { libc::geteuid() }
        || meta.mode() & if private { 0o077 } else { 0o022 } != 0
    {
        return Err(fail(3, "run as the database owner; recovery paths must be owned, regular and protected from other users' writes"));
    }
    Ok(())
}

#[cfg(not(unix))]
fn check_owned(_path: &Path, _private: bool) -> Result<()> {
    Err(fail(
        3,
        "offline recovery requires supported OS ownership checks",
    ))
}

fn preflight(root: &Path) -> Result<context::Settings> {
    for name in [
        "",
        "system",
        "system/storage.control",
        "system/wodenbase.lock",
    ] {
        check_owned(&root.join(name), false)?;
    }
    if crate::storage::image_io::repository_ancestor(root).is_some() {
        return Err(fail(4, "cannot modify a backup repository"));
    }
    if let Some(image) = crate::storage::image::inspect(root).map_err(|e| fail(4, e))? {
        if image.state != crate::storage::image::State::Writable {
            return Err(fail(
                4,
                "cannot modify a backup image or incomplete restore",
            ));
        }
    }
    check_owned(&root.join("system/replication"), false)?;
    check_owned(&root.join("system/replication/role.json"), true)?;
    let role: crate::repl::role::RoleState = crate::storage::metadata::read_file(
        &root.join(crate::repl::role::ROLE_FILE),
        crate::storage::metadata::ROLE,
        crate::repl::role::REPLICATION_METADATA_VERSION as u16,
    )
    .map_err(|_| fail(4, "invalid or missing replication role metadata"))?;
    if role.metadata_version != crate::repl::role::REPLICATION_METADATA_VERSION
        || role.role == crate::repl::role::Role::Replica
        || role.write_fence.is_some()
        || role.promotion_pending
    {
        return Err(fail(
            4,
            "recovery requires an unfenced standalone or authoritative master",
        ));
    }
    let progress_path = root.join("system/replication/replica_progress.json");
    if progress_path.try_exists().map_err(|e| fail(4, e))? {
        check_owned(&progress_path, true)?;
        let progress: crate::repl::ReplicaProgress = crate::storage::metadata::read_file(
            &progress_path,
            crate::storage::metadata::PROGRESS,
            crate::storage::format_versions::REPLICA_PROGRESS_VERSION,
        )
        .map_err(|_| fail(4, "invalid retained replica progress"))?;
        // Completed promotions retain their former source progress. Admit only
        // a known parent timeline, never a directory masquerading as standalone.
        if role.role != crate::repl::role::Role::Master
            || role.cluster_uuid.is_empty()
            || progress.cluster_uuid != role.cluster_uuid
            || role.parent_timeline_uuid.as_deref() != Some(progress.timeline_uuid.as_str())
            || progress.timeline_uuid.is_empty()
            || progress.durable_applied_lsn > role.fork_lsn
        {
            return Err(fail(
                4,
                "retained replica progress does not match a completed master promotion",
            ));
        }
    }
    for name in [
        "system/replication/resync_required.json",
        "system/replication/base_backup_install.json",
    ] {
        if root.join(name).try_exists().map_err(|e| fail(4, e))? {
            return Err(fail(
                4,
                "replica progress or incomplete seed install requires normal recovery",
            ));
        }
    }
    let channels = root.join("system/replication/channels");
    match fs::read_dir(&channels) {
        Ok(mut entries) => {
            check_owned(&channels, false)?;
            if entries
                .next()
                .transpose()
                .map_err(|e| fail(4, e))?
                .is_some()
            {
                return Err(fail(4, "configured upstream replication channels are not supported; recover on the authoritative source"));
            }
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(fail(4, e)),
    }
    check_owned(&root.join(context::PATH), true)?;
    let settings = context::load(root).map_err(|e| fail(4, e))?;
    if settings.writes_forbidden {
        return Err(fail(
            4,
            "effective read-only policy forbids local recovery writes",
        ));
    }
    if settings.native_remote_confirmation || settings.binlog.semi_sync_source_enabled {
        return Err(fail(
            4,
            "offline recovery cannot satisfy remote commit confirmation requirements",
        ));
    }
    Ok(settings)
}

fn run(options: Options) -> Result<()> {
    let root = fs::canonicalize(&options.data_dir).map_err(|e| fail(4, e))?;
    let _ = preflight(&root)?;
    let _lock = crate::storage::dir_lock::DataDirLock::acquire_with_wait(&root, Duration::ZERO)
        .map_err(|_| {
            fail(
                3,
                "data directory is busy; stop the server before password recovery",
            )
        })?;
    let settings = preflight(&root)?;
    let control = crate::storage::control::Control::validate_existing(&root)
        .map_err(|e| fail(4, e))?
        .filter(|c| c.initialized)
        .ok_or_else(|| fail(4, "initialized database required"))?;
    let uuid: String = control.uuid.iter().map(|b| format!("{b:02x}")).collect();
    let operation: String = rand::random::<[u8; 16]>()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    let target = AccountKey::new("root", options.host);
    writeln!(io::stderr(), "Database: {}\nStorage UUID: {uuid}\nTarget: {}\nOperation: {operation}\nReplace primary and retained passwords; unlock: {}", root.display(), target.display(), options.unlock)
        .map_err(|e| fail(5,e))?;
    // This retains archive floors using the ordinary recovery admission path;
    // it does not start an archiver, receiver or any network listener.
    let _retention = crate::backup::prepare_archive_retention(&root).map_err(|e| fail(4, e))?;
    let mut config = StorageConfig::from_env();
    config.durability = DurabilityMode::Strict;
    config.startup_validation = StartupValidationMode::Full;
    config.startup_validate_indexes = true;
    config.buffer_pool_pages = 4096;
    config.buffer_pool_io_threads = 2;
    config.buffer_pool_prefetch_pages = 16;
    config.lock_wait = Duration::from_secs(1);
    config.undo_retention = Duration::from_millis(settings.undo_retention_ms);
    config.wal_segment_bytes = settings.wal_segment_bytes;
    let db = Arc::new(Database::open_for_admin(&root, config).map_err(|e| fail(4, e))?);
    db.set_undo_retention_guarantee(settings.undo_retention_guarantee)
        .map_err(|e| fail(4, e))?;
    context::restore_policy(&db, &settings)
        .map_err(|_| fail(4, "invalid recovery password policy"))?;
    crate::engine::executor::check_root_password_recovery_target(&db, &target, options.unlock)
        .map_err(|e| fail(2, e))?;
    let secret = if options.stdin {
        read_secret(io::stdin().lock())?
    } else {
        terminal_secret()?
    };
    let mut binlog = settings.binlog;
    // Strengthen recovery durability without changing normal startup settings.
    binlog.sync_binlog = 1;
    crate::binlog::init_for_admin(root.clone(), binlog).map_err(|e| fail(4, e))?;
    crate::binlog::restore_imported_gtids(&db).map_err(|e| fail(4, e))?;
    let mut audit = Audit::open(&root, &operation, &uuid, &target, options.unlock)?;
    let result =
        crate::engine::executor::recover_root_password(&db, &target, &secret, options.unlock);
    drop(secret);
    match result {
        Ok(()) => {
            audit.record("committed").map_err(|e| {
                fail(
                    6,
                    format!("password committed; audit completion failed: {e}"),
                )
            })?;
            writeln!(io::stdout(), "Password durably reset for {}. Operation: {operation}. Restart normally and verify login. TLS, host restrictions, grants and API keys remain unchanged.", target.display())
                .map_err(|_| fail(6, "password committed; success output failed"))?;
            Ok(())
        }
        Err((committing, err)) => {
            let status = if committing {
                "outcome_unknown"
            } else {
                "rejected"
            };
            let _ = audit.record(status);
            Err(fail(
                if committing { 6 } else { 2 },
                if committing {
                    format!("password may already have changed; preserve WAL/binlog and restart normally to resolve outcome (error {})", err.code())
                } else {
                    format!("password change rejected: {}", err.message())
                },
            ))
        }
    }
}

fn read_secret(mut reader: impl Read) -> Result<Zeroizing<String>> {
    let mut bytes = Zeroizing::new(Vec::new());
    reader
        .by_ref()
        .take((MAX_SECRET_BYTES + 3) as u64)
        .read_to_end(&mut bytes)
        .map_err(|_| fail(2, "cannot read password input"))?;
    if bytes.ends_with(b"\n") {
        bytes.pop();
        if bytes.ends_with(b"\r") {
            bytes.pop();
        }
    }
    validate_secret(&bytes)?;
    Ok(Zeroizing::new(
        String::from_utf8(bytes.to_vec()).map_err(|_| fail(2, "password must be UTF-8"))?,
    ))
}
fn validate_secret(bytes: &[u8]) -> Result<()> {
    if bytes.is_empty()
        || bytes.len() > MAX_SECRET_BYTES
        || bytes.iter().any(|b| matches!(b, 0 | b'\n' | b'\r'))
        || std::str::from_utf8(bytes).is_err()
    {
        return Err(fail(
            2,
            "password must be nonempty UTF-8, at most 4096 bytes, without NUL or line breaks",
        ));
    }
    Ok(())
}

#[cfg(unix)]
fn terminal_secret() -> Result<Zeroizing<String>> {
    use std::os::fd::AsRawFd;
    let mut tty = OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/tty")
        .map_err(|_| {
            fail(
                2,
                "no controlling terminal; use --password-stdin --yes explicitly",
            )
        })?;
    static INTERRUPTED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    INTERRUPTED.store(false, std::sync::atomic::Ordering::Relaxed);
    extern "C" fn interrupted(_: libc::c_int) {
        INTERRUPTED.store(true, std::sync::atomic::Ordering::Relaxed);
    }
    struct Signals(Vec<(libc::c_int, libc::sigaction)>);
    impl Drop for Signals {
        fn drop(&mut self) {
            for (signal, old) in &self.0 {
                unsafe {
                    libc::sigaction(*signal, old, std::ptr::null_mut());
                }
            }
        }
    }
    // Interrupt reads so terminal restoration also runs for external signals.
    let mut signals = Signals(Vec::new());
    for signal in [libc::SIGINT, libc::SIGTERM, libc::SIGHUP] {
        let mut action = unsafe { std::mem::zeroed::<libc::sigaction>() };
        let mut previous = unsafe { std::mem::zeroed::<libc::sigaction>() };
        action.sa_sigaction = interrupted as *const () as usize;
        if unsafe {
            libc::sigemptyset(&mut action.sa_mask);
            libc::sigaction(signal, &action, &mut previous)
        } != 0
        {
            return Err(fail(2, "cannot install terminal interruption handlers"));
        }
        signals.0.push((signal, previous));
    }
    let fd = tty.as_raw_fd();
    let mut old = unsafe { std::mem::zeroed::<libc::termios>() };
    if unsafe { libc::tcgetattr(fd, &mut old) } != 0 {
        return Err(fail(2, "cannot inspect terminal"));
    }
    struct Restore(i32, libc::termios);
    impl Drop for Restore {
        fn drop(&mut self) {
            unsafe {
                libc::tcsetattr(self.0, libc::TCSAFLUSH, &self.1);
            }
        }
    }
    let _restore = Restore(fd, old);
    let mut hidden = old;
    hidden.c_lflag &= !(libc::ECHO | libc::ICANON | libc::ISIG);
    hidden.c_cc[libc::VMIN] = 0;
    hidden.c_cc[libc::VTIME] = 1;
    if unsafe { libc::tcsetattr(fd, libc::TCSAFLUSH, &hidden) } != 0 {
        return Err(fail(2, "cannot hide terminal input"));
    }
    fn prompt(tty: &mut File, text: &[u8]) -> Result<Zeroizing<Vec<u8>>> {
        tty.write_all(text)
            .and_then(|_| tty.flush())
            .map_err(|_| fail(2, "cannot prompt for password"))?;
        let mut bytes = Zeroizing::new(Vec::new());
        loop {
            if INTERRUPTED.load(std::sync::atomic::Ordering::Relaxed) {
                return Err(fail(2, "password input interrupted"));
            }
            let mut byte = [0];
            if tty
                .read(&mut byte)
                .map_err(|_| fail(2, "password input interrupted"))?
                == 0
            {
                continue;
            }
            match byte[0] {
                b'\n' | b'\r' => break,
                3 | 4 => return Err(fail(2, "password input cancelled")),
                8 | 127 => {
                    while let Some(last) = bytes.pop() {
                        if last & 0xc0 != 0x80 {
                            break;
                        }
                    }
                }
                b => {
                    bytes.push(b);
                    if bytes.len() > MAX_SECRET_BYTES {
                        return Err(fail(2, "password input too long"));
                    }
                }
            }
        }
        tty.write_all(b"\n")
            .map_err(|_| fail(2, "cannot write terminal"))?;
        validate_secret(&bytes)?;
        Ok(bytes)
    }
    let first = prompt(&mut tty, b"New root password: ")?;
    let second = prompt(&mut tty, b"Confirm password: ")?;
    if first.as_slice() != second.as_slice() {
        return Err(fail(2, "password confirmation does not match"));
    }
    Ok(Zeroizing::new(
        String::from_utf8(first.to_vec()).map_err(|_| fail(2, "password must be UTF-8"))?,
    ))
}
#[cfg(not(unix))]
fn terminal_secret() -> Result<Zeroizing<String>> {
    Err(fail(
        2,
        "interactive input is not supported on this platform",
    ))
}

struct Audit {
    file: File,
    base: serde_json::Value,
}
impl Audit {
    fn open(
        root: &Path,
        operation: &str,
        uuid: &str,
        target: &AccountKey,
        unlock: bool,
    ) -> Result<Self> {
        let path = root.join("system/admin-recovery-audit.jsonl");
        let mut options = OpenOptions::new();
        options.append(true).create(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
        }
        let file = options.open(&path).map_err(|e| fail(5, e))?;
        check_owned(&path, true)?;
        let mut audit = Self {
            file,
            base: serde_json::json!({
                "operation": operation, "storage_uuid": uuid, "user": target.user,
                "host": target.host, "unlock": unlock, "os_user": os_user(),
            }),
        };
        audit.record("attempt").map_err(|e| fail(5, e))?;
        crate::platform::fs::sync_path(root.join("system").as_path()).map_err(|e| fail(5, e))?;
        Ok(audit)
    }
    fn record(&mut self, outcome: &str) -> io::Result<()> {
        let mut record = self.base.clone();
        record["outcome"] = outcome.into();
        record["unix_ms"] = crate::storage::naming::current_unix_ms().into();
        serde_json::to_writer(&mut self.file, &record)?;
        self.file.write_all(b"\n")?;
        crate::platform::fs::sync_full_file(&self.file)
    }
}
fn os_user() -> u32 {
    #[cfg(unix)]
    {
        unsafe { libc::geteuid() }
    }
    #[cfg(not(unix))]
    {
        0
    }
}

#[cfg(test)]
mod tests;
