use super::coordinator::{Coordinator, Policy};
use super::*;
use crate::engine::{SessionContext, StorageQueryEngine};

fn root() -> tempfile::TempDir {
    let path = Path::new("/tmp/mydb/bug-hunt-followup-20261209/tests");
    fs::create_dir_all(path).unwrap();
    tempfile::tempdir_in(path).unwrap()
}

fn terminal(c: &Arc<Coordinator>, id: &str) -> coordinator::Job {
    let deadline = Instant::now() + crate::util::file::test_wait_timeout(Duration::from_secs(60));
    loop {
        let job = c.jobs().into_iter().find(|j| j.id == id).unwrap();
        if job.state != "RUNNING" {
            return job;
        }
        assert!(Instant::now() < deadline, "{job:?}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn hunt1209_initial_drain_outlives_final_freeze_budget() {
    let root = root();
    let e = Arc::new(StorageQueryEngine::open(root.path().join("source")).unwrap());
    e.execute("CREATE TABLE t(id INT PRIMARY KEY)").unwrap();
    let mut session = SessionContext::default();
    e.execute_with_session(&mut session, "START TRANSACTION")
        .unwrap();
    e.execute_with_session(&mut session, "INSERT INTO t VALUES(7)")
        .unwrap();
    let (start, begun) = std::sync::mpsc::channel();
    let writer = {
        let e = e.clone();
        std::thread::spawn(move || {
            begun.recv().unwrap();
            std::thread::sleep(Duration::from_millis(1300));
            e.execute_with_session(&mut session, "ROLLBACK").unwrap();
        })
    };
    let mut start = Some(start);
    let result = create_backup(
        e.db_handle(),
        &BackupRequest {
            repository: root.path().join("image"),
        },
        &random_uuid(),
        &AtomicBool::new(false),
        |phase, _, _| {
            if phase == "INITIAL_SNAPSHOT" {
                start.take().unwrap().send(()).unwrap();
            }
        },
    );
    writer.join().unwrap();
    result.unwrap();
    let image = StorageQueryEngine::open(root.path().join("image")).unwrap();
    let QueryResponse::ResultSet(rows) = image.execute("SELECT COUNT(*) FROM t").unwrap() else {
        panic!()
    };
    assert_eq!(rows.rows[0][0].to_display_string(), "0");
    image.shutdown().unwrap();
    e.shutdown().unwrap();
}

#[test]
fn hunt1209_initial_drain_cancellation_reopens_admission() {
    let root = root();
    let e = StorageQueryEngine::open(root.path().join("source")).unwrap();
    e.execute("CREATE TABLE t(id INT PRIMARY KEY)").unwrap();
    let mut session = SessionContext::default();
    e.execute_with_session(&mut session, "START TRANSACTION")
        .unwrap();
    e.execute_with_session(&mut session, "INSERT INTO t VALUES(7)")
        .unwrap();
    let cancel = AtomicBool::new(false);
    let error = create_backup(
        e.db_handle(),
        &BackupRequest {
            repository: root.path().join("image"),
        },
        &random_uuid(),
        &cancel,
        |phase, _, _| {
            if phase == "INITIAL_SNAPSHOT" {
                cancel.store(true, Ordering::Release);
            }
        },
    )
    .unwrap_err();
    assert!(error.message().contains("cancelled"));
    e.execute_with_session(&mut session, "ROLLBACK").unwrap();
    e.execute("INSERT INTO t VALUES(8)").unwrap();
    assert!(!e.db_handle().capture.active.load(Ordering::Acquire));
    assert!(e.db_handle().capture.floor().is_none());
    e.shutdown().unwrap();
}

#[test]
fn hunt1209_missing_repository_can_be_discarded_using_status_uri() {
    let root = root();
    let e = StorageQueryEngine::open(root.path().join("source")).unwrap();
    e.execute("CREATE TABLE t(id INT PRIMARY KEY)").unwrap();
    let c = Coordinator::get(e.db_handle()).unwrap();
    let repo = root.path().join("repo");
    c.configure(&repo, Policy::Manual, false, None).unwrap();
    let job = c.backup(&repo).unwrap();
    assert_eq!(terminal(&c, &job.id).state, "COMPLETED");
    let QueryResponse::ResultSet(status) = e.execute("SHOW WB BACKUP STATUS").unwrap() else {
        panic!()
    };
    let uri = status
        .rows
        .iter()
        .find(|r| r[0].to_display_string() == "Repository_URI")
        .expect("status must identify the bound target")[1]
        .to_display_string();
    fs::rename(&repo, root.path().join("detached")).unwrap();
    assert!(c
        .configure(&root.path().join("other"), Policy::Disabled, true, None)
        .is_err());
    e.execute(&format!(
        "ALTER WB BACKUP TO '{uri}' SET WAL_ARCHIVE=DISABLED, DISCARD_PENDING=TRUE"
    ))
    .unwrap();
    assert!(e.db_handle().capture.floor().is_none());
    assert_eq!(
        c.control.lock().unwrap().as_ref().unwrap().effective,
        Policy::Disabled
    );
    c.shutdown().unwrap();
    e.shutdown().unwrap();
}

#[test]
fn hunt1209_valid_backup_sql_under_wal_pressure_is_not_a_parse_error() {
    let root = root();
    let e = StorageQueryEngine::open(root.path().join("source")).unwrap();
    e.execute("CREATE TABLE t(id INT PRIMARY KEY)").unwrap();
    let c = Coordinator::get(e.db_handle()).unwrap();
    let repo = root.path().join("repo");
    c.configure(&repo, Policy::Manual, false, None).unwrap();
    let baseline = c.backup(&repo).unwrap();
    assert_eq!(terminal(&c, &baseline.id).state, "COMPLETED");
    e.execute("INSERT INTO t VALUES(1)").unwrap();
    c.configure(&repo, Policy::Manual, false, Some(1)).unwrap();
    assert!(e.db_handle().check_write_statement_budget().is_err());
    let response = e
        .execute(&format!("BACKUP DATABASE TO 'file://{}'", repo.display()))
        .unwrap();
    let QueryResponse::ResultSet(result) = response else {
        panic!()
    };
    let id = result.rows[0][0].to_display_string();
    let job = terminal(&c, &id);
    assert_eq!(job.state, "COMPLETED", "{job:?}");
    c.shutdown().unwrap();
    e.shutdown().unwrap();
}

#[test]
#[cfg(unix)]
fn hunt1209_crash_worker() {
    let Ok(root) = std::env::var("WB_HUNT1209_CRASH_ROOT") else {
        return;
    };
    let root = PathBuf::from(root);
    let point = match std::env::var("WB_HUNT1209_CRASH_POINT").unwrap().as_str() {
        "capture_data_copied" => "capture_data_copied",
        "archive_handoff_lease_saved" => "archive_handoff_lease_saved",
        _ => panic!("unknown point"),
    };
    let e = StorageQueryEngine::open(root.join("source")).unwrap();
    e.execute("CREATE TABLE t(id INT PRIMARY KEY,v LONGTEXT)")
        .unwrap();
    e.execute("INSERT INTO t SELECT x,REPEAT('payload',1024) FROM generate_series(1,100) g(x)")
        .unwrap();
    let c = Coordinator::get(e.db_handle()).unwrap();
    c.configure(&root.join("repo"), Policy::Manual, false, None)
        .unwrap();
    faults::install(point, e.db_handle().data_dir(), faults::crash_process);
    let job = c.backup(&root.join("repo")).unwrap();
    panic!("boundary was not reached: {:?}", terminal(&c, &job.id));
}

#[test]
#[cfg(unix)]
fn hunt1209_real_handoff_and_copy_crashes_recover_without_manual_repair() {
    use std::os::unix::process::ExitStatusExt;
    for point in ["capture_data_copied", "archive_handoff_lease_saved"] {
        let root = root();
        let log = fs::File::create(root.path().join("child.log")).unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "backup::hunt_tests::hunt1209_crash_worker",
                "--nocapture",
            ])
            .env("WB_HUNT1209_CRASH_ROOT", root.path())
            .env("WB_HUNT1209_CRASH_POINT", point)
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .status()
            .unwrap();
        assert_eq!(
            status.signal(),
            Some(libc::SIGKILL),
            "{}",
            fs::read_to_string(root.path().join("child.log")).unwrap()
        );
        // Exercise the actual server startup guard before opening the source.
        drop(prepare_archive_retention(&root.path().join("source")).unwrap());
        let e = StorageQueryEngine::open(root.path().join("source")).unwrap();
        let c = Coordinator::get(e.db_handle()).unwrap();
        assert!(e
            .db_handle()
            .capture
            .leases()
            .keys()
            .all(|n| !n.starts_with("capture/")));
        assert!(e.db_handle().capture.floor().is_none());
        let entries: Vec<_> = fs::read_dir(root.path().join("repo/staging"))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert!(!entries.is_empty());
        for entry in entries {
            assert!(
                fs::read_dir(entry.path())
                    .unwrap()
                    .all(|e| e.unwrap().file_name() == "OWNER"),
                "orphan payload survived startup: {}",
                entry.path().display()
            );
        }
        let job = c.backup(&root.path().join("repo")).unwrap();
        assert_eq!(terminal(&c, &job.id).state, "COMPLETED");
        c.shutdown().unwrap();
        e.shutdown().unwrap();
    }
}
