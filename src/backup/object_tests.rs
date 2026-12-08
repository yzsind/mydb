//! End-to-end object repository checks through SQL, the offline CLI, and restart.
use super::coordinator::Coordinator;
use super::remote::Address;
use super::repository::Repository;
use super::restore::Target;
use super::*;
use crate::engine::StorageQueryEngine;
use wodenbase_object_store::test_support::TestBucket;

fn wait(c: &Coordinator, id: &str) -> super::coordinator::Job {
    let deadline = Instant::now() + crate::util::file::test_wait_timeout(Duration::from_secs(60));
    loop {
        let job = c.jobs().into_iter().find(|j| j.id == id).unwrap();
        if job.state != "RUNNING" {
            return job;
        }
        assert!(
            Instant::now() < deadline,
            "object backup job stalled: {job:?}"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn sql_job(engine: &StorageQueryEngine, statement: &str) -> String {
    let QueryResponse::ResultSet(rows) = engine.execute(statement).unwrap() else {
        panic!("expected a backup job")
    };
    let Value::String(id) = &rows.rows[0][0] else {
        panic!("expected a job ID");
    };
    id.clone()
}

fn assert_value(path: &Path, expected: i64) {
    let restored = StorageQueryEngine::open(path).unwrap();
    let QueryResponse::ResultSet(result) = restored.execute("SELECT v FROM t WHERE id=1").unwrap()
    else {
        panic!("expected table result");
    };
    assert_eq!(result.rows, vec![vec![Value::Int(expected)]]);
}

fn test_root() -> tempfile::TempDir {
    let root = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    std::env::set_var("WB_BACKUP_REMOTE_SPOOL_DIR", root.path().join("spool"));
    root
}

#[test]
fn object_backup_reads_sealed_query_chunks_on_demand() {
    for service in ["s3", "oss"] {
        let bucket = TestBucket::new(service);
        let root = test_root();
        let uri = bucket.uri();
        let source = StorageQueryEngine::open(root.path().join("source")).unwrap();
        for sql in [
            "CREATE TABLE hot(id INT PRIMARY KEY, v INT, body TEXT, INDEX ix(v))",
            "INSERT INTO hot VALUES(1,10,REPEAT('x',35000)),(2,20,'second')",
            "CREATE TABLE cold(id INT PRIMARY KEY, payload VARBINARY(1400))",
            "INSERT INTO cold SELECT generate_series,REPEAT('p',1100) FROM generate_series(1,8192)",
        ] {
            source.execute(sql).unwrap();
        }
        let coordinator = Coordinator::get(source.db_handle()).unwrap();
        let job = wait(
            &coordinator,
            &sql_job(&source, &format!("BACKUP DATABASE TO '{uri}'")),
        );
        assert_eq!(job.state, "COMPLETED", "{}", job.error);
        let base = job.base_id.unwrap();
        source.execute("UPDATE hot SET v=30 WHERE id=1").unwrap();

        let runtime = root.path().join("runtime");
        let reader = open_base(Path::new(&uri), &base, &runtime).unwrap();
        let image = crate::storage::image_io::remote_image(&reader.data_dir).unwrap();
        let query = StorageQueryEngine::open_backup_image(
            reader.data_dir.clone(),
            runtime,
            Default::default(),
            Arc::new(crate::engine::session_registry::SessionRegistry::new()),
            vec![],
        )
        .unwrap();
        let run = |engine: &StorageQueryEngine, sql: &str| {
            let QueryResponse::ResultSet(result) = engine.execute(sql).unwrap() else {
                panic!("expected query result: {sql}");
            };
            result.rows
        };
        let deferred = image.metrics()[1].1;
        let initial = image.metrics()[2].1;
        assert!(deferred > 8 * 1024 * 1024);
        assert!(initial < deferred / 4);
        assert_eq!(
            run(
                &query,
                "SELECT id,v,CHAR_LENGTH(body),RIGHT(body,1) FROM hot FORCE INDEX(ix) WHERE v=10"
            ),
            vec![vec![
                Value::Int(1),
                Value::Int(10),
                Value::Int(35000),
                Value::String("x".into()),
            ]]
        );
        assert!(query.execute("UPDATE hot SET v=90 WHERE id=1").is_err());
        let after_lookup = image.metrics()[2].1;
        assert!(after_lookup > initial && after_lookup < deferred / 4);
        let scan = "SELECT SUM(CHAR_LENGTH(payload)) AS bytes FROM cold";
        let (_, sealed) = Repository::open_at(&Address::parse(&uri, false).unwrap(), None)
            .unwrap()
            .base_for_open(&base)
            .unwrap();
        let cold_heap = sealed
            .manifest
            .files
            .iter()
            .filter(|file| file.path.ends_with(".heap"))
            .max_by_key(|file| file.len)
            .unwrap();
        assert!(cold_heap.chunks.len() >= 3);
        let pattern = format!("/chunks/{}", cold_heap.chunks.last().unwrap().hash);
        bucket.corrupt_first(&pattern);
        let error = query.execute(scan).unwrap_err();
        assert!(error.message().contains("checksum"), "{error:?}");
        bucket.corrupt_first(&pattern);
        assert_eq!(run(&query, scan), run(&source, scan));
        assert!(image.metrics()[2].1 > after_lookup + 4 * 1024 * 1024);
        query.shutdown().unwrap();
        let workspace = reader.data_dir.clone();
        drop((query, reader, image));
        assert!(!workspace.exists());
        coordinator.shutdown().unwrap();
    }
}

#[test]
fn object_backup_reconciles_archive_intent_after_restart_and_resumes_restore() {
    let bucket = TestBucket::new("oss");
    let root = test_root();
    let key = root.path().join("backup-key");
    let mut key_output = std::fs::OpenOptions::new();
    key_output.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        key_output.mode(0o600);
    }
    key_output
        .open(&key)
        .unwrap()
        .write_all(format!(r#"{{"keys":{{"test-key":"{}"}}}}"#, "ab".repeat(32)).as_bytes())
        .unwrap();
    std::env::set_var("WB_BACKUP_KEY_FILE", &key);
    let uri = bucket.uri();
    let address = Address::parse(&uri, false).unwrap();
    super::cli::run(vec![
        "init".into(),
        "--repository".into(),
        uri.clone(),
        "--wal-key-id".into(),
        "test-key".into(),
        "--key-file".into(),
        key.to_str().unwrap().into(),
    ])
    .unwrap();
    let source = root.path().join("source");
    let (base, base_lsn, pending_lsn) = {
        let engine = StorageQueryEngine::open(&source).unwrap();
        let coordinator = Coordinator::get(engine.db_handle()).unwrap();
        engine
            .execute("CREATE TABLE t(id INT PRIMARY KEY, v INT, INDEX ix(v))")
            .unwrap();
        engine.execute("INSERT INTO t VALUES(1,10)").unwrap();
        engine
            .execute(&format!(
                "ALTER WB BACKUP TO '{uri}' SET WAL_ARCHIVE=MANUAL"
            ))
            .unwrap();
        bucket.lose_commit_response();
        let job = wait(
            &coordinator,
            &sql_job(&engine, &format!("BACKUP DATABASE TO '{uri}'")),
        );
        assert_eq!(job.state, "COMPLETED", "{}", job.error);
        let base = job.base_id.unwrap();
        let base_lsn = job.durable_through_lsn;
        engine.execute("UPDATE t SET v=20 WHERE id=1").unwrap();
        bucket.block_commits(true);
        let job = wait(
            &coordinator,
            &sql_job(&engine, &format!("BACKUP WAL TO '{uri}'")),
        );
        assert_eq!(job.state, "FAILED", "{}", job.error);
        let control = super::coordinator::read_control(&source).unwrap().unwrap();
        assert_eq!(control.cursor, base_lsn);
        assert_eq!(
            engine.db_handle().capture.leases()["archive"].floor,
            base_lsn + 1
        );
        assert!(source
            .join("system/backup-control/object-publication")
            .join(&control.repository_id)
            .is_file());
        assert_eq!(
            Repository::open_at(&address, None)
                .unwrap()
                .position()
                .unwrap()
                .generation,
            1
        );
        coordinator.shutdown().unwrap();
        (base, base_lsn, job.requested_lsn)
    };
    bucket.block_commits(false);
    let reopened = StorageQueryEngine::open(&source).unwrap();
    let coordinator = Coordinator::get(reopened.db_handle()).unwrap();
    let control = super::coordinator::read_control(&source).unwrap().unwrap();
    assert_eq!(control.cursor, pending_lsn, "{}", control.error);
    assert!(control.cursor > base_lsn);
    assert_eq!(
        reopened.db_handle().capture.leases()["archive"].floor,
        pending_lsn + 1
    );
    assert_eq!(
        Repository::open_at(&address, None)
            .unwrap()
            .position()
            .unwrap()
            .generation,
        2
    );

    let stage = resolved_destination(&root.path().join("resumed")).unwrap();
    super::faults::install("restore_base_cached", &stage, || {
        Err(backup_err("stop before image installation"))
    });
    assert!(super::restore::restore_at(
        &address,
        Some(&base),
        None,
        Target::Lsn(pending_lsn),
        &stage,
        Some(&key),
        true,
        true
    )
    .is_err());
    assert!(!stage.exists());
    let report = super::restore::restore_at(
        &address,
        Some(&base),
        None,
        Target::Lsn(pending_lsn),
        &stage,
        Some(&key),
        true,
        true,
    )
    .unwrap();
    assert!(report.reused_base_bytes > 0);
    assert!(!report.read_only);
    assert_value(&stage, 20);

    let exact = root.path().join("base");
    super::restore::restore_at(
        &address,
        Some(&base),
        None,
        Target::Base,
        &exact,
        None,
        false,
        false,
    )
    .unwrap();
    assert_value(&exact, 10);
    bucket.corrupt_first("/blobs/test-key/");
    assert!(super::cli::run(vec!["verify".into(), "--repository".into(), uri.clone()]).is_err());
    bucket.delete_first("/bases/");
    assert!(super::plan::preflight_at(
        &address,
        Some(&base),
        None,
        Target::Base,
        &root.path().join("corrupt"),
        None
    )
    .is_err());
    coordinator.shutdown().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn object_backup_s3_mysql_protocol_and_continuous_pitr() {
    use crate::engine::session_registry::SessionRegistry;
    use mysql::prelude::Queryable;
    let bucket = TestBucket::new("s3");
    let root = test_root();
    let engine = Arc::new(StorageQueryEngine::open(root.path().join("source")).unwrap());
    let coordinator = Coordinator::get(engine.db_handle()).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = crate::mysql::server::MysqlServer::with_tls(
        addr,
        engine,
        None,
        Arc::new(SessionRegistry::new()),
    );
    let task = tokio::spawn(async move { server.run_with_listener(listener).await });
    let uri = bucket.uri();
    tokio::task::spawn_blocking(move || {
        let options = mysql::OptsBuilder::new()
            .ip_or_hostname(Some("127.0.0.1"))
            .tcp_port(addr.port())
            .user(Some("root"))
            .pass(Some("root"))
            .db_name(Some("test"))
            .prefer_socket(false);
        let mut client = mysql::Conn::new(options).unwrap();
        client
            .query_drop("CREATE TABLE t(id INT PRIMARY KEY, v INT)")
            .unwrap();
        client.query_drop("INSERT INTO t VALUES(1,10)").unwrap();
        client
            .query_drop(format!(
                "ALTER WB BACKUP TO '{uri}' SET WAL_ARCHIVE=CONTINUOUS"
            ))
            .unwrap();
        let row: mysql::Row = client
            .query_first(format!("BACKUP DATABASE TO '{uri}'"))
            .unwrap()
            .unwrap();
        let job = wait(&coordinator, &row.get::<String, _>("Job_ID").unwrap());
        assert_eq!(job.state, "COMPLETED", "{}", job.error);
        let base = job.base_id.unwrap();
        let count: Vec<mysql::Row> = client
            .query(format!("SHOW WB BACKUPS FROM '{uri}'"))
            .unwrap();
        assert_eq!(count.len(), 1);
        client.query_drop("UPDATE t SET v=40 WHERE id=1").unwrap();
        let deadline = Instant::now() + Duration::from_secs(20);
        let state = loop {
            let state = super::coordinator::read_control(&root.path().join("source"))
                .unwrap()
                .unwrap();
            if state.cursor > job.durable_through_lsn {
                break state;
            }
            assert!(
                Instant::now() < deadline,
                "continuous archive timed out: {}",
                state.error
            );
            std::thread::sleep(Duration::from_millis(50));
        };
        let time =
            chrono::DateTime::from_timestamp_micros(i64::try_from(state.covered_time).unwrap())
                .unwrap()
                .to_rfc3339();
        let target = root.path().join("time-restored");
        let args = vec![
            "restore".into(),
            "--repository".into(),
            uri.clone(),
            "--base".into(),
            base,
            "--target-time".into(),
            time,
            "--data-dir".into(),
            target.to_str().unwrap().into(),
        ];
        let mut dry_run = args.clone();
        dry_run.push("--dry-run".into());
        super::cli::run(dry_run).unwrap();
        assert!(!target.exists());
        super::cli::run(args).unwrap();
        assert_value(&target, 40);
        super::cli::run(vec![
            "verify".into(),
            "--repository".into(),
            uri.clone(),
            "--recover-check".into(),
            "--work-dir".into(),
            root.path().join("verify").to_str().unwrap().into(),
        ])
        .unwrap();
        assert!(
            super::cli::run(vec!["gc".into(), "--repository".into(), uri])
                .unwrap_err()
                .message()
                .contains("local repository")
        );
        drop(client);
        coordinator.shutdown().unwrap();
    })
    .await
    .unwrap();
    task.abort();
    let _ = task.await;
}
