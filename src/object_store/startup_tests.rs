//! Keep startup's immutable config overlay at the database adapter boundary.
use std::path::PathBuf;

#[test]
fn object_store_config_uses_startup_snapshot_instead_of_later_environment() {
    let root = std::env::var_os("WB_TEST_TMP_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            #[cfg(windows)]
            {
                PathBuf::from(r"C:\tmp\wodenbase")
            }
            #[cfg(not(windows))]
            {
                PathBuf::from("/tmp/mydb")
            }
        });
    std::fs::create_dir_all(&root).unwrap();
    let directory = tempfile::tempdir_in(root).unwrap();
    let object_config = directory.path().join("object-store.json");
    std::fs::write(&object_config, br#"{"buckets":[]}"#).unwrap();
    let server_config = directory.path().join("wodenbase.cnf");
    std::fs::write(
        &server_config,
        format!(
            "[wodenbase]\nobject_store_config={}\n",
            object_config.to_str().unwrap().replace('\\', "/")
        ),
    )
    .unwrap();
    // This integration executable has one test so the process-wide startup
    // snapshot and environment changes cannot affect other test cases.
    std::env::remove_var("WB_OBJECT_STORE_CONFIG");
    wodenbase::startup_config::bootstrap(&[
        "--config".into(),
        server_config.to_str().unwrap().into(),
    ])
    .unwrap();
    std::env::set_var(
        "WB_OBJECT_STORE_CONFIG",
        directory.path().join("missing.json"),
    );
    wodenbase::backup::validate_object_store_config().unwrap();
}
