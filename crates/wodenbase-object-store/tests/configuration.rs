//! Exercise explicit configuration and cache behavior through the public API.
use std::path::PathBuf;
use wodenbase_object_store::{validate_config, Error, Location, Store};

#[test]
fn explicit_configuration_retries_failed_loads_and_preserves_cached_prefix_admission() {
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
    let path = directory.path().join("object-store.json");
    let allowed = Location::parse("s3://backup/repo").unwrap();

    assert_eq!(validate_config(None), Ok(()));
    assert!(matches!(
        Store::open(&allowed, None),
        Err(Error::Configuration)
    ));
    for invalid in [
        std::path::Path::new("relative.json"),
        directory.path(),
        &path,
    ] {
        assert_eq!(validate_config(Some(invalid)), Err(Error::Configuration));
    }
    std::fs::write(&path, b"not json").unwrap();
    assert_eq!(validate_config(Some(&path)), Err(Error::Configuration));
    std::fs::write(&path, br#"{"buckets":[]}"#).unwrap();
    assert_eq!(validate_config(Some(&path)), Ok(()));
    assert!(matches!(
        Store::open(&allowed, Some(&path)),
        Err(Error::Configuration)
    ));
    assert!(matches!(
        Store::open(&allowed, None),
        Err(Error::Configuration)
    ));

    let buckets: Vec<_> = ["s3", "oss"]
        .into_iter()
        .map(|service| {
            serde_json::json!({
                "service": service,
                "bucket": "backup",
                "region": "us-east-1",
                "endpoint": "https://objects.example.test",
                "allowed_prefixes": ["repo"],
                "credentials": {"access_key_id": "test-key", "secret_access_key": "test-secret"}
            })
        })
        .collect();
    std::fs::write(
        &path,
        serde_json::to_vec(&serde_json::json!({"buckets": buckets})).unwrap(),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    assert_eq!(validate_config(Some(&path)), Ok(()));

    // A successful nonempty load is process-wide; later path changes do not
    // replace cached clients or relax their original prefix allowlist.
    std::fs::write(&path, b"not json").unwrap();
    assert_eq!(validate_config(Some(&path)), Ok(()));
    for service in ["s3", "oss"] {
        for prefix in ["repo", "repo/child"] {
            let location = Location::parse(&format!("{service}://backup/{prefix}")).unwrap();
            assert!(Store::open(&location, None).is_ok());
        }
        for uri in [
            format!("{service}://backup/repo-other"),
            format!("{service}://unknown/repo"),
        ] {
            let location = Location::parse(&uri).unwrap();
            assert!(matches!(
                Store::open(&location, None),
                Err(Error::Configuration)
            ));
        }
    }
}
