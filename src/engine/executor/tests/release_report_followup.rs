use super::*;

#[test]
fn release_report_keyring_length_rejects_wrapping_arguments() {
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_test_engine(dir.path());
    let mut session = SessionContext::default();
    for length in ["4294967552", "-4294967040", "-1", "18446744073709551615"] {
        let sql = format!("SELECT KEYRING_KEY_GENERATE('release_report_overflow','AES',{length})");
        let error = engine.execute_with_session(&mut session, &sql).unwrap_err();
        assert_eq!(error.code(), 1231, "{length}: {error:?}");
        assert!(crate::engine::keyring::length("release_report_overflow").is_none());
    }
}

#[test]
fn release_report_keyring_mutations_obey_read_only_guards() {
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let engine = open_test_engine(dir.path());
    let mut s = SessionContext::default();
    engine
        .execute_with_session(
            &mut s,
            "SELECT KEYRING_KEY_STORE('release_report_ro','AES','secret')",
        )
        .unwrap();
    engine
        .execute_with_session(&mut s, "SET GLOBAL super_read_only=ON")
        .unwrap();
    struct Reset<'a>(&'a StorageQueryEngine);
    impl Drop for Reset<'_> {
        fn drop(&mut self) {
            let mut s = SessionContext::default();
            self.0
                .execute_with_session(&mut s, "SET GLOBAL super_read_only=OFF")
                .unwrap();
            self.0
                .execute_with_session(&mut s, "SET GLOBAL read_only=OFF")
                .unwrap();
            let _ = crate::engine::keyring::remove("release_report_ro");
        }
    }
    let _reset = Reset(&engine);
    for sql in [
        "SELECT KEYRING_KEY_REMOVE('release_report_ro')",
        "SELECT KEYRING_KEY_STORE('release_report_ro2','AES','secret')",
        "SELECT KEYRING_KEY_GENERATE('release_report_ro3','AES',256)",
        "DO KEYRING_KEY_REMOVE('release_report_ro')",
        "SET @k=KEYRING_KEY_REMOVE('release_report_ro')",
        "SELECT (SELECT KEYRING_KEY_REMOVE('release_report_ro'))",
    ] {
        let e = engine.execute_with_session(&mut s, sql).unwrap_err();
        assert_eq!(e.code(), 1290, "{sql}: {e:?}");
    }
    engine
        .execute_with_session(&mut s, "SELECT KEYRING_KEY_LENGTH('release_report_ro')")
        .unwrap();
    assert_eq!(
        crate::engine::keyring::fetch("release_report_ro")
            .unwrap()
            .key_bytes,
        b"secret"
    );
    engine
        .execute_with_session(&mut s, "SET GLOBAL super_read_only=OFF")
        .unwrap();
    engine
        .execute_with_session(&mut s, "SET GLOBAL read_only=OFF")
        .unwrap();
    engine
        .execute_with_session(&mut s, "START TRANSACTION READ ONLY")
        .unwrap();
    let e = engine
        .execute_with_session(&mut s, "SELECT KEYRING_KEY_REMOVE('release_report_ro')")
        .unwrap_err();
    assert_eq!(e.code(), 1792);
    engine.execute_with_session(&mut s, "ROLLBACK").unwrap();
}
