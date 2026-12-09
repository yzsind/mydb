use super::*;

#[test]
fn compound_generation_recovery_rejects_unknown_versions_and_reachable_uncommitted_targets() {
    std::fs::create_dir_all("/tmp/mydb/alter-combinations-online").unwrap();
    for mode in ["intent_version", "receipt_version", "reachable"] {
        let dir = tempfile::tempdir_in("/tmp/mydb/alter-combinations-online").unwrap();
        let e = open_strict_test_engine(dir.path());
        e.execute("CREATE TABLE t(id INT PRIMARY KEY)").unwrap();
        e.execute("INSERT INTO t VALUES(7)").unwrap();
        let targets = if mode == "reachable" {
            serde_json::to_value(vec![e.database().table("test.t").unwrap().as_ref().clone()])
                .unwrap()
        } else {
            serde_json::json!([])
        };
        if mode == "receipt_version" {
            e.database()
                .set_replication_property("compound_generation_commit.1", Some("2"))
                .unwrap();
        }
        drop(e);
        let intent = dir.path().join("ddl/compound_generation/1.json");
        std::fs::create_dir_all(intent.parent().unwrap()).unwrap();
        std::fs::write(&intent,serde_json::to_vec(&serde_json::json!({"version":if mode=="intent_version"{2}else{1},"job":1,"targets":targets})).unwrap()).unwrap();
        let mut config = memory_test_storage_config();
        config.durability = crate::storage::DurabilityMode::Strict;
        let error = match StorageQueryEngine::open_with_storage_config_without_background_workers(
            dir.path(),
            config,
        ) {
            Ok(_) => panic!("{mode} unexpectedly accepted"),
            Err(error) => error,
        };
        assert!(
            error.message().contains(if mode == "reachable" {
                "reachable"
            } else {
                "unsupported compound generation"
            }),
            "{mode}: {error:?}"
        );
        std::fs::remove_file(intent).unwrap();
        let e = open_strict_test_engine(dir.path());
        assert_eq!(
            super::support::query_rows(&e, "SELECT id FROM t"),
            vec![vec![Value::Int(7)]]
        );
    }
}
