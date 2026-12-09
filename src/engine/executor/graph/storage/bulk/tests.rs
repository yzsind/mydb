use super::*;

fn manifest(directory: &Path, edges: &str) -> PathBuf {
    std::fs::write(
        directory.join("nodes.txt"),
        "id|name|group\n1|Ada|active\n2|Grace|inactive\n3||active\n",
    )
    .unwrap();
    std::fs::write(directory.join("edges.txt"), edges).unwrap();
    let path = directory.join("graph.json");
    std::fs::write(
        &path,
        r#"{
          "database": "test",
          "graph": "demo",
          "delimiter": "|",
          "nodes": [{
            "id": {"namespace": "people", "column": 0},
            "source": {
              "path": "nodes.txt",
              "labels": ["Person"],
              "label_column": {"column": 2, "values": {"active": "Active", "inactive": "Inactive"}},
              "properties": [
                {"name": "id", "column": 0, "kind": "int64"},
                {"name": "name", "column": 1, "kind": "string", "empty_as_null": true}
              ]
            }
          }],
          "edges": [{
            "from": {"namespace": "people", "column": 0},
            "to": {"namespace": "people", "column": 1},
            "undirected": true,
            "source": {
              "path": "edges.txt", "labels": ["KNOWS"],
              "properties": [{"name": "year", "column": 2, "kind": "int64"}]
            }
          }],
          "indexes": [{
            "name": "person_id",
            "spec": {"property": "id", "label": "Person", "kind": "Int64", "unique": true}
          }]
        }"#,
    )
    .unwrap();
    path
}

#[test]
fn graph_import_survives_restart_and_preserves_indexes_for_writes() {
    let temporary = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let description = manifest(temporary.path(), "from|to|year\n2|1|1995\n2|2|2025\n");
    let data = temporary.path().join("data");
    let report = crate::graph::import_database(&data, &description, 2, Vec::new()).unwrap();
    assert_eq!((report.nodes, report.edges), (3, 2));
    let keys = |name| {
        report
            .indexes
            .iter()
            .find(|index| index.name == name)
            .unwrap()
            .keys
    };
    assert_eq!(keys("PRIMARY"), 16);
    assert_eq!(keys(ADJ_OUT), 2);
    assert_eq!(keys(ADJ_IN), 2);
    assert_eq!(keys(property::PROPERTY_KEY), 3);
    assert_eq!(keys(property::PROPERTY_NODE), 3);

    let engine = StorageQueryEngine::open(&data).unwrap();
    let mut session = SessionContext::default();
    let mut query = |sql| engine.execute_with_session(&mut session, sql);
    query("SESSION SET GRAPH demo").unwrap();
    let QueryResponse::ResultSet(paths) = query(
        "MATCH (a:Person {id:2})-[e:KNOWS]-(b:Person)
         RETURN CAST(b.id AS INT64), CAST(e.year AS INT64) ORDER BY e.year",
    )
    .unwrap() else {
        panic!("expected graph edges")
    };
    assert_eq!(
        paths.rows,
        vec![
            vec![Value::Int(1), Value::Int(1995)],
            vec![Value::Int(2), Value::Int(2025)]
        ]
    );
    let QueryResponse::ResultSet(rows) =
        query("MATCH (n:Active {id:3}) RETURN CAST(n.name AS STRING)").unwrap()
    else {
        panic!("expected graph node")
    };
    assert_eq!(rows.rows, vec![vec![Value::Null]]);
    query("INSERT (:Person {id:4})").unwrap();
    let error = query("INSERT (:Person {id:2})").unwrap_err();
    assert!(error.is(crate::error::catalog::ER_DUP_ENTRY));
    engine.shutdown().unwrap();
}

#[test]
fn graph_import_rejects_duplicates_from_direct_property_keys() {
    let temporary = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let description = manifest(temporary.path(), "from|to|year\n2|1|1995\n");
    let mut definition: Json =
        serde_json::from_slice(&std::fs::read(&description).unwrap()).unwrap();
    definition["nodes"][0]["source"]["properties"][1]["column"] = Json::from(2);
    definition["indexes"][0]["spec"]["kind"] = Json::from("String");
    definition["indexes"][0]["spec"]["property"] = Json::from("name");
    std::fs::write(&description, serde_json::to_vec(&definition).unwrap()).unwrap();
    let data = temporary.path().join("data");
    let error = crate::graph::import_database(&data, &description, 2, Vec::new()).unwrap_err();
    assert!(error.is(crate::error::catalog::ER_DUP_ENTRY), "{error}");
    let engine = StorageQueryEngine::open(&data).unwrap();
    assert!(engine.execute("SESSION SET GRAPH demo").is_err());
    engine.shutdown().unwrap();
}

#[test]
fn graph_import_does_not_publish_incomplete_input() {
    let temporary = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let description = manifest(temporary.path(), "from|to|year\n1|2|1995\n2|4|2025\n");
    let data = temporary.path().join("data");
    let error = crate::graph::import_database(&data, &description, 3, Vec::new()).unwrap_err();
    assert!(error.message().contains("edges.txt:3"));
    let engine = StorageQueryEngine::open(&data).unwrap();
    assert!(engine.execute("SESSION SET GRAPH demo").is_err());
    engine.shutdown().unwrap();
}

#[test]
fn graph_edge_range_prunes_direction_and_rechecks_visible_property() {
    let tmp = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let manifest = manifest(tmp.path(), "from|to|year\n2|1|1995\n1|2|2025\n2|2|2025\n");
    let mut spec: Json = serde_json::from_slice(&std::fs::read(&manifest).unwrap()).unwrap();
    spec["edges"][0]["undirected"] = Json::Bool(false);
    spec["edge_ranges"] = serde_json::json!([{"property":"year","direction":"in"}]);
    std::fs::write(&manifest, serde_json::to_vec(&spec).unwrap()).unwrap();
    let data = tmp.path().join("store");
    let report = crate::graph::import_database(&data, &manifest, 2, vec![]).unwrap();
    assert_eq!(
        report
            .indexes
            .iter()
            .find(|i| i.name == "g_range_in_0")
            .unwrap()
            .keys,
        3
    );
    let engine = StorageQueryEngine::open(&data).unwrap();
    let mut session = SessionContext::default();
    let mut run = |sql| engine.execute_with_session(&mut session, sql).unwrap();
    run("SESSION SET GRAPH demo");
    let statement =
        "MATCH (n:Person {id:2})<-[e:KNOWS WHERE e.year > 2000]-(p:Person) RETURN COUNT(e)";
    let count = |r| match r {
        QueryResponse::ResultSet(r) => r.rows,
        _ => panic!("expected a count"),
    };
    assert_eq!(count(run(statement)), vec![vec![Value::Int(2)]]);
    run("START TRANSACTION");
    run("MATCH (:Person {id:1})-[e:KNOWS]->(:Person {id:2}) SET e.year = 'later'");
    assert_eq!(count(run(statement)), vec![vec![Value::Int(1)]]);
    run("ROLLBACK");
    assert_eq!(count(run(statement)), vec![vec![Value::Int(2)]]);
    run("MATCH (p:Person {id:1}), (q:Person {id:2}) INSERT (p)-[:OTHER {year:9007199254740994}]->(q)");
    run("MATCH (:Person {id:1})-[e:KNOWS]->(:Person {id:2}) SET e.year=9007199254740993");
    let boundary="MATCH (:Person {id:2})<-[e:KNOWS WHERE e.year > 9007199254740992]-(p:Person) RETURN COUNT(e)";
    assert_eq!(count(run(boundary)), vec![vec![Value::Int(1)]]);
    run("MATCH (:Person {id:1})-[e:KNOWS]->(:Person {id:2}) SET e.year=9007199254740992");
    assert_eq!(count(run(boundary)), vec![vec![Value::Int(0)]]);
    engine.shutdown().unwrap();
}
