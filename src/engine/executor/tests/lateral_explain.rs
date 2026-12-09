//! Static LATERAL diagnostics must retain correlation scope without executing it.
use super::support::{execute_materialized, result_rows};
use super::*;

const QUERY: &str = "SELECT o.id,x.mid FROM (SELECT id FROM e_outer WHERE id<=3) o \
    LEFT JOIN LATERAL (SELECT m.id AS mid FROM e_history m \
    WHERE m.owner=o.id AND m.kind='status' \
    ORDER BY m.stamp DESC,m.id DESC LIMIT 1) x ON true ORDER BY o.id";

fn fixture() -> (tempfile::TempDir, StorageQueryEngine, SessionContext) {
    let root = crate::util::file::test_temp_dir().join("lateral-explain");
    std::fs::create_dir_all(&root).unwrap();
    let dir = tempfile::tempdir_in(root).unwrap();
    let e = open_test_engine(dir.path());
    let mut s = SessionContext::default();
    for q in [
        "CREATE TABLE e_outer(id INT PRIMARY KEY)",
        "CREATE TABLE e_history(id INT PRIMARY KEY,owner INT,kind VARCHAR(12),stamp INT,KEY latest(owner,kind,stamp,id))",
        "CREATE TABLE e_other(id INT PRIMARY KEY)",
        "INSERT INTO e_outer VALUES(1),(2),(3)",
        "INSERT INTO e_history VALUES(10,1,'status',1),(11,1,'status',2),(12,2,'status',1)",
        "INSERT INTO e_other VALUES(20)",
    ] { execute_materialized(&e,&mut s,q).unwrap(); }
    (dir, e, s)
}

fn check_format(prefix: &str) {
    let (_dir, e, mut s) = fixture();
    let expected = vec![
        vec![Value::Int(1), Value::Int(11)],
        vec![Value::Int(2), Value::Int(12)],
        vec![Value::Int(3), Value::Null],
    ];
    assert_eq!(
        result_rows(execute_materialized(&e, &mut s, QUERY).unwrap()),
        expected
    );
    let response = execute_materialized(&e, &mut s, &format!("{prefix} {QUERY}")).unwrap();
    let rows = result_rows(response);
    let text = rows
        .iter()
        .flatten()
        .map(Value::to_display_string)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        text.contains("LATERAL") && text.contains("m"),
        "{prefix}: {text}"
    );
    assert!(text.contains("binding"), "{prefix}: {text}");
    if prefix == "EXPLAIN" {
        assert!(
            rows.iter().any(|r| r[2].to_display_string() == "m"),
            "inner source missing: {text}"
        );
        let dependent = rows
            .iter()
            .filter(|r| r[1].to_display_string() == "DEPENDENT DERIVED")
            .collect::<Vec<_>>();
        assert!(!dependent.is_empty(), "{text}");
        for row in dependent {
            assert_eq!(row[4].to_display_string(), "DEPENDENT");
            assert_eq!(row[6], Value::Null, "no fixed key before binding");
            assert_eq!(row[9], Value::Null, "unknown row count is not zero");
        }
    } else if prefix.contains("JSON") {
        let json: serde_json::Value =
            serde_json::from_str(&rows[0][0].to_display_string()).unwrap();
        assert_eq!(json["query_block"]["plan_kind"], "structural");
        assert!(
            json["query_block"]["sources"]
                .as_array()
                .unwrap()
                .iter()
                .any(|n| n["table_name"] == "m"),
            "inner source missing: {text}"
        );
        assert!(json["query_block"]["sources"]
            .as_array()
            .unwrap()
            .iter()
            .any(|n| n["select_type"] == "DEPENDENT DERIVED" && n["rows"].is_null()));
    }
    if prefix.contains("TREE") {
        assert!(text.contains("source m:"), "inner source missing: {text}");
    }
    assert_eq!(
        result_rows(execute_materialized(&e, &mut s, QUERY).unwrap()),
        expected
    );
}

#[test]
fn lateral_explain_traditional_preserves_full_query() {
    check_format("EXPLAIN");
}
#[test]
fn lateral_explain_tree_preserves_full_query() {
    check_format("EXPLAIN FORMAT=TREE");
}
#[test]
fn lateral_explain_json_preserves_full_query() {
    check_format("EXPLAIN FORMAT=JSON");
}

#[test]
fn lateral_explain_scoped_shapes_and_set_branches() {
    let (_dir, e, mut s) = fixture();
    for q in [
        "SELECT o.id,x.mid FROM e_outer o JOIN LATERAL(SELECT m.id mid FROM e_history m WHERE m.owner=o.id ORDER BY m.stamp DESC LIMIT 1) x ON true",
        "SELECT o.id,x.mid FROM e_outer o CROSS JOIN LATERAL(SELECT id mid FROM e_history WHERE owner=o.id ORDER BY stamp DESC LIMIT 1) x",
        "SELECT o.outer_key,x.mid FROM (SELECT id outer_key FROM e_outer) o JOIN LATERAL(SELECT id mid FROM e_history WHERE owner=outer_key LIMIT 1) x ON true",
        "SELECT o.id,x.mid FROM e_outer o JOIN LATERAL(SELECT m.id mid FROM e_history m WHERE m.owner=o.id) x ON true UNION ALL SELECT id,id FROM e_other",
        "SELECT o.id,x.v,y.w FROM e_outer o JOIN LATERAL(SELECT o.id+1 v) x ON true JOIN LATERAL(SELECT x.v+1 w) y ON true",
        "SELECT z.* FROM (SELECT o.id,x.mid FROM e_outer o JOIN LATERAL(SELECT m.id mid FROM e_history m WHERE m.owner=o.id) x ON true) z",
        "WITH d AS (SELECT id FROM e_outer) SELECT d.id,x.mid FROM d JOIN LATERAL(SELECT m.id mid FROM e_history m WHERE m.owner=d.id LIMIT 1) x ON true",
        "WITH c AS (SELECT o.id,x.mid FROM e_outer o LEFT JOIN LATERAL(SELECT m.id mid FROM e_history m WHERE m.owner=o.id ORDER BY m.id DESC LIMIT 1) x ON true) SELECT a.id,a.mid,b.mid FROM c a JOIN c b ON a.id=b.id",
        "SELECT o.id,x.mid FROM e_outer o JOIN LATERAL(SELECT m.id mid FROM e_history m WHERE m.owner=o.id UNION ALL SELECT b.id mid FROM e_other b WHERE b.id>o.id) x ON true",
        "SELECT o.id,x.mid FROM e_outer o JOIN LATERAL(SELECT m.id mid,m.owner own FROM e_history m WHERE m.owner=o.id UNION ALL SELECT b.id,b.id FROM e_other b WHERE b.id>o.id) x ON true",
    ] {
        for prefix in ["EXPLAIN","EXPLAIN FORMAT=TREE","EXPLAIN FORMAT=JSON"] {
            let rows=result_rows(execute_materialized(&e,&mut s,&format!("{prefix} {q}")).unwrap());
            let text=rows.iter().flatten().map(Value::to_display_string).collect::<Vec<_>>().join("\n");
            assert!(text.contains("LATERAL"),"{prefix} {q}: {text}");
            if q.contains("UNION ALL") {
                let name=if q.contains("e_other b") {"b"} else {"e_other"};
                let found=if prefix=="EXPLAIN" {rows.iter().any(|r|r[2].to_display_string()==name)} else if prefix.contains("TREE") {text.contains(&format!("source {name}:"))} else {serde_json::from_str::<serde_json::Value>(&rows[0][0].to_display_string()).unwrap()["query_block"]["sources"].as_array().unwrap().iter().any(|n|n["table_name"]==name)};
                assert!(found,"both branches: {text}");
            }
        }
    }
}

#[test]
fn lateral_explain_keeps_invalid_scope_errors() {
    let (_dir, e, mut s) = fixture();
    for q in [
        "SELECT x.mid FROM e_outer o JOIN LATERAL(SELECT m.id mid FROM e_history m WHERE m.owner=o.missing) x ON true",
        "SELECT x.mid FROM e_outer o JOIN LATERAL(SELECT m.id mid FROM e_history m WHERE m.owner=absent.id) x ON true",
        "SELECT x.v FROM e_outer o JOIN LATERAL(SELECT y.w v) x ON true JOIN LATERAL(SELECT o.id w) y ON true",
        "SELECT x.mid FROM e_outer o JOIN (SELECT m.id mid FROM e_history m WHERE m.owner=o.id) x ON true",
        "SELECT x.absent FROM e_outer o JOIN LATERAL(SELECT m.id mid FROM e_history m WHERE m.owner=o.id) x ON true",
        "SELECT x.mid FROM e_outer o JOIN LATERAL(SELECT m.id mid FROM e_history m WHERE m.owner=o.id UNION ALL SELECT b.id FROM e_other b WHERE b.id=o.missing) x ON true",
    ] {
        for prefix in ["EXPLAIN","EXPLAIN FORMAT=TREE","EXPLAIN FORMAT=JSON"] {
            let error=execute_materialized(&e,&mut s,&format!("{prefix} {q}")).unwrap_err();
            assert_eq!(error.code(),1054,"{prefix} {q}: {error}");
        }
    }
}

#[test]
fn lateral_explain_rejects_set_branch_width_mismatch() {
    let (_dir, e, mut session) = fixture();
    for prefix in ["EXPLAIN", "EXPLAIN FORMAT=TREE", "EXPLAIN FORMAT=JSON"] {
        let q=format!("{prefix} SELECT x.mid FROM e_outer o JOIN LATERAL(SELECT m.id mid,m.owner own FROM e_history m WHERE m.owner=o.id UNION ALL SELECT b.id FROM e_other b WHERE b.id>o.id) x ON true");
        assert_eq!(
            execute_materialized(&e, &mut session, &q)
                .unwrap_err()
                .code(),
            1222,
            "{q}"
        );
    }
}

#[test]
fn lateral_explain_does_not_execute_outer_or_inner_expressions() {
    use crate::engine::status_counters::{SessionCounter, SessionStatus};
    let (_dir, e, mut s) = fixture();
    let status = SessionStatus::new_untracked();
    s.status = Some(status.clone());
    execute_materialized(&e, &mut s, "SET @explain_calls=0").unwrap();
    for source in ["e_outer", "(SELECT id FROM e_outer WHERE id<0)"] {
        let q=format!("SELECT o.id,x.v FROM {source} o JOIN LATERAL(SELECT m.id+(@explain_calls:=@explain_calls+1) v FROM e_history m WHERE m.owner=o.id ORDER BY m.id LIMIT 1) x ON true");
        for prefix in ["EXPLAIN", "EXPLAIN FORMAT=TREE", "EXPLAIN FORMAT=JSON"] {
            status.reset();
            execute_materialized(&e, &mut s, &format!("{prefix} {q}")).unwrap();
            assert_eq!(
                status.snapshot().value(SessionCounter::RowsRead),
                0,
                "{prefix}: {q}"
            );
        }
    }
    assert_eq!(
        result_rows(execute_materialized(&e, &mut s, "SELECT @explain_calls").unwrap()),
        vec![vec![Value::Int(0)]]
    );
    for prefix in [
        "EXPLAIN ANALYZE",
        "EXPLAIN ANALYZE FORMAT=TREE",
        "EXPLAIN ANALYZE FORMAT=JSON",
    ] {
        status.reset();
        let error = execute_materialized(&e, &mut s, &format!("{prefix} {QUERY}")).unwrap_err();
        assert_eq!(error.code(), 1235, "{prefix}: {error}");
        assert_eq!(status.snapshot().value(SessionCounter::RowsRead), 0);
    }
}
