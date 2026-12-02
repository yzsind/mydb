//! Vector WITH options, compressed payloads and heap re-ranking regressions.
use super::support::query_rows;
use super::vector_type::HnswEnv;
use super::*;

fn text(engine: &StorageQueryEngine, sql: &str) -> String {
    query_rows(engine, sql)[0][0].to_display_string()
}
fn options(algo: &str, q: &str) -> String {
    let algorithm = if algo == "HNSW" {
        "m=4,ef_construction=64,ef_search=64"
    } else {
        "nlist=4,nprobe=4,kmeans_iters=2"
    };
    format!(
        "{algorithm},quantization={q},rerank_mult=32{}",
        if q == "pq" {
            ",pq_m=3,pq_bits=4,pq_train_samples=32,pq_iterations=3"
        } else {
            ""
        }
    )
}
fn populate(engine: &StorageQueryEngine) {
    populate_table(engine, "items");
}
fn populate_table(engine: &StorageQueryEngine, table: &str) {
    let rows = (0..32)
        .map(|id| {
            format!(
                "({id},'[{}]')",
                (0..7)
                    .map(|j| ((id * (j + 3) + j * j) % 39 - 19).to_string())
                    .collect::<Vec<_>>()
                    .join(",")
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    engine
        .execute(&format!("INSERT INTO {table} VALUES {rows}"))
        .unwrap();
}
fn matrix(backend: &str) {
    let _env = HnswEnv::set(&[
        ("MYDB_VECTOR_STORAGE", backend),
        ("MYDB_HNSW_BRUTE_THRESHOLD", "0"),
        ("MYDB_HNSW_BRUTE_FILTER_ROWS", "0"),
    ]);
    let mut count = 0;
    for datatype in ["FLOAT32", "FLOAT16", "BFLOAT16", "INT8"] {
        let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
        // This matrix checks SQL, codecs and runtime counters. The restart
        // matrices below retain strict durability and their real reopen path.
        let engine = open_test_engine(dir.path());
        engine
            .execute(&format!(
                "CREATE TABLE items(id INT PRIMARY KEY,v VECTOR(7,{datatype}) NOT NULL)"
            ))
            .unwrap();
        populate(&engine);
        for metric in ["L2", "COSINE", "DOT"] {
            let tail = format!("id, DISTANCE(v,TO_VECTOR('[0.123,1.937,-2.781,3.619,-4.483,5.271,-6.157]'),'{metric}') d FROM items ORDER BY d LIMIT 32");
            let exact = query_rows(&engine, &format!("SELECT /*+ NO_VECTOR_INDEX */ {tail}"));
            for algo in ["HNSW", "IVF"] {
                for quant in ["none", "sq8", "sq4", "pq", "bq"] {
                    // Each new index gets fresh runtime counters and model
                    // state over the same immutable typed input rows.
                    let ddl=format!("CREATE INDEX vx ON items(v) USING {algo} WITH (metric={metric},{}) COMMENT 'owner=search'",options(algo,quant));
                    engine
                        .execute(&ddl)
                        .unwrap_or_else(|e| panic!("{backend} {datatype} {ddl}: {e}"));
                    let sql = format!("SELECT /*+ HNSW_EF(64) IVF_NPROBE(64) */ {tail}");
                    let actual = query_rows(&engine, &sql);
                    assert_eq!(
                        actual, exact,
                        "{backend} {datatype} {algo} {quant} {metric}"
                    );
                    let explain = query_rows(&engine, &format!("EXPLAIN {sql}"));
                    assert!(
                        explain
                            .iter()
                            .flatten()
                            .any(|v| v.to_display_string().contains("Using vector index")),
                        "{explain:?}"
                    );
                    assert_eq!(text(&engine,"SELECT QUANTIZATION FROM information_schema.MYDB_VECTOR_INDEXES WHERE TABLE_SCHEMA='test' AND INDEX_NAME='vx'"),quant);
                    if quant != "none" {
                        let work=query_rows(&engine,"SELECT QUANTIZATION_STATE,QUANTIZER_BYTES,COMPRESSED_BYTES,HEAP_RERANKS,EXACT_FALLBACKS FROM information_schema.MYDB_VECTOR_INDEXES WHERE TABLE_SCHEMA='test' AND INDEX_NAME='vx'");
                        assert_eq!(work[0][0].to_display_string(), "READY");
                        assert!(work[0][1].to_display_string().parse::<u64>().unwrap() > 0);
                        assert!(work[0][2].to_display_string().parse::<u64>().unwrap() > 0);
                        assert!(work[0][3].to_display_string().parse::<u64>().unwrap() >= 32);
                        assert_eq!(work[0][4].to_display_string(), "0");
                    }
                    let show =
                        query_rows(&engine, "SHOW CREATE TABLE items")[0][1].to_display_string();
                    assert!(show.contains(&format!("quantization={quant}")), "{show}");
                    engine
                        .execute(&show.replacen("`items`", "`copy`", 1))
                        .unwrap();
                    assert_eq!(text(&engine,"SELECT INDEX_COMMENT FROM information_schema.statistics WHERE TABLE_NAME='copy' AND INDEX_NAME='vx'"),"owner=search");
                    engine.execute("DROP TABLE copy").unwrap();
                    engine.execute("DROP INDEX vx ON items").unwrap();
                    count += 1;
                }
            }
        }
    }
    assert_eq!(count, 120);
}
#[test]
fn vector_quantization_matrix_memory() {
    matrix("memory");
}
#[test]
fn vector_quantization_matrix_paged() {
    matrix("paged");
}

#[test]
fn quantized_ivf_native_payloads_survive_reopen_and_incremental_dml() {
    let _env = HnswEnv::set(&[
        ("MYDB_VECTOR_STORAGE", "paged"),
        ("MYDB_HNSW_BRUTE_THRESHOLD", "0"),
        ("MYDB_HNSW_BRUTE_FILTER_ROWS", "0"),
    ]);
    let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
    let preparation = crate::platform::fs::FixtureSyncBatch::new(dir.path()).unwrap();
    let mut engine = open_strict_test_engine(dir.path());
    engine
        .execute("CREATE TABLE items(id INT PRIMARY KEY,v VECTOR(256) NOT NULL)")
        .unwrap();
    let vector = |id: i32| {
        (0..256)
            .map(|j| (20 + (id % 8) * (j % 5) + ((id * 7 + j * 3) % 11)).to_string())
            .collect::<Vec<_>>()
            .join(",")
    };
    for start in (0..1200).step_by(100) {
        let rows = (start..start + 100)
            .map(|id| format!("({id},'[{}]')", vector(id)))
            .collect::<Vec<_>>()
            .join(",");
        engine
            .execute(&format!("INSERT INTO items VALUES {rows}"))
            .unwrap();
    }
    let mut cases = Vec::new();
    for quant in ["sq8", "sq4", "bq", "pq"] {
        let extra = if quant == "pq" {
            ",pq_m=31,pq_bits=4,pq_train_samples=256,pq_iterations=2"
        } else {
            ""
        };
        engine.execute(&format!("CREATE INDEX vx_{quant} ON items(v) USING IVF WITH(metric=COSINE,quantization={quant},nlist=8,nprobe=8,kmeans_iters=2,rerank_mult=1{extra})")).unwrap();
        let sql = format!("SELECT id FROM items FORCE INDEX(vx_{quant}) ORDER BY COSINE_DISTANCE(v,'[{}]') LIMIT 7",vector(83));
        let plan = query_rows(&engine, &format!("EXPLAIN {sql}"));
        assert!(
            plan.iter()
                .flatten()
                .any(|v| v.to_display_string().contains("Using vector index")),
            "{plan:?}"
        );
        cases.push((sql.clone(), query_rows(&engine, &sql)));
    }
    preparation.finish().unwrap();
    drop(engine);
    engine = open_strict_test_engine(dir.path());
    for (sql, expected) in &cases {
        assert_eq!(query_rows(&engine, sql), *expected);
    }
    for (id, query) in [(1201, vector(83)), (1202, vector(11))] {
        engine
            .execute(&format!("INSERT INTO items VALUES({id},'[{query}]')"))
            .unwrap();
    }
    engine
        .execute(&format!("UPDATE items SET v='[{}]' WHERE id=1", vector(67)))
        .unwrap();
    engine
        .execute("DELETE FROM items WHERE id IN (2,3,4,5)")
        .unwrap();
    let after: Vec<_> = cases
        .iter()
        .map(|(sql, _)| query_rows(&engine, sql))
        .collect();
    engine.execute("ALTER SYSTEM CHECKPOINT").unwrap();
    drop(engine);
    engine = open_strict_test_engine(dir.path());
    for ((sql, _), expected) in cases.iter().zip(after) {
        assert_eq!(query_rows(&engine, sql), expected);
    }
}

#[test]
fn vector_quantization_rejects_invalid_options_and_binary() {
    let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
    let engine = open_strict_test_engine(dir.path());
    engine.execute("CREATE TABLE items(id INT PRIMARY KEY,v VECTOR(7) NOT NULL,b VECTOR(7,BINARY) NOT NULL)").unwrap();
    for option in [
        "typo=1",
        "m=1",
        "m=1025",
        "m=64,ef_construction=32",
        "ef_construction=65536",
        "m='16'",
        "quantization=pq,pq_m=8",
        "quantization=pq,pq_bits=5",
        "quantization=pq,pq_train_samples=255",
        "quantization=sq8,pq_m=1",
        "nlist=4",
        "metric=hamming",
    ] {
        let sql = format!("CREATE INDEX bad ON items(v) USING HNSW WITH ({option})");
        assert!(engine.execute(&sql).is_err(), "{sql}");
    }
    for q in ["sq8", "sq4", "pq", "bq"] {
        assert!(engine
            .execute(&format!(
                "CREATE INDEX bad ON items(b) USING IVF WITH (quantization={q})"
            ))
            .is_err());
    }
    for sql in [
        "CREATE INDEX bad ON items(v) USING HNSW COMMENT 'M = 16'",
        "ALTER TABLE items ADD INDEX bad(v) USING IVF COMMENT 'NLIST=4'",
        "CREATE TABLE bad(v VECTOR(7) NOT NULL,KEY k(v) USING HNSW COMMENT 'DISTANCE=L2')",
    ] {
        let error = engine.execute(sql).unwrap_err();
        assert!(error.message().contains("WITH"), "{error}");
    }
}

#[test]
fn vector_quantization_pending_pq_trains_after_growth() {
    for backend in ["memory", "paged"] {
        for algo in ["HNSW", "IVF"] {
            let _env = HnswEnv::set(&[
                ("MYDB_VECTOR_STORAGE", backend),
                ("MYDB_HNSW_BRUTE_THRESHOLD", "0"),
                ("MYDB_HNSW_BRUTE_FILTER_ROWS", "0"),
            ]);
            let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
            let engine = open_strict_test_engine(dir.path());
            engine
                .execute("CREATE TABLE items(id INT PRIMARY KEY,v VECTOR(7) NOT NULL)")
                .unwrap();
            engine
                .execute(&format!(
                    "CREATE INDEX vx ON items(v) USING {algo} WITH ({})",
                    options(algo, "pq")
                ))
                .unwrap();
            assert_eq!(text(&engine,"SELECT QUANTIZATION_STATE FROM information_schema.MYDB_VECTOR_INDEXES WHERE TABLE_SCHEMA='test' AND INDEX_NAME='vx'"),"PENDING_TRAINING");
            engine
                .execute("INSERT INTO items VALUES(90,'[1,2,3,4,5,6,7]')")
                .unwrap();
            let sql = "SELECT id FROM items ORDER BY L2_DISTANCE(v,'[1,2,3,4,5,6,7]') LIMIT 1";
            assert_eq!(text(&engine, sql), "90");
            assert_eq!(text(&engine,"SELECT QUANTIZATION_STATE FROM information_schema.MYDB_VECTOR_INDEXES WHERE TABLE_SCHEMA='test' AND INDEX_NAME='vx'"),"PENDING_TRAINING");
            populate(&engine);
            assert_eq!(text(&engine, sql), "90");
            assert_eq!(text(&engine,"SELECT QUANTIZATION_STATE FROM information_schema.MYDB_VECTOR_INDEXES WHERE TABLE_SCHEMA='test' AND INDEX_NAME='vx'"),"READY");
        }
    }
}

#[test]
fn vector_quantization_dml_mvcc_and_restart() {
    for backend in ["memory", "paged"] {
        let _env = HnswEnv::set(&[
            ("MYDB_VECTOR_STORAGE", backend),
            ("MYDB_HNSW_BRUTE_THRESHOLD", "0"),
            ("MYDB_HNSW_BRUTE_FILTER_ROWS", "0"),
        ]);
        let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
        let mut cases = Vec::new();
        {
            let engine = open_strict_test_engine(dir.path());
            for algo in ["HNSW", "IVF"] {
                for q in ["sq8", "sq4", "pq", "bq"] {
                    let table = format!("items_{algo}_{q}");
                    let preparation =
                        crate::platform::fs::FixtureSyncBatch::new(dir.path()).unwrap();
                    engine
                        .execute(&format!(
                            "CREATE TABLE {table}(id INT PRIMARY KEY,v VECTOR(7) NOT NULL)"
                        ))
                        .unwrap();
                    populate_table(&engine, &table);
                    engine
                        .execute(&format!(
                            "ALTER TABLE {table} ADD INDEX vx(v) USING {algo} WITH ({})",
                            options(algo, q)
                        ))
                        .unwrap();
                    preparation.finish().unwrap();
                    let sql = format!("SELECT id FROM {table} ORDER BY L2_DISTANCE(v,'[100,101,102,103,104,105,106]') LIMIT 1");
                    let before = text(&engine, &sql);
                    let mut reader = SessionContext::default();
                    engine
                        .execute_with_session(
                            &mut reader,
                            "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ",
                        )
                        .unwrap();
                    engine.execute_with_session(&mut reader, "BEGIN").unwrap();
                    assert_eq!(
                        match engine.execute_with_session(&mut reader, &sql).unwrap() {
                            QueryResponse::ResultSet(r) => r.rows[0][0].to_display_string(),
                            _ => panic!(),
                        },
                        before
                    );
                    engine
                        .execute(&format!(
                            "UPDATE {table} SET v='[100,101,102,103,104,105,106]' WHERE id=0"
                        ))
                        .unwrap();
                    assert_eq!(text(&engine, &sql), "0");
                    assert_eq!(
                        match engine.execute_with_session(&mut reader, &sql).unwrap() {
                            QueryResponse::ResultSet(r) => r.rows[0][0].to_display_string(),
                            _ => panic!(),
                        },
                        before
                    );
                    engine.execute_with_session(&mut reader, "COMMIT").unwrap();
                    let mut writer = SessionContext::default();
                    engine.execute_with_session(&mut writer, "BEGIN").unwrap();
                    engine
                        .execute_with_session(
                            &mut writer,
                            &format!("DELETE FROM {table} WHERE id=0"),
                        )
                        .unwrap();
                    engine
                        .execute_with_session(&mut writer, "ROLLBACK")
                        .unwrap();
                    assert_eq!(text(&engine, &sql), "0");
                    cases.push((table, q, sql));
                }
            }
            // Every independent index must retain its committed DML through
            // the same physical checkpoint and a cold process-local reopen.
            engine.execute("ALTER SYSTEM CHECKPOINT").unwrap();
        }
        let engine = open_strict_test_engine(dir.path());
        for (table, q, sql) in cases {
            if q == "sq8" {
                let status = query_rows(&engine, "SELECT 'mydb' AS Type, METRIC_NAME AS Name, METRIC_VALUE AS Status FROM information_schema.MYDB_ENGINE_STATUS");
                assert!(
                    status
                        .iter()
                        .flatten()
                        .any(|v| v.to_display_string().contains("quantization=sq8")),
                    "{status:?}"
                );
            }
            let predicate = format!(
                "TABLE_SCHEMA='test' AND TABLE_NAME='{}' AND INDEX_NAME='vx'",
                table.to_ascii_lowercase()
            );
            assert_eq!(text(&engine, &format!("SELECT QUANTIZATION FROM information_schema.MYDB_VECTOR_INDEXES WHERE {predicate}")), q);
            assert_eq!(text(&engine, &format!("SELECT IS_LOADED FROM information_schema.MYDB_VECTOR_INDEXES WHERE {predicate}")), "0");
            assert_eq!(text(&engine, &sql), "0");
            assert_eq!(text(&engine, &format!("SELECT QUANTIZATION FROM information_schema.MYDB_VECTOR_INDEXES WHERE {predicate}")), q);
        }
    }
}

#[test]
fn vector_quantization_high_dimensional_overflow_and_model_recovery() {
    use std::io::{Seek, SeekFrom, Write};
    let _env = HnswEnv::set(&[
        ("MYDB_VECTOR_STORAGE", "paged"),
        ("MYDB_HNSW_BRUTE_THRESHOLD", "0"),
        ("MYDB_HNSW_BRUTE_FILTER_ROWS", "0"),
    ]);
    let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
    let dimension = 8191;
    let vector = |x: &str| format!("[{}]", vec![x; dimension].join(","));
    let path;
    {
        let engine = open_strict_test_engine(dir.path());
        engine.execute(&format!("CREATE TABLE items(id INT PRIMARY KEY,v VECTOR({dimension}) NOT NULL,KEY vx(v) USING HNSW WITH (m=4,ef_construction=32,quantization=sq4))")).unwrap();
        engine
            .execute(&format!(
                "INSERT INTO items VALUES(1,'{}'),(2,'{}')",
                vector("1"),
                vector("2")
            ))
            .unwrap();
        let sql = format!(
            "SELECT id FROM items ORDER BY L2_DISTANCE(v,'{}') LIMIT 1",
            vector("2")
        );
        assert_eq!(text(&engine, &sql), "2");
        engine
            .execute(&format!(
                "UPDATE items SET v='{}' WHERE id=2",
                vector("100")
            ))
            .unwrap();
        assert_eq!(
            text(
                &engine,
                &format!(
                    "SELECT id FROM items ORDER BY L2_DISTANCE(v,'{}') LIMIT 1",
                    vector("100")
                )
            ),
            "2"
        );
        let table = engine.database().table("test.items").unwrap();
        let index = table.indexes.iter().find(|i| i.name == "vx").unwrap();
        let graph = engine
            .database()
            .vector_graph_get_or_build_for_partition(&table, index, table.id)
            .unwrap();
        let crate::engine::vector::VectorGraph::NativeHnsw(native) = graph.as_ref() else {
            panic!("compressed native HNSW expected")
        };
        let file = native.file().unwrap();
        let meta = file.meta();
        assert!(meta.quant_model_head > 0);
        let model = file
            .read_quantization_blob(meta.quant_model_head, 4 * 1024 * 1024)
            .unwrap();
        let restored = crate::engine::vector::quantization::Quantizer::deserialize(&model).unwrap();
        assert!(restored.matches_definition(
            crate::vector::VectorDataType::Float32,
            dimension as u32,
            crate::engine::vector::Metric::L2,
            &index.vector.as_ref().unwrap().quantization
        ));
        path = file.persistent_path().to_path_buf();
        engine.database().checkpoint().unwrap();
        // A multi-page model and out-of-range payload both used overflow chains.
        assert!(file.meta().node_next_page_id > 4);
    }
    {
        let engine = open_strict_test_engine(dir.path());
        assert_eq!(
            text(
                &engine,
                &format!(
                    "SELECT id FROM items ORDER BY L2_DISTANCE(v,'{}') LIMIT 1",
                    vector("100")
                )
            ),
            "2"
        );
    }
    {
        let mut f = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
        f.seek(SeekFrom::Start(16384 + 48)).unwrap();
        f.write_all(&[0x55; 64]).unwrap();
        f.sync_all().unwrap();
    }
    let damaged = std::fs::read(&path).unwrap();
    let engine = open_strict_test_engine(dir.path());
    let err = engine
        .execute(&format!(
            "SELECT id FROM items ORDER BY L2_DISTANCE(v,'{}') LIMIT 1",
            vector("100")
        ))
        .unwrap_err();
    assert!(
        err.message().contains("checksum") || err.is(crate::error::catalog::ER_INDEX_CORRUPT),
        "{err:?}"
    );
    assert_eq!(
        std::fs::read(&path).unwrap(),
        damaged,
        "corruption evidence must survive failed reads"
    );
}

#[test]
fn vector_quantization_retraining_and_parallel_build() {
    let _env = HnswEnv::set(&[
        ("MYDB_VECTOR_STORAGE", "memory"),
        ("MYDB_HNSW_BRUTE_THRESHOLD", "0"),
        ("MYDB_HNSW_BRUTE_FILTER_ROWS", "0"),
        ("MYDB_HNSW_BUILD_THREADS", "4"),
        ("MYDB_HNSW_COMPACT_DISABLE", "0"),
    ]);
    let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
    let engine = open_strict_test_engine(dir.path());
    engine
        .execute("CREATE TABLE items(id INT PRIMARY KEY,v VECTOR(7) NOT NULL)")
        .unwrap();
    for start in (0..2048).step_by(128) {
        let rows = (start..start + 128)
            .map(|n| format!("({n},'[{},1,2,3,4,5,6]')", n as f64 / 10.0))
            .collect::<Vec<_>>()
            .join(",");
        engine
            .execute(&format!("INSERT INTO items VALUES{rows}"))
            .unwrap();
    }
    // Search the complete fixture so exact reranking assertions are
    // independent of parallel insertion order and quantized-distance ties.
    engine.execute("CREATE INDEX vx ON items(v) USING HNSW WITH(m=4,ef_construction=32,ef_search=4096,quantization=sq4,rerank_mult=1024)").unwrap();
    assert!(query_rows(
        &engine,
        "EXPLAIN SELECT id FROM items ORDER BY L2_DISTANCE(v,'[90,1,2,3,4,5,6]') LIMIT 2"
    )
    .iter()
    .flatten()
    .any(|value| value.to_display_string().contains("Using vector index")));
    assert_eq!(
        text(
            &engine,
            "SELECT id FROM items ORDER BY L2_DISTANCE(v,'[90,1,2,3,4,5,6]') LIMIT 2"
        ),
        "900"
    );
    let before = text(
        &engine,
        "SELECT GENERATION FROM information_schema.MYDB_VECTOR_INDEXES WHERE TABLE_SCHEMA='test' AND INDEX_NAME='vx'",
    );
    engine
        .execute("UPDATE items SET v='[10000,1,2,3,4,5,6]' WHERE id<103")
        .unwrap();
    engine.database().maintain_vector_indexes(|| false).unwrap();
    assert_ne!(
        before,
        text(
            &engine,
            "SELECT GENERATION FROM information_schema.MYDB_VECTOR_INDEXES WHERE TABLE_SCHEMA='test' AND INDEX_NAME='vx'"
        )
    );
    let rows = query_rows(
        &engine,
        "SELECT id FROM items ORDER BY L2_DISTANCE(v,'[10000,1,2,3,4,5,6]') LIMIT 3",
    );
    assert_eq!(rows.len(), 3);
    assert!(rows
        .iter()
        .all(|r| r[0].to_display_string().parse::<u32>().unwrap() < 103));
    let after = text(
        &engine,
        "SELECT GENERATION FROM information_schema.MYDB_VECTOR_INDEXES WHERE TABLE_SCHEMA='test' AND INDEX_NAME='vx'",
    );
    assert_ne!(before, after);
    engine
        .execute("ALTER TABLE items RENAME INDEX vx TO vy")
        .unwrap();
    assert_eq!(
        text(
            &engine,
            "SELECT QUANTIZATION FROM information_schema.MYDB_VECTOR_INDEXES WHERE INDEX_NAME='vy'"
        ),
        "sq4"
    );
    engine.execute("OPTIMIZE TABLE items").unwrap();
    assert_eq!(
        text(
            &engine,
            "SELECT QUANTIZATION FROM information_schema.MYDB_VECTOR_INDEXES WHERE INDEX_NAME='vy'"
        ),
        "sq4"
    );
}

#[test]
fn vector_quantization_partitioned_prepared_and_relational_boundaries() {
    for backend in ["memory", "paged"] {
        for q in ["sq8", "sq4", "pq", "bq"] {
            let _env = HnswEnv::set(&[
                ("MYDB_VECTOR_STORAGE", backend),
                ("MYDB_HNSW_BRUTE_THRESHOLD", "0"),
                ("MYDB_HNSW_BRUTE_FILTER_ROWS", "0"),
            ]);
            let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
            let engine = open_test_engine(dir.path());
            engine.execute(&format!("CREATE TABLE items(id INT PRIMARY KEY,v VECTOR(7,FLOAT16) NOT NULL,KEY vx(v) USING HNSW WITH({})) PARTITION BY HASH(id) PARTITIONS 2",options("HNSW",q))).unwrap();
            populate(&engine);
            let first = text(&engine, "SELECT VECTOR_TO_STRING(v) FROM items WHERE id=0");
            let second = text(&engine, "SELECT VECTOR_TO_STRING(v) FROM items WHERE id=1");
            let mut session = SessionContext::default();
            engine.execute_with_session(&mut session,"PREPARE st FROM 'SELECT id FROM items ORDER BY L2_DISTANCE(v,TO_VECTOR(?)) LIMIT 1'").unwrap();
            for (query, expected) in [(&first, "0"), (&second, "1"), (&first, "0")] {
                engine
                    .execute_with_session(&mut session, &format!("SET @q='{query}'"))
                    .unwrap();
                let QueryResponse::ResultSet(result) = engine
                    .execute_with_session(&mut session, "EXECUTE st USING @q")
                    .unwrap()
                else {
                    panic!()
                };
                assert_eq!(result.rows[0][0].to_display_string(), expected);
            }
            engine
                .execute_with_session(&mut session, "SET @q='[1,2]'")
                .unwrap();
            assert!(engine
                .execute_with_session(&mut session, "EXECUTE st USING @q")
                .is_err());
            assert_eq!(text(&engine,&format!("SELECT COUNT(*) OVER() FROM items ORDER BY L2_DISTANCE(v,'{first}') LIMIT 1")),"32");
            engine
                .execute("CREATE TABLE rhs(id INT PRIMARY KEY)")
                .unwrap();
            engine.execute("INSERT INTO rhs VALUES(31)").unwrap();
            assert_eq!(text(&engine,&format!("SELECT a.id FROM items a JOIN rhs b ON a.id=b.id ORDER BY L2_DISTANCE(a.v,'{first}') LIMIT 1")),"31");
            let sql = format!(
                "SELECT id FROM items WHERE id%3=0 ORDER BY L2_DISTANCE(v,'{second}') LIMIT 3"
            );
            let exact = sql.replacen("SELECT", "SELECT /*+ NO_VECTOR_INDEX */", 1);
            assert_eq!(query_rows(&engine, &sql), query_rows(&engine, &exact));
            let distinct =
                format!("SELECT DISTINCT L2_DISTANCE(v,'{first}') d FROM items ORDER BY d LIMIT 3");
            assert_eq!(
                query_rows(&engine, &distinct),
                query_rows(
                    &engine,
                    &distinct.replacen("SELECT", "SELECT /*+ NO_VECTOR_INDEX */", 1)
                )
            );
            engine
                .execute_with_session(&mut session, "SET mydb_hnsw_rerank_mult=4")
                .unwrap();
            let QueryResponse::ResultSet(explain)=engine.execute_with_session(&mut session,&format!("EXPLAIN FORMAT=JSON SELECT /*+ HNSW_EF(1024) */ id FROM items ORDER BY L2_DISTANCE(v,'{first}') LIMIT 10")).unwrap() else{panic!()};
            let json = explain.rows[0][0].to_display_string();
            assert!(json.contains("\"rerank_pool\": 40"), "{json}");
        }
    }
}

#[test]
fn vector_quantization_copy_validates_type_and_dimension_before_publication() {
    for backend in ["memory", "paged"] {
        let _env = HnswEnv::set(&[
            ("MYDB_VECTOR_STORAGE", backend),
            ("MYDB_HNSW_BRUTE_THRESHOLD", "0"),
            ("MYDB_HNSW_BRUTE_FILTER_ROWS", "0"),
        ]);
        let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
        let engine = open_relaxed_test_engine(dir.path());
        for algo in ["HNSW", "IVF"] {
            for q in ["sq8", "sq4", "pq", "bq"] {
                let table = format!("items_{}_{q}", algo.to_ascii_lowercase());
                let index = format!("vx_{}_{q}", algo.to_ascii_lowercase());
                engine
                    .execute(&format!(
                        "CREATE TABLE {table}(id INT PRIMARY KEY,v VECTOR(7,FLOAT16) NOT NULL)"
                    ))
                    .unwrap();
                engine
                    .execute(&format!(
                        "CREATE INDEX {index} ON {table}(v) USING {algo} WITH({})",
                        options(algo, q)
                    ))
                    .unwrap();
                if q == "pq" {
                    let error=engine.execute(&format!("ALTER TABLE {table} MODIFY COLUMN v VECTOR(2,FLOAT16) NOT NULL, ALGORITHM=COPY")).unwrap_err();
                    assert!(error.message().contains("pq_m"), "{error}");
                    assert_eq!(text(&engine,&format!("SELECT DECLARED_DIMENSIONS FROM information_schema.MYDB_VECTOR_INDEXES WHERE INDEX_NAME='{index}'")),"7");
                }
                assert!(engine.execute(&format!("ALTER TABLE {table} MODIFY COLUMN v VECTOR(7,BINARY) NOT NULL, ALGORITHM=COPY")).is_err());
                assert!(engine
                    .execute(&format!(
                        "ALTER TABLE {table} MODIFY COLUMN v VECTOR NOT NULL, ALGORITHM=COPY"
                    ))
                    .is_err());
                populate_table(&engine, &table);
                let point = text(
                    &engine,
                    &format!("SELECT VECTOR_TO_STRING(v) FROM {table} WHERE id=0"),
                );
                engine.execute(&format!("ALTER TABLE {table} MODIFY COLUMN v VECTOR(7,BFLOAT16) NOT NULL, ALGORITHM=COPY")).unwrap();
                assert_eq!(
                    text(
                        &engine,
                        &format!(
                            "SELECT id FROM {table} ORDER BY L2_DISTANCE(v,'{point}') LIMIT 1"
                        )
                    ),
                    "0"
                );
                assert_eq!(text(&engine,&format!("SELECT QUANTIZATION FROM information_schema.MYDB_VECTOR_INDEXES WHERE INDEX_NAME='{index}'")),q);
                let create = query_rows(&engine, &format!("SHOW CREATE TABLE {table}"))[0][1]
                    .to_display_string();
                assert!(create.contains("vector(7,bfloat16)"), "{create}");
            }
        }
    }
}

fn check_quantized_hnsw_parallel_paged_image_survives_restart_and_dml(datatype: &str) {
    let _env = HnswEnv::set(&[
        ("MYDB_VECTOR_STORAGE", "paged"),
        ("MYDB_HNSW_BUILD_THREADS", "4"),
        ("MYDB_HNSW_BRUTE_THRESHOLD", "0"),
        ("MYDB_HNSW_BRUTE_FILTER_ROWS", "0"),
    ]);
    let assert_index = |engine: &StorageQueryEngine, sql: &str, index: &str| {
        let QueryResponse::ResultSet(plan) = engine.execute(&format!("EXPLAIN {sql}")).unwrap()
        else {
            panic!("expected EXPLAIN rows")
        };
        let key = plan
            .columns
            .iter()
            .position(|column| column.name.eq_ignore_ascii_case("key"))
            .unwrap();
        assert!(
            plan.rows
                .iter()
                .any(|row| row[key].to_display_string() == index),
            "{index}: {:?}",
            plan.rows
        );
    };
    let values = (0..2048)
        .map(|id| {
            let values = (0..9)
                .map(|j| (((id * (j * 2 + 3) + id / (j + 1)) % 113) - 56).to_string())
                .collect::<Vec<_>>()
                .join(",");
            format!("({id},'[{values}]')")
        })
        .collect::<Vec<_>>()
        .join(",");
    let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
    let preparation = crate::platform::fs::FixtureSyncBatch::new(dir.path()).unwrap();
    let engine = open_strict_test_engine(dir.path());
    // Keep the original 2,048-row input and PQ's additional exact-query
    // row in separate tables. Independent indexes share their immutable
    // input and one reopen; FORCE INDEX plus EXPLAIN pins every case.
    for table in ["items", "pq_items"] {
        engine
            .execute(&format!(
                "CREATE TABLE {table}(id INT PRIMARY KEY,v VECTOR(9,{datatype}) NOT NULL)"
            ))
            .unwrap();
    }
    engine
        .execute(&format!("INSERT INTO items VALUES {values}"))
        .unwrap();
    engine
        .execute("INSERT INTO pq_items SELECT id,v FROM items ORDER BY id")
        .unwrap();
    engine
        .execute("INSERT INTO pq_items VALUES(3000,'[1,2,3,4,5,6,7,8,9]')")
        .unwrap();
    let mut cases = Vec::new();
    let mut oracles = std::collections::HashMap::new();
    for metric in ["L2", "COSINE", "DOT"] {
        for quant in ["none", "sq8", "sq4", "pq", "bq"] {
            let table = if quant == "pq" { "pq_items" } else { "items" };
            let index = format!("vx_{}_{quant}", metric.to_ascii_lowercase());
            let extra = if quant == "pq" {
                ",pq_bits=4,pq_train_samples=32,pq_iterations=3,rerank_mult=256"
            } else if quant == "bq" {
                ",rerank_mult=256"
            } else {
                ""
            };
            let scans = crate::storage::Database::vector_build_heap_scans_for_test();
            engine.execute(&format!("CREATE INDEX {index} ON {table}(v) USING HNSW WITH(metric={metric},m=4,ef_construction=32,quantization={quant}{extra})")).unwrap();
            if quant == "bq" && metric != "DOT" {
                assert_eq!(
                    crate::storage::Database::vector_build_heap_scans_for_test() - scans,
                    (if datatype == "FLOAT32" { 3 } else { 4 }) - u64::from(metric == "COSINE"),
                    "resident publication reuses build rows; nonzero cosine models reuse training statistics: {datatype} {metric}"
                );
            }
            let order =
                format!("ORDER BY DISTANCE(v,'[1,2,3,4,5,6,7,8,9]','{metric}'),id LIMIT 11");
            let sql =
                format!("SELECT /*+ HNSW_EF(4096) */ id FROM {table} FORCE INDEX({index}) {order}");
            let exact = format!("SELECT /*+ NO_VECTOR_INDEX */ id FROM {table} {order}");
            let expected = oracles
                .entry(exact.clone())
                .or_insert_with(|| query_rows(&engine, &exact));
            assert_index(&engine, &sql, &index);
            assert_eq!(
                query_rows(&engine, &sql),
                *expected,
                "{datatype}/{metric}/{quant}"
            );
            cases.push((index, sql, exact, expected.clone()));
        }
    }
    // The initial image is private until this reopen boundary. Flush its
    // complete batch before checking recovery and subsequent durable DML.
    preparation.finish().unwrap();
    drop(engine);
    let engine = open_strict_test_engine(dir.path());
    for (index, sql, _, expected) in &cases {
        assert_index(&engine, sql, index);
        assert_eq!(
            query_rows(&engine, sql),
            *expected,
            "reopen {datatype}/{index}"
        );
    }
    for table in ["items", "pq_items"] {
        engine
            .execute(&format!(
                "UPDATE {table} SET v='[1,2,3,4,5,6,7,8,9]' WHERE id=2047"
            ))
            .unwrap();
        engine
            .execute(&format!("DELETE FROM {table} WHERE id<10"))
            .unwrap();
    }
    oracles.clear();
    for (index, sql, exact, _) in &cases {
        let expected = oracles
            .entry(exact.clone())
            .or_insert_with(|| query_rows(&engine, exact));
        assert_eq!(
            query_rows(&engine, sql),
            *expected,
            "DML {datatype}/{index}"
        );
    }
}

// Independent typed fixtures keep every matrix combination while using the
// existing nextest admission slots; build worker counts remain unchanged.
#[test]
fn quantized_hnsw_parallel_paged_image_survives_restart_and_dml() {
    check_quantized_hnsw_parallel_paged_image_survives_restart_and_dml("FLOAT32");
}

#[test]
fn quantized_hnsw_parallel_paged_image_survives_restart_and_dml_float16() {
    check_quantized_hnsw_parallel_paged_image_survives_restart_and_dml("FLOAT16");
}

#[test]
fn quantized_hnsw_parallel_paged_image_survives_restart_and_dml_bfloat16() {
    check_quantized_hnsw_parallel_paged_image_survives_restart_and_dml("BFLOAT16");
}

#[test]
fn quantized_hnsw_parallel_paged_image_survives_restart_and_dml_int8() {
    check_quantized_hnsw_parallel_paged_image_survives_restart_and_dml("INT8");
}

#[test]
fn quantized_rerank_batch_transfers_wide_values_and_handles_empty_filters() {
    let _env = HnswEnv::set(&[
        ("MYDB_VECTOR_STORAGE", "paged"),
        ("MYDB_HNSW_BRUTE_THRESHOLD", "0"),
        ("MYDB_HNSW_BRUTE_FILTER_ROWS", "0"),
    ]);
    let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
    let engine = open_strict_test_engine(dir.path());
    engine
        .execute("CREATE TABLE wide(id INT PRIMARY KEY,v VECTOR(3) NOT NULL,s TEXT,b BLOB)")
        .unwrap();
    engine.execute("INSERT INTO wide SELECT i,CONCAT('[',i,',1,2]'),REPEAT('宽',2048),REPEAT('x',8192) FROM (SELECT 1 i UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4) t").unwrap();
    engine
        .execute(
            "CREATE INDEX vx ON wide(v) USING HNSW WITH(quantization=sq8,m=4,ef_construction=64)",
        )
        .unwrap();
    for filter in ["", " WHERE id>1", " WHERE id<0"] {
        let sql = format!("SELECT /*+ HNSW_EF(64) */ id,s,b FROM wide{filter} ORDER BY L2_DISTANCE(v,'[2.1,1,2]') LIMIT 2");
        assert_eq!(
            query_rows(&engine, &sql),
            query_rows(&engine, &sql.replace("HNSW_EF(64)", "NO_VECTOR_INDEX")),
            "{filter}"
        );
    }
}

#[test]
fn cosine_heap_rerank_preserves_extreme_domains_and_reopened_rows() {
    let _env = HnswEnv::set(&[
        ("MYDB_VECTOR_STORAGE", "paged"),
        ("MYDB_HNSW_BRUTE_THRESHOLD", "0"),
        ("MYDB_HNSW_BRUTE_FILTER_ROWS", "0"),
    ]);
    for quantization in ["sq8", "bq"] {
        for scale in [1e-30f32, 1.0, 1e30] {
            let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
            let mut engine = open_strict_test_engine(dir.path());
            engine
                .execute("CREATE TABLE items(id INT PRIMARY KEY,v VECTOR(33) NOT NULL)")
                .unwrap();
            let rows = (0..64)
                .map(|id| {
                    let values = (0..33)
                        .map(|j| {
                            (((id * (2 * j + 3) + j * j * j) % 97 - 48) as f32 * scale).to_string()
                        })
                        .collect::<Vec<_>>()
                        .join(",");
                    format!("({id},'[{values}]')")
                })
                .collect::<Vec<_>>()
                .join(",");
            engine
                .execute(&format!("INSERT INTO items VALUES{rows}"))
                .unwrap();
            engine.execute(&format!("CREATE INDEX vx ON items(v) USING HNSW WITH(metric=COSINE,quantization={quantization},m=4,ef_construction=64,rerank_mult=64)")).unwrap();
            let vector = (0..33)
                .map(|j| ((j as f32 * 0.271 - 4.123) * scale).to_string())
                .collect::<Vec<_>>()
                .join(",");
            let sql = format!("SELECT /*+ HNSW_EF(256) */ id FROM items ORDER BY DISTANCE(v,'[{vector}]','COSINE') LIMIT 7");
            let expected = query_rows(&engine, &sql.replace("HNSW_EF(256)", "NO_VECTOR_INDEX"));
            assert_eq!(
                query_rows(&engine, &sql),
                expected,
                "{quantization} {scale}"
            );
            drop(engine);
            engine = open_strict_test_engine(dir.path());
            for _ in 0..2 {
                assert_eq!(
                    query_rows(&engine, &sql),
                    expected,
                    "reopened {quantization} {scale}"
                );
            }
            engine
                .execute("ALTER TABLE items ADD COLUMN extra INT NOT NULL DEFAULT 21")
                .unwrap();
            let projected = sql.replace("*/ id FROM", "*/ id,extra FROM");
            assert_eq!(
                query_rows(&engine, &projected),
                query_rows(
                    &engine,
                    &projected.replace("HNSW_EF(256)", "NO_VECTOR_INDEX")
                ),
                "old layout {quantization} {scale}"
            );
        }
    }
}

#[test]
fn quantized_late_materialization_matches_oracle_across_native_types_and_layouts() {
    let _env = HnswEnv::set(&[
        ("MYDB_VECTOR_STORAGE", "paged"),
        ("MYDB_HNSW_BRUTE_THRESHOLD", "0"),
        ("MYDB_HNSW_BRUTE_FILTER_ROWS", "0"),
    ]);
    for datatype in ["FLOAT32", "FLOAT16", "BFLOAT16", "INT8"] {
        let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
        let mut engine = open_strict_test_engine(dir.path());
        engine.execute(&format!("CREATE TABLE items(id INT PRIMARY KEY,v VECTOR(9,{datatype}) NOT NULL,pad VARCHAR(20) DEFAULT 'x')")).unwrap();
        let rows = (0..64)
            .map(|id| {
                let values = (0..9)
                    .map(|j| ((id * (2 * j + 3) + j * j * j) % 97 - 48).to_string())
                    .collect::<Vec<_>>()
                    .join(",");
                format!("({id},'[{values}]')")
            })
            .collect::<Vec<_>>()
            .join(",");
        engine
            .execute(&format!("INSERT INTO items(id,v) VALUES{rows}"))
            .unwrap();
        for (i, metric) in ["L2", "COSINE", "DOT"].into_iter().enumerate() {
            if i > 0 {
                engine.execute("DROP INDEX vx ON items").unwrap();
            }
            engine.execute(&format!("CREATE INDEX vx ON items(v) USING HNSW WITH(metric={metric},quantization=sq8,m=4,ef_construction=64)")).unwrap();
            let sql = format!("SELECT /*+ HNSW_EF(128) */ id FROM items ORDER BY DISTANCE(v,'[0.123,1.937,-2.781,3.619,-4.483,5.271,-6.157,7.149,-8.047]','{metric}') LIMIT 7");
            let expected = query_rows(&engine, &sql.replace("HNSW_EF(128)", "NO_VECTOR_INDEX"));
            assert_eq!(
                query_rows(&engine, &sql),
                expected,
                "hot {datatype} {metric}"
            );
            drop(engine);
            engine = open_strict_test_engine(dir.path());
            assert_eq!(
                query_rows(&engine, &sql),
                expected,
                "cold {datatype} {metric}"
            );
            assert_eq!(
                query_rows(&engine, &sql),
                expected,
                "warm {datatype} {metric}"
            );
        }
        engine
            .execute("ALTER TABLE items ADD COLUMN extra INT NOT NULL DEFAULT 21")
            .unwrap();
        let sql = "SELECT /*+ HNSW_EF(128) */ id,extra FROM items ORDER BY DISTANCE(v,'[0.123,1.937,-2.781,3.619,-4.483,5.271,-6.157,7.149,-8.047]','DOT') LIMIT 7";
        assert_eq!(
            query_rows(&engine, sql),
            query_rows(&engine, &sql.replace("HNSW_EF(128)", "NO_VECTOR_INDEX")),
            "old layout {datatype}"
        );
    }
}

#[test]
fn narrow_rerank_projection_preserves_scalars_nulls_and_transaction_values() {
    let _env = HnswEnv::set(&[
        ("MYDB_VECTOR_STORAGE", "paged"),
        ("MYDB_HNSW_MAPPED_NAVIGATION", "0"),
        ("MYDB_HNSW_BRUTE_THRESHOLD", "0"),
        ("MYDB_HNSW_BRUTE_FILTER_ROWS", "0"),
    ]);
    for quantization in ["none", "sq4"] {
        let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
        let engine = open_strict_test_engine(dir.path());
        engine.execute("CREATE TABLE projected(id INT PRIMARY KEY,v VECTOR(3) NOT NULL,n DECIMAL(18,6),flag BOOLEAN,d DATE,ts DATETIME,pad TEXT)").unwrap();
        let rows = (0..128)
            .map(|id| {
                format!(
                    "({id},'[{id},1,2]',{},1,'2026-10-26','2026-10-26 12:34:56','wide')",
                    if id % 7 == 0 { "NULL" } else { "12.345678" }
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        engine
            .execute(&format!("INSERT INTO projected VALUES{rows}"))
            .unwrap();
        engine.execute(&format!("CREATE INDEX vx ON projected(v) USING HNSW WITH(metric=L2,quantization={quantization},m=4,ef_construction=64)")).unwrap();
        for projection in ["id,n,flag,d,ts", "id,id,n", "id,v", "id,v,pad"] {
            let sql = format!("SELECT /*+ HNSW_EF(32) */ {projection} FROM projected ORDER BY L2_DISTANCE(v,'[17.123,1,2]') LIMIT 7");
            assert_eq!(
                query_rows(&engine, &sql),
                query_rows(&engine, &sql.replace("HNSW_EF(32)", "NO_VECTOR_INDEX")),
                "{quantization} {projection}"
            );
        }
        engine
            .execute("ALTER TABLE projected ADD COLUMN extra BIGINT NOT NULL DEFAULT 123456789")
            .unwrap();
        let sql = "SELECT /*+ HNSW_EF(32) */ id,n,flag,d,ts,extra FROM projected ORDER BY L2_DISTANCE(v,'[17.123,1,2]') LIMIT 7";
        assert_eq!(
            query_rows(&engine, sql),
            query_rows(&engine, &sql.replace("HNSW_EF(32)", "NO_VECTOR_INDEX"))
        );
        engine.execute("BEGIN").unwrap();
        engine
            .execute("UPDATE projected SET n=NULL,flag=0,extra=9 WHERE id=17")
            .unwrap();
        assert_eq!(
            query_rows(&engine, sql),
            query_rows(&engine, &sql.replace("HNSW_EF(32)", "NO_VECTOR_INDEX"))
        );
        engine.execute("ROLLBACK").unwrap();
        assert_eq!(
            query_rows(&engine, sql),
            query_rows(&engine, &sql.replace("HNSW_EF(32)", "NO_VECTOR_INDEX"))
        );
    }
}

#[test]
fn vector_internal_order_does_not_escape_into_output_projection() {
    let _env = HnswEnv::set(&[
        ("MYDB_HNSW_BRUTE_THRESHOLD", "0"),
        ("MYDB_HNSW_BRUTE_FILTER_ROWS", "0"),
    ]);
    let dir = tempfile::tempdir_in("/tmp/mydb").unwrap();
    let engine = open_strict_test_engine(dir.path());
    engine
        .execute("CREATE TABLE items(id INT PRIMARY KEY,v VECTOR(3) NOT NULL)")
        .unwrap();
    engine
        .execute("INSERT INTO items VALUES(1,'[1,2,3]'),(2,'[2,3,4]'),(3,'[3,4,5]'),(4,'[4,5,6]')")
        .unwrap();
    engine
        .execute(
            "CREATE INDEX vx ON items(v) USING HNSW WITH(quantization=sq8,m=4,ef_construction=32)",
        )
        .unwrap();
    for (projection, order, expected) in [
        ("id", "L2_DISTANCE(v,'[2,3,4]')", vec![0usize]),
        ("id,L2_DISTANCE(v,'[2,3,4]') AS d", "d", vec![0, 1]),
        ("id", "L2_DISTANCE(v,'[2,3,4]'),id", vec![0, 1]),
    ] {
        let sql =
            format!("SELECT /*+ HNSW_EF(64) */ {projection} FROM items ORDER BY {order} LIMIT 2");
        let crate::parser::Statement::Select(select) =
            crate::parser::parse_statement(&sql).unwrap()
        else {
            unreachable!()
        };
        let plan = crate::planner::plan_select(engine.db_for_tests(), &select).unwrap();
        assert!(plan.physical.any(|node| matches!(node, crate::planner::PhysicalPlan::VectorIndexScan { projected_columns: columns, table, .. } if columns.as_ref().map_or_else(|| expected == (0..table.schema.columns.len()).collect::<Vec<_>>(), |columns| columns.as_slice() == expected.as_slice()))), "{sql}: {:?}", plan.physical);
        assert_eq!(
            query_rows(&engine, &sql),
            query_rows(
                &engine,
                &sql.replacen("SELECT", "SELECT /*+ NO_VECTOR_INDEX */", 1)
            )
        );
    }
}
