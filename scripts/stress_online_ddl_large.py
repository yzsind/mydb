#!/usr/bin/env python3
"""Large local DDL audit with cloned fixtures and exact constant-memory checks."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import threading
import time

import pymysql

from test_online_ddl_concurrency import Audit, canonical_definition, query


BODY = "quartz amber database " + "x" * 96

CASES = {
    "btree_batch": ("ALTER TABLE {t} ADD INDEX vi(v,amount),ADD UNIQUE INDEX ti(txt,id),ADD INDEX ai((amount+1)),LOCK=NONE", []),
    "copy_compound": ("ALTER TABLE {t} MODIFY v BIGINT,MODIFY txt VARCHAR(160),ADD extra INT DEFAULT 7,DROP obsolete,ADD INDEX vi(v,amount),LOCK=NONE", []),
    "drop_indexed_column": ("ALTER TABLE {t} DROP obsolete,LOCK=NONE", ["ALTER TABLE {t} ADD INDEX oi(obsolete,v,amount),LOCK=NONE"]),
    "not_null": ("ALTER TABLE {t} MODIFY nullable INT NOT NULL,LOCK=NONE", []),
    "check_batch": ("ALTER TABLE {t} ADD CONSTRAINT positive CHECK(v>=0),ADD CONSTRAINT amount_ok CHECK(amount>=0),LOCK=NONE", []),
    "foreign_key": ("ALTER TABLE {t} ADD CONSTRAINT fk FOREIGN KEY(nullable) REFERENCES parent(id),LOCK=NONE", ["CREATE TABLE parent(id INT PRIMARY KEY)", "INSERT INTO parent VALUES(1)"]),
    "optimize": ("OPTIMIZE TABLE {t}", []),
    "primary_replace": ("ALTER TABLE {t} DROP PRIMARY KEY,ADD PRIMARY KEY(id,v),LOCK=NONE", []),
    "primary_add": ("ALTER TABLE {t} ADD PRIMARY KEY(id),ADD INDEX vi(v),LOCK=NONE", ["ALTER TABLE {t} DROP PRIMARY KEY,ADD INDEX id_lookup(id),LOCK=NONE"]),
    "partition_rebuild": ("ALTER TABLE {t} REBUILD PARTITION ALL,LOCK=NONE", ["ALTER TABLE {t} PARTITION BY HASH(id) PARTITIONS 4,LOCK=NONE"]),
    "partition_rehash": ("ALTER TABLE {t} PARTITION BY HASH(id) PARTITIONS 6,LOCK=NONE", ["ALTER TABLE {t} PARTITION BY HASH(id) PARTITIONS 4,LOCK=NONE"]),
    "partition_coalesce": ("ALTER TABLE {t} COALESCE PARTITION 1,LOCK=NONE", ["ALTER TABLE {t} PARTITION BY HASH(id) PARTITIONS 4,LOCK=NONE"]),
    "remove_partition": ("ALTER TABLE {t} REMOVE PARTITIONING,LOCK=NONE", ["ALTER TABLE {t} PARTITION BY HASH(id) PARTITIONS 4,LOCK=NONE"]),
    "mixed_scalar": ("ALTER TABLE {t} ADD INDEX vi(v),ADD FULLTEXT ft(body),ADD SPATIAL sp(g),LOCK=NONE", []),
    "ivf": ("CREATE INDEX ann ON {t}(vec) USING IVF LOCK=NONE", []),
    "hnsw": ("CREATE INDEX ann ON {t}(vec) USING HNSW LOCK=NONE", []),
    "mixed_hnsw": ("ALTER TABLE {t} ADD INDEX vi(v),ADD FULLTEXT ft(body),ADD SPATIAL sp(g),ADD INDEX ann(vec) USING HNSW,LOCK=NONE", []),
    "mixed_ivf": ("ALTER TABLE {t} ADD INDEX vi(v),ADD FULLTEXT ft(body),ADD SPATIAL sp(g),ADD INDEX ann(vec) USING IVF,LOCK=NONE", []),
    "copy_special": ("ALTER TABLE {t} MODIFY v BIGINT,MODIFY body LONGTEXT,LOCK=NONE", ["ALTER TABLE {t} ADD INDEX vi(v),ADD FULLTEXT ft(body),ADD SPATIAL sp(g),LOCK=NONE"]),
}

# Spatial range access requires an explicit SRID restriction.
for _case in ("mixed_scalar", "mixed_hnsw", "mixed_ivf", "copy_special"):
    CASES[_case][1].insert(0, "ALTER TABLE {t} MODIFY g GEOMETRY NOT NULL SRID 0,LOCK=NONE")


def verified_index_plan(connection, sql, name, args=None):
    with connection.cursor() as cursor:
        cursor.execute("EXPLAIN " + sql, args)
        columns = [column[0].lower() for column in cursor.description]
        plan = [dict(zip(columns, row)) for row in cursor.fetchall()]
    assert any(row.get("key") == name for row in plan), ("index path", name, plan)
    return plan


class LargeAudit(Audit):
    def __init__(self, args):
        super().__init__(args)
        self.checkpoints = {}
        self.validation_rounds = {}
        self.loaded = False
        self.monitor_stop = threading.Event()
        self.monitor = None

    def start(self):
        super().start()
        if self.monitor is None:
            def sample():
                with (self.root / "resources.jsonl").open("w") as output:
                    while not self.monitor_stop.is_set():
                        process = self.process
                        if process and process.poll() is None:
                            try:
                                result = subprocess.run(["ps", "-o", "rss=,pcpu=,etime=", "-p", str(process.pid)],
                                                        capture_output=True, text=True, timeout=3)
                                fields = result.stdout.split()
                                if fields:
                                    output.write(json.dumps({"at": time.monotonic(), "pid": process.pid,
                                                             "rss_kib": int(fields[0]), "cpu_pct": float(fields[1]),
                                                             "elapsed": fields[2]}) + "\n")
                                    output.flush()
                            except (OSError, subprocess.TimeoutExpired):
                                pass
                        self.monitor_stop.wait(2)
            self.monitor = threading.Thread(target=sample, daemon=True)
            self.monitor.start()

    def metrics(self):
        with self.connect() as c:
            rows = query(c, "SELECT METRIC_NAME,METRIC_VALUE FROM information_schema.WB_ENGINE_STATUS")
        return {key: int(value) for key, value in rows if str(value).isdigit()}

    def setup(self, name, n, partition=False, special=False, no_pk=False):
        assert name == "t1" and not partition and not special and not no_pk
        with self.connect() as c:
            count = query(c, "SELECT COUNT(*) FROM t1")[0][0]
        assert count == n, ("fixture row count", count, n)
        print(f"FIXTURE VERIFIED table={name} rows={count}", flush=True)

    def seed(self):
        n = self.args.rows
        ids = self.root / f"ids-{n}.tsv"
        started = time.monotonic()
        with ids.open("w", buffering=1024 * 1024) as f:
            for lo in range(1, n + 1, 10000):
                f.write("".join(f"{i}\n" for i in range(lo, min(lo + 10000, n + 1))))
        with self.connect() as c:
            query(c, "SET GLOBAL local_infile=ON")
            query(c, "CREATE TABLE t1(id BIGINT NOT NULL PRIMARY KEY,v INT NOT NULL,amount DECIMAL(12,2) NOT NULL,txt VARCHAR(96) NOT NULL,payload BLOB,body TEXT,g GEOMETRY NOT NULL,vec VECTOR(4) NOT NULL,obsolete INT,nullable INT)")
            with c.cursor() as cursor:
                cursor.execute(
                    "LOAD DATA /*+ PARALLEL(8) */ LOCAL INFILE %s INTO TABLE t1 (id) SET "
                    "v=id%%1000,amount=(id%%10000)/100,txt=CONCAT('row-',id),payload=REPEAT('p',%s),"
                    "body=%s,g=POINT(id%%100,id%%100),vec=CONCAT('[',id%%31,',',id%%17,',1,2]'),obsolete=id,nullable=1",
                    (str(ids), len(self.payload), BODY))
                affected = cursor.rowcount
            warnings = query(c, "SHOW WARNINGS")
            assert not warnings and affected == n, (affected, warnings[:10])
        self.loaded = True
        self.setup("t1", n)
        validation = self.validate("t1", n, [], [])
        (self.root / "seed.json").write_text(json.dumps({"rows": n, "seconds": time.monotonic() - started,
                                                        "validation": validation}, indent=2, default=str))
        print("SEED VALIDATED " + json.dumps(validation, default=str), flush=True)

    def fingerprint(self, table):
        with self.connect() as c:
            values = query(c, f"SELECT COUNT(*),SUM(id),SUM(v),SUM(amount),COUNT(nullable) FROM {table}")
        return hashlib.sha256(repr(values).encode()).hexdigest()

    def validate(self, table, n, models, extra_models, verify_indexes=True):
        started = time.monotonic()
        self.checkpoints[table] = (n, models, extra_models)
        self.validation_rounds[table] = self.validation_rounds.get(table, 0) + 1
        (self.root / f"{table}-ledger.json").write_text(json.dumps(
            {"rows_seeded": n, "models": models, "extra_models": extra_models}, indent=2, default=str))
        changed = {key: value for model in models for key, value in model.items()}
        extras = {key: value for model in extra_models for key, value in model.items()}
        hot = sorted(key for key in changed if key <= n)
        hot_sql = ",".join(map(str, hot)) or "0"
        payload_sha = hashlib.sha256(self.payload).hexdigest()
        body_sha = hashlib.sha256(BODY.encode()).hexdigest()
        with self.connect() as c:
            columns = [row[0] for row in query(c, f"SHOW COLUMNS FROM {table}")]
            tests = ["v IS NULL OR v<>id%1000", "amount IS NULL OR amount*100<>id%10000",
                     "txt IS NULL OR CAST(txt AS BINARY)<>CAST(CONCAT('row-',id) AS BINARY)",
                     f"payload IS NULL OR LENGTH(payload)<>{len(self.payload)} OR SHA2(payload,256)<>'{payload_sha}'",
                     f"body IS NULL OR SHA2(body,256)<>'{body_sha}'",
                     "g IS NULL OR ST_X(g)<>id%100 OR ST_Y(g)<>id%100",
                     "vec IS NULL OR CAST(VECTOR_TO_STRING(vec) AS BINARY)<>CAST(CONCAT('[',id%31,',',id%17,',1,2]') AS BINARY)",
                     "nullable IS NULL OR nullable<>1"]
            if "obsolete" in columns:
                tests.append("obsolete IS NULL OR obsolete<>id")
            if "extra" in columns:
                tests.append("extra IS NULL OR extra<>7")
            cold_where = f"id BETWEEN 1 AND {n} AND id NOT IN ({hot_sql})"
            bad = " OR ".join(f"({t})" for t in tests)
            # Exact formula checks cover every unmodified base row. Counts
            # and primary-key uniqueness prove the complete base ID domain.
            cold = query(c, f"SELECT COUNT(*),SUM(CASE WHEN {bad} THEN 1 ELSE 0 END) FROM {table} WHERE {cold_where}")[0]
            assert int(cold[0]) == n - len(hot) and int(cold[1] or 0) == 0, ("cold rows", cold, n, len(hot))
            selection = f"id IN ({hot_sql}) OR id>{n}"
            seen = set()
            tail = ",obsolete" if "obsolete" in columns else ""
            extra = ",extra" if "extra" in columns else ""
            with c.cursor(pymysql.cursors.SSCursor) as cursor:
                cursor.execute(f"SELECT id,v,amount,txt,payload,body,ST_X(g),ST_Y(g),VECTOR_TO_STRING(vec),nullable{tail}{extra} FROM {table} WHERE {selection}")
                for row in cursor:
                    key = row[0]
                    assert key not in seen and key in changed, ("unexpected/duplicate changed row", key)
                    seen.add(key)
                    assert tuple(row[1:4]) == changed[key], ("changed values", row[:4], changed[key])
                    expected = extras.get(key, (BODY, key % 100, key % 100, [key % 31, key % 17, 1, 2]))
                    assert (row[5], row[6], row[7], json.loads(row[8])) == expected, ("changed derivatives", key)
                    assert row[4] in (self.payload, self.payload_text) and row[9] == 1, ("changed payload", key)
                    if tail:
                        assert row[10] == (key if key <= n else None), ("obsolete", key, row[10])
                    if extra:
                        assert row[10 + bool(tail)] == 7, ("extra default", key)
            assert seen == set(changed), ("missing changed IDs", list(set(changed) - seen)[:10])
            count = query(c, f"SELECT COUNT(*) FROM {table}")[0][0]
            expected_count = n + sum(key > n for key in changed)
            assert count == expected_count, (count, expected_count)
            (self.root / f"{table}-row-validation-{self.validation_rounds[table]}.json").write_text(json.dumps(
                {"rows": count, "cold_rows": int(cold[0]), "bad_cold_rows": int(cold[1] or 0),
                 "changed_rows": len(seen), "exact_committed_rows": True,
                 "exact_lob_spatial_vector_rows": True}, indent=2))
            check = query(c, f"CHECK TABLE {table}") if verify_indexes else ()
            assert not verify_indexes or (any(row[-2:] == ("status", "OK") for row in check)
                                          and all(row[-2] != "error" for row in check)), check
            probes = []
            indexes = query(c, f"SHOW INDEX FROM {table}") if verify_indexes else []
            for name in dict.fromkeys(row[2] for row in indexes):
                parts = [row for row in indexes if row[2] == name]
                kind, column = str(parts[0][10]).upper(), parts[0][4]
                quoted = name.replace("`", "``")
                if kind == "BTREE" and name != "PRIMARY":
                    expression = "`" + column.replace("`", "``") + "`" if column is not None else parts[0][14]
                    assert expression is not None, ("index leading expression", name)
                    keys = dict.fromkeys(row[0] for row in query(c, f"SELECT ({expression}) FROM {table} WHERE {selection}"))
                    actual, plans = {}, []
                    for value in keys:
                        predicate = f"({expression}) IS NULL" if value is None else f"({expression}) = %s"
                        sql = (f"SELECT id,v,amount,txt FROM {table} FORCE INDEX(`{quoted}`) "
                               f"WHERE {predicate} AND ({selection})")
                        parameters = None if value is None else (value,)
                        plans.append(verified_index_plan(c, sql, name, parameters))
                        found = query(c, sql, parameters)
                        assert len(found) == len({row[0] for row in found}), ("duplicate index rows", name)
                        for row in found:
                            expected = tuple(row[1:])
                            assert row[0] not in actual or actual[row[0]] == expected, ("unstable index probe", name)
                            actual[row[0]] = expected
                    assert actual == changed, ("index ledger", name)
                    probes.append({"index": name, "kind": kind, "changed_rows": len(actual), "probe_keys": len(keys), "plans": plans})
                elif kind == "FULLTEXT":
                    for token in ("cobalt", "inserted", "amber"):
                        sql = (f"SELECT COUNT(*) FROM {table} FORCE INDEX(`{quoted}`) "
                               f"WHERE MATCH(body) AGAINST('+{token}' IN BOOLEAN MODE)")
                        plan = verified_index_plan(c, sql, name)
                        actual = query(c, sql)[0][0]
                        expected = (n - len(hot) if token == "amber" else 0) + sum(token in extras.get(key, (BODY,))[0].split() for key in changed)
                        assert actual == expected, ("fulltext ledger", token, actual, expected)
                        probes.append({"index": name, "token": token, "rows": actual, "plan": plan})
                    for token in ("cobalt", "inserted"):
                        sql = (f"SELECT id FROM {table} FORCE INDEX(`{quoted}`) "
                               f"WHERE MATCH(body) AGAINST('+{token}' IN BOOLEAN MODE) ORDER BY id")
                        plan = verified_index_plan(c, sql, name)
                        actual_ids = [row[0] for row in query(c, sql)]
                        expected_ids = sorted(key for key in changed
                                              if token in extras.get(key, (BODY,))[0].split())
                        assert actual_ids == expected_ids, ("fulltext posting identities", token,
                                                            actual_ids, expected_ids)
                        probes.append({"index": name, "kind": "FULLTEXT_IDENTITIES",
                                       "token": token, "rows": len(actual_ids), "plan": plan})
                    # Residual predicates and DISTINCT require actual row
                    # identities, rather than a corpus-frequency COUNT shortcut.
                    excluded = ",".join(map(str, hot)) or "0"
                    sql = (f"SELECT COUNT(DISTINCT id) FROM {table} FORCE INDEX(`{quoted}`) "
                           "WHERE MATCH(body) AGAINST('+amber' IN BOOLEAN MODE) "
                           f"AND id BETWEEN 1 AND {n} AND id NOT IN ({excluded})")
                    plan = verified_index_plan(c, sql, name)
                    actual = query(c, sql)[0][0]
                    assert actual == n - len(hot), ("fulltext complete cold membership", actual,
                                                    n - len(hot))
                    probes.append({"index": name, "kind": "FULLTEXT_COLD_MEMBERSHIP",
                                   "rows": actual, "plan": plan})
                elif kind == "SPATIAL":
                    sql = (f"SELECT COUNT(*) FROM {table} FORCE INDEX(`{quoted}`) "
                           "WHERE MBRContains(ST_GeomFromText('POLYGON((-0.1 -0.1,0.1 -0.1,0.1 0.1,-0.1 0.1,-0.1 -0.1))'),g)")
                    plan = verified_index_plan(c, sql, name)
                    actual = query(c, sql)[0][0]
                    expected = n // 100 - sum(key % 100 == 0 for key in hot) + sum(extras.get(key, (BODY, key % 100, key % 100))[1:3] == (0, 0) for key in changed)
                    assert actual == expected, ("spatial ledger", actual, expected)
                    probes.append({"index": name, "kind": kind, "rows": actual, "plan": plan})
                    sql = (f"SELECT COUNT(DISTINCT id) FROM {table} FORCE INDEX(`{quoted}`) "
                           "WHERE MBRContains(ST_GeomFromText('POLYGON((-0.1 -0.1,100 -0.1,"
                           "100 100,-0.1 100,-0.1 -0.1))'),g)")
                    plan = verified_index_plan(c, sql, name)
                    actual = query(c, sql)[0][0]
                    assert actual == count, ("spatial complete membership", actual, count)
                    probes.append({"index": name, "kind": "SPATIAL_FULL_MEMBERSHIP",
                                   "rows": actual, "plan": plan})
                elif kind in ("HNSW", "IVF", "IVFFLAT"):
                    sql = f"SELECT id,VECTOR_TO_STRING(vec),L2_DISTANCE(vec,'[0,0,1,2]') FROM {table} FORCE INDEX(`{quoted}`) ORDER BY L2_DISTANCE(vec,'[0,0,1,2]') LIMIT 10"
                    plan = verified_index_plan(c, sql, name)
                    actual = query(c, sql)
                    assert len(actual) == 10 and len({row[0] for row in actual}) == 10, ("ANN identities", actual)
                    for key, vector, distance in actual:
                        expected = extras[key][3] if key in extras else [key % 31, key % 17, 1, 2]
                        assert key in changed or (1 <= key <= n and key not in hot)
                        assert json.loads(vector) == expected, ("ANN vector", key)
                        squared = sum((x-y)**2 for x,y in zip(expected, [0,0,1,2]))
                        assert abs(distance - squared ** .5) < 1e-4, ("ANN distance", key, distance)
                    with c.cursor() as cursor:
                        cursor.execute("SELECT IS_LOADED,TOTAL_NODES,LIVE_NODES,STALE_NODES,BACKEND "
                                       "FROM information_schema.WB_VECTOR_INDEXES "
                                       "WHERE TABLE_SCHEMA='ddl_audit' AND TABLE_NAME=%s AND INDEX_NAME=%s", (table, name))
                        columns = [column[0].lower() for column in cursor.description]
                        runtime = [dict(zip(columns, row)) for row in cursor.fetchall()]
                    assert len(runtime) == 1 and runtime[0]["is_loaded"] == 1, ("ANN runtime", runtime)
                    assert runtime[0]["live_nodes"] == count, ("ANN exact live population", runtime, count)
                    probes.append({"index": name, "kind": kind, "rows": len(actual), "expected_live_rows": count, "best_distance": actual[0][2], "plan": plan, "runtime": runtime})
        fingerprint = self.fingerprint(table)
        self.fingerprints[table] = fingerprint
        self.checkpoints[table] = (n, models, extra_models)
        result = {"rows": count, "cold_rows": int(cold[0]), "changed_rows": len(seen), "bad_cold_rows": int(cold[1] or 0),
                  "exact_committed_rows": True, "exact_lob_spatial_vector_rows": True,
                  "check_table": check, "fingerprint": fingerprint,
                  "index_probes": probes,
                  "validation_seconds": round(time.monotonic() - started, 3),
                  "method": "Exact server predicates on every cold row plus streamed independent committed-row ledger; CHECK TABLE."}
        print("VALIDATION " + json.dumps(result, default=str), flush=True)
        return result

    def run_case(self):
        self.start()
        self.setup("t1", self.args.rows)
        statement, preparation = CASES[self.args.case]
        result = self.scenario(self.args.case, statement, pre_sql=preparation)
        with self.connect() as c:
            before = query(c, "SHOW CREATE TABLE t1")[0][1]
        self.stop()
        self.start()
        n, models, extras = self.checkpoints["t1"]
        recovery = self.validate("t1", n, models, extras)
        with self.connect() as c:
            after = query(c, "SHOW CREATE TABLE t1")[0][1]
        assert canonical_definition(before) == canonical_definition(after), "schema recovery differs"
        (self.root / "recovery.json").write_text(json.dumps(recovery, indent=2, default=str))
        assert result["passed"], result.get("failure")
        print("CASE AND EXACT RECOVERY PASSED", flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--mode", choices=["seed", "case"], required=True)
    p.add_argument("--case", choices=CASES, default="copy_compound")
    p.add_argument("--baseline")
    p.add_argument("--output", required=True)
    p.add_argument("--data-dir", required=True)
    p.add_argument("--binary", default="target/release/wodenbase")
    p.add_argument("--rows", type=int, default=10000000)
    p.add_argument("--writers", type=int, default=32)
    p.add_argument("--readers", type=int, default=16)
    p.add_argument("--pause", type=float, default=.001)
    p.add_argument("--read-pause", type=float, default=.02)
    p.add_argument("--prepared-readers", action="store_true")
    p.add_argument("--pause-compilers", action="store_true", help="Temporarily pause competing rustc processes during baseline/DDL/after measurements; resume before validation")
    p.add_argument("--cold-joins-only", action="store_true", help="Use only cold-row joins for historical workload comparisons")
    p.add_argument("--clustered-writes", action="store_true")
    p.add_argument("--baseline-seconds", type=float, default=10)
    p.add_argument("--after-seconds", type=float, default=5)
    p.add_argument("--ddl-timeout", type=float, default=3600)
    args = p.parse_args()
    args.output = str(Path(args.output).resolve())
    args.data_dir = str(Path(args.data_dir).resolve())
    assert args.output.startswith(("/tmp/mydb/", "/private/tmp/mydb/"))
    assert args.data_dir.startswith("/Volumes/data/wodenbase-online-ddl-10m-20261206/")
    args.resume = False
    args.payload_bytes = 128
    args.lock_timeout = 30
    args.undo_retention_ms = None
    args.read_timeout = args.ddl_timeout + 60
    args.bulk_load = True
    args.bounded_telemetry = True
    args.observe_pause = .1
    args.spread_writes = not args.clustered_writes
    args.interleaved_insert_ids = True
    args.verify_reads = True
    args.verify_hot_joins = not args.cold_joins_only
    args.server_environment = {"WB_MEMORY_TARGET": "8G", "WB_BUFFER_POOL_PAGES": "65536"}
    if args.baseline:
        source, target = Path(args.baseline).resolve(), Path(args.data_dir)
        assert source.is_dir() and not target.exists()
        target.parent.mkdir(parents=True, exist_ok=True)
        subprocess.run(["cp", "-cR", str(source), str(target)], check=True)
    audit = LargeAudit(args)
    (audit.root / "run-config.json").write_text(json.dumps(vars(args), indent=2))
    try:
        if args.mode == "seed":
            assert not Path(args.data_dir).exists(), "seed directory already exists"
            audit.start()
            audit.seed()
        else:
            audit.run_case()
    finally:
        audit.stop()
        audit.monitor_stop.set()
        if audit.monitor:
            audit.monitor.join(5)


if __name__ == "__main__":
    main()
