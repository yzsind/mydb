#!/usr/bin/env python3
"""Local real-protocol graph DDL audit; owns only its isolated server/data.

Run the same command with old/new binaries in different output directories.
Requires PyMySQL and mysql-connector-python. Request histograms are bounded;
every slow/error request and periodic fast examples are retained separately.
"""
import argparse
import hashlib
from collections import Counter
import json
import math
import os
from pathlib import Path
import platform
import re
import shutil
import signal
import socket
import subprocess
import threading
import time

import pymysql
from online_ddl_telemetry import RequestRecorder


def execute(connection, sql, parameters=None):
    with connection.cursor() as cursor:
        cursor.execute(sql, parameters)
        return cursor.fetchall()


def inputs(root, nodes, edges):
    with (root / "nodes.tsv").open("w") as out:
        out.write("id|k|g|name\n")
        for key in range(nodes):
            out.write(f"{key}|{key}|{key % 97}|node-{key}\n")
    with (root / "edges.tsv").open("w") as out:
        out.write("src|dst|w\n")
        for key in range(edges):
            src, ordinal = key % nodes, key // nodes
            out.write(f"{src}|{(src * 7919 + ordinal * 104729 + 17) % nodes}|{key % 101}\n")
    manifest = {
        "database": "test", "graph": "audit", "delimiter": "|",
        "nodes": [{"id": {"namespace": "n", "column": 0}, "source": {
            "path": "nodes.tsv", "labels": ["N"], "properties": [
                {"name": name, "column": col, "kind": kind}
                for col, (name, kind) in enumerate((("id", "int64"), ("k", "int64"), ("g", "int64"), ("name", "string")))
            ]}}],
        "edges": [{"from": {"namespace": "n", "column": 0}, "to": {"namespace": "n", "column": 1},
                   "source": {"path": "edges.tsv", "labels": ["E"],
                              "properties": [{"name": "w", "column": 2, "kind": "int64"}]}}],
        "indexes": [{"name": "seed", "spec": {"label": "N", "property": "id", "kind": "Int64", "unique": True}}],
    }
    path = root / "graph.json"
    path.write_text(json.dumps(manifest))
    return path


def audit_cohorts(connection, nodes, edges, batch_size, expected_updates, indexed, stage):
    """Check every logical node/edge using bounded seed-key cohorts."""
    inverse = pow(104729, -1, nodes)
    degree, remainder = divmod(edges, nodes)
    node_hash, edge_hash = hashlib.sha256(), hashlib.sha256()
    node_count = edge_count = 0
    started = time.monotonic()
    if indexed:
        seen_nodes = bytearray((nodes + 7) // 8)
        indexed_nodes = 0
        for group in range(97):
            rows = execute(connection, f"MATCH (n:N {{g:{group}}}) "
                           "RETURN CAST(n.id AS INT64), CAST(n.g AS INT64)")
            for key, actual_group in rows:
                assert 0 <= key < nodes and actual_group == group
                assert expected_updates.get(key, (key % 97, None))[0] == group
                mask = 1 << (key % 8)
                assert not seen_nodes[key // 8] & mask, (stage, "duplicate group index member", key)
                seen_nodes[key // 8] |= mask
            indexed_nodes += len(rows)
        assert indexed_nodes == nodes, (stage, "group index coverage", indexed_nodes, nodes)

    def add(digest, row):
        digest.update(json.dumps(row, ensure_ascii=False, separators=(",", ":")).encode())
        digest.update(b"\n")

    for first in range(0, nodes, batch_size):
        last = min(first + batch_size, nodes)
        keys = list(range(first, last))
        property_name = "k" if indexed else "id"
        rows = execute(connection,
            f"FOR key IN {keys} MATCH (n:N {{{property_name}:key}}) "
            "RETURN CAST(n.id AS INT64) AS id, CAST(n.k AS INT64) AS k, "
            "CAST(n.g AS INT64) AS g, CAST(n.name AS STRING) AS name ORDER BY id")
        assert len(rows) == last - first, (stage, "node count", first, len(rows))
        for offset, row in enumerate(rows):
            key = first + offset
            group, name = expected_updates.get(key, (key % 97, f"node-{key}"))
            assert tuple(row) == (key, key, group, name), (stage, "node fields", key, row)
            add(node_hash, row)
        node_count += len(rows)
        rows = execute(connection,
            f"FOR key IN {keys} MATCH (a:N {{id:key}})-[e:E]->(n:N) "
            "RETURN CAST(a.id AS INT64) AS src, CAST(n.id AS INT64) AS dst, "
            "CAST(n.k AS INT64) AS k, CAST(n.g AS INT64) AS g, "
            "CAST(n.name AS STRING) AS name, CAST(e.w AS INT64) AS w, "
            "ELEMENT_ID(e) AS eid ORDER BY eid")
        expected_edges = degree * (last - first) + max(0, min(last, remainder) - first)
        assert len(rows) == expected_edges, (stage, "edge count", first, len(rows), expected_edges)
        seen = bytearray(((last - first) * (degree + 1) + 7) // 8)
        for row in rows:
            src, dst, key, group, name, weight, _ = row
            assert first <= src < last and 0 <= dst < nodes, (stage, "endpoint", row)
            ordinal = ((dst - src * 7919 - 17) * inverse) % nodes
            assert ordinal < degree + (src < remainder), (stage, "unexpected edge", row)
            assert weight == (ordinal * nodes + src) % 101, (stage, "edge property", row)
            expected_group, expected_name = expected_updates.get(dst, (dst % 97, f"node-{dst}"))
            assert (key, group, name) == (dst, expected_group, expected_name), (stage, "target fields", row)
            slot = (src - first) * (degree + 1) + ordinal
            mask = 1 << (slot % 8)
            assert not seen[slot // 8] & mask, (stage, "duplicate edge", row)
            seen[slot // 8] |= mask
            add(edge_hash, row)
        edge_count += len(rows)
        if (first // batch_size) % 25 == 0 or last == nodes:
            print(json.dumps({"audit": stage, "nodes_checked": last, "edges_checked": edge_count}), flush=True)
    assert execute(connection, f"MATCH (n:N {{id:{nodes + 4}}}) RETURN COUNT(*)")[0][0] == 0
    return {"nodes": node_count, "edges": edge_count, "nodes_sha256": node_hash.hexdigest(),
            "edges_sha256": edge_hash.hexdigest(), "seconds": time.monotonic() - started,
            "batch_size": batch_size, "lookup_property": "k" if indexed else "id"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--nodes", type=int, default=100_000)
    parser.add_argument("--edges", type=int, default=1_000_000)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--post-seconds", type=float, default=5)
    parser.add_argument("--keep-data", action="store_true")
    parser.add_argument("--expect-projection-hits", action="store_true")
    parser.add_argument("--client-timeout", type=float, default=180)
    parser.add_argument("--audit-batch-size", type=int, default=0)
    parser.add_argument("--verify-restart", action="store_true")
    parser.add_argument("--keep-property-indexes", action="store_true")
    args = parser.parse_args()
    if args.audit_batch_size and (math.gcd(104729, args.nodes) != 1 or args.edges >= args.nodes ** 2):
        parser.error("cohort audit requires invertible generated endpoints and fewer than nodes**2 edges")
    if args.audit_batch_size and args.nodes < 4096:
        parser.error("cohort audit requires at least 4096 nodes so update writers have disjoint key sets")
    root, binary = Path(args.output).resolve(), Path(args.binary).resolve()
    if not root.is_relative_to(Path("/tmp/mydb/graph-online-ddl").resolve()):
        parser.error("--output must be under /tmp/mydb/graph-online-ddl/")
    root.mkdir(parents=True, exist_ok=True)
    data = root / "data"
    if data.exists() or (root / "results.json").exists():
        parser.error("use a fresh output directory")
    manifest = inputs(root, args.nodes, args.edges)
    environment = {key: value for key, value in os.environ.items() if not key.startswith("WB_")}
    environment.update(WB_DURABILITY="strict", WB_RESTART_DISABLE="1", WB_GRAPH_PROFILE="1")
    started = time.monotonic()
    with (root / "import.log").open("w") as log:
        subprocess.run([str(binary), "graph-import", str(manifest), "--data-dir", str(data), "--workers", "4"],
                       env=environment, stdout=log, stderr=log, check=True, timeout=1800)
    imported = time.monotonic() - started
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    log = (root / "server.log").open("w")
    server = subprocess.Popen([str(binary), "--host", "127.0.0.1", "--port", str(port), "--data-dir", str(data)],
                              env=environment, stdout=log, stderr=log)
    (root / "runtime.json").write_text(json.dumps({"pid": server.pid, "port": port, "data": str(data)}))

    def connect():
        connection = pymysql.connect(host="127.0.0.1", port=port, user="root", password="root", database="test",
                                     autocommit=True, connect_timeout=3, read_timeout=args.client_timeout, write_timeout=30)
        execute(connection, "SET SESSION sql_log_bin=0")
        execute(connection, "SET SESSION lock_wait_timeout=180")
        execute(connection, "SESSION SET GRAPH audit")
        return connection

    recorder = RequestRecorder(root / "requests.jsonl")
    stop = threading.Event()
    observe_stop = threading.Event()
    phase = "warmup"
    outcomes = Counter()
    progress = Counter()
    spans = {}
    outcome_lock = threading.Lock()
    peak_rss = 0
    reports = []
    workers = []
    worker_failures = []
    expected_updates = {}
    report = {"revision": args.revision, "binary": str(binary), "arguments": vars(args),
              "binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
              "host": platform.platform(), "cpu_count": os.cpu_count(), "environment": {k: v for k, v in environment.items() if k.startswith("WB_")},
              "build_profile": "release; repository Cargo.toml unchanged", "import_seconds": imported}
    try:
        deadline = time.monotonic() + 90
        while True:
            try:
                control = connect()
                break
            except (pymysql.MySQLError, OSError):
                if server.poll() is not None or time.monotonic() >= deadline:
                    raise RuntimeError("server did not start; inspect server.log")
                time.sleep(.1)

        def worker(number, role):
            connection = None
            sequence = 0
            try:
                connection = connect()
                while not stop.is_set():
                    key = (number * 997 + sequence % 64) % args.nodes
                    if role == "read":
                        statements = [("SELECT", f"MATCH (n:N {{id:{key}}}) RETURN CAST(n.k AS INT64)")]
                    elif number == 4:
                        fresh = args.nodes + number
                        statements = [
                            ("INSERT", f"INSERT (:N {{id:{fresh}, k:{fresh}, g:7, name:'new'}})"),
                            ("DELETE", f"MATCH (n:N {{id:{fresh}}}) DELETE n"),
                        ]
                    elif number == 5:
                        target = (key + 1) % args.nodes
                        statements = [
                            ("INSERT", f"MATCH (a:N {{id:{key}}}), (b:N {{id:{target}}}) INSERT (a)-[:E {{marker:5,w:{sequence % 101}}}]->(b)"),
                            ("DELETE", f"MATCH (:N {{id:{key}}})-[e:E WHERE e.marker=5]->() DELETE e"),
                        ]
                    else:
                        statements = [("UPDATE", f"MATCH (n:N {{id:{key}}}) SET n.g={sequence % 97}, n.name='writer-{number}-{sequence}'")]
                    for kind, sql in statements:
                        before, current = time.monotonic(), phase
                        code = 0
                        try:
                            execute(connection, sql)
                        except pymysql.MySQLError as error:
                            code = error.args[0] if isinstance(error.args[0], int) else -1
                        after = time.monotonic()
                        recorder.append({"phase": current, "role": role, "kind": kind,
                                         "start": before, "end": after, "ms": (after - before) * 1000, "code": code})
                        with outcome_lock:
                            outcomes[current, role, code] += 1
                            if code == 0 and kind == "UPDATE":
                                expected_updates[key] = (sequence % 97, f"writer-{number}-{sequence}")
                            span = spans.get(current)
                            if code == 0 and span and before >= span[0] and (span[1] is None or after <= span[1]):
                                progress[current, role] += 1
                    sequence += 1
            except Exception as error:
                with outcome_lock:
                    worker_failures.append(repr(error))
                stop.set()
            finally:
                if connection is not None:
                    connection.close()

        def observe():
            nonlocal peak_rss
            while not observe_stop.wait(.5):
                try:
                    rss = subprocess.check_output(["ps", "-o", "rss=", "-p", str(server.pid)], text=True)
                    peak_rss = max(peak_rss, int(rss.strip()) * 1024)
                except (subprocess.SubprocessError, ValueError):
                    continue

        for number, role in enumerate(("read", "read", "write", "write", "write", "write")):
            thread = threading.Thread(target=worker, args=(number, role), daemon=True)
            thread.start()
            workers.append(thread)
        observer = threading.Thread(target=observe, daemon=True)
        observer.start()
        time.sleep(1)
        report["engine_before"] = execute(control, "SHOW ENGINE WB STATUS")
        for name, sql in (
            ("groups", "CREATE GRAPH INDEX groups ON audit NODE LABEL N (g INT64)"),
            ("business", "CREATE UNIQUE GRAPH INDEX business ON audit NODE LABEL N (k INT64)"),
            ("nodes", "CREATE GRAPH PROJECTION node_fields ON audit NODE LABEL N (id,k,g,name)"),
            ("edges", "CREATE GRAPH PROJECTION edge_fields ON audit EDGE LABEL E (w)"),
        ):
            phase = "ddl-" + name
            before = time.monotonic()
            spans[phase] = (before, None)
            recorder.begin_ddl(before)
            error = None
            try:
                execute(control, sql)
            except pymysql.MySQLError as failure:
                error = str(failure)
            after = time.monotonic()
            spans[phase] = (before, after)
            phase = "between-ddl"
            recorder.end_ddl(after)
            jobs = execute(control, "SELECT * FROM information_schema.WB_DDL_JOBS")
            result = {"object": name, "sql": sql, "seconds": after - before, "error": error, "jobs": jobs,
                      "read": recorder.summary("ddl-" + name, "read"), "write": recorder.summary("ddl-" + name, "write")}
            reports.append(result)
            print(json.dumps(result, default=str), flush=True)
        if args.audit_batch_size and any(item["error"] is not None for item in reports):
            raise RuntimeError("graph DDL failed; retain isolated data for diagnosis")
        phase = "published-maintenance"
        report["maintenance_before"] = execute(control, "SHOW ENGINE WB STATUS")
        time.sleep(args.post_seconds)
        stop.set()
        for thread in workers:
            thread.join(200)
            if thread.is_alive():
                raise RuntimeError("workload worker failed to finish")
        report["maintenance_after"] = execute(control, "SHOW ENGINE WB STATUS")
        report["expected_updated_nodes"] = len(expected_updates)

        import mysql.connector
        prepared = mysql.connector.connect(host="127.0.0.1", port=port, user="root", password="root", database="test", autocommit=True)
        with prepared.cursor() as cursor:
            cursor.execute("SESSION SET GRAPH audit")
        with prepared.cursor(prepared=True) as cursor:
            cursor.execute("MATCH (n:N {id: %s}) RETURN CAST(n.k AS INT64)", (0,))
            assert cursor.fetchall() == [(0,)]
        prepared.close()
        # A multi-anchor group traversal exercises the projection-capable
        # read lane as well as the maintained nonunique node index.
        reads = ["MATCH (n:N {g:7}) RETURN COUNT(*)",
                 "MATCH (a:N {g:7})-[e:E]->(n:N) RETURN CAST(n.id AS INT64) AS id, CAST(n.g AS INT64) AS g, CAST(e.w AS INT64) AS w ORDER BY id,g,w"]
        accelerated = [execute(control, sql) for sql in reads]
        if args.verify_restart:
            control.close()
            server.send_signal(signal.SIGINT)
            server.wait(90)
            server = subprocess.Popen([str(binary), "--host", "127.0.0.1", "--port", str(port),
                                       "--data-dir", str(data)], env=environment, stdout=log, stderr=log)
            (root / "runtime.json").write_text(json.dumps({"pid": server.pid, "port": port, "data": str(data)}))
            deadline = time.monotonic() + 90
            while True:
                try:
                    control = connect()
                    break
                except (pymysql.MySQLError, OSError):
                    if server.poll() is not None or time.monotonic() >= deadline:
                        raise RuntimeError("server failed to restart")
                    time.sleep(.1)
            assert [execute(control, sql) for sql in reads] == accelerated
            report["restart_verified"] = True
            try:
                execute(control, f"INSERT (:N {{id:{args.nodes + 100},k:0,g:0,name:'duplicate-probe'}})")
            except pymysql.MySQLError as error:
                assert error.args[0] == 1062 and "business" in str(error), error
            else:
                raise AssertionError("published unique index did not enforce its constraint after restart")
            assert execute(control, f"MATCH (n:N {{id:{args.nodes + 100}}}) RETURN COUNT(*)")[0][0] == 0
            report["restart_unique_constraint_verified"] = True
        if args.audit_batch_size:
            report["audit_published"] = audit_cohorts(control, args.nodes, args.edges,
                args.audit_batch_size, expected_updates, True,
                "published-recovered" if args.verify_restart else "published")
        report["projection_read_attempts"] = 1
        if args.expect_projection_hits:
            # Prefetched reads may decline while background index repair
            # changes its version. Retry the identical stable-data oracle
            # briefly; still require actual materialized hits at the end.
            for _ in range(7):
                if re.search(r"projection_hits: [1-9]\d*", (root / "server.log").read_text(errors="replace")):
                    break
                time.sleep(.05)
                repeated = [execute(control, sql) for sql in reads]
                assert repeated == accelerated, "stable graph reads changed between projection probes"
                report["projection_read_attempts"] += 1
        drops = ["DROP GRAPH PROJECTION node_fields ON audit", "DROP GRAPH PROJECTION edge_fields ON audit"]
        if not args.keep_property_indexes:
            drops += ["DROP GRAPH INDEX groups ON audit", "DROP GRAPH INDEX business ON audit"]
        for sql in drops:
            try:
                execute(control, sql)
            except pymysql.MySQLError:
                if all(item["error"] is None for item in reports):
                    raise
        if args.audit_batch_size:
            report["audit_general"] = audit_cohorts(control, args.nodes, args.edges,
                args.audit_batch_size, expected_updates, False, "general")
            for key in ("nodes", "edges", "nodes_sha256", "edges_sha256"):
                assert report["audit_published"][key] == report["audit_general"][key], key
            report["node_count"] = report["audit_general"]["nodes"]
            report["edge_count"] = report["audit_general"]["edges"]
            report["counts_mode"] = "all generated seed-key cohorts plus absent transient node"
            report["full_audit_equal"] = True
        else:
            ordinary = [execute(control, sql) for sql in reads]
            assert accelerated == ordinary, "accelerated graph results differ from the ordinary path"
            report["node_count"] = execute(control, "MATCH (n:N) RETURN COUNT(*)")[0][0]
            report["edge_count"] = execute(control, "MATCH ()-[e:E]->() RETURN COUNT(*)")[0][0]
        assert report["node_count"] == args.nodes and report["edge_count"] == args.edges
        report["oracle_equal"] = True
        report["engine_after"] = execute(control, "SHOW ENGINE WB STATUS")
        control.close()
    finally:
        stop.set()
        observe_stop.set()
        if "observer" in locals():
            observer.join(5)
        if server.poll() is None:
            server.send_signal(signal.SIGINT)
            try:
                server.wait(90)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait()
        log.close()
        profile_hits = [int(match.group(1)) for match in re.finditer(
            r"projection_hits: (\d+)", (root / "server.log").read_text(errors="replace"))]
        report["projection_profile"] = {"hits": sum(profile_hits),
                                         "traversals_with_hits": sum(value > 0 for value in profile_hits)}
        for result in reports:
            key = "ddl-" + result["object"]
            result.update(read=recorder.summary(key, "read"), write=recorder.summary(key, "write"),
                          completed_during_ddl={role: progress[key, role] for role in ("read", "write")})
        report.update(ddl=reports, peak_rss_bytes=peak_rss,
                      directory_bytes=sum(file.stat().st_size for file in data.rglob("*") if file.is_file()),
                      telemetry=recorder.finish(), outcomes={"/".join(map(str, key)): value for key, value in outcomes.items()})
        report["ddl_all_succeeded"] = all(item["error"] is None for item in reports) and len(reports) == 4
        report["worker_thread_failures"] = worker_failures
        report["worker_errors"] = sum(count for (_, _, code), count in outcomes.items() if code != 0) + len(worker_failures)
        (root / "results.json").write_text(json.dumps(report, indent=2, default=str))
        if report.get("oracle_equal") and not args.keep_data:
            shutil.rmtree(data)
    if not report["ddl_all_succeeded"] or report["worker_errors"]:
        raise RuntimeError("DDL or workload errors occurred; inspect results.json and server.log")
    if args.expect_projection_hits and not report["projection_profile"]["hits"]:
        raise RuntimeError("projection coverage was not exercised; inspect server.log")


if __name__ == "__main__":
    main()
