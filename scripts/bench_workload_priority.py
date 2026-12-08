#!/usr/bin/env python3
"""Local, paired three-class workload experiment. No remote hosts or build flags.

Start from the same clean fixture for every sample. Latencies include admission,
execution and complete result consumption. Results are observations of this
workload and machine, not an assertion about whole-database performance.
"""
from __future__ import annotations

import argparse
import ctypes
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import random
import resource
import shutil
import socket
import statistics
import subprocess
import tarfile
import threading
import time

import pymysql


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def source_manifest(root):
    files = subprocess.check_output(["git", "ls-files", "-c", "-o", "--exclude-standard", "-z"])
    manifest = {name: sha256(Path(name)) for name in sorted(set(files.decode().split("\0")))
                if name and Path(name).is_file()}
    (root / "source-manifest.json").write_text(json.dumps(manifest, indent=2))
    (root / "source.patch").write_bytes(subprocess.check_output(["git", "diff", "HEAD", "--binary"]))
    with tarfile.open(root / "source-files.tar.gz", "w:gz") as archive:
        for name in manifest:
            archive.add(name, recursive=False)
    return hashlib.sha256(json.dumps(manifest, sort_keys=True).encode()).hexdigest()


def process_resources(pid):
    cpu, rss = map(float, subprocess.check_output(
        ["ps", "-p", str(pid), "-o", "%cpu=,rss="], text=True).split())
    result = {"cpu_percent": cpu, "rss_kib": rss}
    if platform.system() == "Darwin":
        # SDK rusage_info_v2: uuid followed by eighteen uint64 fields.
        usage = (ctypes.c_uint64 * 20)()
        libproc = ctypes.CDLL("/usr/lib/libproc.dylib")
        if libproc.proc_pid_rusage(pid, 2, ctypes.byref(usage)) == 0:
            result.update(disk_read_bytes=usage[18], disk_written_bytes=usage[19])
        lines = subprocess.check_output(["ps", "-M", "-p", str(pid)], text=True).splitlines()
        result["threads"] = max(0, len(lines) - 1)
    elif Path(f"/proc/{pid}/status").exists():
        status = Path(f"/proc/{pid}/status").read_text()
        result["threads"] = int(next(line.split()[1] for line in status.splitlines() if line.startswith("Threads:")))
        for line in Path(f"/proc/{pid}/io").read_text().splitlines():
            key, value = line.split(":")
            if key in ("read_bytes", "write_bytes"):
                result["disk_" + key] = int(value)
    return result


def connect(port):
    return pymysql.connect(host="127.0.0.1", port=port, user="root", password="root",
                           database="test", autocommit=True, connect_timeout=5,
                           read_timeout=180, write_timeout=30)


class Server:
    def __init__(self, binary, data, log, enabled=None, overrides=None):
        self.port = free_port()
        self.log = log.open("wb")
        env = {key: value for key, value in os.environ.items() if not key.startswith("MYDB_")}
        env["MYDB_DATA_DIR"] = str(data)
        if enabled is not None:
            env["MYDB_WORKLOAD_PRIORITY_ENABLED"] = "1" if enabled else "0"
        env.update(overrides or {})
        self.process = subprocess.Popen([str(binary), "--host", "127.0.0.1", "--port", str(self.port)],
                                        env=env, stdout=self.log, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 120
            while time.monotonic() < deadline:
                if self.process.poll() is not None:
                    raise RuntimeError(f"server exited: {log}")
                try:
                    conn = connect(self.port)
                    conn.close()
                    return
                except (OSError, pymysql.MySQLError):
                    time.sleep(0.1)
            raise RuntimeError(f"server startup timed out: {log}")
        except BaseException:
            self.close()
            raise

    def close(self):
        if self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=60)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()
        self.log.close()


def statement(cursor, sql, args=None):
    cursor.execute(sql, args)
    rows = cursor.fetchall()
    while cursor.nextset():
        cursor.fetchall()
    return rows


def fixture(binary, root, rows):
    data = root / "fixture"
    if data.exists():
        raise RuntimeError("fixture already exists; use a new output directory")
    server = Server(binary, data, root / "fixture.log")
    try:
        with connect(server.port) as conn, conn.cursor() as cur:
            for table in ("wl_data", "wl_dml"):
                statement(cur, f"CREATE TABLE {table}(id INT PRIMARY KEY, v INT, payload VARCHAR(64))")
            for low in range(1, rows + 1, 1000):
                values = [(i, i % 1000, "x" * 48) for i in range(low, min(rows + 1, low + 1000))]
                cur.executemany("INSERT INTO wl_data VALUES(%s,%s,%s)", values)
            statement(cur, "INSERT INTO wl_dml SELECT * FROM wl_data")
            statement(cur, "ANALYZE TABLE wl_data,wl_dml")
            expected = statement(cur, "SELECT COUNT(*),SUM(id),SUM(v) FROM wl_data")
            (root / "fixture.json").write_text(json.dumps({"rows": rows, "expected": expected}, default=str, indent=2))
    finally:
        server.close()
    return data


def modulo_sum(end, modulus):
    cycles, tail = divmod(end, modulus)
    return cycles * modulus * (modulus - 1) // 2 + tail * (tail + 1) // 2


def query(kind, cur, rng, rows):
    key = rng.randint(1, rows)
    if kind == "light":
        result = statement(cur, "SELECT v FROM wl_data WHERE id=%s", (key,))
        if result != ((key % 1000,),):
            raise AssertionError((key, result))
    elif kind == "transaction":
        statement(cur, "BEGIN")
        result = statement(cur, "SELECT v FROM wl_dml WHERE id=%s", (key,))
        if len(result) != 1 or result[0][0] is None:
            raise AssertionError((key, result))
        statement(cur, "UPDATE wl_dml SET v=v+1 WHERE id=%s", (key,))
        statement(cur, "COMMIT")
    elif kind == "normal":
        low = rng.randint(1, max(1, rows - 20_000))
        high = min(rows, low + 19_999)
        result = statement(cur, "SELECT SUM(v) FROM wl_data WHERE id BETWEEN %s AND %s", (low, high))
        assert result == ((modulo_sum(high, 1000) - modulo_sum(low - 1, 1000),),), result
    elif kind == "heavy":
        result = statement(cur, "SELECT SUM(v*3+MOD(id,97)) FROM wl_data WHERE v>=0")
        assert result == ((3 * modulo_sum(rows, 1000) + modulo_sum(rows, 97),),), result
    elif kind == "join":
        result = statement(cur, "SELECT SUM(a.v+b.v) FROM wl_data a JOIN wl_data b ON a.id=b.id WHERE a.v>=0")
        assert result == ((2 * modulo_sum(rows, 1000),),), result
    elif kind == "bulk_dml":
        statement(cur, "UPDATE wl_dml SET v=v+1 WHERE id BETWEEN 1 AND %s", (max(1, rows // 2),))
    else:
        raise ValueError(kind)


def percentiles(latencies):
    ordered = sorted(latencies)
    return {f"p{p}_ms": ordered[max(0, math.ceil(len(ordered) * p / 100) - 1)] * 1000
            for p in (50, 95, 99)} if ordered else {}


def run_sample(server, kinds, warmup, duration, rows, destination, burst=False):
    ready = threading.Barrier(sum(kinds.values()) + 1)
    stop = threading.Event()
    start_measurement = threading.Event()
    record = {}
    operations = {}
    window_completions = {}
    errors = []
    sample_lock = threading.Lock()
    samples = []
    burst_events = []
    measurement_started = None

    def worker(kind, index):
        rng = random.Random(20261207 + index)
        latencies = []
        drain_latencies = []
        completed = 0
        completed_in_window = 0
        events = []
        try:
            with connect(server.port) as conn, conn.cursor() as cur:
                ready.wait(timeout=120)
                if burst and kind == "light":
                    start_measurement.wait(timeout=120)
                    time.sleep(2)
                while not stop.is_set():
                    measured = start_measurement.is_set()
                    arrival = time.monotonic() if burst and measured else None
                    started = time.perf_counter()
                    query(kind, cur, rng, rows)
                    completed += 1
                    if start_measurement.is_set() and not stop.is_set():
                        completed_in_window += 1
                    if measured:
                        elapsed = time.perf_counter() - started
                        (drain_latencies if stop.is_set() else latencies).append(elapsed)
                        if arrival is not None and arrival - measurement_started <= 10:
                            events.append({"kind": kind, "worker": index, "start_seconds": arrival - measurement_started,
                                           "latency_seconds": elapsed})
        except Exception as error:
            with sample_lock:
                errors.append({"kind": kind, "worker": index, "error": repr(error)})
            stop.set()
        finally:
            with sample_lock:
                record.setdefault(kind, []).extend(latencies)
                record.setdefault(kind + "_drain", []).extend(drain_latencies)
                operations[kind] = operations.get(kind, 0) + completed
                window_completions[kind] = window_completions.get(kind, 0) + completed_in_window
                burst_events.extend(events)

    threads = [threading.Thread(target=worker, args=(kind, index), daemon=True)
               for kind, clients in kinds.items() for index in range(clients)]
    for thread in threads:
        thread.start()
    ready.wait(timeout=120)
    time.sleep(warmup)
    before = {}
    with connect(server.port) as conn, conn.cursor() as cur:
        before = dict(statement(cur, "SHOW GLOBAL STATUS LIKE 'Mydb_%'"))
    started = time.monotonic()
    measurement_started = started
    start_measurement.set()
    while not stop.wait(min(1, duration)):
        try:
            samples.append({"seconds": time.monotonic() - started, **process_resources(server.process.pid)})
        except (subprocess.SubprocessError, ValueError):
            pass
        if time.monotonic() - started >= duration:
            break
    elapsed = time.monotonic() - started
    stop.set()
    with connect(server.port) as conn, conn.cursor() as cur:
        window_end_status = dict(statement(cur, "SHOW GLOBAL STATUS LIKE 'Mydb_%'"))
    for thread in threads:
        thread.join(timeout=180)
    if any(thread.is_alive() for thread in threads):
        raise RuntimeError("worker did not finish; no performance result is valid")
    with connect(server.port) as conn, conn.cursor() as cur:
        after = dict(statement(cur, "SHOW GLOBAL STATUS LIKE 'Mydb_%'"))
        integrity = statement(cur, "SELECT COUNT(*),SUM(id),SUM(v) FROM wl_data")
        dml_integrity = statement(cur, "SELECT COUNT(*),SUM(id),SUM(v) FROM wl_dml")
    result = {"elapsed_seconds": elapsed, "clients": kinds, "errors": errors, "resources": samples,
              "status_before": before, "status_window_end": window_end_status, "status_after_drain": after,
              "integrity": integrity,
              "dml_integrity": dml_integrity, "all_operation_counts": operations, "classes": {}}
    expected_dml_sum = int(integrity[0][2]) + operations.get("transaction", 0) + operations.get("bulk_dml", 0) * max(1, rows // 2)
    if tuple(dml_integrity[0][:2]) != tuple(integrity[0][:2]) or int(dml_integrity[0][2]) != expected_dml_sum:
        result["errors"].append({"error": "DML checksum differs from committed operation count", "expected_sum": expected_dml_sum})
    for kind, latencies in record.items():
        if kind.endswith("_drain"):
            continue
        result["classes"][kind] = {"completed": window_completions.get(kind, 0),
                                   "qps": window_completions.get(kind, 0) / elapsed,
                                   "latency_sample_count": len(latencies),
                                   "drained_after_window": len(record.get(kind + "_drain", [])),
                                   **percentiles(latencies)}
    if burst:
        light = [event for event in burst_events if event["kind"] == "light"]
        first = min((event["start_seconds"] for event in light), default=0)
        result["burst_arrival"] = {}
        for seconds in (1, 5):
            early = [event["latency_seconds"] for event in light if event["start_seconds"] < first + seconds]
            result["burst_arrival"][f"first_{seconds}s"] = {"count": len(early), **percentiles(early),
                "max_ms": max(early, default=0) * 1000}
        (destination.parent / f"{destination.stem}-events.json").write_text(json.dumps(burst_events))
    destination.write_text(json.dumps(result, default=str, indent=2))
    for kind, latencies in record.items():
        (destination.parent / f"{destination.stem}-{kind}-latencies.json").write_text(json.dumps(latencies))
    if errors:
        raise RuntimeError(f"SQL errors; inspect {destination}")
    return result


def summarize(results):
    grouped = {}
    for item in results:
        for kind, values in item["result"]["classes"].items():
            group = grouped.setdefault(item["scenario"], {}).setdefault(item["variant"], {}).setdefault(kind, {})
            for metric, value in values.items():
                group.setdefault(metric, []).append(value)
    medians = {scenario: {variant: {kind: {metric: statistics.median(values) for metric, values in metrics.items()}
                for kind, metrics in classes.items()} for variant, classes in variants.items()}
               for scenario, variants in grouped.items()}
    gates = {}
    for scenario, variants in medians.items():
        if "baseline" not in variants or "candidate" not in variants:
            continue
        baseline, candidate = variants["baseline"], variants["candidate"]
        if scenario in ("light_only", "transaction_only", "heavy_only"):
            kind = {"light_only": "light", "transaction_only": "transaction", "heavy_only": "heavy"}[scenario]
            if baseline[kind]["qps"] <= 0:
                gates[scenario] = {"passed": False, "reason": "No baseline completions within the measurement window"}
                continue
            ratio = candidate[kind]["qps"] / baseline[kind]["qps"]
            gates[scenario] = {"throughput_ratio": ratio, "passed": ratio >= (0.90 if kind == "heavy" else 0.95)}
        elif "light" in baseline:
            if "p99_ms" not in candidate["light"] or "p99_ms" not in baseline["light"]:
                gates[scenario] = {"passed": False, "reason": "No in-window light latency samples"}
                continue
            ratio = candidate["light"]["p99_ms"] / baseline["light"]["p99_ms"]
            reference = medians.get("light_only", {}).get("baseline", {}).get("light", {}).get("p99_ms")
            contended = baseline["light"]["p99_ms"] > reference * 1.2 if reference else None
            progress = all(v["completed"] > 0 for v in candidate.values())
            gates[scenario] = {"light_p99_ratio": ratio, "baseline_contended": contended,
                               "all_classes_progress": progress, "acceptance_gate": scenario != "burst",
                               "passed": ratio <= 0.80 and progress and contended is True if scenario != "burst" else None}
            if "transaction" in baseline and "p99_ms" in baseline["transaction"] and "p99_ms" in candidate["transaction"]:
                txn_ratio = candidate["transaction"]["p99_ms"] / baseline["transaction"]["p99_ms"]
                reference = medians.get("transaction_only", {}).get("baseline", {}).get("transaction", {}).get("p99_ms")
                txn_contended = baseline["transaction"]["p99_ms"] > reference * 1.2 if reference else None
                gates[scenario].update(transaction_p99_ratio=txn_ratio, transaction_baseline_contended=txn_contended)
                if txn_contended is True and txn_ratio > 0.80:
                    gates[scenario]["passed"] = False
    return {"medians": medians, "gates": gates}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path, required=True)
    parser.add_argument("--candidate", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--rows", type=int, default=1_000_000)
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--warmup", type=float, default=20)
    parser.add_argument("--duration", type=float, default=60)
    parser.add_argument("--scenarios", nargs="+", default=["light_only", "transaction_only", "normal_only", "heavy_only", "mixed", "mixed_join", "mixed_dml", "burst"])
    parser.add_argument("--candidate-off", action="store_true")
    parser.add_argument("--off-rounds", type=int, default=1,
                        help="Separate OFF behavior-control samples per scenario; baseline/candidate still use --rounds pairs")
    parser.add_argument("--fixture", type=Path, help="Existing clean fixture directory from this script")
    args = parser.parse_args()
    root = args.output.resolve()
    root.mkdir(parents=True, exist_ok=False)
    cpus = os.cpu_count() or 2
    metadata = {"platform": platform.platform(), "cpus": cpus, "baseline_sha256": sha256(args.baseline),
                "candidate_sha256": sha256(args.candidate), "arguments": vars(args),
                "load_average": os.getloadavg(), "source_sha": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()}
    metadata["source_manifest_sha256"] = source_manifest(root)
    (root / "metadata.json").write_text(json.dumps(metadata, default=str, indent=2))
    seed = args.fixture.resolve() if args.fixture else fixture(args.baseline.resolve(), root, args.rows)
    fixture_info = seed.parent / "fixture.json"
    if fixture_info.exists():
        metadata["fixture"] = json.loads(fixture_info.read_text())
        if metadata["fixture"]["rows"] != args.rows:
            raise RuntimeError("--rows differs from the fixture row count")
    metadata["measurement_policy"] = "QPS/TPS count completions within the measurement window, including warmup operations still in flight. Latency samples start and finish within the window; preserve post-window drain latencies separately. Status snapshots distinguish window end and drained cleanup."
    (root / "metadata.json").write_text(json.dumps(metadata, default=str, indent=2))
    scenarios = {
        "light_only": {"light": cpus}, "normal_only": {"normal": cpus},
        "transaction_only": {"transaction": cpus},
        "heavy_only": {"heavy": cpus},
        "mixed": {"light": cpus, "normal": max(1, cpus // 2), "heavy": cpus},
        "mixed_join": {"light": cpus, "normal": max(1, cpus // 2), "join": max(1, cpus // 2)},
        "mixed_dml": {"light": cpus, "transaction": max(1, cpus // 2), "bulk_dml": 1},
        "burst": {"light": cpus, "heavy": cpus},
    }
    variants = [("baseline", args.baseline.resolve(), None), ("candidate", args.candidate.resolve(), True)]
    if args.candidate_off:
        variants.append(("candidate_off", args.candidate.resolve(), False))
    results = []
    for scenario in args.scenarios:
        for iteration in range(args.rounds):
            order = variants if iteration % 2 == 0 else variants[::-1]
            for variant, binary, enabled in order:
                if variant == "candidate_off" and iteration >= args.off_rounds:
                    continue
                name = f"{scenario}-{iteration + 1}-{variant}"
                data = root / "sample-data"
                shutil.copytree(seed, data)
                usage = resource.getrusage(resource.RUSAGE_CHILDREN)
                server = Server(binary, data, root / f"{name}.log", enabled)
                try:
                    with connect(server.port) as conn, conn.cursor() as cur:
                        costs = {}
                        for kind, sql in {
                            "light": "SELECT v FROM wl_data WHERE id=500000",
                            "normal": "SELECT SUM(v) FROM wl_data WHERE id BETWEEN 10001 AND 30000",
                            "heavy": "SELECT SUM(v*3+MOD(id,97)) FROM wl_data WHERE v>=0",
                            "join": "SELECT SUM(a.v+b.v) FROM wl_data a JOIN wl_data b ON a.id=b.id WHERE a.v>=0",
                            "transaction": "UPDATE wl_dml SET v=v+1 WHERE id=500000",
                            "bulk_dml": f"UPDATE wl_dml SET v=v+1 WHERE id BETWEEN 1 AND {max(1, args.rows // 2)}",
                        }.items():
                            if kind in scenarios[scenario]:
                                costs[kind] = {"sql": sql, "explain": statement(cur, "EXPLAIN FORMAT=JSON " + sql)}
                        (root / f"{name}-costs.json").write_text(json.dumps(costs, default=str, indent=2))
                    result = run_sample(server, scenarios[scenario], args.warmup, args.duration,
                                        args.rows, root / f"{name}.json", scenario == "burst")
                    if fixture_info.exists() and json.loads(json.dumps(result["integrity"], default=str)) != metadata["fixture"]["expected"]:
                        raise RuntimeError(f"immutable fixture result changed: {name}")
                finally:
                    server.close()
                after = resource.getrusage(resource.RUSAGE_CHILDREN)
                result["child_usage"] = {"user_seconds": after.ru_utime - usage.ru_utime,
                    "system_seconds": after.ru_stime - usage.ru_stime,
                    "input_blocks": after.ru_inblock - usage.ru_inblock, "output_blocks": after.ru_oublock - usage.ru_oublock}
                shutil.rmtree(data)
                results.append({"scenario": scenario, "round": iteration + 1, "variant": variant, "result": result})
                (root / "results.json").write_text(json.dumps(results, default=str, indent=2))
                (root / "summary.json").write_text(json.dumps(summarize(results), indent=2))
                print(name, json.dumps(result["classes"]), flush=True)


if __name__ == "__main__":
    main()
