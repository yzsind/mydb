#!/usr/bin/env python3
"""Real local MySQL-protocol online DDL concurrency and lock-duration audit.

Requires PyMySQL; --prepared-readers also needs mysql-connector-python.
Owns only the server it starts; all generated data belongs
under --output (default /tmp/mydb). Results include raw request timing,
metadata-lock samples, engine counter deltas, and exact committed-row checks.
"""

import argparse
from collections import Counter
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import random
import socket
import subprocess
import threading
import time

import pymysql


def query(connection, sql, args=None):
    with connection.cursor() as cursor:
        cursor.execute(sql, args)
        return cursor.fetchall()


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def canonical_definition(definition):
    """Compare CHECK sets while preserving column/index order and all text."""
    lines, checks = [], []
    for line in definition.splitlines():
        if line.lstrip().startswith("CONSTRAINT ") and " CHECK " in line:
            checks.append(line.strip().rstrip(","))
        else:
            lines.append(line)
    return lines, sorted(checks)


def stats(samples):
    values = sorted(samples)
    if not values:
        return {"count": 0}
    return {
        "count": len(values),
        "p50_ms": round(values[int((len(values) - 1) * .5)], 3),
        "p95_ms": round(values[int((len(values) - 1) * .95)], 3),
        "p99_ms": round(values[int((len(values) - 1) * .99)], 3),
        "max_ms": round(values[-1], 3),
        "over_100ms": sum(v > 100 for v in values),
        "over_1s": sum(v > 1000 for v in values),
    }


class Audit:
    def __init__(self, args):
        self.args = args
        self.payload = b"p" * args.payload_bytes
        self.payload_text = self.payload.decode()
        self.root = Path(args.output).resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        self.data_dir = Path(getattr(args, "data_dir", None) or self.root / "data").resolve()
        if not args.resume and ((self.root / "data").exists() or (self.root / "results.json").exists()):
            raise ValueError("output already contains an audit; use a new directory or --resume")
        self.port = free_port()
        self.process = None
        self.compiler_guard = None
        self.results = []
        self.fingerprints = {}
        self.fingerprint_versions = {}
        if args.resume and (self.root / "results.json").exists():
            self.results = json.loads((self.root / "results.json").read_text())
            self.fingerprints = {r["table"]: r["validation"]["fingerprint"] for r in self.results if "validation" in r}
            self.fingerprint_versions = {r["table"]: r["validation"].get("fingerprint_version", 1)
                                         for r in self.results if "validation" in r}

    def connect(self, database="ddl_audit", prepared=False):
        if prepared:
            import mysql.connector
            connection = mysql.connector.connect(
                host="127.0.0.1", port=self.port, user="root", password="root",
                database=database, autocommit=True, use_pure=True,
                connection_timeout=3, read_timeout=getattr(self.args, "read_timeout", 180),
            )
            with connection.cursor() as cursor:
                cursor.execute(f"SET SESSION lock_wait_timeout={self.args.lock_timeout}")
                cursor.execute(f"SET SESSION innodb_lock_wait_timeout={self.args.lock_timeout}")
            return connection
        connection = pymysql.connect(
            host="127.0.0.1", port=self.port, user="root", password="root",
            database=database, autocommit=True, connect_timeout=3,
            read_timeout=getattr(self.args, "read_timeout", 180), write_timeout=30,
            local_infile=getattr(self.args, "bulk_load", False),
        )
        query(connection, f"SET SESSION lock_wait_timeout={self.args.lock_timeout}")
        query(connection, f"SET SESSION innodb_lock_wait_timeout={self.args.lock_timeout}")
        return connection

    def start(self):
        environment = {k: v for k, v in os.environ.items() if not k.startswith("MYDB_")}
        environment.update(MYDB_RESTART_DISABLE="1", MYDB_DURABILITY="strict")
        environment.update(getattr(self.args, "server_environment", {}))
        with (self.root / "server.log").open("ab") as log:
            self.process = subprocess.Popen(
                [str(Path(self.args.binary).resolve()), "--host", "127.0.0.1",
                 "--port", str(self.port), "--data-dir", str(self.data_dir)],
                env=environment, stdout=log, stderr=log,
            )
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                raise RuntimeError("server exited; inspect server.log")
            try:
                with self.connect("test") as c:
                    query(c, "CREATE DATABASE IF NOT EXISTS ddl_audit")
                    if self.args.undo_retention_ms is not None:
                        query(c, f"SET GLOBAL mydb_undo_retention_ms={self.args.undo_retention_ms}")
                return
            except (OSError, pymysql.MySQLError):
                time.sleep(.1)
        raise RuntimeError("server did not start")

    def stop(self):
        try:
            if self.compiler_guard is not None:
                self.compiler_guard.close()
        finally:
            self.compiler_guard = None
            if self.process and self.process.poll() is None:
                self.process.terminate()
                try:
                    self.process.wait(30)
                except subprocess.TimeoutExpired:
                    self.process.kill()
                    self.process.wait(10)

    @staticmethod
    def initial(i):
        return (i % 1000, Decimal(i % 10000) / 100, f"row-{i}")

    def setup(self, name, n, partition=False, special=False, no_pk=False):
        with self.connect() as c:
            query(c, f"DROP TABLE IF EXISTS {name}")
            query(c, f"CREATE TABLE {name}(id BIGINT NOT NULL{' PRIMARY KEY' if not no_pk else ''},"
                  "v INT NOT NULL,amount DECIMAL(12,2) NOT NULL,txt VARCHAR(96) NOT NULL,"
                  "payload BLOB,body TEXT,g GEOMETRY NOT NULL,vec VECTOR(4) NOT NULL,"
                  "obsolete INT,nullable INT) "
                  + ("PARTITION BY HASH(id) PARTITIONS 4" if partition else ""))
            for low in range(1, n + 1, 500):
                records = []
                for i in range(low, min(low + 500, n + 1)):
                    v, amount, txt = self.initial(i)
                    records.append((i, v, amount, txt, self.payload,
                                    "quartz amber database " + "x" * 96,
                                    i % 100, i % 100, json.dumps([i % 31, i % 17, 1, 2]),
                                    i, 1))
                with c.cursor() as cursor:
                    values = ",".join(cursor.mogrify(
                        "(%s,%s,%s,%s,%s,%s,POINT(%s,%s),%s,%s,%s)", row)
                        for row in records)
                    cursor.execute(f"INSERT INTO {name}(id,v,amount,txt,payload,body,g,vec,obsolete,nullable) VALUES " + values)
            if special:
                query(c, f"ALTER TABLE {name} ADD INDEX vi(v),ADD FULLTEXT ft(body),ADD SPATIAL sp(g),LOCK=NONE")

    def metrics(self):
        with self.connect() as c:
            rows = query(c, "SELECT METRIC_NAME,METRIC_VALUE FROM information_schema.MYDB_ENGINE_STATUS")
        return {k: int(v) for k, v in rows if
                (k.startswith(("ddl_", "online_index_", "online_constraint_"))) and str(v).isdigit()}

    def fingerprint(self, table):
        payload_hash = ",SHA2(payload,256)" if self.fingerprint_versions.get(table, 2) >= 2 else ""
        with self.connect() as c:
            rows = query(c, f"SELECT id,v,amount,txt,LENGTH(payload){payload_hash},body,ST_AsText(g),"
                         f"VECTOR_TO_STRING(vec),nullable FROM {table} ORDER BY id")
        return hashlib.sha256(repr(rows).encode()).hexdigest()

    def validate(self, table, n, models, extra_models, verify_indexes=True):
        expected = {i: self.initial(i) for i in range(1, n + 1)}
        for model in models:
            expected.update(model)
        changed_extras = {key: value for model in extra_models for key, value in model.items()}
        with self.connect() as c:
            rows = query(c, f"SELECT id,v,amount,txt,payload,body,ST_X(g),ST_Y(g),VECTOR_TO_STRING(vec),nullable FROM {table} ORDER BY id")
            actual = {r[0]: tuple(r[1:4]) for r in rows}
            assert len(rows) == len(actual), "duplicate primary identities"
            differences = [(i, expected.get(i), actual.get(i)) for i in expected.keys() | actual.keys()
                           if expected.get(i) != actual.get(i)]
            assert not differences, f"committed-row mismatch: {differences[:10]}"
            for row in rows:
                key, _, _, _, payload, body, x, y, vector, nullable = row
                extra = changed_extras.get(key)
                if extra is None:
                    assert 1 <= key <= n, f"untracked inserted row: {key}"
                    extra = ("quartz amber database " + "x" * 96, key % 100, key % 100,
                             [key % 31, key % 17, 1, 2])
                assert (body, x, y, json.loads(vector)) == extra, f"LOB/spatial/vector mismatch at {key}"
                assert payload in (self.payload, self.payload_text) and nullable == 1, f"payload mismatch at {key}"
            assert query(c, f"SELECT COUNT(*) FROM {table} WHERE LENGTH(payload)<>{len(self.payload)} OR nullable<>1")[0][0] == 0
            check = query(c, f"CHECK TABLE {table}") if verify_indexes else ()
            assert all(str(row[-2]).lower() != "error" for row in check), check
            assert not verify_indexes or any(str(row[-2]).lower() == "status" and row[-1] == "OK" for row in check), check
            indexes = query(c, f"SHOW INDEX FROM {table}")
            btree_checks = []
            for index in dict.fromkeys(row[2] for row in indexes):
                parts = [r for r in indexes if r[2] == index]
                if str(parts[0][10]).upper() != "BTREE" or parts[0][4] is None:
                    continue
                column = parts[0][4]
                indexed = query(c, f"SELECT id,v,amount,txt FROM {table} FORCE INDEX(`{index}`) "
                                f"WHERE `{column}` IS NOT NULL ORDER BY `{column}`,id")
                assert {r[0]: r[1:] for r in indexed} == actual, f"index/heap mismatch: {index}"
                btree_checks.append(index)
        self.fingerprints[table] = self.fingerprint(table)
        return {"rows": len(actual), "exact_committed_rows": True,
                "exact_lob_spatial_vector_rows": True,
                "check_table": check, "btree_heap_comparisons": btree_checks,
                "fingerprint_version": 2,
                "fingerprint": self.fingerprints[table]}

    def scenario(self, label, ddl, *, partition=False, special=False, no_pk=False,
                 expected_error=None, blocker=None, cancel=False, n=None, concurrent_ddl=None,
                 pre_sql=None, control_action=None):
        table = "t" + str(len(self.results) + 1)
        n = n or self.args.rows
        print(f"SETUP {label} rows={n}", flush=True)
        self.setup(table, n, partition, special, no_pk)
        if pre_sql:
            with self.connect() as c:
                for statement in pre_sql:
                    query(c, statement.format(t=table))
        sql = ddl.format(t=table) if ddl is not None else None
        assert sql is not None or control_action is not None
        before = self.metrics()
        with self.connect() as c:
            definition_before = query(c, f"SHOW CREATE TABLE {table}")[0][1]
        stop = threading.Event()
        ready = threading.Barrier(self.args.writers + self.args.readers + 1)
        bounded = getattr(self.args, "bounded_telemetry", False)
        if bounded:
            from online_ddl_telemetry import RequestRecorder, ObservationRecorder
            samples = RequestRecorder(self.root / f"{label}-requests.jsonl")
            observations = ObservationRecorder(self.root / f"{label}-locks.jsonl")
        else:
            samples, observations = [], []
        errors = []
        read_checks = Counter()
        hot_ids = [(i + 1) * (n // (self.args.writers + 1)) if getattr(self.args, "spread_writes", False) else i + 1
                   for i in range(self.args.writers)]
        models = [{key: self.initial(key)} for key in hot_ids]
        extra_models = [{} for _ in range(self.args.writers)]
        phase = {"name": "baseline"}
        lock = threading.Lock()

        def timed(c, sql, args=None, role="write", worker=0, prepared_cursor=None):
            start, p = time.monotonic(), phase["name"]
            try:
                if prepared_cursor is None:
                    result = query(c, sql, args)
                else:
                    prepared_cursor.execute(sql, args)
                    result = prepared_cursor.fetchall()
                code = 0
                return result
            except Exception as exc:
                code = exc.args[0] if exc.args else str(type(exc))
                raise
            finally:
                samples.append({"role": role, "worker": worker, "phase": p,
                                "start": start, "end": time.monotonic(),
                                "ms": (time.monotonic() - start) * 1000,
                                "kind": "ROLLBACK_TO" if sql.upper().startswith("ROLLBACK TO") else sql.split()[0], "code": code})

        def writer(w):
            model = models[w]
            hot, iteration = hot_ids[w], 0
            live = []
            with self.connect() as c:
                ready.wait(timeout=30)
                while not stop.is_set():
                    iteration += 1
                    v, amount, txt = model[hot]
                    newtxt = f"worker-{w}-{iteration}"
                    try:
                        if iteration % 3 == 1:
                            timed(c, f"UPDATE {table} SET v=v+1,amount=amount+0.25,txt=%s,"
                                  "body=%s,g=POINT(%s,%s),vec=%s WHERE id=%s",
                                  (newtxt, f"quartz cobalt {iteration}", iteration % 100, w,
                                   json.dumps([iteration % 31, w, 1, 2]), hot), worker=w)
                            model[hot] = (v + 1, amount + Decimal(".25"), newtxt)
                            extra_models[w][hot] = (f"quartz cobalt {iteration}", iteration % 100, w,
                                                    [iteration % 31, w, 1, 2])
                        elif iteration % 3 == 2 and live:
                            key = live[-1]
                            timed(c, f"DELETE FROM {table} WHERE id=%s", (key,), worker=w)
                            del model[key]
                            del extra_models[w][key]
                            live.pop()
                        else:
                            key = (n + 1 + w + iteration * self.args.writers
                                   if getattr(self.args, "interleaved_insert_ids", False)
                                   else n + 1 + w * 1000000 + iteration)
                            timed(c, "BEGIN", worker=w)
                            timed(c, f"UPDATE {table} SET v=v+1,amount=amount+0.25,txt=%s WHERE id=%s",
                                  (newtxt, hot), worker=w)
                            timed(c, f"INSERT INTO {table}(id,v,amount,txt,payload,body,g,vec,nullable) "
                                  "VALUES(%s,%s,%s,%s,%s,'quartz inserted',POINT(1,1),'[1,2,3,4]',1)",
                                  (key, key % 1000, Decimal(key % 10000) / 100, f"row-{key}", self.payload), worker=w)
                            timed(c, "SAVEPOINT retained", worker=w)
                            timed(c, f"UPDATE {table} SET v=v+10000 WHERE id=%s", (hot,), worker=w)
                            timed(c, "ROLLBACK TO SAVEPOINT retained", worker=w)
                            if iteration % 5 == 0:
                                timed(c, "ROLLBACK", worker=w)
                            else:
                                timed(c, "COMMIT", worker=w)
                                model[hot] = (v + 1, amount + Decimal(".25"), newtxt)
                                model[key] = self.initial(key)
                                extra_models[w][key] = ("quartz inserted", 1, 1, [1, 2, 3, 4])
                                live.append(key)
                    except pymysql.MySQLError as exc:
                        try:
                            query(c, "ROLLBACK")
                        except Exception:
                            pass
                        with lock:
                            errors.append({"role": "write", "worker": w, "error": list(exc.args)})
                        if exc.args[0] not in (1205, 1213, 1412):
                            stop.set()
                    time.sleep(self.args.pause)

        def reader(w):
            rng = random.Random(w)
            with self.connect(prepared=self.args.prepared_readers) as c:
                cursor = c.cursor(prepared=True) if self.args.prepared_readers else None
                def read(sql, args=None):
                    return timed(c, sql, args, "read", w, cursor)
                ready.wait(timeout=30)
                while not stop.is_set():
                    try:
                        if w % 4 == 0:
                            key = rng.randint(1, n)
                            rows = read(f"SELECT id,v,amount,txt FROM {table} WHERE id=%s", (key,))
                            if getattr(self.args, "verify_reads", False):
                                assert len(rows) == 1 and rows[0][0] == key, ("point identity", key, rows)
                                if key not in hot_ids:
                                    assert tuple(rows[0]) == (key, *self.initial(key)), ("cold point values", key, rows)
                        elif w % 4 == 1:
                            rows = read(f"SELECT COUNT(*),SUM(amount),MIN(v),MAX(v) FROM {table} WHERE id BETWEEN 1 AND 5000")
                            if getattr(self.args, "verify_reads", False) and n >= 5000:
                                assert rows[0][0] == 5000, ("range count", rows)
                                if min(hot_ids, default=n+1) > 5000:
                                    assert tuple(rows[0]) == (5000, Decimal("125025"), 0, 999), ("cold range aggregate", rows)
                        elif w % 4 == 2:
                            hot_join = (getattr(self.args, "verify_hot_joins", False)
                                        and bool(hot_ids) and rng.randrange(2) == 0)
                            expected_ids = (sorted(rng.sample(hot_ids, min(30, len(hot_ids))))
                                            if hot_join else list(range(1, min(n, 30) + 1)))
                            if hot_join:
                                placeholders = ",".join("%s" for _ in expected_ids)
                                rows = read(f"SELECT a.id,a.v,b.v FROM {table} a JOIN {table} b ON a.id=b.id "
                                            f"WHERE a.id IN ({placeholders}) ORDER BY a.id LIMIT 30", tuple(expected_ids))
                            else:
                                rows = read(f"SELECT a.id,a.v,b.v FROM {table} a JOIN {table} b ON a.id=b.id "
                                            "WHERE a.id BETWEEN 1 AND 500 ORDER BY a.id LIMIT 30")
                            if getattr(self.args, "verify_reads", False):
                                assert all(row[1] is not None and row[1] == row[2] for row in rows), ("self join snapshot", rows)
                                if hot_join or n >= 500:
                                    assert [row[0] for row in rows] == expected_ids, ("join identities", rows)
                                assert all(row[0] in hot_ids or row[1] == row[0] % 1000 for row in rows), ("cold join values", rows)
                                with lock:
                                    read_checks["hot_join" if hot_join else "cold_join"] += 1
                        else:
                            rows = read(f"SELECT v%10,COUNT(*),SUM(amount) FROM {table} GROUP BY v%10")
                            if getattr(self.args, "verify_reads", False):
                                count = sum(row[1] for row in rows)
                                assert n <= count <= n + 2 * self.args.writers, ("aggregate visible row domain", count, n)
                                assert all(0 <= row[0] <= 9 and row[2] >= 0 for row in rows), ("aggregate values", rows)
                        if getattr(self.args, "verify_reads", False):
                            with lock:
                                read_checks[w % 4] += 1
                    except Exception as exc:
                        errors.append({"role": "read", "worker": w, "error": list(exc.args)})
                        if exc.args[0] not in (1205, 1213, 1412):
                            stop.set()
                    time.sleep(getattr(self.args, "read_pause", .015))
                if cursor is not None:
                    cursor.close()

        def observe():
            with self.connect() as c:
                while not stop.is_set():
                    try:
                        jobs = query(c, "SELECT JOB_ID,STATE,PROGRESS_ROWS,TOTAL_ROWS,CAN_CANCEL "
                                     "FROM information_schema.MYDB_DDL_JOBS WHERE TABLE_NAME=%s", (table,))
                        mdl = query(c, "SELECT LOCK_TYPE,LOCK_DURATION,LOCK_STATUS,OWNER_THREAD_ID "
                                    "FROM performance_schema.metadata_locks WHERE OBJECT_SCHEMA='ddl_audit' AND OBJECT_NAME=%s", (table,))
                        observations.append({"at": time.monotonic(), "jobs": jobs, "mdl": mdl})
                    except Exception as exc:
                        errors.append({"role": "observer", "error": str(exc)})
                        return
                    time.sleep(getattr(self.args, "observe_pause", .02))

        if getattr(self.args, "pause_compilers", False):
            from online_ddl_compiler_guard import CompilerPauseGuard
            self.compiler_guard = CompilerPauseGuard(
                self.root / f"{label}-compiler-guard.json",
                getattr(self.args, "ddl_timeout", 150) + 600,
            ).start()
        workers = [threading.Thread(target=writer, args=(w,)) for w in range(self.args.writers)]
        workers += [threading.Thread(target=reader, args=(w,)) for w in range(self.args.readers)]
        for worker in workers:
            worker.start()
        ready.wait(timeout=30)
        observer = threading.Thread(target=observe)
        observer.start()
        time.sleep(getattr(self.args, "baseline_seconds", 1))
        held = self.connect() if blocker else None
        if held:
            query(held, "BEGIN")
            if blocker == "write":
                query(held, f"UPDATE {table} SET v=v WHERE id=%s", (self.args.writers + 10,))
            else:
                query(held, f"SELECT id FROM {table} WHERE id=%s", (self.args.writers + 10,))
        ddl_result = {}

        def run_ddl(statement, result):
            result["start"] = time.monotonic()
            if bounded and result is ddl_result:
                samples.begin_ddl(result["start"])
            try:
                with self.connect() as c:
                    result["connection_id"] = query(c, "SELECT CONNECTION_ID()")[0][0]
                    result["response"] = (control_action(c, table)
                                          if result is ddl_result and control_action is not None
                                          else query(c, statement))
            except Exception as exc:
                result["error"] = list(exc.args)
                if exc.args and isinstance(exc.args[0], int):
                    result["server_error_code"] = exc.args[0] & 0xffff
            finally:
                result["end"] = time.monotonic()
                if bounded and result is ddl_result:
                    samples.end_ddl(result["end"])

        phase["name"] = "ddl"
        ddl_worker = threading.Thread(target=run_ddl, args=(sql, ddl_result))
        ddl_worker.start()
        other_result = {}
        other = None
        if concurrent_ddl:
            time.sleep(.05)
            other = threading.Thread(target=run_ddl, args=(concurrent_ddl.format(t=table), other_result))
            other.start()
        if cancel:
            deadline = time.monotonic() + 20
            while ddl_worker.is_alive() and time.monotonic() < deadline:
                jobs = observations[-1]["jobs"] if observations else []
                active = [j for j in jobs if j[4] and j[1] not in ("DONE", "FAILED", "CANCELLED")]
                if active:
                    with self.connect() as c:
                        query(c, f"CANCEL DDL JOB {active[0][0]}")
                    ddl_result["cancel_requested"] = True
                    break
                time.sleep(.01)
        if held:
            time.sleep(2)
            ddl_result["blocker_still_waiting_after_2s"] = ddl_worker.is_alive()
            ddl_result["blocker_released"] = time.monotonic()
            query(held, "ROLLBACK")
            held.close()
        ddl_worker.join(timeout=getattr(self.args, "ddl_timeout", 150))
        if ddl_worker.is_alive():
            with self.connect() as c:
                query(c, f"KILL QUERY {ddl_result['connection_id']}")
            ddl_worker.join(timeout=20)
            ddl_result["watchdog_kill"] = True
        if other:
            other.join(timeout=150)
        phase["name"] = "after"
        time.sleep(getattr(self.args, "after_seconds", .6))
        stop.set()
        for worker in workers + [observer]:
            worker.join(timeout=190)
            assert not worker.is_alive(), "workload did not drain"
        if self.compiler_guard is not None:
            self.compiler_guard.close()
            self.compiler_guard = None
        after = self.metrics()
        delta = {k: after[k] - before.get(k, 0) for k in after if after[k] != before.get(k, 0)}
        summaries = {p: {role: (samples.summary(p, role) if bounded else stats([s["ms"] for s in samples if s["phase"] == p and s["role"] == role]))
                         for role in ("write", "read")} for p in ("baseline", "ddl", "after")}
        dstart, dend = ddl_result["start"], ddl_result["end"]
        progress = {role: (samples.progress[role] if bounded else sum(s["role"] == role and s["code"] == 0 and s["start"] >= dstart and s["end"] <= dend
                              for s in samples)) for role in ("write", "read")}
        if bounded:
            progress["dml"] = samples.progress["dml"]
        result = {"label": label, "table": table, "rows_seeded": n, "ddl": sql,
                  "ddl_ms": round((dend - dstart) * 1000, 3), "ddl_result": ddl_result,
                  "concurrent_ddl": other_result, "latency": summaries,
                  "completed_inside_ddl": progress, "metrics_delta": delta,
                  "metrics_before": before, "metrics_after": after,
                  "errors": errors, "transaction_outcomes": (dict(samples.outcomes) if bounded else dict(Counter(
                      s["kind"] for s in samples if s["code"] == 0 and s["kind"] in ("COMMIT", "ROLLBACK", "INSERT", "DELETE"))))}
        result["select_value_checks"] = dict(read_checks)
        result["max_completion_gap_ms"] = {}
        if bounded:
            result["dml_latency"] = {p: samples.summary(p, "dml") for p in ("baseline", "ddl", "after")}
            result["max_dml_completion_gap_ms"] = round(samples.gaps["dml"] * 1000, 3)
        for role in ("write", "read"):
            if bounded:
                result["max_completion_gap_ms"][role] = round(samples.gaps[role] * 1000, 3)
                continue
            completions = sorted([dstart, dend] + [s["end"] for s in samples
                                 if s["role"] == role and s["code"] == 0 and dstart <= s["end"] <= dend])
            result["max_completion_gap_ms"][role] = round(max(
                b - a for a, b in zip(completions, completions[1:])) * 1000, 3)
        (self.root / f"{label}-measurement.json").write_text(json.dumps(result, indent=2, default=str))
        try:
            result["validation"] = self.validate(table, n, models, extra_models)
            with self.connect() as c:
                result["definition_before"] = definition_before
                result["definition_after"] = query(c, f"SHOW CREATE TABLE {table}")[0][1]
                if "error" in ddl_result:
                    assert canonical_definition(result["definition_after"]) == canonical_definition(definition_before), "failed DDL changed table definition"
                if "extra" in [row[0] for row in query(c, f"SHOW COLUMNS FROM {table}")]:
                    assert query(c, f"SELECT COUNT(*) FROM {table} WHERE extra IS NULL OR extra<>7")[0][0] == 0
            actual_error = ddl_result.get("error", [None])[0]
            assert actual_error == expected_error, f"DDL error {ddl_result.get('error')}; expected {expected_error}"
            assert not other_result.get("error"), other_result
            assert not errors, f"workload errors: {errors[:5]}"
            result["passed"] = True
        except Exception as exc:
            result["passed"] = False
            result["failure"] = str(exc)
        self.results.append(result)
        with (self.root / f"{label}-raw.json").open("w") as f:
            json.dump({"samples": samples.finish() if bounded else samples,
                       "observations": observations.finish() if bounded else observations}, f, default=str)
        self.save()
        print(json.dumps(result, default=str), flush=True)
        return result

    def save(self):
        (self.root / "results.json").write_text(json.dumps(self.results, indent=2, default=str))

    def run(self):
        self.start()
        (self.root / "run-config.json").write_text(json.dumps(vars(self.args), indent=2))
        cases = [
            ("btree_batch", "ALTER TABLE {t} ADD INDEX vi(v,amount),ADD UNIQUE INDEX ti(txt,id),ADD INDEX ai((amount+1)),LOCK=NONE", {}),
            ("primary_batch", "ALTER TABLE {t} ADD PRIMARY KEY(id),ADD INDEX vi(v),LOCK=NONE", {"no_pk": True}),
            ("copy_compound", "ALTER TABLE {t} MODIFY v BIGINT,MODIFY txt VARCHAR(160),ADD extra INT DEFAULT 7,DROP obsolete,ADD INDEX vi(v,amount),LOCK=NONE", {}),
            ("drop_column", "ALTER TABLE {t} DROP COLUMN obsolete,LOCK=NONE", {}),
            ("not_null", "ALTER TABLE {t} MODIFY nullable INT NOT NULL,LOCK=NONE", {}),
            ("check_batch", "ALTER TABLE {t} ADD CONSTRAINT positive CHECK(v>=0),ADD CONSTRAINT amount_ok CHECK(amount>=0),LOCK=NONE", {}),
            ("copy_special", "ALTER TABLE {t} MODIFY v BIGINT,MODIFY body LONGTEXT,LOCK=NONE", {"special": True, "n": min(self.args.rows, 12000)}),
            ("mixed_special_indexes", "ALTER TABLE {t} ADD INDEX vi(v),ADD FULLTEXT ft(body),ADD SPATIAL sp(g),ADD INDEX ann(vec) USING HNSW,LOCK=NONE", {"n": min(self.args.rows, 8000)}),
            ("mixed_special_ivf", "ALTER TABLE {t} ADD INDEX vi(v),ADD FULLTEXT ft(body),ADD SPATIAL sp(g),ADD INDEX ann(vec) USING IVF,LOCK=NONE", {"n": min(self.args.rows, 8000)}),
            ("partition_mixed_special_indexes", "ALTER TABLE {t} ADD INDEX vi(v),ADD FULLTEXT ft(body),ADD SPATIAL sp(g),ADD INDEX ann(vec) USING HNSW,LOCK=NONE", {"partition": True, "n": min(self.args.rows, 8000)}),
            ("ivf_index", "CREATE INDEX ann ON {t}(vec) USING IVF LOCK=NONE", {"n": min(self.args.rows, 8000)}),
            ("hnsw_index", "CREATE INDEX ann ON {t}(vec) USING HNSW LOCK=NONE", {"n": min(self.args.rows, 8000)}),
            ("mixed_scalar_indexes", "ALTER TABLE {t} ADD INDEX vi(v),ADD FULLTEXT ft(body),ADD SPATIAL sp(g),LOCK=NONE", {"n": min(self.args.rows, 8000)}),
            ("partition_rebuild", "ALTER TABLE {t} REBUILD PARTITION ALL,LOCK=NONE", {"partition": True}),
            ("partition_rehash", "ALTER TABLE {t} PARTITION BY HASH(id) PARTITIONS 6,LOCK=NONE", {"partition": True}),
            ("partition_coalesce", "ALTER TABLE {t} COALESCE PARTITION 1,LOCK=NONE", {"partition": True}),
            ("remove_partition", "ALTER TABLE {t} REMOVE PARTITIONING,LOCK=NONE", {"partition": True}),
            ("optimize", "OPTIMIZE TABLE {t}", {}),
            ("duplicate_failure", "ALTER TABLE {t} ADD UNIQUE INDEX bad(v),LOCK=NONE", {"expected_error": 1062}),
            ("cancel_copy", "ALTER TABLE {t} MODIFY v BIGINT,LOCK=NONE", {"cancel": True, "expected_error": 1317}),
            ("long_reader_index", "ALTER TABLE {t} ADD INDEX vi(v),LOCK=NONE", {"blocker": "read"}),
            ("long_reader_copy", "ALTER TABLE {t} MODIFY v BIGINT,LOCK=NONE", {"blocker": "read"}),
            ("long_writer_index", "ALTER TABLE {t} ADD INDEX vi(v),LOCK=NONE", {"blocker": "write"}),
            ("long_reader_partition", "ALTER TABLE {t} REBUILD PARTITION ALL,LOCK=NONE", {"partition": True, "blocker": "read"}),
            ("shared_control", "ALTER TABLE {t} MODIFY v BIGINT,LOCK=SHARED", {}),
            ("exclusive_control", "ALTER TABLE {t} MODIFY v BIGINT,LOCK=EXCLUSIVE", {}),
            ("concurrent_ddl", "ALTER TABLE {t} MODIFY v BIGINT,LOCK=NONE", {"concurrent_ddl": "ALTER TABLE {t} ADD INDEX vi(v),LOCK=NONE"}),
            ("drop_indexed_column", "ALTER TABLE {t} DROP COLUMN obsolete,LOCK=NONE", {"pre_sql": ["ALTER TABLE {t} ADD INDEX oi(obsolete,v,amount),LOCK=NONE"]}),
            ("foreign_key", "ALTER TABLE {t} ADD CONSTRAINT fk FOREIGN KEY(nullable) REFERENCES parent(id),LOCK=NONE", {"pre_sql": ["CREATE TABLE IF NOT EXISTS parent(id INT PRIMARY KEY)", "INSERT IGNORE INTO parent VALUES(1)"]}),
            ("partition_special", "ALTER TABLE {t} REBUILD PARTITION ALL,LOCK=NONE", {"partition": True, "special": True, "n": min(self.args.rows, 12000)}),
            ("primary_replace", "ALTER TABLE {t} DROP PRIMARY KEY,ADD PRIMARY KEY(id,v),LOCK=NONE", {}),
            ("charset_copy", "ALTER TABLE {t} CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_bin,LOCK=NONE", {}),
        ]
        selected = set(self.args.cases.split(",")) if self.args.cases else None
        if selected:
            assert selected <= {label for label, _, _ in cases}, "unknown case name"
        completed = {r["label"] for r in self.results}
        for repeat in range(self.args.repeat):
            for label, sql, options in cases:
                unique = label if self.args.repeat == 1 else f"{label}_r{repeat + 1}"
                if (selected is None or label in selected) and unique not in completed:
                    self.scenario(unique, sql, **options)
        with self.connect() as c:
            definitions = {t: query(c, f"SHOW CREATE TABLE {t}")[0][1] for t in self.fingerprints}
        self.stop()
        self.start()
        recovery = {t: self.fingerprint(t) == h for t, h in self.fingerprints.items()}
        with self.connect() as c:
            recovered_definitions = {t: query(c, f"SHOW CREATE TABLE {t}")[0][1] for t in definitions}
            schema_recovery = {t: canonical_definition(recovered_definitions[t]) == canonical_definition(definition)
                               for t, definition in definitions.items()}
        (self.root / "schema-recovery-details.json").write_text(json.dumps({
            t: {"before": definitions[t], "after": recovered_definitions[t]} for t in definitions
        }, indent=2))
        (self.root / "recovery.json").write_text(json.dumps(recovery, indent=2))
        (self.root / "schema-recovery.json").write_text(json.dumps(schema_recovery, indent=2))
        assert all(recovery.values()), recovery
        assert all(schema_recovery.values()), schema_recovery
        print("RECOVERY " + json.dumps(recovery), flush=True)
        assert all(r["passed"] for r in self.results), "scenario failures; inspect results.json"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", default="target/release/mydb")
    parser.add_argument("--output", default="/tmp/mydb/online-ddl-audit")
    parser.add_argument("--rows", type=int, default=40000)
    parser.add_argument("--writers", type=int, default=8)
    parser.add_argument("--readers", type=int, default=4)
    parser.add_argument("--pause", type=float, default=.003)
    parser.add_argument("--cases", default="")
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--repeat", type=int, default=1)
    parser.add_argument("--lock-timeout", type=int, default=15)
    parser.add_argument("--undo-retention-ms", type=int)
    parser.add_argument("--prepared-readers", action="store_true")
    parser.add_argument("--payload-bytes", type=int, default=128)
    parser.add_argument("--data-dir")
    args = parser.parse_args()
    assert args.rows > args.writers + 10
    assert args.writers >= 0 and args.readers >= 0 and args.writers + args.readers > 0
    assert args.repeat > 0 and args.lock_timeout > 0 and args.pause >= 0
    assert args.payload_bytes >= 0
    assert str(Path(args.output).resolve()).startswith("/tmp/mydb/") or str(Path(args.output).resolve()).startswith("/private/tmp/mydb/")
    audit = Audit(args)
    try:
        audit.run()
    finally:
        audit.stop()


if __name__ == "__main__":
    main()
