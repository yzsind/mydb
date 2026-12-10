#!/usr/bin/env python3
"""Rehearse selected complete public examples on fresh local wodenbase instances."""

import argparse
import json
import os
import re
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def blocks(path):
    return re.findall(
        r"^```sql\n(.*?)^```", (ROOT / path).read_text(), re.MULTILINE | re.DOTALL
    )


def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def check_literal_function_examples(connection):
    """Compare literal SQL examples with the results printed in their pages."""
    categories = {
        "conversion-charset": "convert_using",
        "numeric-bit": "pi",
        "encryption-compression": (
            "aes_decrypt aes_encrypt compress md5 sha2 to_base64 uncompress "
            "uncompressed_length"
        ),
        "json": "json_quote json_search json_unquote",
        "spatial": (
            "st_asgeojson st_latfromgeohash st_longfromgeohash st_pointfromgeohash"
        ),
        "string": (
            "bit_length character_length concat find_in_set insert instr lcase "
            "left length locate lower lpad ltrim mid octet_length ord position "
            "quote regexp_instr regexp_like regexp_replace regexp_substr repeat "
            "replace reverse right rpad rtrim soundex substr substring trim ucase upper"
        ),
    }
    checked = 0
    for category, names in categories.items():
        for name in names.split():
            path = ROOT / "docs/function" / category / f"{name}.md"
            example = path.read_text().split("## Examples\n", 1)[1].split("\n## ", 1)[0]
            sql = re.search(r"```sql\n(.*?)\n```", example, re.DOTALL)[1]
            result = re.search(
                r"Result:\s*(?:```text\n(.*?)\n```|([^\n]+))", example, re.DOTALL
            )
            assert result is not None, f"{path}: missing example result"
            expected = result[1] if result[1] is not None else result[2]
            with connection.cursor() as cursor:
                # These literal examples contain no semicolons inside SQL strings.
                for statement in sql.split(";"):
                    if statement.strip():
                        cursor.execute(statement)
                        rows = cursor.fetchall() if cursor.description else ()
            actual = "\n".join(
                "\t".join(v.decode("utf-8") if isinstance(v, bytes) else str(v) for v in row)
                for row in rows
            )
            assert actual == expected, f"{path}: expected {expected!r}, got {actual!r}"
            checked += 1
    return checked


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--binary", type=Path, default=ROOT / "target/debug/wodenbase")
    p.add_argument("--output", type=Path)
    args = p.parse_args()
    import pymysql
    from jsonschema import Draft202012Validator
    from jsonschema.exceptions import ValidationError

    Path("/tmp/mydb").mkdir(exist_ok=True)
    out = args.output or Path(
        tempfile.mkdtemp(prefix="docs-examples-", dir="/tmp/mydb")
    )
    out.mkdir(parents=True, exist_ok=True)
    processes = []
    logs = []
    conns = []
    checks = []
    secret = "docs-rehearsal-only-password"
    sql_port, replica_port, rest_port, repl_a, repl_b = [port() for _ in range(5)]

    def start(name, sqlport, **extra):
        env = os.environ.copy()
        for key in list(env):
            if key.startswith("WB_"):
                del env[key]
        env.update(
            WB_MEMORY_TARGET="512M",
            WB_ROOT_PASSWORD=secret,
            WB_REPL_AUTH_TOKEN="docs-local-replication-token",
            **extra,
        )
        log = (out / (name + ".log")).open("w")
        logs.append(log)
        proc = subprocess.Popen(
            [
                str(args.binary.resolve()),
                "--data-dir",
                str(out / name),
                "--port",
                str(sqlport),
            ],
            env=env,
            stdout=log,
            stderr=subprocess.STDOUT,
        )
        processes.append(proc)
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                raise RuntimeError(f"{name} exited: {out / (name + '.log')}")
            try:
                c = pymysql.connect(
                    host="127.0.0.1",
                    port=sqlport,
                    user="root",
                    password=secret,
                    ssl={"check_hostname": False},
                    autocommit=True,
                )
                conns.append(c)
                return c
            except (pymysql.Error, OSError):
                time.sleep(0.2)
        raise TimeoutError(f"{name} startup")

    def query(c, sql):
        with c.cursor() as cur:
            cur.execute(sql)
            return cur.fetchall()

    def script(c, sql):
        # Selected scripts have no delimiter directives or semicolons in literals.
        sql = re.sub(r"--[^\n]*", "", sql)
        for statement in sql.split(";"):
            statement = re.sub(
                r"^\s*--[^\n]*", "", statement, flags=re.MULTILINE
            ).strip()
            if statement:
                query(c, statement)

    def wait(fn):
        deadline = time.monotonic() + 40
        while time.monotonic() < deadline:
            if fn():
                return
            time.sleep(0.1)
        raise TimeoutError("Progress predicate was not reached")

    try:
        c = start(
            "a",
            sql_port,
            WB_ROLE="master",
            WB_REPL_PORT=str(repl_a),
            WB_REST_ENABLED="ON",
            WB_REST_TLS_MODE="disabled",
            WB_REST_PORT=str(rest_port),
        )
        assert "default 0.0.0.0" in subprocess.check_output(
            [str(args.binary.resolve()), "--help"], text=True
        )
        checks.append("startup-default-host")
        count = check_literal_function_examples(c)
        checks.append(f"literal-function-examples:{count}")
        for _ in range(2):
            script(c, blocks("docs/statement/examples.md")[0])
            script(c, blocks("docs/statement/ddl/alter-table.md")[0])
        checks.append("shared-setup-alter-reset-twice")
        script(c, blocks("docs/statement/examples.md")[0])
        for sql in blocks("docs/statement/query/select.md"):
            script(c, sql)
        assert query(
            c, "SELECT id FROM statement_examples.events "
            "TABLESAMPLE BERNOULLI (100 ROWS) REPEATABLE (42) ORDER BY id"
        ) == ((1,), (2,))
        script(c, blocks("docs/statement/dml/insert.md")[-1])
        assert query(
            c, "SELECT id,name,email FROM statement_examples.customer ORDER BY id"
        ) == (
            (1, "Ada Lovelace", "ada@example.invalid"),
            (2, "Lin", "lin@example.invalid"),
            (3, "Mira", "mira@example.invalid"),
        )
        assert query(
            c, "SELECT id,customer_id,total FROM statement_examples.archive_order"
        ) == ((1, 1, 120),)
        assert query(c, "SELECT value FROM statement_examples.counter") == ((1,),)
        checks.append("shared-select-sampling-insert-and-conflict-update-examples")
        subprocess.run(
            [sys.executable, str(ROOT / "examples/graph-rag/retrieve.py"),
             "--port", str(sql_port)],
            env=dict(os.environ, MYSQL_USER="root", MYSQL_PASSWORD=secret),
            check=True,
        )
        checks.append("graph-rag-prepared-sql-gql-read-only-snapshot")
        script(c, blocks("docs/partial-indexes.md")[0])
        assert query(
            c, "SELECT id FROM test.partial_users WHERE active=1 ORDER BY id"
        ) == ((1,),)
        try:
            query(c, "UPDATE test.partial_users SET active=1 WHERE id=2")
        except pymysql.Error as error:
            assert error.args[0] == 1062, error
        else:
            raise AssertionError("partial uniqueness did not reject new member")
        assert query(
            c, "SELECT active FROM test.partial_users WHERE id=2"
        ) == ((0,),)
        script(c, blocks("docs/partial-indexes.md")[1])
        checks.append("partial-index-membership-uniqueness-and-atomic-error")
        script(c, blocks("docs/time-travel.md")[0])
        assert query(
            c, "EXECUTE history_read USING @history_time"
        ) == ((10,),)
        assert query(c, "SELECT value FROM test.history_demo") == ((20,),)
        for sql in blocks("docs/time-travel.md")[1:]:
            script(c, sql)
        assert query(
            c,
            "EXECUTE history_compare USING @history_time",
        ) == ((1, 10, 20),)
        checks.append("time-travel-retention-history-current-join-and-diagnostics")
        script(c, blocks("docs/zone-maps.md")[0])
        assert query(
            c, "SELECT id,amount FROM test.zone_map_demo WHERE region=2 ORDER BY id"
        ) == ((2, 20), (3, 30))
        # Observe the example's read-your-writes result before its ROLLBACK.
        with c.cursor() as cur:
            statements = blocks("docs/zone-maps.md")[1].strip().split(";")
            for statement in statements:
                if statement.strip():
                    cur.execute(statement)
                    if statement.lstrip().startswith("SELECT"):
                        assert cur.fetchall() == ((1,), (2,), (3,))
        assert query(
            c, "SELECT id FROM test.zone_map_demo WHERE region=2 ORDER BY id"
        ) == ((2,), (3,))
        script(c, blocks("docs/zone-maps.md")[2])
        checks.append("zone-map-results-own-writes-rollback-and-diagnostics")
        script(c, blocks("docs/statement/dml/update.md")[-1])
        assert query(c, "SELECT id,total FROM test.dml_accounts ORDER BY id") == (
            (1, 15), (2, 0)
        )
        with c.cursor() as cur:
            selects = []
            for statement in blocks("docs/statement/dml/delete.md")[-1].split(";"):
                if statement.strip():
                    cur.execute(statement)
                    if statement.lstrip().startswith("SELECT"):
                        selects.append(cur.fetchall())
            assert selects == [((1,),), ((3,),), ()], selects
        for table, expected in [
            ("dml_left", ((1,), (2,))),
            ("dml_middle", ((2,), (3,))),
            ("dml_right", ((2,), (3,), (4,))),
        ]:
            assert query(c, f"SELECT id FROM test.{table} ORDER BY id") == expected
        checks.append("derived-update-outer-delete-null-padding-and-rollback")
        default_modes = set(query(c, "SELECT @@GLOBAL.sql_mode")[0][0].split(","))
        assert default_modes == {
            "ONLY_FULL_GROUP_BY", "STRICT_TRANS_TABLES", "NO_ZERO_IN_DATE",
            "NO_ZERO_DATE", "ERROR_FOR_DIVISION_BY_ZERO", "NO_ENGINE_SUBSTITUTION",
        }, default_modes
        query(c, "SET NAMES utf8mb4 COLLATE utf8mb4_0900_ai_ci")
        expression_values = query(
            c, "SELECT IF(1,128,1.5),GREATEST('a','A'),LEAST('b','B'),"
            "CONVERT(X'61' USING utf8mb4) COLLATE utf8mb4_bin,"
            "CAST(FROM_DAYS(1) AS CHAR)"
        )
        assert str(expression_values[0][0]) == "128.0", expression_values
        assert expression_values[0][1:] == ("A", "b", "a", "0000-00-00"), expression_values
        try:
            query(c, "SELECT X'61' COLLATE utf8mb4_bin")
        except pymysql.Error as error:
            assert error.args[0] == 1253, error
        else:
            raise AssertionError("binary COLLATE bypassed charset validation")
        query(c, "CREATE TABLE test.doc_text_width("
              "u TEXT(100) CHARACTER SET utf8mb4,l TEXT(100) CHARACTER SET latin1)")
        assert query(
            c, "SELECT COLUMN_NAME,DATA_TYPE FROM information_schema.columns "
            "WHERE TABLE_SCHEMA='test' AND TABLE_NAME='doc_text_width' "
            "ORDER BY ORDINAL_POSITION"
        ) == (("u", "text"), ("l", "tinytext"))
        checks.append("sql-mode-decimal-scale-collation-calendar-and-text-width")
        for sql in blocks("docs/json-table.md")[1:]:
            if sql.lstrip().startswith("JSON_TABLE"):
                continue
            script(c, sql)
        assert query(
            c,
            "SELECT v FROM JSON_TABLE('[1,2]', '$[*]' COLUMNS(v INT PATH '$')) AS j ORDER BY v",
        ) == ((1,), (2,))
        assert query(
            c,
            "SELECT COUNT(*) FROM JSON_TABLE('[]', '$[*]' COLUMNS(v INT PATH '$')) AS j",
        ) == ((0,),)
        assert query(
            c, "SELECT v FROM JSON_TABLE('[null]', '$[*]' COLUMNS(v INT PATH '$')) AS j"
        ) == ((None,),)
        checks.append("json-table-examples")
        for sql in blocks("docs/operations-troubleshooting.md"):
            script(c, sql)
        checks.append("diagnostic-columns")
        query(
            c,
            "CREATE TABLE test.doc_vectors(id INT PRIMARY KEY, emb VECTOR(3) NOT NULL)",
        )
        query(
            c,
            "INSERT INTO test.doc_vectors VALUES(1,STRING_TO_VECTOR('[1,0,0]')),(2,STRING_TO_VECTOR('[0,1,0]'))",
        )
        query(
            c,
            "CREATE INDEX doc_hnsw ON test.doc_vectors(emb) USING HNSW WITH(metric=cosine)",
        )
        inputs = out / "queries.jsonl"
        inputs.write_text(
            json.dumps({"id": 0, "vector": [1, 0, 0], "neighbors": [1]}) + "\n"
        )
        subprocess.run(
            [
                sys.executable,
                str(ROOT / "scripts/vector_query_bench.py"),
                "--engine",
                "wodenbase",
                "--port",
                str(sql_port),
                "--user",
                "root",
                "--database",
                "test",
                "--table",
                "doc_vectors",
                "--queries",
                str(inputs),
                "--output",
                str(out / "vector-results.json"),
                "--k",
                "1",
                "--clients",
                "2",
                "--duration",
                "1",
                "--rounds",
                "1",
            ],
            env=dict(os.environ, VECTOR_BENCH_PASSWORD=secret),
            check=True,
        )
        assert json.loads((out / "vector-results.json").read_text())["recall_at_k"] == 1
        checks.append("public-vector-query-replay")
        script(c, blocks("docs/security-deployment.md")[0])
        with pymysql.connect(
            host="127.0.0.1",
            port=sql_port,
            user="app_reader",
            password="replace-with-a-unique-password",
            ssl={"check_hostname": False},
            autocommit=True,
        ) as app:
            query(c, "CREATE TABLE test.priv_check(id INT)")
            query(app, "SELECT * FROM test.priv_check")
            try:
                query(app, "INSERT INTO test.priv_check VALUES(1)")
            except pymysql.Error:
                pass
            else:
                raise AssertionError("reader wrote data")
        checks.append("least-privilege")
        query(c, "CREATE TABLE test.retained(id INT PRIMARY KEY)")
        query(c, "INSERT INTO test.retained VALUES(7)")
        query(c, "DROP TABLE test.retained")
        name = query(
            c,
            "SELECT RECYCLE_NAME FROM information_schema.WB_RECYCLEBIN WHERE ORIGIN_SCHEMA='test' AND ORIGIN_TABLE='retained'",
        )[0][0]
        query(c, f"RESTORE TABLE `{name}` TO test.restored")
        assert query(c, "SELECT * FROM test.restored") == ((7,),)
        query(c, "DROP TABLE test.restored")
        name = query(
            c,
            "SELECT RECYCLE_NAME FROM information_schema.WB_RECYCLEBIN WHERE ORIGIN_TABLE='restored'",
        )[0][0]
        query(c, f"PURGE RECYCLEBIN `{name}`")
        checks.append("recycle-show-restore-purge")
        keyrow = query(c, "CREATE API KEY 'docs-smoke'")
        key = next(
            v
            for row in keyrow
            for v in row
            if isinstance(v, str) and v.startswith("wb_ak_")
        )
        spec = json.loads((ROOT / "docs/rest-openapi.json").read_text())

        def validate(name, value):
            Draft202012Validator(
                {
                    "$ref": "#/components/schemas/" + name,
                    "components": spec["components"],
                }
            ).validate(value)

        def http(path, body=None, accept="application/json", method=None):
            r = urllib.request.Request(
                f"http://127.0.0.1:{rest_port}" + path,
                data=None if body is None else json.dumps(body).encode(),
                headers={
                    "Authorization": "Bearer " + key,
                    "Content-Type": "application/json",
                    "Accept": accept,
                },
                method=method,
            )
            try:
                with urllib.request.urlopen(r, timeout=30) as res:
                    return res.status, res.read()
            except urllib.error.HTTPError as e:
                return e.code, e.read()

        for request in [
            {"sql": "SELECT 1 AS n, CAST(1.25 AS DECIMAL(4,2)) AS d"},
            {
                "sql": None,
                "statements": [
                    {
                        "sql": "SELECT ?",
                        "params": [{"type": "uint64", "value": "18446744073709551615"}],
                    }
                ],
                "params": [],
            },
        ]:
            validate("SqlRequest", request)
            status, data = http("/api/v1/sql", request)
            assert status == 200, (status, data)
            validate("SqlResponse", json.loads(data))
        for request in [
            {"statements": [{"sql": "SELECT 1"}], "params": [2]},
            {"sql": "SELECT ?", "params": [9007199254740992]},
        ]:
            try:
                validate("SqlRequest", request)
            except ValidationError as error:
                assert error.message
            else:
                raise AssertionError("schema accepted invalid request")
            status, data = http("/api/v1/sql", request)
            assert status >= 400, (status, data)
        for request in [
            {"sql": "SELECT 1"},
            {"sql": "CREATE TABLE test.rest_ok(id INT)"},
        ]:
            status, data = http("/api/v1/sql", request, "application/x-ndjson")
            events = [json.loads(l) for l in data.splitlines()]
            assert status == 200
            for event in events:
                validate("StreamEvent", event)
            assert events[-1]["type"] == "complete"
        status, data = http("/api/v1/sessions", {})
        assert status == 201
        session = json.loads(data)
        validate("Session", session)
        for path in ["/api/v1/sessions/" + session["id"], "/api/v1/status"]:
            status, data = http(path)
            assert status == 200
            validate("Session" if "/sessions/" in path else "Status", json.loads(data))
        http("/api/v1/sessions/" + session["id"], method="DELETE")
        checks.append("openapi-live-json-ndjson-requests-session-status")
        d = start("persist", port(), WB_MAX_CONNECTIONS="321")
        assert int(query(d, "SELECT @@GLOBAL.max_connections")[0][0]) == 321
        query(d, "SET PERSIST max_connections=123")
        d.close()
        processes[-1].terminate()
        processes[-1].wait(timeout=20)
        d = start("persist", port(), WB_MAX_CONNECTIONS="321")
        assert int(query(d, "SELECT @@GLOBAL.max_connections")[0][0]) == 123
        query(d, "RESET PERSIST max_connections")
        d.close()
        processes[-1].terminate()
        processes[-1].wait(timeout=20)
        d = start("persist", port(), WB_MAX_CONNECTIONS="321")
        assert int(query(d, "SELECT @@GLOBAL.max_connections")[0][0]) == 321
        checks.append("persisted-global-overrides-environment-until-reset")
        query(c, "CREATE TABLE test.repl_check(id INT PRIMARY KEY,value INT)")
        query(c, "INSERT INTO test.repl_check VALUES(1,10)")
        b = start(
            "b",
            replica_port,
            WB_ROLE="replica",
            WB_REPL_PORT=str(repl_b),
            WB_REPL_MASTER_HOST="127.0.0.1",
            WB_REPL_MASTER_PORT=str(repl_a),
        )
        query(c, "INSERT INTO test.repl_check VALUES(2,20)")

        def status(conn, sql):
            with conn.cursor(pymysql.cursors.DictCursor) as cur:
                cur.execute(sql)
                return cur.fetchone()

        target = int(status(c, "SHOW WB MASTER STATUS")["Durable_LSN"])
        wait(
            lambda: (
                int(status(b, "SHOW WB REPLICA STATUS")["Durable_Applied_LSN"])
                >= target
            )
        )
        assert query(b, "SELECT * FROM test.repl_check ORDER BY id") == (
            (1, 10),
            (2, 20),
        )
        fence = status(c, "STOP MASTER WRITES WAIT 30")
        query(
            b,
            f"PROMOTE TO MASTER AT LSN {fence['Fence_LSN']} FENCE_TOKEN='{fence['Fence_Token']}' WAIT 30",
        )
        query(c, f"DEMOTE TO REPLICA WITH MASTER='127.0.0.1:{repl_b}'")
        query(b, "INSERT INTO test.repl_check VALUES(3,30)")
        target = int(status(b, "SHOW WB MASTER STATUS")["Durable_LSN"])
        wait(
            lambda: (
                int(status(c, "SHOW WB REPLICA STATUS")["Durable_Applied_LSN"])
                >= target
            )
        )
        assert query(c, "SELECT COUNT(*) FROM test.repl_check") == ((3,),)
        checks.append("native-seed-watermark-promotion-old-master-rejoin")
        print(json.dumps({"checks": checks, "output": str(out)}, indent=2))
    finally:
        (out / "checks.json").write_text(json.dumps(checks, indent=2) + "\n")
        for c in conns:
            if c.open:
                c.close()
        for proc in reversed(processes):
            if proc.poll() is None:
                proc.send_signal(signal.SIGTERM)
                try:
                    proc.wait(timeout=20)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
        for log in logs:
            log.close()


if __name__ == "__main__":
    main()
