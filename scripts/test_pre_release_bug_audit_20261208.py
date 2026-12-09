#!/usr/bin/env python3
"""Live text/binary/REST regressions for the 2026-12-08 bug audit.

Build wodenbase, then set WB_BIN to its path. Requires pymysql and
mysql-connector-python. Uses isolated local ports and /tmp/mydb only.
"""
import json
from decimal import Decimal
import os
import time
import urllib.request

import mysql.connector
import pymysql
import test_pre_release_audit_202612_protocol as harness

harness.BASE_TMP = "/tmp/mydb/pre-release-fixes/protocol"
os.makedirs(harness.BASE_TMP, exist_ok=True)


def q(connection, sql):
    with connection.cursor() as cursor:
        cursor.execute(sql)
        return cursor.fetchall() if cursor.description else cursor.rowcount


def binary(server):
    return mysql.connector.connect(host="127.0.0.1", port=server.port,
                                   user="root", password="root", database="test",
                                   use_pure=False, autocommit=True)


def check(server):
    c = server.connect()
    b = binary(server)
    try:
        q(c, "CREATE TEMPORARY TABLE tt(id INT PRIMARY KEY,v INT)")
        c._read_timeout = 3
        for sql in ["INSERT INTO tt VALUES(1,10)", "UPDATE tt SET v=v+1",
                    "REPLACE INTO tt VALUES(1,20)"]:
            q(c, sql)
        assert q(c, "SELECT v FROM tt") == ((20,),)
        q(c, "DELETE FROM tt")
        assert q(c, "SELECT COUNT(*) FROM tt") == ((0,),)
        setup = b.cursor()
        setup.execute("CREATE TEMPORARY TABLE bt(id INT PRIMARY KEY)")
        setup.close()
        cur = b.cursor(prepared=True)
        cur.execute("INSERT INTO bt VALUES(?)", (7,))
        cur.close()
        assert q(b, "SELECT * FROM bt") == [(7,)]
        print("PASS default admission: text and binary temporary DML", flush=True)

        q(c, "SET GLOBAL wb_undo_retention_ms=600000")
        q(c, "CREATE TABLE historical(id INT PRIMARY KEY,v INT)")
        q(c, "INSERT INTO historical VALUES(1,100),(2,200)")
        timestamp = str(q(c, "SELECT NOW(6)")[0][0])
        time.sleep(.02)
        q(c, "UPDATE historical SET v=999")
        cur = b.cursor(prepared=True)
        for _ in range(2):
            cur.execute("SELECT v FROM historical FOR SYSTEM_TIME AS OF ? WHERE id=1", (timestamp,))
            assert cur.fetchall() == [(100,)]
        cur.close()
        for _ in range(2):
            assert q(c, f"SELECT (SELECT v FROM historical FOR SYSTEM_TIME AS OF '{timestamp}' WHERE id=1)") == ((100,),)
        print("PASS historical text/subquery and binary reads", flush=True)

        for sql, tag in [("SELECT GET_LOCK('audit1208',0)", 8),
                         ("SELECT RELEASE_LOCK('audit1208')", 8),
                         ("SELECT IS_FREE_LOCK('audit1208')", 8),
                         ("SELECT IS_USED_LOCK('audit1208')", 8),
                         ("SELECT RELEASE_ALL_LOCKS()", 8),
                         ("SELECT GTID_SUBSET('','')", 8),
                         ("SELECT ABS('-3')", 5)]:
            for prepared in [False, True]:
                cur = b.cursor(prepared=prepared)
                cur.execute(sql)
                cur.fetchall()
                assert cur.description[0][1] == tag, (sql, prepared, cur.description)
                cur.close()
        print("PASS numeric wire metadata in both protocols", flush=True)

        cur = b.cursor(prepared=True)
        for value, expected in [(2024.5, 2024), (2025.5, 2026),
                                (Decimal("2024.5"), 2025), (69.5, 1970),
                                ("2024.5", 2024), (None, None)]:
            cur.execute("SELECT CAST(? AS YEAR)", (value,))
            assert cur.fetchall() == [(expected,)], (value, expected)
        cur.close()
        print("PASS YEAR decimal/float rounding, string conversion and NULL", flush=True)

        q(c, "CREATE TABLE dst(id INT,v INT)")
        q(c, "CREATE TABLE src(id INT,v INT)")
        for prepared in [False, True]:
            cur = b.cursor(prepared=prepared)
            cur.execute("INSERT INTO dst SELECT * FROM src RETURNING id,v")
            assert len(cur.description) == 2
            assert cur.fetchall() == []
            cur.close()
        print("PASS empty INSERT SELECT RETURNING metadata", flush=True)

        before = q(c, "SELECT COUNT(*) FROM information_schema.innodb_trx")
        for i in range(3):
            q(c, f"XA START 'x{i}'")
            q(c, f"XA END 'x{i}'")
            assert q(c, "SELECT (SELECT 1)") == ((1,),)
            assert q(c, "SELECT 1 GROUP BY 1") == ((1,),)
            q(c, f"XA COMMIT 'x{i}' ONE PHASE")
        assert q(c, "SELECT COUNT(*) FROM information_schema.innodb_trx") == before
        print("PASS XA IDLE reads release statement state without orphans", flush=True)

        q(c, "CREATE TABLE outer_t(id INT PRIMARY KEY)")
        q(c, "CREATE TABLE inner_t(id INT,KEY(id))")
        q(c, "INSERT INTO outer_t VALUES(1),(2),(3)")
        q(c, "INSERT INTO inner_t VALUES(1),(1),(2)")
        cur = b.cursor(prepared=True)
        for threshold, expected in [(0, [(1,), (2,)]), (1, [(1,)]), (2, []), (None, []), (0, [(1,), (2,)])]:
            cur.execute("SELECT o.id FROM outer_t o WHERE (SELECT COUNT(*) FROM inner_t i WHERE i.id=o.id)>? ORDER BY o.id", (threshold,))
            assert cur.fetchall() == expected
        cur.close()
        print("PASS count threshold rebinding across one binary handle", flush=True)
    finally:
        c.close()
        b.close()


def rest(server, port):
    c = pymysql.connect(host="127.0.0.1", port=server.port, user="root",
                        password="root", database="test", autocommit=True,
                        ssl={"check_hostname": False})
    try:
        key = q(c, "CREATE API KEY 'audit1208'")[0][-1]
    finally:
        c.close()
    base = f"http://127.0.0.1:{port}/api/v1"

    def request(path, payload=None, method="POST"):
        data = json.dumps(payload).encode() if payload is not None else None
        req = urllib.request.Request(base + path, data=data, method=method,
                                     headers={"Authorization": "Bearer " + key,
                                              "Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=5) as response:
            body = response.read()
            return json.loads(body) if body else {}

    created = request("/sessions", {"database": "test"})
    session = created.get("session_id") or created["id"]
    try:
        for sql in ["CREATE TEMPORARY TABLE rt(id INT PRIMARY KEY)",
                    "INSERT INTO rt VALUES(1)", "UPDATE rt SET id=2",
                    "DELETE FROM rt"]:
            result = request(f"/sessions/{session}/sql", {"sql": sql, "timeout_ms": 2000})
            assert not result.get("error"), result
        print("PASS REST persistent session temporary DML", flush=True)
    finally:
        request(f"/sessions/{session}", method="DELETE")


if __name__ == "__main__":
    for cache in ["1", "0"]:
        port = harness.find_free_port()
        server = harness.WbInstance("audit1208-cache" + cache,
            env_extra={"WB_PLAN_CACHE": cache}, extra_args=["--rest-enabled=true",
            "--rest-host=127.0.0.1", f"--rest-port={port}", "--rest-tls-mode=disabled"])
        try:
            server.start()
            print("Checking WB_PLAN_CACHE=" + cache, flush=True)
            check(server)
            rest(server, port)
        finally:
            server.stop()
