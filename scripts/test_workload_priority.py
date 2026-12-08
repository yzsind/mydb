#!/usr/bin/env python3
"""Real-client cancellation, timeout and cursor admission regression.

Uses only the requested binary and new local data under --output. Requires the
PyMySQL, mysql-connector-python and cryptography pins in requirements.txt.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import socket
import ssl
import subprocess
import threading
import time

import mysql.connector
import pymysql

from bench_workload_priority import Server, connect, free_port, statement


def rejected_startup_options(binary, root):
    cases = [{"MYDB_WORKLOAD_HIGH_COST_LIMIT": value} for value in ("NaN", "inf", "-1")]
    cases += [{"MYDB_WORKLOAD_HIGH_COST_LIMIT": "10000"},
              {"MYDB_WORKLOAD_HIGH_COST_LIMIT": "10001", "MYDB_WORKLOAD_PRIORITY_ENABLED": "off"}]
    results = []
    for index, options in enumerate(cases):
        env = {key: value for key, value in os.environ.items() if not key.startswith("MYDB_")}
        env.update(options)
        result = subprocess.run([str(binary), "--host", "127.0.0.1", "--port", str(free_port()),
                                 "--data-dir", str(root / f"invalid-config-{index}")],
                                env=env, capture_output=True, timeout=10)
        output = result.stdout + result.stderr
        (root / f"invalid-config-{index}.log").write_bytes(output)
        assert result.returncode != 0 and b"workload" in output.lower(), (options, result.returncode, output)
        results.append({"options": options, "exit_code": result.returncode})
    return results


def wait_for(predicate, description, seconds=5):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.02)
    raise AssertionError(description)


def status(connection):
    with connection.cursor() as cursor:
        return {key.lower(): int(value) for key, value in
                statement(cursor, "SHOW GLOBAL STATUS LIKE 'Mydb_workload_%'")}


def connection_id(connection):
    with connection.cursor() as cursor:
        return statement(cursor, "SELECT CONNECTION_ID()")[0][0]


def execute_async(connection, sql):
    result = []

    def run():
        try:
            with connection.cursor() as cursor:
                result.append(("ok", statement(cursor, sql)))
        except pymysql.MySQLError as error:
            result.append(("error", error.args[0]))

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    return thread, result


def kill(admin, query_id):
    with admin.cursor() as cursor:
        statement(cursor, f"KILL QUERY {int(query_id)}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    root = args.output.resolve()
    root.mkdir(parents=True, exist_ok=False)
    rejected = rejected_startup_options(args.binary.resolve(), root)
    server = Server(args.binary.resolve(), root / "data", root / "server.log", True,
                    overrides={"MYDB_PARALLEL_DEGREE": "64", "MYDB_WORKLOAD_HIGH_COST_LIMIT": "50",
                               "MYDB_WORKLOAD_NORMAL_COST_LIMIT": "100"})
    connections = []
    active = []
    report = {"rejected_startup_options": rejected}
    try:
        admin, owner, queued = [connect(server.port) for _ in range(3)]
        connections += [admin, owner, queued]
        owner_id, queued_id = connection_id(owner), connection_id(queued)
        first, _ = execute_async(owner, "SELECT SLEEP(30)")
        active.append((first, owner_id))
        wait_for(lambda: status(admin)["mydb_workload_low_active"] == 1, "first LOW did not acquire admission")

        second, outcome = execute_async(queued, "SELECT SLEEP(30)")
        wait_for(lambda: status(admin)["mydb_workload_low_queued"] == 1, "second LOW did not queue")
        with admin.cursor() as cur:
            started = time.monotonic()
            assert statement(cur, "SELECT 1") == ((1,),)
            report["high_probe_seconds"] = time.monotonic() - started
        assert report["high_probe_seconds"] < 2
        kill(admin, queued_id)
        second.join(3)
        assert not second.is_alive() and outcome == [("error", 1317)], outcome
        wait_for(lambda: status(admin)["mydb_workload_low_queued"] == 0, "KILL leaked queued admission")
        report["queued_kill"] = outcome

        started = time.monotonic()
        with queued.cursor() as cur:
            try:
                statement(cur, "SELECT /*+ MAX_EXECUTION_TIME(100) */ SLEEP(10)")
                raise AssertionError("queued timeout did not fail")
            except pymysql.MySQLError as error:
                assert error.args[0] == 3024, error
        report["queued_timeout_seconds"] = time.monotonic() - started
        assert report["queued_timeout_seconds"] < 2
        wait_for(lambda: status(admin)["mydb_workload_low_queued"] == 0, "timeout leaked queued admission")

        lost = connect(server.port)
        connections.append(lost)
        disconnected, outcome = execute_async(lost, "SELECT SLEEP(30)")
        wait_for(lambda: status(admin)["mydb_workload_low_queued"] == 1, "disconnect request did not queue")
        lost._sock.shutdown(socket.SHUT_RDWR)
        wait_for(lambda: status(admin)["mydb_workload_low_queued"] == 0, "lost peer retained queued admission")
        disconnected.join(3)
        assert not disconnected.is_alive()
        report["queued_disconnect"] = outcome

        for tls in (False, True):
            lost = pymysql.connect(host="127.0.0.1", port=server.port, user="root", password="root",
                                   database="test", autocommit=True, read_timeout=10,
                                   ssl={"check_hostname": False} if tls else None,
                                   ssl_disabled=not tls)
            connections.append(lost)
            assert isinstance(lost._sock, ssl.SSLSocket) == tls
            disconnected, outcome = execute_async(lost, "SELECT SLEEP(30)")
            wait_for(lambda: status(admin)["mydb_workload_low_queued"] == 1, "buffered disconnect did not queue")
            # A queued client can send QUIT before FIN. TLS encrypts these
            # bytes; EOF detection must work without reading either protocol.
            lost._sock.sendall(b"\x01\x00\x00\x00\x01")
            lost._sock.shutdown(socket.SHUT_WR)
            wait_for(lambda: status(admin)["mydb_workload_low_queued"] == 0, "buffered peer FIN retained admission")
            disconnected.join(3)
            assert not disconnected.is_alive()
            report["queued_buffered_disconnect_tls" if tls else "queued_buffered_disconnect_plain"] = outcome

        kill(admin, owner_id)
        first.join(3)
        assert not first.is_alive()
        active.clear()
        wait_for(lambda: status(admin)["mydb_workload_low_active"] == 0, "active cancellation leaked admission")

        with admin.cursor() as cur:
            statement(cur, "CREATE TABLE wl_cursor(id INT PRIMARY KEY, v INT, payload VARCHAR(64))")
            statement(cur, "INSERT INTO wl_cursor SELECT n,IF(MOD(n,7)=0,NULL,n),'cursor payload' FROM generate_series(1,20000) g(n)")
            statement(cur, "ANALYZE TABLE wl_cursor")
            explain = json.loads(statement(cur, "EXPLAIN FORMAT=JSON SELECT /*+ NO_PARALLEL */ * FROM wl_cursor")[0][0])
            assert explain["query_block"]["workload"]["priority"] == "LOW", explain
            report["cursor_explain"] = explain["query_block"]["workload"]
        binary = mysql.connector.connect(host="127.0.0.1", port=server.port, user="root", password="root",
                                         database="test", autocommit=True, use_pure=True)
        try:
            prepared = binary.cmd_stmt_prepare(b"SELECT /*+ NO_PARALLEL */ * FROM wl_cursor")
            result = binary.cmd_stmt_execute(prepared["statement_id"], flags=1)
            columns = result["columns"] if isinstance(result, dict) else result[1]
            eof = result["eof"] if isinstance(result, dict) else result[2]
            assert eof["status_flag"] & 0x40, result
            wait_for(lambda: status(admin)["mydb_workload_low_active"] == 0, "idle cursor pinned active admission")
            with admin.cursor() as cur:
                assert statement(cur, "SELECT SLEEP(0.01)") == ((0,),)
            binary.cmd_stmt_fetch(prepared["statement_id"], rows=3)
            fetched, _ = binary.get_rows(binary=True, columns=columns)
            assert len(fetched) == 3, fetched
            binary.cmd_stmt_close(prepared["statement_id"])
            report["cursor_fetch_rows"] = len(fetched)
        finally:
            binary.close()
        wait_for(lambda: status(admin)["mydb_workload_low_active"] == 0, "cursor close leaked active admission")
        wait_for(lambda: status(admin)["mydb_workload_low_queued"] == 0, "cursor close leaked queued admission")
        report["final_status"] = status(admin)
        (root / "result.json").write_text(json.dumps(report, indent=2))
        print(json.dumps(report, indent=2))
    finally:
        for thread, query_id in active:
            try:
                kill(admin, query_id)
            except Exception:
                pass
            thread.join(3)
        for connection in connections:
            try:
                connection.close()
            except Exception:
                pass
        server.close()


if __name__ == "__main__":
    main()
