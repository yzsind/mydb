#!/usr/bin/env python3
"""Local startup and text/prepared protocol checks for the December release audit.

Requires pymysql and mysql-connector-python with its native extension.
The pure-Python connector misdecodes negative binary TIME on MySQL too.
Runtime data stays under /tmp/mydb.
An optional local MySQL reference is read-only; no reference tables are created.
"""
import argparse
import contextlib
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time

import mysql.connector
import pymysql


CASES = [
    ("fraction", "SELECT CAST('.5' AS TIME),CAST('-.5' AS TIME(6)),TIME_TO_SEC('.5')"),
    ("fraction_rounding", "SELECT CAST('00:00:00.9999995' AS TIME(6)),CAST('-00:00:00.9999995' AS TIME(6)),CAST('00:00:00.5000000' AS TIME),CAST('00:00:00.9999994' AS TIME(6))"),
    ("direct_rounding", "SELECT CAST('00:00:00.4999995' AS TIME),CAST('-00:00:00.4999995' AS TIME)"),
    ("zero_date", "SELECT DATE_FORMAT(0,'%j'),DATE_FORMAT(0.1,'%Y-%m-%d')"),
    ("cast_range", "SELECT CAST(2147483647 AS TIME),CAST(-2147483647 AS TIME),CAST('2147483647' AS TIME)"),
    ("binary_extrema", "SELECT LEAST(100,x'4D'),GREATEST(100,x'4D'),LEAST(1,x'4D')"),
    ("addtime_type", "SELECT ADDTIME('2024-03-15',1),SUBTIME('2024-03-15',1),ADDTIME(DATE'2024-03-15',1)"),
    ("invalid_epoch", "SELECT UNIX_TIMESTAMP('aaa.bb.c'),UNIX_TIMESTAMP('aaa'),UNIX_TIMESTAMP(0),UNIX_TIMESTAMP(x'616263')"),
    ("epoch_boundaries", "SELECT UNIX_TIMESTAMP('0000-00-00'),UNIX_TIMESTAMP('2024-01-00'),UNIX_TIMESTAMP('2024-02-30'),UNIX_TIMESTAMP('10:20:30')"),
    ("date_extract", "SELECT MONTH('10:20:30'),YEAR('10:20:30'),DAY('12:34:56'),QUARTER(0)"),
    ("incomplete_quarter", "SELECT QUARTER('2001-11-00'),QUARTER('2005-00-00'),QUARTER('2024-02-31')"),
    ("mixed_time", "SELECT ADDTIME('0.75','2024-03-15 08:09:10'),SUBTIME('0.75','2024-03-15 08:09:10')"),
    ("native_time", "SELECT ADDTIME('00:00:01',DATE'2024-03-15'),ADDTIME('00:00:01',TIMESTAMP'2024-03-15 08:09:10'),ADDTIME('00:00:01',20240315080910),ADDTIME('00:00:01','20240315080910'),ADDTIME('2024/03/15',1)"),
    ("time_number", "SELECT SEC_TO_TIME('-05:08:09')+0,BIN(SEC_TO_TIME('-05:08:09')),CAST('-05:08:09' AS TIME)+0,SEC_TO_TIME('5')+0"),
]


def describe(rows):
    def cell_value(cell):
        if isinstance(cell, (bytes, bytearray)):
            return {"type": "bytes", "value": bytes(cell).hex()}
        return {"type": type(cell).__name__, "value": str(cell)}
    return [[cell_value(cell) for cell in row] for row in rows]


def connect(port, password):
    return mysql.connector.connect(host="127.0.0.1", port=port, user="root", password=password, use_pure=False)


def probe(port, password):
    connection = connect(port, password)
    result = {}
    try:
        setup = connection.cursor()
        setup.execute("SET time_zone='+00:00'")
        setup.close()
        for label, sql in CASES:
            outputs = []
            for prepared in [False, True]:
                cursor = connection.cursor(prepared=prepared)
                try:
                    cursor.execute(sql)
                    outputs.append(describe(cursor.fetchall()))
                finally:
                    cursor.close()
            assert outputs[0] == outputs[1], (label, "text/prepared mismatch", outputs)
            result[label] = outputs[0]
        # The native connector misreports PREPARE syntax errors as 2006 on
        # MySQL as well. Its pure implementation preserves the server errno.
        syntax = mysql.connector.connect(host="127.0.0.1", port=port, user="root", password=password, use_pure=True)
        try:
            for sql in ["SELECT '{}' -> ('$.a'=1)", "SELECT '{}' ->> ('$.a'+1)"]:
                for prepared in [False, True]:
                    cursor = syntax.cursor(prepared=prepared)
                    try:
                        try:
                            cursor.execute(sql)
                            cursor.fetchall()
                        except mysql.connector.Error as error:
                            assert error.errno == 1064, (sql, error)
                        else:
                            raise AssertionError((sql, "expected syntax error"))
                    finally:
                        cursor.close()
        finally:
            syntax.close()
    finally:
        connection.close()
    return result


@contextlib.contextmanager
def server(binary, root):
    data = root / "server"
    data.mkdir()
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    env = dict(os.environ, WB_AUDIT_LOG=str(data), TMPDIR=str(root))
    with (root / "server.log").open("wb") as log:
        process = subprocess.Popen([binary, "--host", "127.0.0.1", "--port", str(port), "--data-dir", str(data)], env=env, stdout=log, stderr=log)
        try:
            for _ in range(150):
                if process.poll() is not None:
                    raise RuntimeError((root / "server.log").read_text())
                try:
                    connection = pymysql.connect(host="127.0.0.1", port=port, user="root", password="root", connect_timeout=1)
                    connection.close()
                    break
                except (pymysql.Error, OSError):
                    time.sleep(0.1)
            else:
                raise TimeoutError("local server startup")
            yield port
        finally:
            process.terminate()
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True)
    parser.add_argument("--reference-port", type=int)
    parser.add_argument("--reference-password", default="")
    args = parser.parse_args()
    binary = str(Path(args.binary).resolve())
    base = Path("/tmp/mydb/release-audit-fix/protocol")
    base.mkdir(parents=True, exist_ok=True)
    root = Path(tempfile.mkdtemp(dir=base))
    print("Artifacts:", root, flush=True)
    config = root / "zero-port.cnf"
    config.write_text("[wodenbase]\nport=0\n")
    common = [binary, "--host", "127.0.0.1", "--data-dir", str(root / "invalid-startup")]
    for label, extra, env_extra in [
        ("cli", ["--port", "0"], {}),
        ("config", ["--config", str(config)], {}),
        ("environment", [], {"WB_PORT": "0"}),
    ]:
        process = subprocess.run(common + extra, env=dict(os.environ, **env_extra), capture_output=True, timeout=10)
        output = process.stdout + process.stderr
        assert process.returncode != 0 and b"port" in output.lower(), (label, process.returncode, output)
    with server(binary, root) as port:
        actual = probe(port, "root")
        # Keep wodenbase's direct target-FSP rounding. MySQL first rounds this
        # source to six digits and then rounds again to whole seconds.
        assert actual["direct_rounding"] == [[
            {"type": "timedelta", "value": "0:00:00"},
            {"type": "timedelta", "value": "0:00:00"},
        ]], actual["direct_rounding"]
        (root / "wodenbase-results.json").write_text(json.dumps(actual, indent=2))
        connection = pymysql.connect(host="127.0.0.1", port=port, user="root", password="root")
        try:
            with connection.cursor() as cursor:
                cursor.execute("SHOW GLOBAL STATUS LIKE 'Audit_log%'")
                status = dict(cursor.fetchall())
                assert status["Audit_log_enabled"] == "0", status
                assert int(status["Audit_log_open_errors"]) >= 1, status
                assert "Audit_log_dropped_events" in status, status
        finally:
            connection.close()
        if args.reference_port:
            expected = probe(args.reference_port, args.reference_password)
            (root / "mysql-results.json").write_text(json.dumps(expected, indent=2))
            assert expected["direct_rounding"] == [[
                {"type": "timedelta", "value": "0:00:01"},
                {"type": "timedelta", "value": "-1 day, 23:59:59"},
            ]], expected["direct_rounding"]
            compared_actual = {key: value for key, value in actual.items() if key != "direct_rounding"}
            compared_expected = {key: value for key, value in expected.items() if key != "direct_rounding"}
            assert compared_actual == compared_expected, json.dumps({"wodenbase": actual, "mysql": expected}, indent=2)
    print("PASS: startup port validation, audit status, text/prepared results, JSON syntax errors, optional MySQL differential", flush=True)


if __name__ == "__main__":
    main()
