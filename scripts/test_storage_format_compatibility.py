#!/usr/bin/env python3
"""Exercise physical open, backup/restore and native replication between builds."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import struct
import subprocess
import time
import zlib

from test_native_readiness import Servers, catch_up, free_port, query


ROW_SQL = "SELECT id, k, LENGTH(payload) FROM format_rows ORDER BY id"
VIEW_SQL = "SELECT id FROM format_view ORDER BY id"
GRAPH_SQL = "SELECT id FROM format_graph_view"
BASE_ROWS = ((1, 10, 18000), (2, 20, 4))
CRASH_ROWS = BASE_ROWS + ((3, 30, 5),)


def check_data(connection, expected):
    assert query(connection, ROW_SQL) == expected
    assert query(connection, VIEW_SQL) == tuple((row[0],) for row in expected)
    assert query(connection, GRAPH_SQL) == ((41,),)
    assert query(connection, "SELECT id FROM format_rows FORCE INDEX(k_idx) WHERE k=20") == ((2,),)


def stop(process, connection, crash=False):
    if crash:
        process.kill()
    else:
        process.terminate()
    returncode = process.wait(timeout=30)
    connection.close()
    assert returncode == (-9 if crash else 0), returncode


def wait_for_backup(connection, request):
    job_id = request[0][0]
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        job = next(row for row in query(connection, "SHOW MYDB BACKUP JOBS") if row[0] == job_id)
        if job[2] == "COMPLETED":
            return job[4]
        assert job[2] == "RUNNING", job
        time.sleep(0.05)
    raise TimeoutError(f"backup {job_id} did not finish")


def verify_rejections(binary, root):
    env = {key: value for key, value in os.environ.items() if not key.startswith("MYDB_")}
    env.update(MYDB_DISK_RECOVERY_RESERVE_BYTES="0", TMPDIR="/tmp/mydb")
    for name, offset, expected in [
        ("control-version", 8, "unsupported control version"),
        ("required-feature", 24, "unsupported required reader/writer features"),
        ("fingerprint", 56, "incompatible data-directory format fingerprint"),
        ("view-version", 92, "unsupported catalog/view format"),
        ("checksum", 124, "checksum mismatch"),
    ]:
        directory = root / name
        shutil.copytree(root / "source", directory)
        control = directory / "system/storage.control"
        data = bytearray(control.read_bytes())
        data[offset] ^= 1
        if offset != 124:
            struct.pack_into("<I", data, 124, zlib.crc32(data[:124]))
        control.write_bytes(data)
        (directory / "system/disk-recovery.reserve").write_bytes(b"preserve recovery reserve")

        def contents():
            return {str(path.relative_to(directory)): hashlib.sha256(path.read_bytes()).hexdigest()
                    for path in directory.rglob("*")
                    if path.is_file() and path.name != "mydb.lock"}

        before = contents()
        result = subprocess.run(
            [str(binary), "--host", "127.0.0.1", "--port", str(free_port())],
            env=dict(env, MYDB_DATA_DIR=str(directory)),
            capture_output=True, text=True, timeout=30,
        )
        output = result.stdout + result.stderr
        (root / f"rejection-{name}.log").write_text(output)
        assert result.returncode != 0 and expected in output, output
        assert "scanning WAL" not in output, output
        assert contents() == before, f"rejected {name} changed persistent files"


def verify(baseline_binary, candidate_binary, root):
    baseline = Servers(baseline_binary, root)
    candidate = Servers(candidate_binary, root)
    env = {"MYDB_DISK_RECOVERY_RESERVE_BYTES": "0", "MYDB_WAL_TXN_BUFFER": "0"}
    master_port = free_port()
    source_env = dict(env, MYDB_ROLE="master", MYDB_REPL_PORT=str(master_port))
    try:
        sql_port = free_port()
        process, writer = baseline.start("source", sql_port, source_env)
        for statement in [
            "CREATE TABLE format_rows(id INT PRIMARY KEY, k INT, payload LONGBLOB, KEY k_idx(k))",
            "INSERT INTO format_rows VALUES (1,10,REPEAT('a',18000)),(2,20,'base')",
            "CREATE VIEW format_view AS SELECT id FROM format_rows WHERE k > 0",
            "CREATE GRAPH format_graph ANY PROPERTY GRAPH",
            "SESSION SET GRAPH format_graph",
            "INSERT (:Node {id:41})",
            """CREATE VIEW format_graph_view AS
               SELECT * FROM GRAPH_TABLE (test.format_graph MATCH (n:Node)
               COLUMNS (CAST(n.id AS INT64) AS id))""",
        ]:
            query(writer, statement)
        check_data(writer, BASE_ROWS)
        loser = baseline.connect(sql_port)
        query(loser, "BEGIN")
        query(loser, "UPDATE format_rows SET k=999,payload='uncommitted' WHERE id=1")
        query(writer, "INSERT INTO format_rows VALUES (3,30,'after')")
        stop(process, writer, crash=True)

        process, reader = candidate.start("source", free_port(), source_env)
        check_data(reader, CRASH_ROWS)
        stop(process, reader)

        process, writer = baseline.start("source", free_port(), source_env)
        repository = root / "repository"
        request = query(writer, f"BACKUP DATABASE TO '{repository.as_uri()}'")
        base = wait_for_backup(writer, request)
        restore = subprocess.run(
            [str(candidate_binary), "backup", "restore", "--repository", str(repository),
             "--base", base, "--data-dir", str(root / "restored")],
            check=True, capture_output=True, text=True, timeout=90,
        )
        (root / "restore.json").write_text(restore.stdout)
        restored, connection = candidate.start("restored", free_port(), env)
        check_data(connection, CRASH_ROWS)
        stop(restored, connection)

        replica_env = dict(
            env, MYDB_ROLE="replica", MYDB_REPL_PORT=str(free_port()),
            MYDB_REPL_MASTER_HOST="127.0.0.1", MYDB_REPL_MASTER_PORT=str(master_port),
            MYDB_REPL_AUTH_TOKEN=baseline.repl_auth_token,
        )
        replica_port = free_port()
        replica_process, replica = candidate.start("replica", replica_port, replica_env)
        catch_up(writer, replica)
        check_data(replica, CRASH_ROWS)
        stop(replica_process, replica)
        query(writer, "INSERT INTO format_rows VALUES (4,40,'resume')")
        replica_process, replica = candidate.start("replica", replica_port, replica_env)
        catch_up(writer, replica)
        check_data(replica, CRASH_ROWS + ((4, 40, 6),))
        stop(replica_process, replica)
        stop(process, writer)
        verify_rejections(candidate_binary, root)
    finally:
        candidate.close()
        baseline.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", required=True, type=Path)
    parser.add_argument("--candidate", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    root = args.output.resolve()
    if not root.is_relative_to(Path("/tmp/mydb").resolve()):
        parser.error("--output must be below /tmp/mydb")
    baseline, candidate = args.baseline.resolve(), args.candidate.resolve()
    digests = {}
    for name, path in (("baseline", baseline), ("candidate", candidate)):
        with path.open("rb") as binary:
            digests[name] = hashlib.file_digest(binary, "sha256").hexdigest()
    if digests["baseline"] == digests["candidate"]:
        parser.error("provide two independently built binaries")
    root.mkdir(parents=True, exist_ok=False)
    verify(baseline, candidate, root)
    result = dict(digests, passed=True, checks=[
        "crash recovery", "backup restore", "replica seed and resume",
        "five incompatible/corrupt formats rejected before WAL without changing persistent files",
    ])
    (root / "result.json").write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result))


if __name__ == "__main__":
    main()
