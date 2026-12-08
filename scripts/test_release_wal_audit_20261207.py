#!/usr/bin/env python3
"""Local, assertion-based protocol/native-WAL audit regressions (requires PyMySQL)."""

import argparse
import os
from pathlib import Path
import signal
import socket
import struct
import subprocess
import tempfile
import time

import pymysql


def available_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class Cluster:
    def __init__(self, binary, root):
        self.binary = str(Path(binary).resolve())
        self.root = root
        self.nodes = {}
        self.ports = {i: (available_port(), available_port()) for i in (1, 2, 3)}

    def launch(self, node, **settings):
        sql, repl = self.ports[node]
        environment = {
            key: value
            for key, value in os.environ.items()
            if not key.startswith("MYDB_")
        }
        environment.update(
            MYDB_REPL_AUTH_TOKEN="local-audit-regression-token-20261207",
            MYDB_REPL_BIND_HOST="127.0.0.1",
            MYDB_REPL_PORT=str(repl),
        )
        environment.update({key: str(value) for key, value in settings.items()})
        with (self.root / f"node-{node}.log").open("ab") as log:
            self.nodes[node] = subprocess.Popen(
                [
                    self.binary,
                    "--host",
                    "127.0.0.1",
                    "--port",
                    str(sql),
                    "--data-dir",
                    str(self.root / str(node)),
                ],
                env=environment,
                stdout=log,
                stderr=log,
            )
        self.until(lambda: self.query(node, "SELECT 1"))

    def connect(self, node, user="root", password="root", database="test", **options):
        return pymysql.connect(
            host="127.0.0.1",
            port=self.ports[node][0],
            user=user,
            password=password,
            database=database,
            autocommit=True,
            connect_timeout=2,
            read_timeout=15,
            cursorclass=pymysql.cursors.DictCursor,
            **options,
        )

    def query(self, node, sql):
        with self.connect(node) as connection, connection.cursor() as cursor:
            cursor.execute(sql)
            return cursor.fetchall()

    @staticmethod
    def until(check, timeout=45):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            try:
                last = check()
                if last:
                    return last
            except pymysql.MySQLError as error:
                last = error
            time.sleep(0.025)
        raise AssertionError(f"condition timed out: {last}")

    def master(self, node):
        return self.query(node, "SHOW MYDB MASTER STATUS")[0]

    def replica(self, node):
        return self.query(node, "SHOW MYDB REPLICA STATUS")[0]

    def caught_up(self, source, target):
        lsn = self.master(source)["Durable_LSN"]
        self.until(lambda: self.replica(target)["Durable_Applied_LSN"] >= lsn)

    def stop(self, node, crash=False):
        process = self.nodes[node]
        if process.poll() is None:
            process.kill() if crash else process.terminate()
            try:
                process.wait(10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(10)

    def close(self):
        for node in self.nodes:
            self.stop(node)


def protocol_checks(cluster):
    with cluster.connect(1, client_flag=1 << 23) as connection:
        for sql in ("SET NAMES latin1", "SET CHARACTER SET utf8mb4"):
            connection._execute_command(3, sql)
            packet = connection._read_packet()
            packet.check_error()
            wire = packet.get_all_data()
            assert wire[0] == 0, wire
            assert struct.unpack_from("<H", wire, 3)[0] & 0x4000, wire
            for name in (
                b"character_set_client",
                b"character_set_connection",
                b"character_set_results",
            ):
                assert name in wire, (sql, name, wire)
    with cluster.connect(1) as owner, cluster.connect(1) as observer:
        with owner.cursor() as cursor:
            cursor.execute("SET GLOBAL mydb_cursor_max_idle_ms=100")
            cursor.execute("SELECT CONNECTION_ID() AS id")
            identity = cursor.fetchone()["id"]
            cursor.execute("DECLARE audit_idle CURSOR FOR SELECT 1")

        def count():
            with observer.cursor() as cursor:
                cursor.execute(
                    f"SELECT COUNT(*) AS n FROM information_schema.MYDB_CURSORS WHERE CONNECTION_ID={identity}"
                )
                return cursor.fetchone()["n"]

        assert count() == 1
        cluster.until(lambda: count() == 0, timeout=5)
        with owner.cursor() as cursor:
            try:
                cursor.execute("FETCH 1 FROM audit_idle")
            except pymysql.MySQLError:
                pass
            else:
                raise AssertionError("expired named cursor still fetchable")
    print("PASS protocol: charset OK tracking; named cursor idle eviction", flush=True)


def auth_checks(cluster):
    cluster.query(1, "CREATE DATABASE audit_private")
    cluster.query(
        1, "CREATE USER 'audit_grants'@'%' IDENTIFIED BY 'Audit-private-2026!'"
    )
    cluster.query(1, "GRANT SELECT ON *.* TO 'audit_grants'@'%' WITH GRANT OPTION")
    cluster.query(1, "REVOKE SELECT ON *.* FROM 'audit_grants'@'%'")
    with cluster.connect(
        1, user="audit_grants", password="Audit-private-2026!", database=None
    ) as connection, connection.cursor() as cursor:
        cursor.execute("SHOW DATABASES")
        assert "audit_private" not in {row["Database"] for row in cursor.fetchall()}
    cluster.query(1, "GRANT AI_USE ON *.* TO 'audit_grants'@'%'")
    with cluster.connect(
        1, user="audit_grants", password="Audit-private-2026!", database=None
    ) as connection, connection.cursor() as cursor:
        try:
            cursor.execute("USE audit_private")
        except pymysql.MySQLError as error:
            assert error.args[0] == 1044, error
        else:
            raise AssertionError("AI_USE bypassed database access")
    for host, password in (
        ("127.0.0.0/8", "Audit-broad-2026!"),
        ("127.0.1.0/255.255.0.0", "Audit-narrow-2026!"),
    ):
        cluster.query(
            1, f"CREATE USER 'audit_network'@'{host}' IDENTIFIED BY '{password}'"
        )
    with cluster.connect(
        1, user="audit_network", password="Audit-narrow-2026!", database=None
    ) as connection, connection.cursor() as cursor:
        cursor.execute("SELECT CURRENT_USER() AS account")
        assert cursor.fetchone()["account"] == "audit_network@127.0.1.0/255.255.0.0"
    print(
        "PASS auth: residual GRANT OPTION hidden; AI_USE scoped; mixed subnets select narrowest",
        flush=True,
    )


def session_checks(cluster):
    with cluster.connect(1) as connection, connection.cursor() as cursor:
        cursor.execute("SELECT CONNECTION_ID() AS id")
        identity = cursor.fetchone()["id"]
        snapshot = f"SELECT v.VARIABLE_VALUE AS value FROM performance_schema.variables_by_thread v JOIN performance_schema.threads t ON t.THREAD_ID=v.THREAD_ID WHERE t.PROCESSLIST_ID={identity} AND v.VARIABLE_NAME='sql_mode'"
        assert cluster.query(1, snapshot)[0]["value"]
        cursor.execute("SET sql_mode=''")
        assert cluster.query(1, snapshot)[0]["value"] == ""
        cursor.execute("CREATE TABLE audit_xa(id INT PRIMARY KEY,s VARCHAR(20))")
        cursor.execute("INSERT INTO audit_xa VALUES(1,'original')")
        cursor.execute(
            "CREATE PROCEDURE audit_xa_p(IN arg VARCHAR(20)) SELECT arg,s FROM audit_xa WHERE id=1"
        )
        cursor.execute("XA START 'audit-20261207'")
        cursor.execute("UPDATE audit_xa SET s='updated' WHERE id=1")
        cursor.execute("CALL audit_xa_p((SELECT s FROM audit_xa WHERE id=1))")
        assert cursor.fetchall() == [{"arg": "updated", "s": "updated"}]
        while cursor.nextset():
            cursor.fetchall()
        cursor.execute("XA END 'audit-20261207'")
        cursor.execute("XA ROLLBACK 'audit-20261207'")
        cursor.execute("SELECT s FROM audit_xa")
        assert cursor.fetchone()["s"] == "original"
    print(
        "PASS sessions: PFS sql_mode refresh; XA routine argument reads own writes",
        flush=True,
    )


def logical_checks(cluster, mysql_socket, mysql_port):
    def execute(connection, sql):
        with connection.cursor() as cursor:
            cursor.execute(sql)
            return cursor.fetchall()

    with pymysql.connect(
        unix_socket=mysql_socket,
        user="root",
        autocommit=True,
        cursorclass=pymysql.cursors.DictCursor,
    ) as source, cluster.connect(1) as target:
        execute(
            source,
            "CREATE USER 'audit_repl'@'localhost' IDENTIFIED WITH mysql_native_password BY 'Audit-repl-2026!'",
        )
        execute(
            source,
            "GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'audit_repl'@'localhost'",
        )
        execute(source, "CREATE DATABASE audit_logical")
        execute(source, "CREATE TABLE audit_logical.t(pk INT PRIMARY KEY,a INT,b INT)")
        execute(source, "INSERT INTO audit_logical.t VALUES(1,111,222)")
        position = execute(source, "SHOW MASTER STATUS")[0]
        execute(target, "CREATE DATABASE audit_logical")
        execute(target, "CREATE TABLE audit_logical.t(pk INT PRIMARY KEY,b INT,a INT)")
        execute(target, "INSERT INTO audit_logical.t VALUES(1,222,111)")
        execute(
            target,
            f"CHANGE REPLICATION SOURCE TO SOURCE_HOST='127.0.0.1',SOURCE_PORT={mysql_port},SOURCE_USER='audit_repl',SOURCE_PASSWORD='Audit-repl-2026!',SOURCE_LOG_FILE='{position['File']}',SOURCE_LOG_POS={position['Position']} FOR CHANNEL 'audit_logical'",
        )
        execute(target, "START REPLICA FOR CHANNEL 'audit_logical'")
        execute(source, "UPDATE audit_logical.t SET a=999 WHERE pk=1")
        execute(source, "INSERT INTO audit_logical.t VALUES(2,321,654)")
        expected = execute(source, "SELECT pk,a,b FROM audit_logical.t ORDER BY pk")
        cluster.until(
            lambda: execute(target, "SELECT pk,a,b FROM audit_logical.t ORDER BY pk")
            == expected
        )
        execute(target, "STOP REPLICA SQL_THREAD FOR CHANNEL 'audit_logical'")
        execute(source, "UPDATE audit_logical.t SET b=888 WHERE pk=1")
        end = execute(source, "SHOW MASTER STATUS")[0]["Position"]
        cluster.until(
            lambda: execute(target, "SHOW REPLICA STATUS FOR CHANNEL 'audit_logical'")[
                0
            ]["Read_Source_Log_Pos"]
            >= end
        )
        execute(target, "STOP REPLICA FOR CHANNEL 'audit_logical'")
        path = cluster.root / "1/system/replication/audit_logical.relay.jsonl"
        original = path.read_bytes()
        marker = b'"source_pos":'
        offset = original.rfind(marker) + len(marker)
        assert offset >= len(marker) and original[offset : offset + 1].isdigit()
        damaged = (
            original[:offset]
            + (b"8" if original[offset : offset + 1] == b"9" else b"9")
            + original[offset + 1 :]
        )
        path.write_bytes(damaged)
        try:
            execute(target, "START REPLICA FOR CHANNEL 'audit_logical'")
        except pymysql.MySQLError as error:
            assert "checksum mismatch" in str(error), error
        else:
            raise AssertionError("corrupt relay accepted")
        assert path.read_bytes() == damaged
        status = execute(target, "SHOW REPLICA STATUS FOR CHANNEL 'audit_logical'")[0]
        assert "checksum mismatch" in status["Last_SQL_Error"], status
        path.write_bytes(original)
        execute(target, "RESET REPLICA ALL FOR CHANNEL 'audit_logical'")
        execute(target, "SET GLOBAL mydb_replica_read_only=OFF")
        execute(source, "DROP DATABASE audit_logical")
        execute(source, "DROP USER 'audit_repl'@'localhost'")
        execute(target, "DROP DATABASE audit_logical")
    print(
        "PASS logical: FULL column-name remapping; corrupt relay rejected and preserved",
        flush=True,
    )


def native_checks(cluster):
    cluster.query(1, "CREATE TABLE audit_native(id INT PRIMARY KEY, payload LONGBLOB)")
    cluster.query(1, "INSERT INTO audit_native VALUES(0,'seed')")
    cluster.launch(
        2,
        MYDB_ROLE="replica",
        MYDB_REPL_MASTER_HOST="127.0.0.1",
        MYDB_REPL_MASTER_PORT=cluster.ports[1][1],
    )
    cluster.caught_up(1, 2)
    before = cluster.master(1)
    for identity in range(1, 6):
        cluster.query(1, f"INSERT INTO audit_native VALUES({identity},'healthy')")
    after = cluster.master(1)
    assert after["Semi_Sync_Acked_Commits"] == before["Semi_Sync_Acked_Commits"] + 5
    assert after["Semi_Sync_Timeout_Commits"] == before["Semi_Sync_Timeout_Commits"]
    cluster.caught_up(1, 2)
    cluster.nodes[2].send_signal(signal.SIGSTOP)
    try:
        started = time.monotonic()
        cluster.query(1, "INSERT INTO audit_native VALUES(6,'paused')")
        elapsed = time.monotonic() - started
    finally:
        cluster.nodes[2].send_signal(signal.SIGCONT)
    assert 0.90 <= elapsed < 5, elapsed
    assert (
        cluster.master(1)["Semi_Sync_Timeout_Commits"]
        == after["Semi_Sync_Timeout_Commits"] + 1
    )
    cluster.caught_up(1, 2)
    cluster.stop(2, crash=True)
    cluster.until(lambda: cluster.master(1)["Connected_Senders"] == 0)
    before = cluster.master(1)
    cluster.query(1, "INSERT INTO audit_native VALUES(7,'offline')")
    assert (
        cluster.master(1)["Semi_Sync_Degraded_Commits"]
        == before["Semi_Sync_Degraded_Commits"] + 1
    )
    cluster.launch(2, MYDB_ROLE="auto")
    cluster.caught_up(1, 2)
    cluster.query(2, "STOP MYDB REPLICATION")
    cluster.query(2, "START MYDB REPLICATION FORCE_RESYNC")
    cluster.caught_up(1, 2)
    for old, new, identity in ((1, 2, 8), (2, 1, 9)):
        fence = cluster.query(old, "STOP MASTER WRITES WAIT 30")[0]
        cluster.query(
            new,
            f"PROMOTE TO MASTER AT LSN {fence['Fence_LSN']} FENCE_TOKEN='{fence['Fence_Token']}' WAIT 30",
        )
        assert cluster.master(new)["Writes_Frozen"] == "no"
        cluster.query(
            old, f"DEMOTE TO REPLICA WITH MASTER='127.0.0.1:{cluster.ports[new][1]}'"
        )
        cluster.query(new, f"INSERT INTO audit_native VALUES({identity},'promoted')")
        cluster.caught_up(new, old)
        expected = cluster.query(
            new, "SELECT id, MD5(payload) AS fp FROM audit_native ORDER BY id"
        )
        assert expected == cluster.query(
            old, "SELECT id, MD5(payload) AS fp FROM audit_native ORDER BY id"
        )
        assert cluster.master(new)["Segment_Count"] == len(
            list((cluster.root / str(new) / "system/wal").glob("wal-*.log"))
        )
    cluster.stop(1, crash=True)
    cluster.launch(
        1,
        MYDB_ROLE="auto",
        MYDB_REPL_MODE="semi_sync",
        MYDB_REPL_SEMI_SYNC_TIMEOUT_MS=1000,
    )
    assert expected == cluster.query(
        1, "SELECT id, MD5(payload) AS fp FROM audit_native ORDER BY id"
    )
    assert cluster.master(1)["Writes_Frozen"] == "no"
    cluster.caught_up(1, 2)
    cluster.query(1, "INSERT INTO audit_native VALUES(10,'stream-after-restart')")
    cluster.caught_up(1, 2)
    assert cluster.query(1, "SELECT * FROM audit_native ORDER BY id") == cluster.query(
        2, "SELECT * FROM audit_native ORDER BY id"
    )
    print(
        f"PASS native: healthy ACK, {elapsed:.3f}s timeout, degraded commit, FORCE_RESYNC, two switchovers, crash restart",
        flush=True,
    )


def missing_wal_check(cluster):
    cluster.caught_up(1, 2)
    cluster.query(2, "STOP MYDB REPLICATION")
    cluster.until(lambda: cluster.master(1)["Connected_Senders"] == 0)
    missing = cluster.replica(2)["Durable_Applied_LSN"] + 1
    cluster.query(1, "INSERT INTO audit_native VALUES(100,'missing-frame-injection')")
    location = None
    for path in sorted((cluster.root / "1/system/wal").glob("wal-*.log")):
        with path.open("rb") as file:
            offset = 64
            while True:
                file.seek(offset)
                header = file.read(48)
                if len(header) != 48 or header[:4] != b"LAWM":
                    break
                length, lsn = struct.unpack_from("<IQ", header, 4)
                if lsn >= missing:
                    location = (path, offset, length + 48, lsn)
                    break
                offset += 48 + length
        if location:
            break
    assert location is not None
    path, offset, length, lsn = location
    assert lsn < cluster.master(1)["Durable_LSN"]
    with path.open("r+b", buffering=0) as file:
        file.seek(offset)
        file.write(bytes(length))
        os.fsync(file.fileno())
    cluster.query(2, "START MYDB REPLICATION")
    status = cluster.until(
        lambda: (
            (row if row["Resync_Required"] else None)
            if (row := cluster.replica(2))
            else None
        )
    )
    assert status["Receiver_Running"] == "no", status
    assert "missing LSN" in status["Resync_Required"], status
    print("PASS missing WAL: explicit Resync_Required; receiver stopped", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", default="target/debug/mydb")
    parser.add_argument("--mysql-socket")
    parser.add_argument("--mysql-port", type=int, default=14938)
    arguments = parser.parse_args()
    root = Path("/tmp/mydb")
    root.mkdir(exist_ok=True)
    root = Path(tempfile.mkdtemp(prefix="release-wal-20261207-", dir=root))
    print(f"Artifacts: {root}", flush=True)
    cluster = Cluster(arguments.binary, root)
    try:
        cluster.launch(
            1,
            MYDB_ROLE="master",
            MYDB_REPL_MODE="semi_sync",
            MYDB_REPL_SEMI_SYNC_TIMEOUT_MS=1000,
        )
        protocol_checks(cluster)
        auth_checks(cluster)
        session_checks(cluster)
        if arguments.mysql_socket:
            logical_checks(cluster, arguments.mysql_socket, arguments.mysql_port)
        native_checks(cluster)
        missing_wal_check(cluster)
    finally:
        cluster.close()


if __name__ == "__main__":
    main()
