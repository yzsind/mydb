#!/usr/bin/env python3
"""Local protocol, lock, restart and replication regressions for the release audit.

Requires pymysql and mysql-connector-python. Build target/release/mydb first.
Use MYDB_BIN to test another binary; all runtime files stay under /tmp/mydb.
"""
import hashlib
import os
import pathlib
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import time
import traceback

import pymysql

MYDB_BIN = os.environ.get(
    "MYDB_BIN", str(pathlib.Path(__file__).resolve().parents[1] / "target/release/mydb")
)
BASE_TMP = "/tmp/mydb/pre-release-protocol-tests"
os.makedirs(BASE_TMP, exist_ok=True)


def find_free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class MydbInstance:
    def __init__(self, name="inst", extra_args=None, env_extra=None, data_dir=None):
        self.name = name
        self.port = find_free_port()
        self.data_dir = data_dir or tempfile.mkdtemp(prefix=f"{name}_", dir=BASE_TMP)
        self.extra_args = list(extra_args or [])
        self.env_extra = dict(env_extra or {})
        self.proc = None
        self.log_path = os.path.join(self.data_dir, f"{name}.log")
        self._log_file = None

    def start(self, wait_timeout=15.0):
        cmd = [
            MYDB_BIN,
            "--host",
            "127.0.0.1",
            "--port",
            str(self.port),
            "--data-dir",
            self.data_dir,
        ] + self.extra_args
        env = os.environ.copy()
        env.update(self.env_extra)
        self._log_file = open(self.log_path, "ab")
        self.proc = subprocess.Popen(
            cmd,
            stdout=self._log_file,
            stderr=subprocess.STDOUT,
            env=env,
        )
        deadline = time.time() + wait_timeout
        while time.time() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(
                    f"mydb exited early (rc={self.proc.returncode}):\n{self.read_log()[-2000:]}"
                )
            try:
                conn = self.connect(database=None, connect_timeout=1)
                conn.close()
                return self
            except Exception:
                time.sleep(0.15)
        raise TimeoutError(
            f"mydb did not become ready on port {self.port}:\n{self.read_log()[-2000:]}"
        )

    def connect(
        self,
        user="root",
        password="root",
        database="test",
        autocommit=True,
        connect_timeout=5,
    ):
        kwargs = dict(
            host="127.0.0.1",
            port=self.port,
            user=user,
            password=password,
            autocommit=autocommit,
            connect_timeout=connect_timeout,
            read_timeout=10,
            write_timeout=10,
            charset="utf8mb4",
        )
        if database is not None:
            kwargs["database"] = database
        return pymysql.connect(**kwargs)

    def query(self, sql, database="test"):
        conn = self.connect(database=database)
        try:
            with conn.cursor() as cur:
                cur.execute(sql)
                return cur.fetchall()
        finally:
            conn.close()

    def stop(self, sig=signal.SIGTERM, cleanup=False):
        if self.proc and self.proc.poll() is None:
            self.proc.send_signal(sig)
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=5)
        if self._log_file:
            self._log_file.close()
            self._log_file = None
        if cleanup and os.path.exists(self.data_dir):
            shutil.rmtree(self.data_dir, ignore_errors=True)

    def restart(self, sig=signal.SIGTERM):
        self.stop(sig=sig, cleanup=False)
        self.start()

    def is_alive(self):
        return self.proc is not None and self.proc.poll() is None

    def read_log(self):
        if os.path.exists(self.log_path):
            with open(self.log_path, "rb") as f:
                return f.read().decode("utf-8", errors="replace")
        return ""


def query(c, s):
    with c.cursor() as cur:
        cur.execute(s)
        return cur.fetchall()


def status(c, sql):
    with c.cursor() as cur:
        cur.execute(sql)
        r = cur.fetchone()
        return dict(zip([x[0] for x in cur.description], r)) if r else {}


def wait(fn, timeout=20):
    end = time.monotonic() + timeout
    last = None
    while time.monotonic() < end:
        try:
            last = fn()
            if last:
                return last
        except Exception as e:
            last = repr(e)
        time.sleep(0.05)
    raise AssertionError("catch-up failed: " + str(last))


def denied(c, sql, code=None):
    try:
        query(c, sql)
    except Exception as e:
        assert code is None or e.args[0] == code, (sql, e)
        return
    raise AssertionError("operation was allowed: " + sql)


def raw_reset_roles():
    import mysql.connector

    inst = MydbInstance("reset").start()
    try:
        c = inst.connect()
        query(c, "CREATE ROLE elevated")
        query(c, "GRANT ALL ON *.* TO elevated")
        query(c, "CREATE USER low IDENTIFIED BY 'pw'")
        query(c, "GRANT elevated TO low")
        u = mysql.connector.connect(
            host="127.0.0.1",
            port=inst.port,
            user="low",
            password="pw",
            autocommit=True,
            use_pure=True,
        )
        cur = u.cursor()
        cur.execute("SET ROLE elevated")
        u.cmd_reset_connection()
        cur.execute("SELECT CURRENT_ROLE()")
        r = cur.fetchall()
        assert r == [("NONE",)], r
        try:
            cur.execute("CREATE DATABASE leaked")
        except mysql.connector.Error:
            pass
        else:
            raise AssertionError("reset retained elevated privilege")
        u.close()
        c.close()
    finally:
        inst.stop(cleanup=True)


def locks_and_partition():
    inst = MydbInstance("locks").start()
    try:
        a = inst.connect()
        b = inst.connect()
        query(
            a,
            "CREATE TABLE p(id INT PRIMARY KEY,v INT) PARTITION BY HASH(id) PARTITIONS 4",
        )
        query(a, "INSERT INTO p VALUES(1,10)")
        query(a, "BEGIN")
        query(a, "DELETE FROM p WHERE id=1")
        query(b, "SET innodb_lock_wait_timeout=1")
        denied(b, "INSERT INTO p VALUES(1,20)", 1205)
        query(a, "ROLLBACK")
        assert query(a, "SELECT * FROM p") == ((1, 10),)
        query(a, "CREATE TABLE t(id INT PRIMARY KEY,v INT CHECK(v>=0))")
        query(a, "INSERT INTO t VALUES(1,10)")
        query(a, "BEGIN")
        query(a, "SELECT * FROM t FOR SHARE")
        denied(a, "UPDATE t SET v=-1", 3819)
        query(b, "BEGIN")
        assert query(b, "SELECT * FROM t FOR SHARE NOWAIT") == ((1, 10),)
        query(b, "ROLLBACK")
        query(a, "ROLLBACK")
        query(a, "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
        query(a, "BEGIN")
        query(a, "SELECT * FROM t")
        query(b, "BEGIN")
        start = time.monotonic()
        denied(b, "SELECT * FROM t FOR UPDATE NOWAIT", 3572)
        assert time.monotonic() - start < 0.5
        query(b, "ROLLBACK")
        query(a, "ROLLBACK")
        a.close()
        b.close()
    finally:
        inst.stop(cleanup=True)


def session_defaults():
    inst = MydbInstance("defaults").start()
    try:
        a = inst.connect()
        b = inst.connect()
        initial = query(a, "SELECT @@innodb_lock_wait_timeout,@@lock_wait_timeout")
        query(b, "SET GLOBAL innodb_lock_wait_timeout=2")
        query(b, "SET GLOBAL lock_wait_timeout=3")
        assert (
            query(a, "SELECT @@innodb_lock_wait_timeout,@@lock_wait_timeout") == initial
        )
        c = inst.connect()
        assert query(c, "SELECT @@innodb_lock_wait_timeout,@@lock_wait_timeout") == (
            (2, 3),
        )
        query(a, "SET default_collation_for_utf8mb4='utf8mb4_general_ci'")
        query(a, "SET GLOBAL character_set_connection='utf8mb4'")
        assert query(a, "SELECT @@default_collation_for_utf8mb4") == (
            ("utf8mb4_general_ci",),
        )
        query(a, "CREATE SEQUENCE seq_guard")
        query(a, "SET GLOBAL mydb_replica_read_only=ON")
        denied(a, "SET @v=nextval('seq_guard')", 1290)
        denied(a, "SET @v=setval('seq_guard',100)", 1290)
        query(a, "SET GLOBAL mydb_replica_read_only=OFF")
        assert query(a, "SELECT nextval('seq_guard')") == ((1,),)
        a.close()
        b.close()
        c.close()
    finally:
        inst.stop(cleanup=True)


def persisted_modes():
    inst = MydbInstance("persist").start()
    try:
        c = inst.connect()
        query(c, "SET PERSIST super_read_only=ON")
        query(c, "SET GLOBAL super_read_only=OFF")
        query(c, "SET PERSIST read_only=OFF")
        c.close()
        inst.restart()
        c = inst.connect()
        assert query(c, "SELECT @@global.read_only,@@global.super_read_only") == (
            (0, 0),
        )
        query(c, "CREATE TABLE writable(id INT)")
        query(c, "SET PERSIST super_read_only=ON")
        c.close()
        inst.restart()
        c = inst.connect()
        assert query(c, "SELECT @@global.read_only,@@global.super_read_only") == (
            (1, 1),
        )
        c.close()
    finally:
        inst.stop(cleanup=True)


def prepared_deadline():
    import mysql.connector

    inst = MydbInstance("deadline").start()
    try:
        c = mysql.connector.connect(
            host="127.0.0.1",
            port=inst.port,
            user="root",
            password="root",
            database="test",
            autocommit=True,
            use_pure=True,
        )
        cur = c.cursor()
        cur.execute("CREATE TABLE t(id INT PRIMARY KEY)")
        cur.executemany("INSERT INTO t VALUES(%s)", [(i,) for i in range(500)])
        cur.execute("CREATE TABLE numeric_key(k VARCHAR(20) PRIMARY KEY)")
        cur.execute("INSERT INTO numeric_key VALUES('01'),('1')")
        p = c.cursor(prepared=True)
        p.execute("DELETE FROM numeric_key WHERE k=?", (1,))
        cur.execute("SELECT * FROM numeric_key")
        assert cur.fetchall() == []
        cur.execute("SET max_execution_time=1")
        try:
            p.execute("SELECT SUM(a.id+b.id) FROM t a JOIN t b ON a.id+b.id>0")
            p.fetchall()
        except mysql.connector.Error as e:
            assert e.errno == 3024, e
        else:
            raise AssertionError("prepared select did not time out")
        c.close()
    finally:
        inst.stop(cleanup=True)


def logical_replication():
    m = MydbInstance(
        "logical_m", env_extra={"MYDB_LOG_BIN": "1", "MYDB_SERVER_ID": "50601"}
    ).start()
    r = MydbInstance("logical_r", env_extra={"MYDB_SERVER_ID": "50602"}).start()
    try:
        mc = m.connect()
        rc = r.connect()
        query(
            rc,
            f"CHANGE REPLICATION SOURCE TO SOURCE_HOST='127.0.0.1',SOURCE_PORT={m.port},SOURCE_USER='root',SOURCE_PASSWORD='root',SOURCE_AUTO_POSITION=1,SOURCE_SSL=1",
        )
        query(rc, "START REPLICA")
        query(rc, "SET innodb_lock_wait_timeout=1")
        query(rc, "SET lock_wait_timeout=1")

        def sync():
            executed = query(mc, "SELECT @@global.gtid_executed")[0][0]
            wait(
                lambda: status(rc, "SHOW REPLICA STATUS").get("Executed_Gtid_Set")
                == executed
            )

        query(mc, "CREATE TABLE enum_t(id INT PRIMARY KEY,e ENUM('','a','b'))")
        query(mc, "INSERT INTO enum_t VALUES(1,''),(2,'a')")
        sync()
        wait(lambda: query(rc, "SELECT COUNT(*) FROM enum_t") == ((2,),))
        assert query(mc, "SELECT id,e,e+0 FROM enum_t ORDER BY id") == query(
            rc, "SELECT id,e,e+0 FROM enum_t ORDER BY id"
        )
        query(
            mc,
            "CREATE TABLE partial_t(a INT NOT NULL,active INT NOT NULL,UNIQUE KEY u(a) WHERE active=1)",
        )
        query(mc, "INSERT INTO partial_t VALUES(1,1),(1,0)")
        sync()
        wait(lambda: query(rc, "SELECT COUNT(*) FROM partial_t") == ((2,),))
        query(mc, "DELETE FROM partial_t WHERE a=1 AND active=0")
        sync()
        wait(lambda: query(rc, "SELECT COUNT(*) FROM partial_t") == ((1,),))
        assert query(rc, "SELECT * FROM partial_t") == ((1, 1),)
        query(rc, "SET GLOBAL super_read_only=ON")
        query(mc, "CREATE TABLE sro(id INT PRIMARY KEY)")
        query(mc, "INSERT INTO sro VALUES(1)")
        sync()
        wait(lambda: query(rc, "SELECT * FROM sro") == ((1,),))
        assert status(rc, "SHOW REPLICA STATUS")["Replica_SQL_Running"] == "Yes"
        query(rc, "SET GLOBAL super_read_only=OFF")
        query(rc, "SET GLOBAL read_only=OFF")
        query(mc, "CREATE DATABASE app")
        query(mc, "CREATE DATABASE secret")
        query(mc, "CREATE TABLE secret.keep(id INT)")
        sync()
        wait(lambda: query(rc, "SHOW DATABASES LIKE 'secret'") != ())
        query(rc, "STOP REPLICA")
        query(rc, "CHANGE REPLICATION SOURCE TO REPLICATE_IGNORE_DB=(secret)")
        query(rc, "START REPLICA")
        query(mc, "USE app")
        query(mc, "DROP DATABASE secret")
        query(mc, "CREATE TABLE app.marker(id INT)")
        sync()
        wait(lambda: query(rc, "SHOW TABLES FROM app LIKE 'marker'") != ())
        assert query(rc, "SHOW DATABASES LIKE 'secret'") != ()
        query(rc, "STOP REPLICA")
        query(
            rc,
            "CHANGE REPLICATION SOURCE TO REPLICATE_IGNORE_DB=(),REPLICATE_DO_DB=(app2)",
        )
        query(rc, "START REPLICA")
        query(mc, "USE test")
        query(mc, "CREATE DATABASE app2")
        query(mc, "USE app2")
        query(mc, "CREATE TABLE marker(id INT)")
        sync()
        wait(lambda: query(rc, "SHOW TABLES FROM app2 LIKE 'marker'") != ())
        mc.close()
        rc.close()
    finally:
        r.stop(cleanup=True)
        m.stop(cleanup=True)


def memory_bytes(c):
    rs = query(c, "SHOW MYDB MEMORY")
    return sum(
        int(v)
        for row in rs
        if "native_replication_transient" in str(row).lower()
        for v in row[2:3]
        if isinstance(v, (int, float))
    )


def wal_hash(data):
    root = pathlib.Path(data)
    return {
        str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in root.rglob("*")
        if p.is_file()
        and ("wal" in str(p.relative_to(root)).lower())
        and (p.name.startswith("wal-") or "wal" in p.relative_to(root).parts)
    }


def native_replication():
    port = find_free_port()
    token = "audit-fixes-local-token"
    common = {"MYDB_REPL_AUTH_TOKEN": token, "MYDB_REPL_BIND_HOST": "127.0.0.1"}
    m = MydbInstance(
        "native_m",
        env_extra={**common, "MYDB_ROLE": "master", "MYDB_REPL_PORT": str(port)},
    ).start()
    r = None
    try:
        mc = m.connect()
        query(mc, "CREATE TABLE native_t(id INT PRIMARY KEY,v INT)")
        query(mc, "INSERT INTO native_t VALUES(1,100)")
        before = memory_bytes(mc)
        socks = []
        try:
            for _ in range(0 if os.environ.get("AUDIT_NATIVE_ROLE_ONLY") else 2):
                s = socket.create_connection(("127.0.0.1", port))
                s.settimeout(1)
                s.sendall(b"REPL" + bytes([3]) + struct.pack("<I", 64 * 1024 * 1024))
                socks.append(s)
            time.sleep(0.1)
            after = memory_bytes(mc)
            print("native handshake charged bytes:", before, after, flush=True)
            assert after - before < 1024 * 1024, (before, after)
            for s in socks:
                try:
                    data = s.recv(1)
                except ConnectionResetError:
                    data = b""
                assert data == b"", data
        finally:
            for s in socks:
                s.close()
        r = MydbInstance(
            "native_r",
            env_extra={
                **common,
                "MYDB_ROLE": "replica",
                "MYDB_REPL_PORT": str(find_free_port()),
                "MYDB_REPL_MASTER_HOST": "127.0.0.1",
                "MYDB_REPL_MASTER_PORT": str(port),
            },
        ).start(wait_timeout=45)
        rc = r.connect()
        wait(lambda: query(rc, "SELECT * FROM native_t") == ((1, 100),))
        tx = m.connect()
        query(tx, "BEGIN")
        query(tx, "INSERT INTO native_t VALUES(2,200),(3,300)")
        query(mc, "INSERT INTO native_t VALUES(4,400)")
        wait(lambda: query(rc, "SELECT * FROM native_t WHERE id=4") == ((4, 400),))
        rc.close()
        r.stop(sig=signal.SIGKILL)
        original = wal_hash(r.data_dir)
        assert original, "no WAL files hashed"
        wrong = MydbInstance(
            "wrong",
            data_dir=r.data_dir,
            env_extra={
                **common,
                "MYDB_ROLE": "master",
                "MYDB_REPL_PORT": str(find_free_port()),
            },
        )
        try:
            try:
                wrong.start(wait_timeout=5)
            except RuntimeError as e:
                assert "conflicts with persisted role" in str(e), str(e)
            else:
                raise AssertionError("wrong role was allowed")
        finally:
            wrong.stop()
        assert wal_hash(r.data_dir) == original, "role mismatch changed WAL"
        query(tx, "COMMIT")
        tx.close()
        query(mc, "INSERT INTO native_t VALUES(5,500)")
        r.start(wait_timeout=45)
        rc = r.connect()
        wait(
            lambda: query(rc, "SELECT id FROM native_t ORDER BY id")
            == ((1,), (2,), (3,), (4,), (5,)),
            30,
        )
        rc.close()
        mc.close()
    finally:
        if r:
            r.stop(cleanup=True)
        m.stop(cleanup=True)


cases = [
    raw_reset_roles,
    locks_and_partition,
    session_defaults,
    persisted_modes,
    prepared_deadline,
    logical_replication,
    native_replication,
]
if __name__ == "__main__":
    names = set(sys.argv[1:])
    unknown = names - {fn.__name__ for fn in cases}
    if unknown:
        raise SystemExit("unknown test cases: " + ", ".join(sorted(unknown)))
    failed = 0
    for fn in cases:
        if names and fn.__name__ not in names:
            continue
        start = time.monotonic()
        try:
            fn()
            print("PASS", fn.__name__, round(time.monotonic() - start, 2), flush=True)
        except Exception as e:
            failed += 1
            print("FAIL", fn.__name__, repr(e), flush=True)
            traceback.print_exc()
    sys.exit(bool(failed))
