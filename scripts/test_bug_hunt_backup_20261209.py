#!/usr/bin/env python3
"""Verify three mixed-DML backups through CLI restore using disjoint committed and rollback IDs. Build release wodenbase and wodenbase-backup with the tools feature, or set WB_BIN and WB_BACKUP_BIN. Uses isolated local instances under /tmp/mydb."""

def main():
    import pathlib
    import tempfile
    import sys
    import os
    import time
    import threading
    import subprocess
    sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
    import test_pre_release_audit_202612_protocol as h
    base = '/tmp/mydb/bug-hunt-followup-20261209'
    os.makedirs(base, exist_ok=True)
    h.BASE_TMP = tempfile.mkdtemp(prefix='integration-', dir=base)
    s = h.WbInstance('mixed-source', env_extra={'WB_MEMORY_TARGET': '1G'}).start()
    c = s.connect()
    c._read_timeout = 60
    q = lambda sql: h.query(c, sql)
    stop = threading.Event()
    committed = set()
    rolled = set()
    errors = []
    lock = threading.Lock()

    def worker(wid):
        cc = s.connect()
        cc._read_timeout = 60
        try:
            for i in range(1, 10000):
                if stop.is_set():
                    break
                uid = 500000 + wid * 100000 + i
                rid = 2000000 + wid * 100000 + i
                try:
                    h.query(cc, "INSERT INTO bk VALUES(%d,%d,'committed',JSON_OBJECT('n',%d))" % (uid, i % 500, uid))
                    with lock:
                        committed.add(uid)
                    h.query(cc, 'UPDATE bk SET k=k+1 WHERE id=%d' % (i % 10000 + 1))
                    h.query(cc, 'START TRANSACTION')
                    try:
                        h.query(cc, "INSERT INTO bk VALUES(%d,1,'rollback',NULL)" % rid)
                        with lock:
                            rolled.add(rid)
                    finally:
                        h.query(cc, 'ROLLBACK')
                except Exception as e:
                    try:
                        h.query(cc, 'ROLLBACK')
                    except Exception:
                        pass
                    if e.args[0] not in (1290, 1205, 1213, -15501):
                        errors.append(repr(e))
        finally:
            cc.close()
    try:
        q('CREATE TABLE bk(id INT PRIMARY KEY,k INT,s VARCHAR(100),doc JSON,KEY idx_k(k),KEY idx_expr((k*2)),FULLTEXT KEY ft_s(s))')
        q("INSERT INTO bk SELECT x,x%500,CONCAT('base_',x),JSON_OBJECT('n',x) FROM generate_series(1,10000) g(x)")
        repo = h.BASE_TMP + '/repository'
        q("ALTER WB BACKUP TO 'file://%s' SET WAL_ARCHIVE=MANUAL" % repo)
        ts = [threading.Thread(target=worker, args=(w,)) for w in range(3)]
        for t in ts:
            t.start()
        for trial in range(3):
            j = q("BACKUP DATABASE TO 'file://%s'" % repo)[0][0]
            deadline = time.monotonic() + 90
            while time.monotonic() < deadline:
                with c.cursor() as cur:
                    cur.execute('SHOW WB BACKUP JOBS')
                    jobs = [dict(zip([d[0] for d in cur.description], r)) for r in cur.fetchall()]
                job = next((x for x in jobs if x['Job_ID'] == j))
                if job['State'] != 'RUNNING':
                    break
                time.sleep(0.05)
            assert job['State'] == 'COMPLETED', job
            restored = h.BASE_TMP + '/restored-%d' % trial
            r = subprocess.run([os.environ.get('WB_BACKUP_BIN', str(pathlib.Path(__file__).resolve().parents[1] / 'target/release/wodenbase-backup')), 'restore', '--repository', repo, '--base', job['Base_ID'], '--data-dir', restored, '--writable'], capture_output=True, text=True, timeout=90)
            if r.returncode:
                raise RuntimeError(r.stdout + r.stderr)
            rs = h.WbInstance('mixed-restored', data_dir=restored, env_extra={'WB_MEMORY_TARGET': '1G'}).start()
            try:
                rc = rs.connect()
                assert h.query(rc, "SELECT COUNT(*) FROM bk WHERE s='rollback' OR id>=2000000") == ((0,),)
                n = h.query(rc, 'SELECT COUNT(*) FROM bk')[0][0]
                assert n == h.query(rc, 'SELECT COUNT(*) FROM bk FORCE INDEX(idx_k) WHERE k>=0')[0][0]
                ids = set((x[0] for x in h.query(rc, 'SELECT id FROM bk WHERE id>=500000')))
                assert ids <= committed, ids - committed
                assert not ids & rolled
                assert h.query(rc, 'SELECT COUNT(*) FROM bk WHERE id<=10000') == ((10000,),)
                print('02 trial', trial, 'base', job['Base_ID'], 'rows', n, 'committed', len(ids), 'ghosts', 0, 'index/heap equal', flush=True)
                rc.close()
            finally:
                rs.stop()
        print('02 worker ledger', len(committed), len(rolled), 'unexpected errors', errors[:5], flush=True)
        assert committed and rolled, 'concurrent writers did not exercise commit and rollback'
        assert not errors
    finally:
        stop.set()
        for t in locals().get('ts', []):
            t.join(70)
        c.close()
        s.stop()


if __name__ == '__main__':
    main()
