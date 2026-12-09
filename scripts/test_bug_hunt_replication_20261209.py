#!/usr/bin/env python3
"""Verify streamed XA commit/rollback and later DDL after replica SIGKILL/restart. Build release wodenbase first or set WB_BIN. Uses isolated local instances under /tmp/mydb."""

def main():
    import pathlib
    import tempfile
    import os
    import sys
    import signal
    sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
    import test_pre_release_audit_202612_protocol as h
    base = '/tmp/mydb/bug-hunt-followup-20261209'
    os.makedirs(base, exist_ok=True)
    h.BASE_TMP = tempfile.mkdtemp(prefix='integration-', dir=base)
    port = h.find_free_port()
    common = {'WB_REPL_AUTH_TOKEN': 'hunt1209-xa-local-token', 'WB_REPL_BIND_HOST': '127.0.0.1', 'WB_MEMORY_TARGET': '1G'}
    m = h.WbInstance('xa-master', env_extra={**common, 'WB_ROLE': 'master', 'WB_REPL_PORT': str(port)}).start()
    r = None
    q = h.query
    try:
        c = m.connect()
        q(c, 'CREATE TABLE t(id INT PRIMARY KEY)')
        q(c, 'INSERT INTO t VALUES(1)')
        r = h.WbInstance('xa-replica', env_extra={**common, 'WB_ROLE': 'replica', 'WB_REPL_PORT': str(h.find_free_port()), 'WB_REPL_MASTER_HOST': '127.0.0.1', 'WB_REPL_MASTER_PORT': str(port)}).start(45)
        for decision in ['ROLLBACK', 'COMMIT']:
            q(c, "XA START 'x'")
            q(c, 'INSERT INTO t VALUES(2)')
            q(c, "XA END 'x'")
            q(c, "XA PREPARE 'x'")
            target = h.status(c, 'SHOW WB MASTER STATUS')['Current_LSN']
            rc = r.connect()
            h.wait(lambda: int(h.status(rc, 'SHOW WB REPLICA STATUS')['Applied_LSN']) >= int(target), timeout=20)
            rc.close()
            r.restart(sig=signal.SIGKILL)
            rc = r.connect()
            assert len(q(rc, 'XA RECOVER')) == 1
            q(c, 'XA ' + decision + " 'x'")
            target = h.status(c, 'SHOW WB MASTER STATUS')['Current_LSN']
            h.wait(lambda: int(h.status(rc, 'SHOW WB REPLICA STATUS')['Applied_LSN']) >= int(target), timeout=30)
            assert not q(rc, 'XA RECOVER')
            assert q(rc, 'SELECT * FROM t ORDER BY id') == (((1,),) if decision == 'ROLLBACK' else ((1,), (2,)))
            q(c, 'DROP TABLE t')
            q(c, 'CREATE TABLE t(id INT PRIMARY KEY)')
            q(c, 'INSERT INTO t VALUES(1)')
            target = h.status(c, 'SHOW WB MASTER STATUS')['Current_LSN']
            h.wait(lambda: int(h.status(rc, 'SHOW WB REPLICA STATUS')['Applied_LSN']) >= int(target), timeout=30)
            assert q(rc, 'SELECT * FROM t') == ((1,),)
            print('17 recovered XA', decision, 'data, XA registry, locks, subsequent DDL and applied LSN passed', flush=True)
            rc.close()
        c.close()
    finally:
        if r:
            r.stop()
        m.stop()


if __name__ == '__main__':
    main()
