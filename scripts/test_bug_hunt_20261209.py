#!/usr/bin/env python3
"""Real-client regressions for the December 9 bug hunt.

Requires PyMySQL and mysql-connector-python. Build release binaries first,
or set WB_BIN. Uses isolated directories and ports under /tmp/mydb.
"""

def main():
    import os
    import sys
    import time
    import pathlib
    import tempfile
    sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
    import test_pre_release_audit_202612_protocol as h
    import pymysql
    import mysql.connector
    base = '/tmp/mydb/bug-hunt-followup-20261209'
    os.makedirs(base, exist_ok=True)
    h.BASE_TMP = tempfile.mkdtemp(prefix='clients-', dir=base)
    s = h.WbInstance('clients', env_extra={'WB_MEMORY_TARGET': '1G'}).start()
    c = s.connect()
    q = lambda x: h.query(c, x)

    def error(sql, code):
        try:
            q(sql)
        except pymysql.Error as e:
            assert e.args[0] == code, (sql, e)
            return str(e)
        raise AssertionError('unexpected success: ' + sql)
    try:
        q('SET GLOBAL wb_undo_retention_ms=600000')
        q('CREATE TABLE t(id INT PRIMARY KEY,v INT)')
        q('INSERT INTO t VALUES(1,1),(2,2),(3,3)')
        time.sleep(0.01)
        ts = str(q('SELECT NOW(6)')[0][0])
        time.sleep(0.01)
        q('UPDATE t SET v=99')
        q("SET @ts='%s'" % ts)
        assert q("SELECT v FROM t FOR SYSTEM_TIME AS OF '%s' WHERE id=1" % ts) == ((1,),)
        error('SELECT v FROM t FOR SYSTEM_TIME AS OF @ts WHERE id=1', -15494)
        error('SELECT v FROM t FOR SYSTEM_TIME AS OF NULL WHERE id=1', -15494)
        b = mysql.connector.connect(host='127.0.0.1', port=s.port, user='root', password='root', database='test', autocommit=True, use_pure=True)
        p = b.cursor(prepared=True)
        p.execute('SELECT v FROM t FOR SYSTEM_TIME AS OF %s WHERE id=%s', (ts, 1))
        assert p.fetchall() == [(1,)]
        for d in ['SHOW WARNINGS', 'SHOW ERRORS', 'SHOW COUNT(*) WARNINGS', 'SHOW COUNT(*) ERRORS']:
            q('SELECT SQL_CALC_FOUND_ROWS * FROM t LIMIT 1')
            q(d)
            assert q('SELECT FOUND_ROWS()') == ((3,),), d
            p.execute('SELECT SQL_CALC_FOUND_ROWS * FROM t LIMIT 1')
            p.fetchall()
            h.query(b, d)
            p.execute('SELECT FOUND_ROWS()')
            assert p.fetchall() == [(3,)], d
        q('CREATE TEMPORARY TABLE temp(id INT PRIMARY KEY,v INT)')
        for sql in ['INSERT INTO temp VALUES(1,1)', 'INSERT INTO temp SELECT 2,2', 'UPDATE temp SET v=v+1', 'REPLACE INTO temp VALUES(1,7)', 'DELETE FROM temp']:
            q(sql)
        h.query(b, 'CREATE TEMPORARY TABLE bp(id INT PRIMARY KEY,v INT)')
        p.execute('INSERT INTO bp VALUES(%s,%s)', (1, 2))
        assert p.rowcount == 1
        p.execute('UPDATE bp SET v=%s WHERE id=%s', (3, 1))
        assert p.rowcount == 1
        p.execute('SELECT v FROM bp')
        assert p.fetchall() == [(3,)]
        error('RENAME TABLE t TO t', 1050)
        error('RENAME TABLE t TO T', 1050)
        error('RENAME TABLE missing TO missing', 1146)
        for sql in ['CREATE GRAPH g ANY PROPERTY GRAPH', 'SESSION SET GRAPH g', 'INSERT (:N {id:1})', 'DROP GRAPH g']:
            q(sql)
        assert '__wb_graph_' not in error('MATCH (n) RETURN COUNT(*)', 1146)
        p.close()
        b.close()
        q("CREATE USER 'cap'@'%' IDENTIFIED BY 'cap'")
        q('SET GLOBAL max_connections=2')
        time.sleep(0.1)
        cc = s.connect(user='cap', password='cap', database=None)
        try:
            try:
                s.connect(user='cap', password='cap', database=None)
            except pymysql.Error as e:
                assert e.args[0] == 1040
            else:
                raise AssertionError('ordinary cap bypassed')
            admins = []
            for i in range(10):
                admins.append(s.connect(database=None))
            try:
                s.connect(database=None)
            except pymysql.Error as e:
                assert e.args[0] == 1040
            else:
                raise AssertionError('admin reserve unbounded')
            for a in admins:
                a.close()
        finally:
            cc.close()
            q('SET GLOBAL max_connections=1000')
        print('PASS: text/binary temporal, NULL/error, temp DML, diagnostic FOUND_ROWS, rename, graph and bounded ordinary/admin connections', flush=True)
    finally:
        c.close()
        s.stop()
if __name__ == '__main__':
    main()
