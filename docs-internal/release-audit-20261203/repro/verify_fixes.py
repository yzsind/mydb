#!/usr/bin/env python3
"""Assertion-based local verification; use a disposable mydb data directory."""
import argparse, json, socket, struct, time, threading
from pathlib import Path
import pymysql

p = argparse.ArgumentParser()
p.add_argument('--port', type=int, required=True)
p.add_argument('--output', required=True)
a = p.parse_args()
results = []
def connect(**kw):
    return pymysql.connect(host='127.0.0.1', port=a.port, user='root', password='root', database='test', autocommit=True, read_timeout=15, **kw)
def check(name, f):
    try:
        detail = f()
        results.append(dict(name=name, passed=True, detail=detail))
    except Exception as e:
        results.append(dict(name=name, passed=False, detail=str(e)))
    print(json.dumps(results[-1], ensure_ascii=False), flush=True)
def sql(q):
    with connect() as c, c.cursor() as s:
        s.execute(q)
        return s.fetchall()
def set_partition():
    with connect() as c, c.cursor() as s:
        s.execute("SET sql_mode=''")
        s.execute('DROP TABLE IF EXISTS r_set')
        members = ','.join("'m%d'" % n for n in list(range(64))+[0])
        s.execute(f'CREATE TABLE r_set(id INT,s SET({members}),PRIMARY KEY(id,s)) PARTITION BY KEY(s) PARTITIONS 4')
        s.execute("INSERT INTO r_set VALUES(1,'m0'),(2,'m63')")
        s.execute('SELECT id FROM r_set ORDER BY id')
        assert s.fetchall() == ((1,),(2,))
def auto_param():
    with connect() as c, c.cursor() as s:
        for q in ['DROP TABLE IF EXISTS r_ap', 'CREATE TABLE r_ap(id INT PRIMARY KEY,doc JSON,state INT)', '''INSERT INTO r_ap VALUES(1,'{"Type":"A","type":"B"}',0),(2,'{"Type":"A","type":"B"}',0)''', "UPDATE r_ap SET state=11 WHERE id=1 AND JSON_UNQUOTE(JSON_EXTRACT(doc,'$.Type'))='A'", "UPDATE r_ap SET state=22 WHERE id=2 AND JSON_UNQUOTE(JSON_EXTRACT(doc,'$.type'))='A'"]:
            s.execute(q)
        s.execute('SELECT id,state FROM r_ap ORDER BY id')
        rows=s.fetchall()
        assert rows==((1,11),(2,0)), rows
def half_close():
    sql('DROP TABLE IF EXISTS r_commit'); sql('CREATE TABLE r_commit(id INT PRIMARY KEY)')
    errors=[]
    for i in range(12):
        c=connect(ssl_disabled=i < 6)
        with c.cursor() as s:
            s.execute('BEGIN'); s.execute('INSERT INTO r_commit VALUES(%s)',(i,))
        c._execute_command(3, 'COMMIT')
        # SSLSocket.shutdown() clears its TLS decoder. Invoke the socket
        # operation directly so the read side can still decode the response.
        socket.socket.shutdown(c._sock, socket.SHUT_WR)
        try: c._read_packet().check_error()
        except Exception as e: errors.append(str(e))
        c.close()
    count=sql('SELECT COUNT(*) FROM r_commit')[0][0]
    assert count==12 and not errors, (count,errors)
    return 'plain 6/6 and TLS 6/6 committed with OK responses'

def metadata():
    sql('DROP PROCEDURE IF EXISTS r_meta')
    sql('CREATE PROCEDURE r_meta() BEGIN SELECT 1 AS a,2 AS b; END')
    with connect(client_flag=0x02000000) as c:
        c._execute_command(3,'CALL r_meta()')
        head=c._read_packet().get_all_data()
        assert head==b'\x02\x01',head.hex()
    return head.hex()
def nullable_long_data():
    sql('DROP TABLE IF EXISTS r_long'); sql('CREATE TABLE r_long(v LONGBLOB)')
    with connect() as c:
        c._execute_command(0x16,'INSERT INTO r_long VALUES(?)')
        h=c._read_packet().get_all_data(); assert h[0]==0,h.hex()
        stmt_id=struct.unpack_from('<I',h,1)[0]
        columns,params=struct.unpack_from('<HH',h,5)
        for n in (params,columns):
            if n:
                for _ in range(n): c._read_packet()
                c._read_packet()
        c._execute_command(0x18,struct.pack('<IH',stmt_id,0)+b'longdata')
        c._execute_command(0x17,struct.pack('<IBI',stmt_id,0,1)+b'\x01\x01\xfc\x00')
        c._read_packet().check_error()
    rows=sql('SELECT v IS NULL FROM r_long')
    assert rows==((1,),),rows
def diagnostic_variables():
    with connect() as c, c.cursor() as s:
        for sql in ['SELECT@@warning_count','SELECT@@session.warning_count','SELECT(@@warning_count)','SELECT/**/@@warning_count']:
            s.execute("SELECT CAST('x' AS SIGNED)");s.fetchall();s.execute(sql)
            rows=s.fetchall(); assert rows==((1,),),(sql,rows)
def credential_processlist():
    with connect() as worker, connect() as observer:
        with worker.cursor() as q:
            q.execute('SELECT CONNECTION_ID()'); connection_id=q.fetchone()[0]
        failures=[]
        def run():
            try:
                with worker.cursor() as q:
                    q.execute("SELECT KEYRING_KEY_STORE(CONCAT('r_credential_',SLEEP(0.4)),'AES','r_credential_secret')")
            except Exception as e: failures.append(str(e))
        thread=threading.Thread(target=run); thread.start(); observed=[]
        while thread.is_alive():
            with observer.cursor(pymysql.cursors.DictCursor) as q:
                q.execute('SHOW FULL PROCESSLIST')
                observed.extend(str(row['Info']) for row in q.fetchall() if int(row['Id'])==connection_id and row.get('Info'))
                q.execute('SELECT INFO FROM information_schema.processlist WHERE ID=%s',(connection_id,))
                observed.extend(str(row['INFO']) for row in q.fetchall() if row.get('INFO'))
            time.sleep(.005)
        thread.join()
        with observer.cursor() as q:q.execute("SELECT KEYRING_KEY_REMOVE('r_credential_0')")
        assert not failures,failures
        assert any('redacted credential' in text for text in observed),observed[:2]
        assert not any('r_credential_secret' in text for text in observed),observed[:2]
        return f'{len(observed)} redacted snapshots'
def self_kill_query():
    with connect() as c, c.cursor() as s:
        s.execute('SELECT CONNECTION_ID()'); connection_id=s.fetchone()[0]
        try: s.execute(f'KILL QUERY {connection_id}')
        except pymysql.MySQLError as e: assert e.args[0]==1317,e
        else: raise AssertionError('KILL QUERY self returned OK')
        s.execute('SELECT 7'); assert s.fetchone()[0]==7
check('set_key_partition',set_partition)
check('auto_param_json_case',auto_param)
check('commit_after_half_close',half_close)
check('call_metadata_header',metadata)
check('null_overrides_long_data',nullable_long_data)
check('select_adjacent_variables',lambda:sql('SELECT@@version'))
check('self_kill_query_error',self_kill_query)
check('credential_processlist',credential_processlist)
check('diagnostic_variable_token_boundaries',diagnostic_variables)
Path(a.output).write_text(json.dumps(results,ensure_ascii=False,indent=2))
raise SystemExit(0 if all(r['passed'] for r in results) else 1)
