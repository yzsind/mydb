#!/usr/bin/env python3
"""Verify against the disposable local oracle/replica created for this audit."""
import argparse,json,time
from pathlib import Path
import pymysql
p=argparse.ArgumentParser();p.add_argument('--port',type=int,required=True);p.add_argument('--source-port',type=int,default=4938);p.add_argument('--output',required=True);a=p.parse_args()
source=pymysql.connect(host='127.0.0.1',port=a.source_port,user='root',autocommit=True)
r=pymysql.connect(host='127.0.0.1',port=a.port,user='root',password='root',autocommit=True)
def src(sql):
 with source.cursor() as s:s.execute(sql);return s.fetchall()
def query(sql):
 with r.cursor(pymysql.cursors.DictCursor) as s:s.execute(sql);return s.fetchall()
def wait(n,stopped=False):
 deadline=time.monotonic()+20
 while time.monotonic()<deadline:
  status=query('SHOW REPLICA STATUS')[0]
  try: count=query('SELECT COUNT(*) AS n FROM r_rep.t')[0]['n']
  except Exception:count=0
  if count==n and status['Replica_IO_Running']=='Yes' and (not stopped or status['Replica_SQL_Running']=='No'):return status
  time.sleep(.05)
 raise AssertionError((n,count,status))
query(f"CHANGE REPLICATION SOURCE TO SOURCE_HOST='127.0.0.1',SOURCE_PORT={a.source_port},SOURCE_USER='repl',SOURCE_PASSWORD='replpass',SOURCE_AUTO_POSITION=1")
query('START REPLICA');wait(2)
for statement,n in [('FLUSH TABLES',3),('FLUSH STATUS',4)]:
 src(statement);src(f'INSERT INTO r_rep.t VALUES({n})');wait(n)
query('STOP REPLICA SQL_THREAD')
gtid=src('SELECT @@GLOBAL.gtid_executed')[0][0];sid,interval=gtid.split(':',1);next_gno=int(interval.split('-')[-1])+1
query(f"START REPLICA SQL_THREAD UNTIL SQL_AFTER_GTIDS='{sid}:{next_gno}'")
src('INSERT INTO r_rep.t VALUES(5)');src('INSERT INTO r_rep.t VALUES(6)')
status=wait(5,True)
query('START REPLICA SQL_THREAD');wait(6)
out={'flush_status_and_tables':'passed','until_io':status['Replica_IO_Running'],'until_sql':status['Replica_SQL_Running'],'until_rows':5,'resumed_rows':6}
Path(a.output).write_text(json.dumps(out,indent=2));print(json.dumps(out));r.close();source.close()
