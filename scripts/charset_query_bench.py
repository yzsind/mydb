#!/usr/bin/env python3
"""Alternate two builds on identical general text workloads and enforce a 5% gate.

Both servers use strict durability and isolated data directories under /tmp/mydb.
SQL fingerprints must match before any timing is accepted. No MySQL oracle is
needed here: use verify_mainstream_charsets.py separately for compatibility.
"""
import argparse
import concurrent.futures
from decimal import Decimal
from pymysql.constants import FIELD_TYPE
import hashlib
import json
import os
from pathlib import Path
import platform
import statistics
import subprocess
import time

from test_native_readiness import Servers, free_port, query

DDL = '''CREATE TABLE texts(id INT PRIMARY KEY,
 a VARCHAR(96) COLLATE utf8mb4_0900_ai_ci,
 u VARCHAR(96) COLLATE utf8mb4_0900_ai_ci,
 l VARCHAR(96) CHARACTER SET latin1 COLLATE latin1_swedish_ci,
 g VARCHAR(96) CHARACTER SET gbk COLLATE gbk_bin,
 b VARCHAR(96) CHARACTER SET gb18030 COLLATE gb18030_bin)'''
CASES = [
 ('scan.utf8_ascii', "SELECT COUNT(*) FROM texts WHERE a LIKE '%Abc%'"),
 ('scan.utf8_mixed', "SELECT COUNT(*) FROM texts WHERE u LIKE '%数据%'"),
 ('scan.gbk', "SELECT COUNT(*) FROM texts WHERE g LIKE '%数据%'"),
 ('scan.gb18030', "SELECT COUNT(*) FROM texts WHERE b LIKE '%😀%'"),
 ('group.utf8_bin', "SELECT COUNT(DISTINCT CONCAT(u COLLATE utf8mb4_bin,'/')) FROM texts"),
 ('group.utf8_general', "SELECT COUNT(DISTINCT CONCAT(u COLLATE utf8mb4_general_ci,'/')) FROM texts"),
 ('group.utf8_general_ascii', "SELECT COUNT(DISTINCT CONCAT(a COLLATE utf8mb4_general_ci,'/')) FROM texts"),
 ('group.utf8_unicode', "SELECT COUNT(DISTINCT CONCAT(u COLLATE utf8mb4_unicode_ci,'/')) FROM texts"),
 ('group.latin1', "SELECT COUNT(DISTINCT CONCAT(l,'/')) FROM texts"),
 ('group.gbk', "SELECT COUNT(DISTINCT CONCAT(g,'/')) FROM texts"),
 ('group.gb18030', "SELECT COUNT(DISTINCT CONCAT(b,'/')) FROM texts"),
 ('case.utf8', "SELECT COUNT(DISTINCT LOWER(CONCAT(u,'/'))) FROM texts"),
 ('case.latin1', "SELECT COUNT(DISTINCT UPPER(CONCAT(l,'/'))) FROM texts"),
 ('convert.gbk', "SELECT SUM(LENGTH(CONVERT(u USING gbk))) FROM texts"),
 ('convert.latin1', "SELECT SUM(LENGTH(CONVERT(l USING latin1))) FROM texts"),
 ('sort.utf8_mixed', "SELECT id FROM texts IGNORE INDEX(iu) ORDER BY u,id LIMIT 100"),
 ('sort.latin1', "SELECT id FROM texts IGNORE INDEX(il) ORDER BY l,id LIMIT 100"),
 ('index.utf8_prefix', "SELECT COUNT(*) FROM texts WHERE u LIKE 'grp0007/%'"),
 ('index.latin1_range', "SELECT COUNT(*) FROM texts WHERE l>='grp0007/' AND l<'grp0010/'"),
 ('index.gbk_prefix', "SELECT COUNT(*) FROM texts WHERE g LIKE '组0007/%'"),
 ('index.gbk_range', "SELECT COUNT(*) FROM texts WHERE g>='组0007/' AND g<'组0010/'"),
 ('join.utf8', "SELECT COUNT(*) FROM texts t JOIN dimension d ON t.a=d.a WHERE d.id>=0"),
 ('result.utf8', "SELECT u FROM texts WHERE id BETWEEN 1 AND 1024 ORDER BY id"),
 ('result.latin1', "SELECT l FROM texts WHERE id BETWEEN 1 AND 1024 ORDER BY id"),
]


def digest(path):
    result = hashlib.sha256()
    with path.open('rb') as source:
        for chunk in iter(lambda: source.read(1 << 20), b''):
            result.update(chunk)
    return result.hexdigest()


def generate(path, rows):
    with path.open('w', encoding='utf8') as output:
        for number in range(1, rows + 1):
            group = number % 4096
            values = [str(number), f'grp{group:04d}/AbcDef0123456789/tail',
                      f'grp{group:04d}/数据库/数据/Abcé/tail',
                      f'grp{group:04d}/Café/Ångström€',
                      f'组{group:04d}/中文数据测试', f'组{group:04d}/中文数据测试/😀']
            output.write('\t'.join(values) + '\n')


def cpu(process):
    # macOS and Linux ps expose cumulative CPU and resident bytes without
    # instrumenting the server's hot paths.
    return subprocess.check_output(['ps','-o','time=,rss=','-p',str(process.pid)], text=True).strip()


def configure_client(client):
    client.use_unicode = False
    # PyMySQL's default Decimal converter rejects raw bytes when Unicode
    # conversion is disabled. Preserve wire bytes for strings and parse only
    # numeric result fields, identically for both servers.
    def decimal(value):
        return Decimal(value.decode('ascii') if isinstance(value, bytes) else value)
    client.decoders[FIELD_TYPE.DECIMAL] = decimal
    client.decoders[FIELD_TYPE.NEWDECIMAL] = decimal


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--baseline', required=True, type=Path)
    parser.add_argument('--candidate', required=True, type=Path)
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--rows', type=int, default=1_000_000)
    parser.add_argument('--samples', type=int, default=9)
    parser.add_argument('--only', default='')
    parser.add_argument('--reuse', action='store_true')
    args = parser.parse_args()
    root = args.output.resolve()
    if not root.is_relative_to(Path('/tmp/mydb').resolve()):
        parser.error('--output must be below /tmp/mydb')
    if args.samples < 9 or args.rows < 1:
        parser.error('require at least 9 samples and a positive row count')
    root.mkdir(parents=True, exist_ok=args.reuse)
    (root / 'tmp').mkdir(exist_ok=True)
    dataset = root / 'texts.tsv'
    if not args.reuse:
        generate(dataset, args.rows)
    stamp = time.strftime('%Y%m%d-%H%M%S')
    report = dict(platform=platform.platform(), rows=args.rows, dataset_sha256=digest(dataset),
                  source_head=subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip(),
                  source_diff=subprocess.check_output(['git','diff','--stat'],text=True),
                  source_status=subprocess.check_output(['git','status','--short'],text=True),
                  untracked_sha256={str(path):digest(path) for path in
                    map(Path,subprocess.check_output(['git','ls-files','--others','--exclude-standard'],text=True).splitlines())
                    if path.is_file()},
                  binaries={name:dict(path=str(path.resolve()),sha256=digest(path.resolve()))
                            for name,path in [('baseline',args.baseline),('candidate',args.candidate)]},
                  build_profile='unchanged Cargo release profile', samples=args.samples, warmups=2,
                  configuration=dict(durability='strict',memory_target='2G',buffer_pool_pages=65536),
                  servers={},cases=[],new_cases=[])
    output = root / f'results-{stamp}.json'

    def save():
        output.write_text(json.dumps(report,indent=2,default=str)+'\n')

    groups, connections, processes, ports = {}, {}, {}, {}
    try:
        for name,binary in [('baseline',args.baseline),('candidate',args.candidate)]:
            groups[name] = Servers(binary.resolve(), root)
            ports[name] = free_port()
            process, connection = groups[name].start(name, ports[name],
                dict(WB_BUFFER_POOL_PAGES='65536',WB_MEMORY_TARGET='2G',
                     WB_DISK_RECOVERY_RESERVE_BYTES='0',TMPDIR=str(root / 'tmp'),
                     WB_CHECKPOINT_INTERVAL_MS='600000',WB_SLOW_QUERY_LOG='OFF'))
            configure_client(connection)
            connections[name],processes[name] = [connection],process
            if not args.reuse:
                query(connection,"SET GLOBAL secure_file_priv='"+str(root)+"'")
                query(connection,DDL)
                start = time.perf_counter()
                query(connection,f"LOAD DATA INFILE '{dataset}' INTO TABLE texts CHARACTER SET utf8mb4")
                load = time.perf_counter()-start
                assert not query(connection,'SHOW WARNINGS')
                for column in ['u','l','g','b']:
                    query(connection,f'CREATE INDEX i{column} ON texts({column})')
                query(connection,'CREATE TABLE dimension(a VARCHAR(96) PRIMARY KEY,id INT)')
                query(connection,'INSERT INTO dimension SELECT a,MIN(id) FROM texts GROUP BY a')
                report['servers'][name] = dict(load_seconds=load)
                print(name,'load',load,flush=True)
            else:
                report['servers'][name] = {}
            assert query(connection,'SELECT COUNT(*) FROM texts')[0][0] == args.rows
            query(connection,'ANALYZE TABLE texts')
            query(connection,'ANALYZE TABLE dimension')
            report['servers'][name]['cpu_rss_before'] = cpu(process)
            for _ in range(7):
                client = groups[name].connect(ports[name])
                configure_client(client)
                connections[name].append(client)
            save()
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
            for concurrency in [1,8]:
                for label,sql in CASES:
                    if args.only and args.only not in label:
                        continue
                    # Result conversion is a separate protocol workload.
                    for clients in connections.values():
                        for client in clients:
                            query(client, "SET character_set_results=" + ('latin1' if label == 'result.latin1' else 'utf8mb4'))
                    fingerprints = {name:repr(query(clients[0],sql)) for name,clients in connections.items()}
                    if len(set(fingerprints.values())) != 1:
                        raise AssertionError((label,fingerprints))
                    case = dict(name=label,sql=sql,concurrency=concurrency,
                                fingerprint=hashlib.sha256(next(iter(fingerprints.values())).encode()).hexdigest(),
                                samples={name:[] for name in connections})
                    if label.startswith('index.'):
                        case['plans']={name:repr(query(clients[0],'EXPLAIN '+sql)) for name,clients in connections.items()}
                    warmups=[]
                    for clients in connections.values():
                        for _ in range(2):
                            warmup_start=time.perf_counter()
                            futures=[pool.submit(query,client,sql) for client in clients[:concurrency]]
                            for future in futures: future.result()
                            warmups.append(time.perf_counter()-warmup_start)
                    # Batch short requests to reduce scheduler/socket noise while
                    # keeping identical work and client counts for both builds.
                    batch=max(1,min(32,int(.1/max(warmups))))
                    case['queries_per_client_sample']=batch
                    for sample in range(args.samples):
                        order = ['baseline','candidate'] if sample % 2 == 0 else ['candidate','baseline']
                        for name in order:
                            def timed(client):
                                start = time.perf_counter()
                                for _ in range(batch):
                                    value = query(client,sql)
                                    assert repr(value)==fingerprints[name]
                                return (time.perf_counter()-start)/batch,value
                            start=time.perf_counter()
                            values=[future.result() for future in [pool.submit(timed,client)
                                    for client in connections[name][:concurrency]]]
                            wall=time.perf_counter()-start
                            assert all(repr(value)==fingerprints[name] for _,value in values)
                            case['samples'][name].append(dict(wall=wall,latency=[elapsed for elapsed,_ in values]))
                    case['metrics'] = {}
                    for name,samples in case['samples'].items():
                        latencies=sorted(elapsed for sample in samples for elapsed in sample['latency'])
                        case['metrics'][name]=dict(median_latency=statistics.median(latencies),
                            p95_latency=latencies[min(len(latencies)-1,int(len(latencies)*.95))],
                            throughput=concurrency*batch/statistics.median(sample['wall'] for sample in samples))
                    before,after=case['metrics']['baseline'],case['metrics']['candidate']
                    case['latency_ratio']=after['median_latency']/before['median_latency']
                    case['throughput_ratio']=after['throughput']/before['throughput']
                    case['passed_gate']=case['latency_ratio']<=1.05 and case['throughput_ratio']>=.95
                    report['cases'].append(case)
                    print(label,concurrency,'latency',round(case['latency_ratio'],3),
                          'throughput',round(case['throughput_ratio'],3),flush=True)
                    save()
        for name,process in processes.items():
            report['servers'][name]['cpu_rss_paired_after']=cpu(process)
        if not args.only:
            # These collations were unsupported by the baseline. Record their
            # absolute SQL cost separately from the existing-workload gate.
            new_cases = [
                ('group.gbk_chinese', "SELECT COUNT(DISTINCT CONCAT(g COLLATE gbk_chinese_ci,'/')) FROM texts"),
                ('group.gb18030_chinese', "SELECT COUNT(DISTINCT CONCAT(b COLLATE gb18030_chinese_ci,'/')) FROM texts"),
                ('sort.gbk_chinese', "SELECT id FROM texts IGNORE INDEX(ig) ORDER BY g COLLATE gbk_chinese_ci,id LIMIT 100"),
                ('sort.gb18030_chinese', "SELECT id FROM texts IGNORE INDEX(ib) ORDER BY b COLLATE gb18030_chinese_ci,id LIMIT 100"),
            ]
            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
                for concurrency in [1,8]:
                    for label,sql in new_cases:
                        clients=connections['candidate'][:concurrency]
                        for client in clients: query(client,'SET character_set_results=utf8mb4')
                        fingerprint=repr(query(clients[0],sql))
                        def timed_new(client):
                            start=time.perf_counter()
                            value=query(client,sql)
                            assert repr(value)==fingerprint
                            return time.perf_counter()-start
                        for _ in range(2): list(pool.map(timed_new,clients))
                        samples=[]
                        for _ in range(args.samples):
                            start=time.perf_counter()
                            latencies=list(pool.map(timed_new,clients))
                            samples.append(dict(wall=time.perf_counter()-start,latency=latencies))
                        latencies=sorted(x for sample in samples for x in sample['latency'])
                        case=dict(name=label,sql=sql,concurrency=concurrency,samples=samples,
                            fingerprint=hashlib.sha256(fingerprint.encode()).hexdigest(),
                            median_latency=statistics.median(latencies),
                            p95_latency=latencies[min(len(latencies)-1,int(len(latencies)*.95))],
                            throughput=concurrency/statistics.median(x['wall'] for x in samples))
                        report['new_cases'].append(case)
                        print(label,concurrency,'candidate median',round(case['median_latency'],6),flush=True)
                        save()
        for name,process in processes.items():
            report['servers'][name]['cpu_rss_after']=cpu(process)
        report['passed_gate']=all(case['passed_gate'] for case in report['cases'])
        save()
    finally:
        for server in groups.values(): server.close()
        save()
    print(output,flush=True)
    if not report.get('passed_gate'):
        raise SystemExit(1)


if __name__=='__main__':
    main()
