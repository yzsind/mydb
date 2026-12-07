#!/usr/bin/env python3
"""Verify release packages, SQL, crash recovery and offline backup natively."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import tarfile
import time
import tomllib
import zipfile
from release_archive import backup_executable_sizes, package_prefix, runtime_files, validate_archive_paths


def sha256(path):
    with path.open('rb') as source:
        return hashlib.file_digest(source, 'sha256').hexdigest()


def require(condition, message):
    if not condition:
        raise ValueError(message)


def verify_backup_entrypoints(binaries, root, env):
    work = root / 'offline backup \u6d4b\u8bd5'
    work.mkdir()
    offline_env = dict(env, MYDB_PORT='invalid', MYDB_DATA_DIR=str(work / 'server-data'))
    launcher = Path(binaries['mydb-backup'])

    def invoke(command):
        result = subprocess.run(command, env=offline_env, cwd=work, capture_output=True,
                                text=True, encoding='utf-8', timeout=90)
        return result.returncode, result.stdout, result.stderr

    def compare(args, expected_code):
        actual = invoke([launcher, *args])
        direct = invoke([binaries['mydb'], 'backup', *args])
        require(actual == direct and actual[0] == expected_code, (args, actual, direct))
        return actual

    help_result = compare(['--help'], 0)
    require('mydb-backup restore' in help_result[1], 'backup help missing restore')
    if os.name != 'nt':
        alias = work / 'backup alias'
        alias.symlink_to(launcher)
        require(invoke([alias, '--help']) == help_result, 'backup launcher failed through a symlink')
    error = compare(['unknown-command'], 1)[2]
    require('unknown/retired backup command' in error and '(HY000)' in error, error)
    repo = work / 'backup repository'
    compare(['init', '--repository', repo], 0)
    require('verified 0 published bases' in compare(['verify', '--repository', repo], 0)[1],
            'offline verification did not report the empty repository')
    require(not (work / 'server-data').exists(), 'offline command initialized server data')

    offline_env['PATH'] = str(launcher.parent) + os.pathsep + offline_env.get('PATH', '')
    orphan = work / launcher.name
    shutil.copy2(launcher, orphan)
    code, stdout, stderr = invoke([orphan, '--help'])
    require(code == 1 and not stdout and 'cannot start companion' in stderr, (code, stdout, stderr))


def wait_backup_job(sql, statement):
    job_id = sql(statement).split('\t', 1)[0]
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        for row in sql('SHOW MYDB BACKUP JOBS').splitlines():
            fields = row.split('\t')
            if fields[0] == job_id:
                if fields[2] == 'COMPLETED':
                    return fields
                require(fields[2] == 'RUNNING', f'backup job failed: {row}')
        time.sleep(.1)
    raise TimeoutError(f'backup job {job_id}: {statement}')


def verify_deep_expressions(sql):
    """Exercise deep expression shapes through the packaged server and client."""
    sql("CREATE TABLE release_deep(c VARCHAR(20)); INSERT INTO release_deep VALUES('2020-01-01')")
    depth = 1000

    def nested(function, leaf, tail=''):
        return f'{function}(' * depth + leaf + f'{tail})' * depth

    replace = nested('REPLACE', 'c', ",'a','b'")
    concat = nested('CONCAT', 'c', ",'a'")
    shapes = [
        (f'LENGTH({replace})', '10'),
        (f'LENGTH({concat})', str(10 + depth)),
        (nested('ABS', 'LENGTH(c)'), '10'),
        (f"LENGTH({nested('UPPER', 'c')})", '10'),
        (nested('IFNULL', 'LENGTH(c)', ',0'), '10'),
        ('CASE WHEN LENGTH(c)=0 THEN 0 ELSE ' * depth + '1' + ' END' * depth, '1'),
        ('+'.join(['LENGTH(c)'] * depth), str(10 * depth)),
    ]
    for expression, expected in shapes:
        require(sql(f'SELECT {expression} FROM release_deep') == expected,
                f'deep expression mismatch: {expression[:80]}')
    require(sql(f"SELECT COUNT(*) FROM release_deep WHERE {nested('ABS', 'LENGTH(c)')} > 0") == '1',
            'deep predicate mismatch')
    require(sql('SELECT ' + '(SELECT ' * 62 + '1' + ')' * 62) == '1',
            'nested scalar subqueries failed')
    try:
        sql('SELECT ' + 'ABS(' * (depth + 30) + '1' + ')' * (depth + 30))
    except subprocess.CalledProcessError as error:
        require('1436' in error.output and 'HY000' in error.output,
                f'unexpected deep-expression error: {error.output}')
    else:
        raise ValueError('excessive expression nesting was accepted')
    require(sql('SELECT 7') == '7', 'server did not remain available after deep expressions')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--package', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--manifest', type=Path, help='external platform build manifest')
    parser.add_argument('--files-only', action='store_true', help='verify files without executing platform binaries')
    parser.add_argument('--deep-expressions', action='store_true', help='also verify deep expressions through the packaged server')
    args = parser.parse_args()
    args.package = args.package.resolve()
    root = args.output.resolve()
    root.mkdir(parents=True, exist_ok=False)
    extracted = root / 'extracted'
    extracted.mkdir()
    prefix = args.package.name.removesuffix('.tar.gz').removesuffix('.zip')
    if args.package.suffix == '.zip':
        with zipfile.ZipFile(args.package) as archive:
            validate_archive_paths(archive.namelist(), prefix)
            archive.extractall(extracted)
    else:
        with tarfile.open(args.package) as archive:
            validate_archive_paths(archive.getnames(), prefix)
            archive.extractall(extracted, filter='data')
    payload = extracted / prefix
    manifest_path = args.manifest or args.package.with_name(prefix + '.build-manifest.json')
    manifest = json.loads(manifest_path.read_text())
    require(manifest['schema_version'] == 2, 'unsupported build manifest schema')
    version = manifest['version']
    require(package_prefix(version, manifest['host']) == prefix, 'archive name does not match manifest version and target')
    windows = 'windows' in manifest['host']
    files = manifest['files']
    require(files, 'manifest has no runtime files')
    actual = {p.relative_to(payload).as_posix() for p in payload.rglob('*') if p.is_file()}
    require(actual == set(files) == set(runtime_files(payload, windows=windows)), 'unexpected or missing runtime files')
    executable_sizes = backup_executable_sizes(payload, windows=windows)
    require(manifest.get('executable_sizes_bytes', executable_sizes) == executable_sizes, 'executable size mismatch')
    for name, expected in files.items():
        require(sha256(payload / name) == expected, f'runtime SHA-256 mismatch: {name}')
    for name, package, hash_key in [(f'mydb-{version}.Cargo.lock', 'mydb', 'cargo_lock_sha256'),
                                    (f'mydb-{version}-cli.Cargo.lock', 'mydb-cli', 'client_cargo_lock_sha256')]:
        path = args.package.parent / name
        require(sha256(path) == manifest[hash_key], f'lockfile SHA-256 mismatch: {name}')
        lock = tomllib.loads(path.read_text())
        require(next(p['version'] for p in lock['package'] if p['name'] == package) == version, f'lockfile version mismatch: {name}')
    result = {'version': version, 'package': args.package.name, 'sha256': sha256(args.package),
              'source_sha256': manifest['source_sha256'], 'head': manifest.get('head'),
              'manifest': manifest_path.name, 'manifest_sha256': sha256(manifest_path),
              'executable_sizes_bytes': executable_sizes,
              'checks': ['top-level-directory', 'slim-layout', 'backup-launcher-size', 'manifest-sha256', 'lockfile-versions'],
              'status': 'passed'}
    if args.files_only:
        result['execution'] = 'not-run-files-only'
        (root / 'result.json').write_text(json.dumps(result, indent=2) + '\n')
        print(json.dumps(result))
        return
    suffix = '.exe' if os.name == 'nt' else ''
    binaries = {name: str(payload / (name + suffix)) for name in ['mydb', 'mydb-cli', 'mydb-backup']}
    env = {k: v for k, v in os.environ.items() if not k.startswith('MYDB_')}
    env.update(MYDB_DATA_DIR=str(root / 'data'), MYDB_MEMORY_TARGET='512M',
               MYDB_ROOT_PASSWORD='root', MYDB_DURABILITY='strict',
               MYDB_SHUTDOWN_TIMEOUT_MS='1000')
    if args.deep_expressions:
        env['MYDB_BLOCKING_STACK_MB'] = '2'
        result['worker_stack_mb'] = 2

    def run(command):
        return subprocess.check_output(command, env=env, cwd=root, text=True,
                                       encoding='utf-8', stderr=subprocess.STDOUT, timeout=90).strip()

    versions = {name: run([binaries[name], '--version']) for name in ['mydb', 'mydb-cli']}
    require(f'mydb-{version}-' in versions['mydb'], versions)
    require(versions['mydb-cli'] == f'mydb-cli {version}', versions)
    for binary in binaries.values():
        run([binary, '--help'])
    verify_backup_entrypoints(binaries, root, env)
    with socket.socket() as listener:
        listener.bind(('127.0.0.1', 0))
        port = listener.getsockname()[1]

    def sql(statement):
        return run([binaries['mydb-cli'], '--no-config', '-h127.0.0.1', f'-P{port}',
                    '-uroot', '-proot', '--ssl-mode', 'REQUIRED', '-B', '-N', 'test', '-e', statement])

    process = None

    def start(index, data_dir=None):
        nonlocal process
        server_env = env if data_dir is None else dict(env, MYDB_DATA_DIR=str(data_dir))
        with (root / f'server-{index}.log').open('wb') as log:
            process = subprocess.Popen([binaries['mydb'], '--host', '127.0.0.1', '--port', str(port)],
                                       cwd=root, env=server_env, stdout=log, stderr=subprocess.STDOUT)
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            require(process.poll() is None, f'server exited; inspect server-{index}.log')
            try:
                with socket.create_connection(('127.0.0.1', port), timeout=1):
                    return
            except OSError:
                time.sleep(.1)
        raise TimeoutError('server startup')

    try:
        start(1)
        server_version = sql('SELECT VERSION()')
        require(f'mydb-{version}-' in server_version, server_version)
        sql('CREATE TABLE release_smoke(id INT PRIMARY KEY, amount DECIMAL(20,4), label VARCHAR(64), doc JSON, KEY amount_idx(amount));'
            'INSERT INTO release_smoke VALUES(1,12.3456,\'release\',\'{"ok":true}\');'
            'BEGIN; UPDATE release_smoke SET amount=99 WHERE id=1; ROLLBACK;')
        expected = '1\t12.3456\trelease\ttrue'
        query = "SELECT id,amount,label,JSON_EXTRACT(doc,'$.ok') FROM release_smoke ORDER BY id"
        require(sql(query) == expected, 'typed SQL or transaction rollback result mismatch')
        if args.deep_expressions:
            verify_deep_expressions(sql)
            result['checks'].append('deep-expression-shapes')
        process.kill()
        process.wait(timeout=30)
        start(2)
        require(sql(query) == expected, 'committed data or rollback changed after crash recovery')
        require(sql('SELECT id FROM release_smoke FORCE INDEX(amount_idx) WHERE amount=12.3456') == '1',
                'secondary index lookup failed after recovery')
        repo = root / 'recovery repository'
        repo_sql = "'" + repo.as_posix().replace("'", "''") + "'"
        sql(f'ALTER MYDB BACKUP TO {repo_sql} SET WAL_ARCHIVE=MANUAL')
        base = wait_backup_job(sql, f'BACKUP DATABASE TO {repo_sql}')
        sql("""INSERT INTO release_smoke VALUES(2,23.4567,'after base','{"ok":true}')""")
        archive = wait_backup_job(sql, f'BACKUP WAL TO {repo_sql}')
        process.kill()
        process.wait(timeout=30)
        restored = root / 'restored data'
        # Recovery also writes diagnostics to stderr; keep stdout available for the JSON report.
        report = json.loads(subprocess.check_output(
            [binaries['mydb-backup'], 'restore', '--repository', repo, '--base', base[4],
             '--target', 'latest', '--data-dir', restored],
            env=env, cwd=root, text=True, encoding='utf-8', timeout=90))
        require(report['base_end'] < report['restored_source_lsn'] == int(archive[7]), report)
        start(3, restored)
        require(sql('SELECT id FROM release_smoke FORCE INDEX(amount_idx) WHERE amount=23.4567') == '2',
                'secondary index lookup failed after offline WAL recovery')
        result.update(versions=versions, server_version=server_version, execution='native')
        result['checks'] += ['binary-versions', 'binary-help', 'tls-required', 'sql-types',
                             'transaction-rollback', 'crash-recovery', 'secondary-index',
                             'backup-entrypoints', 'offline-wal-recovery']
        (root / 'result.json').write_text(json.dumps(result, indent=2) + '\n')
        print(json.dumps(result))
    finally:
        if process is not None and process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=15)


if __name__ == '__main__':
    main()
