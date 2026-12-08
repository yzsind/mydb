"""Shared public package names and single-directory archive layout."""
import gzip
from pathlib import Path, PurePosixPath
import shutil
import tarfile
import zipfile

BACKUP_LAUNCHER_MAX_BYTES = 2_000_000


def check_backup_launcher_size(path):
    size = path.stat().st_size
    if size >= BACKUP_LAUNCHER_MAX_BYTES:
        raise ValueError(f'{path.name} is {size} bytes; expected fewer than {BACKUP_LAUNCHER_MAX_BYTES}')
    return size


def backup_executable_sizes(payload, *, windows=False):
    suffix = '.exe' if windows else ''
    server = f'wodenbase{suffix}'
    launcher = f'wodenbase-backup{suffix}'
    return {server: (payload / server).stat().st_size,
            launcher: check_backup_launcher_size(payload / launcher)}


def write_runtime_readme(payload, version, *, windows=False, linux=False):
    command = '.\\' if windows else './'
    suffix = '.exe' if windows else ''
    server = f'{command}wodenbase{suffix}'
    client = f'{command}wodenbase-cli{suffix}'
    backup = f'{command}wodenbase-backup{suffix}'
    shell = 'powershell' if windows else 'sh'
    systemd = ''
    if linux:
        shutil.copy2(Path(__file__).with_name('install-systemd.sh'), payload / 'install-systemd.sh')
        systemd = '''
## Linux systemd service

From the extracted directory, install the server and service unit:

```sh
sudo bash ./install-systemd.sh
```

The installer does not start or enable the service. After reviewing the config,
run `sudo systemctl start wodenbase.service`. To enable startup at boot, explicitly
run `sudo systemctl enable wodenbase.service`.

The installer uses a dedicated `wodenbase` account, `/usr/local/bin/wodenbase`,
`/etc/wodenbase/wodenbase.cnf`, and `/var/lib/wodenbase`. New instances listen on
`0.0.0.0:8738` (all IPv4 interfaces); a random initial root password is stored in
the private config file (read it with `sudo cat /etc/wodenbase/wodenbase.cnf`). Existing accounts keep their
passwords. Existing config and data are preserved. The installer does not migrate
the `./data` directory used by the quick start; review the config and select
existing data before manually starting. Check data ownership manually.
Different installed binaries or service units are rejected; upgrade manually.

Use `sudo systemctl status wodenbase` and `sudo journalctl -u wodenbase -f` to inspect the
service. Verify readiness with a SQL connection; systemd activation alone does
not guarantee recovery is finished. Stop or restart with `sudo systemctl stop wodenbase`
or `sudo systemctl restart wodenbase`. Configuration changes require a restart.
Stopping waits for graceful shutdown without a systemd timeout, so a stuck
shutdown requires administrator intervention.

Uninstall with `sudo bash ./install-systemd.sh --uninstall`. This stops and
disables the service and removes its unit and installed server executable.
Configuration, all database files, and the `wodenbase` account/group are preserved
for a later reinstall. Modified service units require manual handling.
'''
    (payload / 'README.md').write_text(f'''# wodenbase {version}

A MySQL-protocol-compatible database. This preview is intended for evaluation;
use a fresh data directory. On-disk formats may change between preview releases.

## Quick start

Extract this package and open a terminal in the extracted directory.
Start the server:

```{shell}
{server} --data-dir ./data --host 127.0.0.1 --port 8738
```

Connect from another terminal in the same directory:

```{shell}
{client} --no-config -h127.0.0.1 -P8738 -uroot -p test
```

A fresh data directory creates the loopback-only `root@localhost` account with
password `root`. Set the `WB_ROOT_PASSWORD` environment variable before the
first startup to choose a different password. TLS is advertised by default.
{systemd}

## Included tools

- `wodenbase{suffix}`: database server; run `{server} --help` for options.
- `wodenbase-cli{suffix}`: SQL client; run `{client} --help` for options.
- `wodenbase-backup{suffix}`: offline backup and restore launcher. Keep it next to
  `wodenbase{suffix}`. Run `{backup} --help` or `{server} backup --help`.
- `LICENSE` and `third-party/`: project and third-party license notices and sources.

## Documentation and verification

The links below track current source documentation. For this package's exact
behavior, use the source revision and worktree status recorded in its build
manifest. Historical MyDB release tags and downloads do not describe this
wodenbase build or establish physical-format compatibility.

- [Configuration](https://github.com/yzsind/wodenbase/blob/main/docs/configuration.md)
- [Documentation](https://github.com/yzsind/wodenbase/blob/main/docs/README.md)
- [Namespace and storage boundary](https://github.com/yzsind/wodenbase/blob/main/docs/wodenbase-renaming.md)

`SHA256SUMS`, platform build manifests and dependency lockfiles are generated
beside the archive; Linux portable builds also generate ABI evidence. Keep the
matching files and validation record with the package.
''', encoding='utf-8')


def runtime_files(payload, *, windows=False, linux=False):
    suffix = '.exe' if windows else ''
    names = [name + suffix for name in ('wodenbase', 'wodenbase-backup', 'wodenbase-cli')]
    names += ['README.md', 'LICENSE']
    if linux:
        names.append('install-systemd.sh')
    contents = {name: payload / name for name in names}
    for name, path in contents.items():
        if not path.is_file():
            raise ValueError(f'missing runtime package file: {name}')
    notices = payload / 'third-party'
    if not (notices / 'packages.json').is_file():
        raise ValueError('missing third-party package notices')
    contents.update({p.relative_to(payload).as_posix(): p
                     for p in notices.rglob('*') if p.is_file()})
    return contents


def package_prefix(version, target):
    platforms = {
        'aarch64-apple-darwin': 'macos-arm64',
        'x86_64-apple-darwin': 'macos-x86_64',
        'x86_64-unknown-linux-gnu': 'linux-x86_64',
        'aarch64-unknown-linux-gnu': 'linux-arm64',
        'x86_64-pc-windows-msvc': 'windows-x86_64',
        'aarch64-pc-windows-msvc': 'windows-arm64',
    }
    if target not in platforms:
        raise ValueError(f'unsupported release target: {target}')
    return f'wodenbase-{version}-{platforms[target]}'


def validate_archive_paths(names, prefix):
    if not names:
        raise ValueError('release archive is empty')
    for name in names:
        path = PurePosixPath(name)
        if (path.is_absolute() or '\\' in name or '..' in path.parts
                or not path.parts or path.parts[0] != prefix
                or (len(path.parts) == 1 and not name.endswith('/'))):
            raise ValueError(f'release entry is outside the top-level directory: {name}')


def write_archive(archive, prefix, contents):
    names = {name: f'{prefix}/{name}' for name in contents}
    validate_archive_paths(list(names.values()), prefix)
    if archive.suffix == '.zip':
        with zipfile.ZipFile(archive, 'w', compression=zipfile.ZIP_DEFLATED) as bundle:
            for name, path in sorted(contents.items()):
                entry = zipfile.ZipInfo(names[name])
                entry.compress_type = zipfile.ZIP_DEFLATED
                with path.open('rb') as source, bundle.open(entry, 'w') as output:
                    shutil.copyfileobj(source, output)
    else:
        with archive.open('wb') as raw, gzip.GzipFile(filename='', mode='wb', fileobj=raw, mtime=0) as zipped:
            with tarfile.open(fileobj=zipped, mode='w') as bundle:
                for name, path in sorted(contents.items()):
                    entry = bundle.gettarinfo(str(path), arcname=names[name])
                    entry.uid = entry.gid = entry.mtime = 0
                    entry.uname = entry.gname = ''
                    with path.open('rb') as source:
                        bundle.addfile(entry, source)
