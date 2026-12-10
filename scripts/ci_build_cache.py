#!/usr/bin/env python3
"""Reuse Cargo artifacts without treating a fresh checkout as changed source."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import stat
import subprocess
import time

VERSION = 1
STATE = '.ci-source-stamps.json'


def source_paths(root):
    output = subprocess.check_output(
        ['git', 'ls-files', '-z', '--cached', '--others', '--exclude-standard'], cwd=root)
    return sorted({os.fsdecode(name) for name in output.split(b'\0') if name})


def source_state(root):
    entries = {}
    directories = {'.': []}
    for name in source_paths(root):
        path = root / name
        if not path.exists() and not path.is_symlink():
            continue
        info = path.lstat()
        if not (stat.S_ISREG(info.st_mode) or stat.S_ISLNK(info.st_mode)):
            raise ValueError(f'unsupported source file: {name}')
        data = os.fsencode(os.readlink(path)) if path.is_symlink() else path.read_bytes()
        digest = hashlib.sha256(data).hexdigest()
        entries[name] = dict(digest=digest, mode=info.st_mode, mtime=info.st_mtime_ns)
        for parent in path.relative_to(root).parents:
            directories.setdefault(str(parent), []).append((name, digest, info.st_mode))
    for name, children in directories.items():
        path = root / name
        entries[name] = dict(
            digest=hashlib.sha256(json.dumps(children).encode()).hexdigest(),
            mode=path.stat().st_mode, mtime=path.stat().st_mtime_ns)
    return entries


def prepare(root, target):
    """Restore timestamps only after checking bytes, mode, and directory membership.

    Snapshot before Cargo runs, so generated/changed inputs cannot be associated
    with artifacts built from older bytes. Changed inputs are newer than every
    restored artifact, even if a checkout or cache has unusual timestamps.
    """
    previous = {}
    state = target / STATE
    if state.exists():
        saved = json.loads(state.read_text())
        if saved.get('version') != VERSION:
            raise ValueError('unsupported CI source stamp version; change the cache namespace')
        previous = saved['sources']
    latest_artifact = max((p.lstat().st_mtime_ns for p in target.rglob('*')), default=0)
    # Cache tar implementations may round artifact timestamps to whole seconds.
    # Keep source timestamps at that precision too, and never put source after
    # the build's start time (which would trigger another rebuild next time).
    second = 1_000_000_000
    fresh = max(time.time_ns() // second, latest_artifact // second + 1) * second
    delay = (fresh - time.time_ns()) / second
    if delay > 2:
        raise ValueError('CI build cache contains timestamps in the future')
    if delay > 0:
        time.sleep(delay)
    current = source_state(root)
    restored = 0
    for name, entry in current.items():
        old = previous.get(name, {})
        same = (old.get('digest'), old.get('mode')) == (entry['digest'], entry['mode'])
        stamp = old['mtime'] if same else fresh
        os.utime(root / name, ns=(stamp, stamp), follow_symlinks=False)
        entry['mtime'] = stamp
        restored += same
    target.mkdir(parents=True, exist_ok=True)
    state.write_text(json.dumps(dict(version=VERSION, sources=current), sort_keys=True) + '\n')
    print(f'CI build cache: restored {restored}/{len(current)} source timestamps; '
          'changed inputs remain newer than cached artifacts', flush=True)


def cache_identity(root):
    digest = hashlib.sha256(subprocess.check_output(['rustc', '-vV'], cwd=root))
    for name in source_paths(root):
        path = Path(name)
        if path.name in ('Cargo.lock', 'Cargo.toml', 'rust-toolchain.toml') or (
                '.cargo' in path.parts and path.name in ('config', 'config.toml')):
            digest.update(os.fsencode(name))
            digest.update((root / name).read_bytes())
    # Preserve compiler/profile/target distinctions and native-toolchain changes.
    env = {k: v for k, v in os.environ.items() if k.startswith(
        ('CARGO_', 'RUST', 'CC', 'CXX', 'CFLAGS', 'CMAKE', 'LDFLAGS', 'OPENSSL',
         'WB_BUILD_', 'ImageOS', 'ImageVersion')) or k == 'TZ'}
    digest.update(json.dumps(env, sort_keys=True).encode())
    digest.update(Path(__file__).read_bytes())
    return digest.hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=['key', 'prepare'])
    args = parser.parse_args()
    root = Path(__file__).resolve().parent.parent
    if args.command == 'key':
        print('key=' + cache_identity(root))
    else:
        prepare(root, root / 'target')


if __name__ == '__main__':
    main()
