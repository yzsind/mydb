#!/usr/bin/env python3
"""Run an archived test partition using its own library test binary for setup."""
import argparse
import json
from pathlib import Path
import shutil
import subprocess
import tomllib

from build_linux_glibc217 import ROOT, runtime_nextest_config
from ci_test_shards import balanced_shards, load_timings, verify_completed


def archived_seed_binary(metadata, extraction):
    binaries = metadata.get('rust-binaries', metadata.get('rust-suites', {}))
    candidates = [binary for binary in binaries.values()
                  if binary['binary-name'] == 'wodenbase' and binary['kind'] == 'lib']
    if len(candidates) != 1:
        raise ValueError('archive must contain exactly one wodenbase library test binary')
    build = metadata['rust-build-meta']
    original = Path(build.get('build-directory', build['target-directory']))
    relative = Path(candidates[0]['binary-path']).relative_to(original)
    binary = (extraction / 'target' / relative).resolve()
    if not binary.is_relative_to((extraction / 'target').resolve()) or not binary.is_file():
        raise ValueError('library test binary is missing from the extracted archive')
    return binary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--archive', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--shard', help='Duration-balanced shard, e.g. 1/3 (CI profile only)')
    parser.add_argument('--timings', type=Path)
    parser.add_argument('nextest_args', nargs=argparse.REMAINDER)
    args = parser.parse_args()
    extra = args.nextest_args
    if extra[:1] == ['--']:
        extra = extra[1:]
    if args.shard and (extra != ['--profile', 'ci', '--no-fail-fast'] or not args.timings):
        parser.error('--shard requires --timings and exactly -- --profile ci --no-fail-fast')
    runner = shutil.which('cargo-nextest')
    if runner is None:
        parser.error('cargo-nextest is not installed')
    output = args.output.resolve()
    extraction = output / 'extracted'
    extraction.mkdir(parents=True, exist_ok=True)
    reuse = ['--archive-file', str(args.archive.resolve()), '--extract-to', str(extraction),
             '--extract-overwrite', '--workspace-remap', str(ROOT)]
    # Use the archive's metadata, never a glob over potentially stale binaries
    # from another feature set. No Cargo invocation is needed on test workers.
    listing = ['--profile', 'ci'] if args.shard else ['--list-type', 'binaries-only']
    metadata = json.loads(subprocess.check_output(
        [runner, 'nextest', 'list', *reuse, *listing,
         '--message-format', 'json'], cwd=ROOT, text=True))
    seed = archived_seed_binary(metadata, extraction)
    config = output / 'nextest-runtime.toml'
    config.write_text(runtime_nextest_config(
        (ROOT / '.config/nextest.toml').read_text(), seed, test_harness=True))
    plan = None
    if args.shard:
        index, count = map(int, args.shard.split('/'))
        if not 1 <= index <= count:
            parser.error('shard must be between 1 and its shard count')
        plan = balanced_shards(metadata, load_timings(args.timings), count)[index - 1]
        names = sorted({name for _, name in plan['tests']})
        if not names:
            parser.error('duration-balanced shard is empty')
        junit = Path(tomllib.loads(config.read_text())['profile']['ci']['junit']['path'])
        if not junit.is_absolute():
            parser.error('duration-balanced CI requires an absolute JUnit report path')
        results = junit.parent
        results.mkdir(parents=True, exist_ok=True)
        (results / 'shard-plan.json').write_text(json.dumps(plan, indent=2) + '\n')
        shutil.copyfile(args.timings, results / 'prior-timings.json')
        print(f"Shard {args.shard}: {len(plan['tests'])}/{plan['universe_count']} tests, "
              f"estimated cumulative runtime {plan['estimated_seconds']}s", flush=True)
        extra += ['--', '--exact', *names]
    result = subprocess.run(
        [runner, 'nextest', 'run', *reuse, '--config-file', str(config), *extra],
        cwd=ROOT).returncode
    if result == 0 and plan is not None:
        verify_completed(plan, junit)
    return result


if __name__ == '__main__':
    raise SystemExit(main())
