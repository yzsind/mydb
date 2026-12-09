#!/usr/bin/env python3
"""Balance live nextest tests by duration and audit the completed shard union."""
import argparse
from collections import defaultdict
import hashlib
import json
import math
from pathlib import Path
import statistics
import xml.etree.ElementTree as ET

VERSION = 1


def load_timings(path):
    data = json.loads(path.read_text())
    if data.get('version') != VERSION:
        raise ValueError('unsupported CI test timing version')
    result = {}
    for binary, tests in data['durations'].items():
        for name, seconds in tests.items():
            if not isinstance(seconds, (int, float)) or not math.isfinite(seconds) or seconds < 0:
                raise ValueError(f'invalid test duration: {binary} {name}')
            result[binary, name] = max(seconds, 0.001)
    return result


def test_digest(tests):
    return hashlib.sha256(json.dumps(sorted(tests), ensure_ascii=True).encode()).hexdigest()


def balanced_shards(metadata, timings, count):
    if count < 1:
        raise ValueError('shard count must be positive')
    # libtest's --exact arguments select names across binaries. Keep identical
    # names together, while accounting for every binary's runtime separately.
    groups = defaultdict(list)
    for binary, suite in metadata['rust-suites'].items():
        if suite['status'] != 'listed':
            continue
        for name, case in suite['testcases'].items():
            if case['filter-match']['status'] == 'matches':
                groups[name].append((binary, name))
    if not groups:
        raise ValueError('no runnable tests in the archive')
    weights = {name: sum(timings.get(test, 1.0) for test in tests)
               for name, tests in groups.items()}
    shards = [[] for _ in range(count)]
    loads = [0.0] * count
    for name in sorted(groups, key=lambda name: (-weights[name], name)):
        index = min(range(count), key=lambda i: (loads[i], len(shards[i]), i))
        shards[index].extend(groups[name])
        loads[index] += weights[name]
    universe = [test for tests in groups.values() for test in tests]
    return [dict(version=VERSION, shard=i + 1, shard_count=count,
                 universe_count=len(universe), universe_digest=test_digest(universe),
                 estimated_seconds=round(loads[i], 3), tests=sorted(tests))
            for i, tests in enumerate(shards)]


def junit_timings(path):
    tests = {}
    for suite in ET.parse(path).getroot().iter('testsuite'):
        for case in suite.findall('testcase'):
            if any(case.find(tag) is not None for tag in ('failure', 'error', 'skipped')):
                raise ValueError(f'non-passing test in {path}: {case.attrib}')
            # Nextest records setup scripts as synthetic suites, in addition to
            # the real tests. They must pass, but are not part of the inventory.
            if suite.attrib['name'].startswith('@setup-script:'):
                continue
            key = (suite.attrib['name'], case.attrib['name'])
            if key in tests:
                raise ValueError(f'duplicate test in {path}: {key}')
            seconds = float(case.attrib['time'])
            if not math.isfinite(seconds) or seconds < 0:
                raise ValueError(f'invalid test duration in {path}: {key}')
            tests[key] = seconds
    return tests


def verify_completed(plan, junit):
    expected = {tuple(test) for test in plan['tests']}
    actual = junit_timings(junit)
    if set(actual) != expected:
        raise ValueError(f'shard coverage mismatch: missing={sorted(expected - actual.keys())[:10]}, '
                         f'unexpected={sorted(actual.keys() - expected)[:10]}')
    return actual


def collect_timings(reports, output, count=3):
    plans = sorted(reports.glob('*/shard-plan.json'))
    if len(plans) != count:
        raise ValueError(f'expected {count} shard plans, found {len(plans)}')
    combined = {}
    weights = {}
    speeds = {}
    histories = [path.with_name('prior-timings.json') for path in plans]
    prior = {}
    if any(path.exists() for path in histories):
        if not all(path.exists() for path in histories):
            raise ValueError('test shards did not all retain their timing snapshot')
        snapshots = {hashlib.sha256(path.read_bytes()).hexdigest() for path in histories}
        if len(snapshots) != 1:
            raise ValueError('test shards used different timing snapshots')
        prior = load_timings(histories[0])
    seen = set()
    universe = None
    for path in plans:
        plan = json.loads(path.read_text())
        if (plan['version'] != VERSION or plan['shard_count'] != count
                or plan['shard'] not in range(1, count + 1) or plan['shard'] in seen):
            raise ValueError('invalid or duplicate shard plan')
        seen.add(plan['shard'])
        identity = (plan['universe_count'], plan['universe_digest'])
        if universe is not None and universe != identity:
            raise ValueError('test shards used different test inventories')
        universe = identity
        actual = verify_completed(plan, path.with_name('junit.xml'))
        if combined.keys() & actual.keys():
            raise ValueError('a test ran in multiple shards')
        combined.update(actual)
        # Process startup dominates very short tests. Use a broad sample of
        # longer, known tests to estimate this worker's relative speed, rather
        # than teaching the next run that every test on a slow VM is expensive.
        ratios = [seconds / prior[test] for test, seconds in actual.items()
                  if test in prior and min(seconds, prior[test]) >= 0.25]
        speed = statistics.median(ratios) if len(ratios) >= 30 else 1.0
        speeds[str(plan['shard'])] = round(speed, 6)
        for test, seconds in actual.items():
            observation = seconds / speed
            weight = (prior[test] + observation) / 2 if test in prior else observation
            weights[test] = round(max(weight, 0.001), 6)
    if universe != (len(combined), test_digest(combined)):
        raise ValueError('completed shards do not cover the live test inventory')
    durations = defaultdict(dict)
    for (binary, name), seconds in sorted(weights.items()):
        durations[binary][name] = seconds
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(dict(version=VERSION, durations=durations,
                                     runner_speed_factors=speeds),
                                sort_keys=True, indent=2) + '\n')
    print(f'Verified {len(combined)} tests across {count} shards; refreshed timing history')
    print(f'Runner speed factors: {speeds}; retained JUnit times remain unmodified')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--reports', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    collect_timings(args.reports, args.output)


if __name__ == '__main__':
    main()
