#!/usr/bin/env python3
"""Validate archive setup identity, path remapping, and preserved test policy."""
import copy
import json
from pathlib import Path
import shlex
import tempfile
import tomllib
import unittest
import xml.etree.ElementTree as ET

from build_linux_glibc217 import ROOT, runtime_nextest_config
from run_ci_tests import archived_seed_binary
from ci_test_shards import balanced_shards, collect_timings, load_timings, test_digest


class ArchivedSetupTests(unittest.TestCase):
    def setUp(self):
        Path('/tmp/mydb').mkdir(exist_ok=True)
        self.temporary = tempfile.TemporaryDirectory(dir='/tmp/mydb')
        self.addCleanup(self.temporary.cleanup)
        self.extraction = Path(self.temporary.name).resolve()
        self.binary = self.extraction / 'target/debug/deps/wodenbase-feature-hash'
        self.binary.parent.mkdir(parents=True)
        self.binary.touch()
        self.metadata = {
            'rust-build-meta': {'target-directory': '/original/target'},
            'rust-binaries': {
                'wodenbase': {'binary-name': 'wodenbase', 'kind': 'lib',
                         'binary-path': '/original/target/debug/deps/wodenbase-feature-hash'},
                'wodenbase::bin/wodenbase': {'binary-name': 'wodenbase', 'kind': 'bin',
                                  'binary-path': '/original/target/debug/deps/wodenbase-bin-hash'},
            },
        }

    def test_selects_archived_library_instead_of_server_or_stale_binaries(self):
        stale = self.binary.with_name('wodenbase-other-feature-hash')
        stale.touch()
        self.assertEqual(archived_seed_binary(self.metadata, self.extraction), self.binary)
        # New Cargo versions can put intermediates outside target-directory.
        self.metadata['rust-build-meta']['build-directory'] = '/original/build'
        self.metadata['rust-binaries']['wodenbase']['binary-path'] = (
            '/original/build/debug/deps/wodenbase-feature-hash')
        self.assertEqual(archived_seed_binary(self.metadata, self.extraction), self.binary)

    def test_rejects_missing_ambiguous_and_escaping_binaries(self):
        variants = []
        no_library = copy.deepcopy(self.metadata)
        del no_library['rust-binaries']['wodenbase']
        variants.append(no_library)
        ambiguous = copy.deepcopy(self.metadata)
        ambiguous['rust-binaries']['duplicate'] = ambiguous['rust-binaries']['wodenbase'].copy()
        variants.append(ambiguous)
        for path in ['/elsewhere/wodenbase', '/original/target/../../outside',
                     '/original/target/debug/deps/missing']:
            metadata = copy.deepcopy(self.metadata)
            metadata['rust-binaries']['wodenbase']['binary-path'] = path
            variants.append(metadata)
        for metadata in variants:
            with self.subTest(metadata=metadata), self.assertRaises(ValueError):
                archived_seed_binary(metadata, self.extraction)

    def test_setup_executes_matching_harness_and_preserves_all_test_policy(self):
        config = (ROOT / '.config/nextest.toml').read_text()
        binary = Path("/tmp/mydb/path with spaces/it's a test binary")
        rewritten = tomllib.loads(runtime_nextest_config(config, binary, test_harness=True))
        command = rewritten['scripts']['setup']['wodenbase-test-seed']['command']
        self.assertEqual(shlex.split(command), [str(binary), '--ignored', '--exact',
                                               'test_seed_setup::prepare_nextest_seed'])
        expected = tomllib.loads(config)
        expected['scripts']['setup']['wodenbase-test-seed']['command'] = command
        self.assertEqual(rewritten, expected)


class BalancedShardTests(unittest.TestCase):
    def metadata(self):
        def case(status='matches'):
            return {'filter-match': {'status': status}}
        return {'rust-suites': {
            'lib': {'status': 'listed', 'testcases': {
                'slow': case(), 'medium': case(), 'quick': case(), 'same': case(),
                'new': case(), 'ignored': case('mismatch')}},
            'integration': {'status': 'listed', 'testcases': {'same': case()}},
        }}

    def test_complete_disjoint_deterministic_and_unknown_tests_included(self):
        timings = {('lib', 'slow'): 20, ('lib', 'medium'): 10}
        shards = balanced_shards(self.metadata(), timings, 3)
        tests = [tuple(t) for shard in shards for t in shard['tests']]
        expected = {('lib', name) for name in ('slow', 'medium', 'quick', 'same', 'new')}
        expected.add(('integration', 'same'))
        self.assertEqual(set(tests), expected)
        self.assertEqual(len(tests), len(expected))
        self.assertTrue(any(('lib', 'same') in s['tests'] and ('integration', 'same') in s['tests']
                            for s in shards))
        self.assertEqual(shards, balanced_shards(self.metadata(), timings, 3))
        self.assertEqual([s['estimated_seconds'] for s in shards], [20, 10, 4])

    def test_large_inventory_does_not_depend_on_timing_table_coverage(self):
        metadata = {'rust-suites': {'lib': {'status': 'listed', 'testcases': {
            f'family::test_{i}': {'filter-match': {'status': 'matches'}} for i in range(15000)}}}}
        shards = balanced_shards(metadata, {}, 3)
        self.assertEqual([len(s['tests']) for s in shards], [5000] * 3)
        self.assertEqual(shards[0]['universe_digest'], test_digest(
            [test for shard in shards for test in shard['tests']]))

    def test_completed_union_rejects_missing_duplicate_or_unexpected_results(self):
        Path('/tmp/mydb/ci-optimization').mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir='/tmp/mydb/ci-optimization') as directory:
            root = Path(directory)
            plans = balanced_shards(self.metadata(), {}, 3)
            for plan in plans:
                report = root / str(plan['shard'])
                report.mkdir()
                (report / 'shard-plan.json').write_text(json.dumps(plan))
                suites = ET.Element('testsuites')
                setup = ET.SubElement(suites, 'testsuite', name='@setup-script:seed')
                ET.SubElement(setup, 'testcase', name='seed', time='0.01')
                for binary, name in plan['tests']:
                    suite = ET.SubElement(suites, 'testsuite', name=binary)
                    ET.SubElement(suite, 'testcase', name=name, time='1.25')
                ET.ElementTree(suites).write(report / 'junit.xml')
            output = root / 'timings.json'
            collect_timings(root, output)
            self.assertEqual(set(load_timings(output)), {
                tuple(test) for plan in plans for test in plan['tests']})
            path = root / '1/junit.xml'
            original = path.read_text()
            path.write_text('<testsuites/>')
            with self.assertRaisesRegex(ValueError, 'coverage mismatch'):
                collect_timings(root, output)
            path.write_text(original.replace('</testsuites>',
                '<testsuite name="lib"><testcase name="unexpected" time="1"/></testsuite></testsuites>'))
            with self.assertRaisesRegex(ValueError, 'coverage mismatch'):
                collect_timings(root, output)
            path.write_text(original)
            plan_path = root / '2/shard-plan.json'
            duplicate = json.loads(plan_path.read_text())
            duplicate['shard'] = 1
            plan_path.write_text(json.dumps(duplicate))
            with self.assertRaisesRegex(ValueError, 'duplicate shard'):
                collect_timings(root, output)

    def test_history_separates_runner_speed_from_real_test_cost_changes(self):
        metadata = {'rust-suites': {'lib': {'status': 'listed', 'testcases': {
            f'test_{i}': {'filter-match': {'status': 'matches'}} for i in range(300)}}}}
        timings = {('lib', f'test_{i}'): 2.0 for i in range(300)}
        plans = balanced_shards(metadata, timings, 3)
        Path('/tmp/mydb/ci-optimization').mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir='/tmp/mydb/ci-optimization') as directory:
            root = Path(directory)
            changed = tuple(plans[0]['tests'][0])
            for plan, speed in zip(plans, (0.6, 1.0, 1.4)):
                report = root / str(plan['shard'])
                report.mkdir()
                (report / 'shard-plan.json').write_text(json.dumps(plan))
                (report / 'prior-timings.json').write_text(json.dumps({
                    'version': 1, 'durations': {'lib': {name: 2.0 for _, name in timings}}}))
                suites = ET.Element('testsuites')
                suite = ET.SubElement(suites, 'testsuite', name='lib')
                for binary, name in plan['tests']:
                    cost = 8.0 if (binary, name) == changed else 2.0
                    ET.SubElement(suite, 'testcase', name=name, time=str(cost * speed))
                ET.ElementTree(suites).write(report / 'junit.xml')
            output = root / 'timings.json'
            collect_timings(root, output)
            measured = load_timings(output)
            for test, seconds in measured.items():
                self.assertAlmostEqual(seconds, 5.0 if test == changed else 2.0)


if __name__ == '__main__':
    unittest.main()
