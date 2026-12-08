"""Product CLI names must bind the fields consumed by diagnostic tools."""
import argparse
from pathlib import Path
import runpy
import sys
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parent


class Parsed(BaseException):
    def __init__(self, value):
        self.value = value


class ProductCliTests(unittest.TestCase):
    def parse(self, script, arguments):
        original = argparse.ArgumentParser.parse_args

        def capture(parser, *args, **kwargs):
            raise Parsed(original(parser, *args, **kwargs))

        with patch.object(sys, 'argv', [script, *arguments]), \
                patch.object(argparse.ArgumentParser, 'parse_args', capture):
            try:
                runpy.run_path(str(ROOT / script), run_name='__main__')
            except Parsed as parsed:
                return parsed.value
        self.fail('tool did not parse its arguments')

    def test_replication_launcher_binds_all_wb_fields(self):
        parsed = self.parse('setup_mysql_to_wb_replica.py', [
            '--wb', '/tmp/mydb/server', '--wb-port', '14839',
            '--wb-root-password', 'fixture', '--wb-attach'])
        self.assertEqual(parsed.wb, Path('/tmp/mydb/server'))
        self.assertEqual(parsed.wb_port, 14839)
        self.assertEqual(parsed.wb_root_password, 'fixture')
        self.assertTrue(parsed.wb_attach)

    def test_binary_and_port_flags_bind_runtime_fields(self):
        for name in ['like_query_bench.py', 'pagination_query_bench.py']:
            with self.subTest(script=name):
                parsed = self.parse(name, ['--directory', '/tmp/mydb/cli',
                    '--wb-binary', '/tmp/mydb/server', '--wb-port', '14839'])
                self.assertEqual(parsed.wb_binary, Path('/tmp/mydb/server'))
                self.assertEqual(parsed.wb_port, 14839)
        parsed = self.parse('test_mysql_receiver_regressions.py', ['--wb-bin', '/tmp/mydb/server'])
        self.assertEqual(parsed.wb_bin, Path('/tmp/mydb/server'))

    def test_oracle_endpoint_uses_wb_flag(self):
        for name in ['mysql80_expression_diff.py', 'mysql80_function_diff.py',
                     'mysql80_information_schema_data_diff.py', 'mysql80_metadata_diff.py']:
            with self.subTest(script=name):
                args = ['--mysql', 'mysql-source', '--wb', 'mysql-target']
                if name == 'mysql80_function_diff.py':
                    args.append('--check')
                self.assertEqual(self.parse(name, args).wb, 'mysql-target')
        parsed = self.parse('xml_functions_compare.py', ['diff', '--wb-port', '14839',
                                                        '--wb-password', 'fixture'])
        self.assertEqual(parsed.wb_port, 14839)
        self.assertEqual(parsed.wb_password, 'fixture')


if __name__ == '__main__':
    unittest.main()
