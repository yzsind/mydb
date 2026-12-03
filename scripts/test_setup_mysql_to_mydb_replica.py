"""Regression coverage for the MySQL replica setup preflight."""
import contextlib
import io
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from setup_mysql_to_mydb_replica import preflight_source


class SourcePreflightTests(unittest.TestCase):
    def test_partial_json_keeps_row_and_full_requirements(self):
        for fmt, image, options, accepted in (
            ("ROW", "FULL", "", True),
            ("ROW", "FULL", "PARTIAL_JSON", True),
            ("ROW", "FULL", "FUTURE_OPTION", False),
            ("MIXED", "FULL", "PARTIAL_JSON", False),
            ("ROW", "MINIMAL", "PARTIAL_JSON", False),
        ):
            with self.subTest(format=fmt, image=image, options=options):
                variables = dict(log_bin=1, fmt=fmt, img=image, vo=options, sid=101, gtid="ON")
                with (
                    patch("setup_mysql_to_mydb_replica.query_dict", return_value=[variables]),
                    patch("setup_mysql_to_mydb_replica.query", return_value=[]),
                    contextlib.redirect_stdout(io.StringIO()),
                    contextlib.redirect_stderr(io.StringIO()),
                ):
                    args = SimpleNamespace(replica_server_id=9001)
                    if accepted:
                        self.assertEqual(preflight_source(args, None), variables)
                    else:
                        with self.assertRaises(SystemExit):
                            preflight_source(args, None)

    def test_semisync_source_preflight_warns(self):
        variables = dict(log_bin=1, fmt="ROW", img="FULL", vo="", sid=101, gtid="ON")
        warning = io.StringIO()
        with (
            patch("setup_mysql_to_mydb_replica.query_dict", return_value=[variables]),
            patch("setup_mysql_to_mydb_replica.query",
                  return_value=[("rpl_semi_sync_source_enabled", "ON")]),
            contextlib.redirect_stdout(io.StringIO()),
            contextlib.redirect_stderr(warning),
        ):
            preflight_source(SimpleNamespace(replica_server_id=9001), None)
        self.assertIn("rpl_semi_sync_replica_enabled", warning.getvalue())
