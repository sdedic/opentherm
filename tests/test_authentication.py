"""PostgreSQL environment authentication without network access or real secrets."""
import importlib.util
import os
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from opentherm_collector.cli import main
from opentherm_collector.database import DatabaseError, DatabasePasswordRequired, connect


@unittest.skipUnless(importlib.util.find_spec('psycopg'), 'install the postgres extra')
class PostgreSQLAuthenticationTests(unittest.TestCase):
    def test_libpq_reads_pgpassword_environment(self):
        from psycopg import pq
        with patch.dict(os.environ, {'PGPASSWORD': 'dummy-test-password'}):
            password = next(option for option in pq.Conninfo.get_defaults() if option.keyword == b'password')
            self.assertEqual(password.val, b'dummy-test-password')

    def test_missing_password_reports_environment_variable(self):
        import psycopg
        error = psycopg.OperationalError('missing password', pgconn=SimpleNamespace(needs_password=True))
        with patch('psycopg.connect', side_effect=error):
            with self.assertRaisesRegex(DatabasePasswordRequired, 'PGPASSWORD'):
                connect('postgresql://opentherm@localhost/opentherm')

    def test_wrong_password_is_not_classified_as_missing(self):
        import psycopg
        error = psycopg.OperationalError('password authentication failed', pgconn=SimpleNamespace(needs_password=False))
        with patch('psycopg.connect', side_effect=error):
            with self.assertRaises(DatabaseError) as caught:
                connect('postgresql://opentherm@localhost/opentherm')
        self.assertNotIsInstance(caught.exception, DatabasePasswordRequired)

    def test_connect_does_not_override_libpq_password_defaults(self):
        import psycopg
        with patch.dict(os.environ, {'PGPASSWORD': 'dummy-test-password'}):
            with patch('psycopg.connect', side_effect=psycopg.OperationalError('connection refused')) as driver:
                with self.assertRaises(DatabaseError):
                    connect('postgresql://opentherm@localhost/opentherm')
                self.assertNotIn('password', driver.call_args.kwargs)
                self.assertNotIn('dummy-test-password', driver.call_args.args[0])


class CLIAuthenticationTests(unittest.TestCase):
    def test_noninteractive_missing_password_is_actionable(self):
        with patch('opentherm_collector.cli.connect', side_effect=DatabasePasswordRequired('Set PGPASSWORD')):
            with self.assertLogs(level='ERROR') as logs:
                result = main(['--database', 'postgresql://opentherm@localhost/opentherm', 'init-db'])
        self.assertEqual(result, 1)
        self.assertIn('PGPASSWORD', '\n'.join(logs.output))


if __name__ == '__main__':
    unittest.main()
