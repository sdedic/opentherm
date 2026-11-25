import importlib.util
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch

from opentherm_collector.sources import SSHSource, SourceError


@unittest.skipUnless(importlib.util.find_spec('paramiko'), 'install the ssh extra')
class SSHCompatibilityTests(unittest.TestCase):
    def test_sftp_startup_is_bounded_even_if_subsystem_never_replies(self):
        with tempfile.TemporaryDirectory() as directory:
            config = Path(directory)/'config'
            config.write_text('')
            released = threading.Event()
            with patch('paramiko.SSHClient') as factory:
                client = factory.return_value
                client.close.side_effect = released.set
                def stalled_sftp():
                    released.wait(2)
                    raise OSError('connection closed')
                client.open_sftp.side_effect = stalled_sftp
                source = SSHSource('pi.example', ssh_config=config, timeout=.03)
                with self.assertRaisesRegex(SourceError, 'SFTP startup timed out'):
                    source._connect()
                self.assertTrue(released.is_set())

    def test_legacy_rsa_is_opt_in_and_keeps_host_verification(self):
        import paramiko
        with tempfile.TemporaryDirectory() as directory:
            config = Path(directory)/'config'
            config.write_text('')
            for legacy in (False, True):
                with self.subTest(legacy=legacy), patch('paramiko.SSHClient') as factory:
                    source = SSHSource('pi.example', key_file='/tmp/test-key',
                                       ssh_config=config, legacy_rsa=legacy)
                    source._connect()
                    options = factory.return_value.connect.call_args.kwargs
                    if legacy:
                        self.assertEqual(options['disabled_algorithms'],
                                         {'pubkeys': ['rsa-sha2-512', 'rsa-sha2-256']})
                    else:
                        self.assertNotIn('disabled_algorithms', options)
                    self.assertIsInstance(factory.return_value.set_missing_host_key_policy.call_args.args[0],
                                          paramiko.RejectPolicy)
                    self.assertEqual(options['username'], 'root')
                    source.close()
