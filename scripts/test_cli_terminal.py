"""Check CLI acceptance process cleanup with real child exit and pipe EOF."""
import contextlib
import importlib.util
import os
from pathlib import Path
import signal
import tempfile
import time
import unittest
from unittest.mock import patch


spec = importlib.util.spec_from_file_location(
    'cli_acceptance', Path(__file__).resolve().parents[1]
    / 'clients/wodenbase-cli/tests/acceptance.py')
acceptance = importlib.util.module_from_spec(spec)
spec.loader.exec_module(acceptance)


@unittest.skipUnless(os.name == 'posix', 'requires Unix child processes')
class TerminalCleanupTests(unittest.TestCase):
    def setUp(self):
        base = Path('/tmp/mydb/pr252-ci/terminal-tests')
        base.mkdir(parents=True, exist_ok=True)
        self.temp = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(self.temp.cleanup)
        self.work = Path(self.temp.name)
        self.patch = patch.object(acceptance, 'WORK', self.work)
        self.patch.start()
        self.addCleanup(self.patch.stop)

    def child(self, delay, exitcode=0, output=b''):
        read_fd, write_fd = os.pipe()
        pid = os.fork()
        if not pid:
            try:
                os.close(read_fd)
                with os.fdopen(write_fd, 'wb') as stream:
                    stream.write(output)
                # EOF can precede process exit, as with a closing PTY slave.
                time.sleep(delay)
            finally:
                os._exit(exitcode)
        os.close(write_fd)
        terminal = acceptance.Terminal.__new__(acceptance.Terminal)
        terminal.pid, terminal.fd = pid, read_fd
        terminal.batch = True
        terminal.transcript = b''

        def cleanup():
            with contextlib.suppress(ChildProcessError):
                reaped, _ = os.waitpid(pid, os.WNOHANG)
                if not reaped:
                    os.kill(pid, signal.SIGKILL)
                    os.waitpid(pid, 0)
            with contextlib.suppress(OSError):
                os.close(read_fd)
        self.addCleanup(cleanup)
        return terminal

    def test_eof_before_exit_preserves_success_and_failure_status(self):
        for exitcode in [0, 7]:
            with self.subTest(exitcode=exitcode):
                terminal = self.child(.2, exitcode, b'Bye\n')
                terminal.close()
                self.assertEqual(terminal.status, exitcode)
                self.assertEqual((self.work / f'pty-{terminal.pid}.txt').read_bytes(), b'Bye\n')

    def test_eof_does_not_hide_forced_termination(self):
        terminal = self.child(30)
        terminal.close(timeout=.1)
        self.assertEqual(terminal.status, -signal.SIGKILL)


if __name__ == '__main__':
    unittest.main()
