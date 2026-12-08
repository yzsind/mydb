#!/usr/bin/env python3
"""Exercise container argument forwarding without a container daemon."""
import json
from pathlib import Path
import shlex
import subprocess
import tempfile
import unittest


class EntrypointTests(unittest.TestCase):
    def setUp(self):
        Path('/tmp/mydb').mkdir(exist_ok=True)
        temporary = tempfile.TemporaryDirectory(dir='/tmp/mydb')
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.config = self.root / 'etc/wodenbase/wodenbase.cnf'
        self.config.parent.mkdir(parents=True)
        self.config.write_text('[wodenbase]\nport=8738\n')
        self.binary = self.root / 'wodenbase'
        self.binary.write_text('#!/usr/bin/env python3\nimport json,sys\nprint(json.dumps(sys.argv[1:]))\n')
        self.binary.chmod(0o755)
        self.script = self.root / 'entrypoint.sh'
        source = Path(__file__).resolve().parents[1].joinpath('docker/docker-entrypoint.sh').read_text()
        source = source.replace('/usr/local/bin/wodenbase', shlex.quote(str(self.binary)))
        source = source.replace('/etc/wodenbase/wodenbase.cnf', shlex.quote(str(self.config)))
        self.script.write_text(source)

    def arguments(self, *args):
        return json.loads(subprocess.check_output(['sh', str(self.script), *args], text=True))

    def test_default_config_and_new_namespace(self):
        self.assertEqual(self.arguments('--port', '4837'), ['--config', str(self.config), '--port', '4837'])
        self.config.unlink()
        self.assertEqual(self.arguments('--port', '4837'), ['--port', '4837'])

    def test_explicit_config_is_forwarded_exactly(self):
        for args in [('--config', '/custom path/server.cnf'), ('--config=/custom path/server.cnf',)]:
            self.assertEqual(self.arguments(*args), list(args))

    def test_offline_backup_does_not_load_server_config(self):
        self.assertEqual(self.arguments('backup', '--help'), ['backup', '--help'])


if __name__ == '__main__':
    unittest.main()
