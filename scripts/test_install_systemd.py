#!/usr/bin/env python3
"""Exercise the Bash installer with isolated paths and a simulated system manager."""
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import unittest


@unittest.skipIf(os.name == 'nt' or not shutil.which('bash'), 'requires a POSIX shell environment')
class SystemdInstallerTests(unittest.TestCase):
    def setUp(self):
        base = Path('/tmp/mydb/install-systemd/tests')
        base.mkdir(parents=True, exist_ok=True)
        self.temp = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.bin_dir = self.root / 'usr/local/bin'
        self.config_dir = self.root / 'etc/wodenbase'
        self.data_dir = self.root / 'var/lib/wodenbase'
        self.unit_dir = self.root / 'etc/systemd/system'
        self.config = self.config_dir / 'wodenbase.cnf'
        self.unit = self.unit_dir / 'wodenbase.service'
        self.dest_binary = self.bin_dir / 'wodenbase'
        # Only redirect the four install destinations. Execute the actual shell
        # control flow and real file operations without needing root or systemd.
        source = Path(__file__).with_name('install-systemd.sh').read_text()
        for name, value in [('BIN_DIR', self.bin_dir), ('CONFIG_DIR', self.config_dir),
                            ('DATA_DIR', self.data_dir), ('UNIT_DIR', self.unit_dir)]:
            source, count = re.subn(rf'^{name}=.*$', f'{name}={value}', source, flags=re.M)
            self.assertEqual(count, 1)
        self.script = self.root / 'install-systemd.sh'
        self.script.write_text(source)
        self.binary = self.root / 'download with spaces/wodenbase'
        self.binary.parent.mkdir()
        self.binary.write_text('#!/bin/sh\nprintf "wodenbase fixture\\n"\nexit "${BINARY_EXIT:-0}"\n')
        self.binary.chmod(0o755)
        mocks = self.root / 'mock-bin'
        mocks.mkdir()
        driver = mocks / 'driver'
        driver.write_text('''#!/usr/bin/env python3
import json, os, pathlib, subprocess, sys
root = pathlib.Path(os.environ['INSTALL_TEST_ROOT'])
name, args = pathlib.Path(sys.argv[0]).name, sys.argv[1:]
with (root / 'calls.jsonl').open('a') as log:
    log.write(json.dumps([name, *args]) + '\\n')
if name == 'uname':
    print(os.environ.get('MOCK_OS', 'Linux'))
elif name == 'id':
    print(os.environ.get('MOCK_UID', '0') if args == ['-u'] else '1001')
elif name == 'getent':
    sys.exit(0 if (root / 'account').exists() else 2)
elif name == 'useradd':
    (root / 'account').touch()
elif name == 'install':
    clean = []
    i = 0
    while i < len(args):
        if args[i] in ('-o', '-g'):
            i += 2
        else:
            clean.append(args[i])
            i += 1
    sys.exit(subprocess.run([os.environ['REAL_INSTALL'], *clean]).returncode)
elif name == 'runuser':
    args = args[args.index('--') + 1:]
    sys.exit(subprocess.run(args).returncode)
elif name == 'systemctl':
    if '--property=Version' in args:
        sys.exit(int(os.environ.get('MANAGER_EXIT', '0')))
    if '--property=LoadState' in args:
        default = 'loaded' if pathlib.Path(os.environ['INSTALL_TEST_UNIT']).exists() else 'not-found'
        print('LoadState=' + os.environ.get('LOAD_STATE', default))
    if '--property=FragmentPath' in args:
        unit = pathlib.Path(os.environ['INSTALL_TEST_UNIT'])
        print('FragmentPath=' + os.environ.get('FRAGMENT_PATH', str(unit) if unit.exists() else ''))
    if '--property=MainPID' in args:
        print('MainPID=' + os.environ.get('MAIN_PID', '0'))
    if args[:2] == ['enable', '--now']:
        sys.exit(int(os.environ.get('START_EXIT', '0')))
    if args[:2] == ['disable', '--now']:
        sys.exit(int(os.environ.get('STOP_EXIT', '0')))
    # A successfully stopped and disabled unit can already be unloaded.
    if args[:1] == ['reset-failed']:
        sys.exit(1)
elif name != 'chown':
    raise RuntimeError(name)
''')
        driver.chmod(0o755)
        for command in ['uname', 'id', 'getent', 'useradd', 'install', 'runuser', 'systemctl', 'chown']:
            (mocks / command).symlink_to(driver)
        self.env = dict(os.environ, PATH=str(mocks) + os.pathsep + os.environ['PATH'],
                        INSTALL_TEST_ROOT=str(self.root), INSTALL_TEST_UNIT=str(self.unit),
                        REAL_INSTALL=shutil.which('install'))

    def invoke(self, *args, **env):
        return subprocess.run(['bash', str(self.script), '--binary', str(self.binary), *args],
                              cwd=self.binary.parent, env=dict(self.env, **env),
                              capture_output=True, text=True, timeout=15)

    def calls(self):
        import json
        path = self.root / 'calls.jsonl'
        return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []

    def uninstall(self, *args, **env):
        return subprocess.run(['bash', str(self.script), '--uninstall', *args],
                              cwd=self.root, env=dict(self.env, **env),
                              capture_output=True, text=True, timeout=15)

    def test_uninstall_preserves_config_data_and_account_then_reinstall(self):
        self.assertEqual(self.invoke().returncode, 0)
        config = self.config.read_bytes()
        data = self.data_dir / 'committed-data'
        data.write_bytes(b'keep this database')
        call_count = len(self.calls())
        result = self.uninstall()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertFalse(self.unit.exists())
        self.assertFalse(self.dest_binary.exists())
        self.assertEqual(self.config.read_bytes(), config)
        self.assertEqual(data.read_bytes(), b'keep this database')
        self.assertTrue((self.root / 'account').exists())
        calls = self.calls()[call_count:]
        self.assertLess(calls.index(['systemctl', 'disable', '--now', 'wodenbase.service']),
                        calls.index(['systemctl', 'daemon-reload']))
        # Uninstall does not require the downloaded release executable.
        self.binary.rename(self.binary.with_name('saved-wodenbase'))
        result = self.uninstall()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.config.read_bytes(), config)
        self.binary.with_name('saved-wodenbase').rename(self.binary)
        result = self.invoke()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue(self.unit.exists())
        self.assertEqual(self.config.read_bytes(), config)
        self.assertEqual(data.read_bytes(), b'keep this database')

    def test_uninstall_stop_failure_or_remaining_process_preserves_files(self):
        self.assertEqual(self.invoke().returncode, 0)
        before = {p: p.read_bytes() for p in [self.unit, self.config, self.dest_binary]}
        for env in [{'STOP_EXIT': '1'}, {'MAIN_PID': '1234'}]:
            with self.subTest(env=env):
                result = self.uninstall(**env)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn('no installed files removed', result.stderr)
                self.assertEqual({p: p.read_bytes() for p in before}, before)

    def test_uninstall_rejects_custom_unit_and_other_unit_directory(self):
        self.assertEqual(self.invoke().returncode, 0)
        unit = self.unit.read_bytes()
        self.unit.write_bytes(unit + b'# Local service changes\n')
        result = self.uninstall()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('existing unit differs', result.stderr)
        self.assertNotIn(['systemctl', 'disable', '--now', 'wodenbase.service'], self.calls())
        self.unit.write_bytes(unit)
        result = self.uninstall(FRAGMENT_PATH='/usr/lib/systemd/system/wodenbase.service')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('another unit directory', result.stderr)
        self.assertTrue(self.dest_binary.exists())

    def test_uninstall_rejects_install_options_and_symlink(self):
        for args in [('--binary', str(self.binary))]:
            with self.subTest(args=args):
                result = self.uninstall(*args)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn('cannot be combined', result.stderr)
        self.unit.parent.mkdir(parents=True)
        self.unit.symlink_to(self.binary)
        result = self.uninstall()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('symbolic link', result.stderr)
        self.assertTrue(self.binary.exists())

    def test_fresh_install_and_private_random_password(self):
        result = self.invoke()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.dest_binary.read_bytes(), self.binary.read_bytes())
        config = self.config.read_text()
        password = re.search(r'root_password = "([0-9a-f]{48})"', config).group(1)
        self.assertNotRegex(config, r'(?m)^\s*(?:host|bind_address)\s*=')
        self.assertIn('durability = strict', config)
        self.assertEqual(self.config.stat().st_mode & 0o777, 0o640)
        self.assertEqual(self.data_dir.stat().st_mode & 0o777, 0o700)
        self.assertIn(f'ExecStart={self.dest_binary} --config {self.config}', self.unit.read_text())
        self.assertIn('TimeoutStopSec=infinity', self.unit.read_text())
        self.assertNotIn(['systemctl', 'enable', '--now', 'wodenbase.service'], self.calls())
        self.assertNotIn(password, result.stdout + result.stderr)
        self.assertFalse(list(self.root.rglob('.wodenbase-install.*')))

    def test_default_adjacent_binary_installs_without_activation(self):
        shutil.copy2(self.binary, self.root / 'wodenbase')
        result = subprocess.run(['bash', str(self.script)], cwd=self.root,
                                env=self.env, capture_output=True, text=True, timeout=15)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue(self.unit.is_file())
        self.assertIn(['systemctl', 'daemon-reload'], self.calls())
        self.assertNotIn(['systemctl', 'enable', '--now', 'wodenbase.service'], self.calls())

    def test_relative_binary_without_slash(self):
        result = subprocess.run(['bash', str(self.script), '--binary', 'wodenbase'],
                                cwd=self.binary.parent, env=self.env, capture_output=True,
                                text=True, timeout=15)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_repeat_preserves_config_password_and_existing_data(self):
        self.assertEqual(self.invoke().returncode, 0)
        self.config.write_text(self.config.read_text() + '# Administrator changes\n')
        original = self.config.read_bytes()
        data = self.data_dir / 'existing-data'
        data.write_bytes(b'committed data')
        call_count = len(self.calls())
        result = self.invoke()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.config.read_bytes(), original)
        self.assertEqual(data.read_bytes(), b'committed data')
        for call in self.calls()[call_count:]:
            if call[0] == 'systemctl':
                self.assertFalse(set(call[1:]) & {'start', 'restart', 'enable', 'disable', 'stop', '--now'}, call)

    def test_different_binary_or_unit_is_rejected_without_changes(self):
        for conflict in [self.dest_binary, self.unit]:
            with self.subTest(conflict=conflict):
                conflict.parent.mkdir(parents=True, exist_ok=True)
                conflict.write_bytes(b'existing installation')
                result = self.invoke()
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(conflict.read_bytes(), b'existing installation')
                self.assertFalse(self.config.exists())
                self.assertFalse((self.root / 'account').exists())
                conflict.unlink()

    def test_symlinked_config_or_data_is_rejected(self):
        for path in [self.config, self.data_dir]:
            with self.subTest(path=path):
                path.parent.mkdir(parents=True, exist_ok=True)
                path.symlink_to(self.binary)
                result = self.invoke()
                self.assertNotEqual(result.returncode, 0)
                self.assertIn('symbolic link', result.stderr)
                self.assertFalse((self.root / 'account').exists())
                path.unlink()

    def test_preconditions_fail_before_installation(self):
        for env, message in [({'MOCK_OS': 'Darwin'}, 'Linux'),
                             ({'MOCK_UID': '1000'}, 'sudo'),
                             ({'MANAGER_EXIT': '1'}, 'systemd is not running'),
                             ({'BINARY_EXIT': '1'}, 'binary cannot run'),
                             ({'LOAD_STATE': 'loaded'}, 'already exists')]:
            with self.subTest(env=env):
                result = self.invoke(**env)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(message, result.stderr)
                self.assertFalse(self.dest_binary.exists())
                self.assertFalse(self.config.exists())
                self.assertFalse((self.root / 'account').exists())

    def test_install_succeeds_without_attempting_activation(self):
        result = self.invoke(START_EXIT='1')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('start it manually', result.stdout)
        for call in self.calls():
            if call[0] == 'systemctl':
                self.assertFalse(set(call[1:]) & {'start', 'restart', 'enable', 'disable', 'stop', '--now'}, call)
        self.assertTrue(self.config.exists())
        self.assertFalse(list(self.root.rglob('.wodenbase-install.*')))

    def test_bad_arguments_do_not_install(self):
        for args in [('--binary',), ('--binary', '--no-start'), ('--no-start',), ('--unknown',)]:
            with self.subTest(args=args):
                result = self.invoke(*args)
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse(self.config.exists())


if __name__ == '__main__':
    unittest.main()
