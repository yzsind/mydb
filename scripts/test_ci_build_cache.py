#!/usr/bin/env python3
"""Exercise cache freshness with a real Cargo path dependency and build script."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import tomllib
import unittest
from unittest.mock import patch

from ci_build_cache import cache_identity, prepare, source_state


class BuildCacheTests(unittest.TestCase):
    def setUp(self):
        Path('/tmp/mydb/ci-optimization').mkdir(parents=True, exist_ok=True)
        self.temporary = tempfile.TemporaryDirectory(dir='/tmp/mydb/ci-optimization')
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.target = self.root / 'target'
        toolchain = tomllib.loads((Path(__file__).resolve().parent.parent /
                                 'rust-toolchain.toml').read_text())['toolchain']['channel']
        self.enterContext(patch.dict(os.environ, {'RUSTUP_TOOLCHAIN': toolchain}))
        files = {
            '.gitignore': '/target/\n',
            'Cargo.toml': '[package]\nname="cache-fixture"\nversion="0.1.0"\nedition="2021"\n'
                          '[dependencies]\nlocal-dep={path="vendor/local-dep"}\n',
            'src/main.rs': 'fn main() { println!("{}", local_dep::VALUE); }\n',
            'vendor/local-dep/Cargo.toml': '[package]\nname="local-dep"\nversion="0.1.0"\nedition="2021"\n',
            'vendor/local-dep/src/lib.rs': 'include!(concat!(env!("OUT_DIR"), "/value.rs"));\n',
            'vendor/local-dep/build.rs': 'fn main() {\n'
                'println!("cargo:rerun-if-changed=data");\n'
                'let value = std::fs::read_to_string("data/value.txt").unwrap();\n'
                'std::fs::write(std::path::PathBuf::from(std::env::var("OUT_DIR").unwrap())'
                '.join("value.rs"), format!("pub const VALUE: u32 = {};", value.trim())).unwrap();\n}\n',
            'vendor/local-dep/data/value.txt': '41\n',
        }
        for name, data in files.items():
            path = self.root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(data)
        subprocess.run(['git', 'init', '-q'], cwd=self.root, check=True)
        subprocess.run(['git', 'add', '.'], cwd=self.root, check=True)
        self.env = dict(os.environ, CARGO_INCREMENTAL='0', CARGO_TERM_COLOR='never',
                        CARGO_BUILD_JOBS='1', CARGO_TARGET_DIR=str(self.target))

    def build(self):
        result = subprocess.run(['cargo', 'build', '--offline', '--message-format=json'],
                                cwd=self.root, env=self.env, capture_output=True, text=True, check=True)
        artifacts = [json.loads(line) for line in result.stdout.splitlines()]
        return [item for item in artifacts if item['reason'] == 'compiler-artifact']

    def checkout_again(self):
        for name in source_state(self.root):
            os.utime(self.root / name, None)

    def test_identical_checkout_reuses_library_binary_and_build_script(self):
        prepare(self.root, self.target)
        self.assertTrue(any(not a['fresh'] for a in self.build()))
        self.checkout_again()
        # Reproduce why retaining target alone is insufficient.
        self.assertTrue(any(not a['fresh'] for a in self.build()))
        self.checkout_again()
        prepare(self.root, self.target)
        self.assertTrue(all(a['fresh'] for a in self.build()))

    def test_cache_archive_timestamp_rounding_does_not_force_rebuild(self):
        prepare(self.root, self.target)
        self.build()
        # Model a cache tar round-trip that only preserves whole seconds.
        for path in self.target.rglob('*'):
            stamp = path.stat().st_mtime_ns // 1_000_000_000 * 1_000_000_000
            os.utime(path, ns=(stamp, stamp))
        self.checkout_again()
        prepare(self.root, self.target)
        self.assertTrue(all(a['fresh'] for a in self.build()))

    def test_changed_bytes_with_old_mtime_rebuild_and_return_new_value(self):
        prepare(self.root, self.target)
        self.build()
        path = self.root / 'vendor/local-dep/data/value.txt'
        stamp = path.stat().st_mtime_ns
        path.write_text('42\n')
        os.utime(path, ns=(stamp, stamp))
        prepare(self.root, self.target)
        self.assertTrue(any(not a['fresh'] for a in self.build()))
        result = subprocess.check_output([str(self.target / 'debug/cache-fixture')], text=True)
        self.assertEqual(result.strip(), '42')

    def test_changed_rust_source_with_old_mtime_recompiles_the_binary(self):
        prepare(self.root, self.target)
        self.build()
        path = self.root / 'src/main.rs'
        stamp = path.stat().st_mtime_ns
        path.write_text('fn main() { println!("{}", local_dep::VALUE + 1); }\n')
        os.utime(path, ns=(stamp, stamp))
        prepare(self.root, self.target)
        artifacts = self.build()
        self.assertTrue(any(a['target']['name'] == 'cache-fixture' and not a['fresh']
                            for a in artifacts))
        self.assertTrue(any(a['target']['name'] == 'local_dep' and a['fresh']
                            for a in artifacts))
        self.assertEqual(subprocess.check_output(
            [str(self.target / 'debug/cache-fixture')], text=True).strip(), '42')

    def test_build_environment_and_manifests_separate_cache_keys(self):
        original = cache_identity(self.root)
        with patch.dict(os.environ, {'CARGO_INCREMENTAL': 'ci-test-changed'}):
            self.assertNotEqual(cache_identity(self.root), original)
        self.assertEqual(cache_identity(self.root), original)
        path = self.root / 'vendor/local-dep/Cargo.toml'
        path.write_text(path.read_text() + '\n# changed package inputs\n')
        self.assertNotEqual(cache_identity(self.root), original)

    def test_vendored_build_scripts_do_not_rebuild_for_unrelated_package_files(self):
        repository = Path(__file__).resolve().parent.parent
        for package in ('mysql', 'mysql_common'):
            with self.subTest(package=package):
                vendor = self.root / 'vendor/local-dep'
                script = (repository / 'vendor' / package / 'build.rs').read_text()
                # Observe actual build-script execution without changing its
                # declared inputs or Cargo output.
                audit = ('let trace = std::path::PathBuf::from(std::env::var("OUT_DIR").unwrap())'
                         '.join("execution-count");'
                         'let count = std::fs::read_to_string(&trace).unwrap_or_default()'
                         '.parse::<u32>().unwrap_or(0);'
                         'std::fs::write(trace, (count + 1).to_string()).unwrap();')
                (vendor / 'build.rs').write_text(script.replace('fn main() {', 'fn main() {' + audit))
                (vendor / 'src/lib.rs').write_text('pub const VALUE: u32 = 41;\n')
                if package == 'mysql_common':
                    (vendor / 'build_test_libs.rs').write_text(
                        (repository / 'vendor/mysql_common/build_test_libs.rs').read_text())
                self.build()
                traces = list((self.target / 'debug/build').glob('local-dep-*/out/execution-count'))
                before = {p: p.read_text() for p in traces}
                self.assertTrue(before)
                (vendor / 'README.md').write_text('Unrelated documentation changed.\n')
                self.assertTrue(all(a['fresh'] for a in self.build()))
                self.assertEqual({p: p.read_text() for p in traces}, before)
                # Rust source is still compiled and linked when its bytes change.
                (vendor / 'src/lib.rs').write_text('pub const VALUE: u32 = 42;\n')
                self.assertTrue(any(not a['fresh'] for a in self.build()))
                self.assertEqual({p: p.read_text() for p in traces}, before)
                self.assertEqual(subprocess.check_output(
                    [str(self.target / 'debug/cache-fixture')], text=True).strip(), '42')

    def test_added_deleted_and_renamed_files_invalidate_directory_stamps(self):
        prepare(self.root, self.target)
        before = source_state(self.root)
        path = self.root / 'vendor/local-dep/data/extra.txt'
        path.write_text('new')
        prepare(self.root, self.target)
        after = source_state(self.root)
        self.assertNotEqual(before['vendor/local-dep/data']['digest'],
                            after['vendor/local-dep/data']['digest'])
        self.assertNotEqual(before['vendor/local-dep/data']['mtime'],
                            after['vendor/local-dep/data']['mtime'])
        renamed = path.with_name('renamed.txt')
        path.rename(renamed)
        prepare(self.root, self.target)
        self.assertNotEqual(source_state(self.root)['vendor/local-dep/data']['digest'],
                            after['vendor/local-dep/data']['digest'])
        renamed.unlink()
        prepare(self.root, self.target)
        final = source_state(self.root)
        self.assertEqual(before['vendor/local-dep/data']['digest'],
                         final['vendor/local-dep/data']['digest'])
        self.assertNotEqual(before['vendor/local-dep/data']['mtime'],
                            final['vendor/local-dep/data']['mtime'])


if __name__ == '__main__':
    unittest.main()
