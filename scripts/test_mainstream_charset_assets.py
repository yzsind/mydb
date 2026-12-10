"""Offline integrity and independent-map checks for captured charset assets."""
import hashlib
import json
from pathlib import Path
import struct
import unittest

ROOT = Path(__file__).resolve().parents[1] / 'crates/wodenbase-charset/src/charset'


class MainstreamCharsetAssets(unittest.TestCase):
    def test_captured_asset_lengths_and_hashes(self):
        manifest = json.loads((ROOT / 'mainstream-manifest.json').read_text())
        self.assertEqual(manifest['mysql_version'], '8.0.46')
        self.assertEqual(len(manifest['files']), 7)
        for name, expected in manifest['files'].items():
            data = (ROOT / name).read_bytes()
            self.assertEqual(len(data), expected['bytes'], name)
            self.assertEqual(hashlib.sha256(data).hexdigest(), expected['sha256'], name)

    def test_independently_captured_encoding_and_decoding_agree(self):
        for charset in ['gbk', 'gb18030']:
            encoded = (ROOT / (charset + '_bmp.bin')).read_bytes()
            decoded = (ROOT / (charset + '_decode2.bin')).read_bytes()
            four = (ROOT / 'gb18030_decode4.bin').read_bytes()
            count = 0
            for cp in range(128, 65536):
                code = struct.unpack_from('<I', encoded, cp * 12)[0]
                if code == 0xffffffff:
                    continue
                count += 1
                if code <= 0xffff:
                    lead, trail = code >> 8, code & 255
                    column = trail - (64 if trail < 127 else 65)
                    index = ((lead - 129) * 190 + column) * 2
                    observed = struct.unpack_from('<H', decoded, index)[0]
                else:
                    a, b, c, d = code.to_bytes(4, 'big')
                    index = (((a - 129) * 10 + b - 48) * 126 + c - 129) * 10 + d - 48
                    observed = struct.unpack_from('<H', four, index * 2)[0]
                self.assertEqual(observed, cp, (charset, cp, hex(code)))
            self.assertGreater(count, 20000)


if __name__ == '__main__':
    unittest.main()
