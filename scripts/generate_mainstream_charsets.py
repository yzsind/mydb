#!/usr/bin/env python3
"""Capture factual mappings/weights from MySQL 8.0.46, without copying its code.

Requires PyMySQL. The output is deterministic; passwords use MYSQL_PWD.
Run against an isolated local server, e.g. --socket /tmp/mydb/.../mysql.sock.
"""

import argparse
import hashlib
import json
import os
from pathlib import Path
import struct

import pymysql


def four_bytes(index):
    result = [0, 0, 0, 0]
    for position, radix, base in [(3, 10, 48), (2, 126, 129), (1, 10, 48), (0, 126, 129)]:
        result[position] = index % radix + base
        index //= radix
    assert index == 0
    return bytes(result)


def four_index(code):
    a, b, c, d = code
    return (((a - 129) * 10 + b - 48) * 126 + c - 129) * 10 + d - 48


def rows(cursor, points, expression):
    for first in range(0, len(points), 256):
        batch = points[first:first + 256]
        source = ' UNION ALL '.join(
            f"SELECT {cp} cp,CONVERT(X'{chr(cp).encode('utf8').hex()}' USING utf8mb4) s"
            for cp in batch)
        cursor.execute(f'SELECT cp,{expression} FROM ({source}) q')
        yield from cursor.fetchall()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--socket')
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', type=int, default=3306)
    parser.add_argument('--user', default='root')
    parser.add_argument('--output', type=Path, default=Path('crates/wodenbase-charset/src/charset'))
    args = parser.parse_args()
    connection = pymysql.connect(unix_socket=args.socket, host=args.host, port=args.port,
                                 user=args.user, password=os.environ.get('MYSQL_PWD', ''),
                                 charset='utf8mb4')
    outputs = {}

    def save(name, data):
        args.output.joinpath(name).write_bytes(data)
        outputs[name] = dict(bytes=len(data), sha256=hashlib.sha256(data).hexdigest())

    with connection.cursor() as cursor:
        cursor.execute('SELECT VERSION()')
        version = cursor.fetchone()[0]
        if not version.startswith('8.0.46'):
            raise SystemExit(f'Expected MySQL 8.0.46, got {version}')
        cursor.execute('SELECT HEX(WEIGHT_STRING(_ascii 0x' + bytes(range(128)).hex() + '))')
        assert bytes.fromhex(cursor.fetchone()[0]) == bytes(range(128)).upper()
        points = [cp for cp in range(65536) if not 0xd800 <= cp <= 0xdfff]
        for charset in ['gbk', 'gb18030']:
            print(f'Capturing {charset} BMP codecs, case maps and weights', flush=True)
            collation = charset + '_chinese_ci'
            text = f'CONVERT(s USING {charset})'
            expression = ','.join([
                f'HEX({text})', f'HEX(WEIGHT_STRING({text} COLLATE {collation}))',
                f'HEX(CONVERT(LOWER({text}) USING utf8mb4))',
                f'HEX(CONVERT(UPPER({text}) USING utf8mb4))'])
            data = bytearray(struct.pack('<III', 0xffffffff, 0, 0) * 65536)
            for cp, encoded, weights, lower, upper in rows(cursor, points, expression):
                if encoded == '3F' and cp != 63:
                    continue
                lo = bytes.fromhex(lower).decode('utf8')
                up = bytes.fromhex(upper).decode('utf8')
                assert len(lo) == len(up) == 1, (charset, cp, lo, up)
                struct.pack_into('<III', data, cp * 12, int(encoded, 16),
                                 int(weights, 16), ord(lo) | (ord(up) << 16))
            save(charset + '_bmp.bin', data)

            print(f'Capturing {charset} independent two-byte decoding', flush=True)
            pairs = [bytes([a, b]) for a in range(129, 255)
                     for b in list(range(64, 127)) + list(range(128, 255))]
            decoded = bytearray()
            for first in range(0, len(pairs), 256):
                expressions = [f"HEX(CONVERT(CONVERT(X'{raw.hex()}' USING {charset}) USING utf8mb4))"
                               for raw in pairs[first:first + 256]]
                cursor.execute('SELECT ' + ','.join(expressions))
                for value in cursor.fetchone():
                    text = bytes.fromhex(value).decode('utf8') if value else ''
                    scalar = ord(text) if len(text) == 1 and text != '?' else 0
                    decoded.extend(struct.pack('<H', scalar))
            save(charset + '_decode2.bin', decoded)

        print('Capturing independent GB18030 four-byte BMP decoding', flush=True)
        decoded = bytearray()
        for first in range(0, 39420, 256):
            expressions = [f"HEX(CONVERT(CONVERT(X'{four_bytes(i).hex()}' USING gb18030) USING utf8mb4))"
                           for i in range(first, min(first + 256, 39420))]
            cursor.execute('SELECT ' + ','.join(expressions))
            for value in cursor.fetchone():
                text = bytes.fromhex(value).decode('utf8') if value else ''
                assert len(text) == 1 and text != '?', (len(decoded) // 2, value)
                decoded.extend(struct.pack('<H', ord(text)))
        save('gb18030_decode4.bin', decoded)

        print('Capturing supplementary pinyin and case exceptions', flush=True)
        points = sorted(set(range(0x20000, 0x2a6d7)) | {
            cp for cp in range(0x10000, 0x110000)
            if chr(cp).lower() != chr(cp) or chr(cp).upper() != chr(cp)})
        expression = ','.join([
            'HEX(WEIGHT_STRING(CONVERT(s USING gb18030)))',
            'HEX(CONVERT(LOWER(CONVERT(s USING gb18030)) USING utf8mb4))',
            'HEX(CONVERT(UPPER(CONVERT(s USING gb18030)) USING utf8mb4))'])
        exceptions = bytearray()
        for cp, weight, lower, upper in rows(cursor, points, expression):
            lo = ord(bytes.fromhex(lower).decode('utf8'))
            up = ord(bytes.fromhex(upper).decode('utf8'))
            if (int(weight, 16), lo, up) != (0xff000000 + 189000 + cp - 65536, cp, cp):
                exceptions.extend(struct.pack('<IIII', cp, int(weight, 16), lo, up))
        save('gb18030_supplement.bin', exceptions)

        print('Capturing latin1 codecs, case maps and weights', flush=True)
        collations = ['latin1_swedish_ci', 'latin1_german1_ci', 'latin1_danish_ci',
                      'latin1_german2_ci', 'latin1_general_ci', 'latin1_spanish_ci']
        data = bytearray()
        for byte in range(256):
            text = f"CONVERT(X'{byte:02x}' USING latin1)"
            expressions = [f'HEX(CONVERT({text} USING utf8mb4))',
                           f'HEX(LOWER({text}))', f'HEX(UPPER({text}))']
            expressions += [f'HEX(WEIGHT_STRING({text} COLLATE {name}))' for name in collations]
            cursor.execute('SELECT ' + ','.join(expressions))
            unicode_hex, lo, up, *weights = cursor.fetchone()
            cp = ord(bytes.fromhex(unicode_hex).decode('utf8'))
            data.extend(struct.pack('<HBB', cp, int(lo, 16), int(up, 16)))
            for weight in weights:
                raw = bytes.fromhex(weight)
                assert 1 <= len(raw) <= 4, raw
                data.extend(bytes([len(raw)]) + raw.ljust(4, b'\0'))
        save('latin1.bin', data)
    connection.close()
    manifest = dict(mysql_version=version, format='WB factual charset mappings v1',
                    generator='scripts/generate_mainstream_charsets.py', files=outputs)
    args.output.joinpath('mainstream-manifest.json').write_text(json.dumps(manifest, indent=2) + '\n')


if __name__ == '__main__':
    main()
