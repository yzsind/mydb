#!/usr/bin/env python3
"""Compare mainstream SQL and actual prepared wire bytes with local MySQL 8.0.46.

Starts only the specified wodenbase binary in an isolated /tmp/mydb directory.
Creates/drops one uniquely named database on the explicitly selected oracle.
Requires the repository's scripts/requirements.txt dependencies.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import struct
import uuid

import pymysql
from pymysql.constants import COMMAND, FIELD_TYPE
from pymysql.protocol import FieldDescriptorPacket

from test_native_readiness import Servers, free_port


def execute(connection, sql):
    try:
        with connection.cursor() as cursor:
            cursor.execute(sql)
            rows = cursor.fetchall() if cursor.description else ()
            metadata = [field.charsetnr for field in cursor._result.fields] if cursor.description else []
        with connection.cursor() as cursor:
            cursor.execute('SHOW WARNINGS')
            warnings = [row[1] for row in cursor.fetchall()]
        return dict(rows=repr(rows), collations=metadata, warnings=warnings)
    except pymysql.Error as error:
        return dict(error=error.args[0])


def lenenc(value):
    size = len(value)
    if size < 251:
        return bytes([size]) + value
    if size < 65536:
        return b'\xfc' + struct.pack('<H', size) + value
    return b'\xfd' + size.to_bytes(3, 'little') + value


def prepare(connection, sql):
    connection._execute_command(COMMAND.COM_STMT_PREPARE, sql)
    packet = connection._read_packet().get_all_data()
    assert packet[0] == 0, packet
    statement, columns, parameters = struct.unpack_from('<IHH', packet, 1)
    for count in [parameters, columns]:
        for _ in range(count):
            connection._read_packet()
        if count:
            assert connection._read_packet().is_eof_packet()
    return statement, parameters


def prepared_values(connection, sql, values, field_type=FIELD_TYPE.VAR_STRING, long_first=False,
                    statement=None):
    owned = statement is None
    parameters = len(values)
    if owned:
        statement, parameters = prepare(connection, sql)
        assert parameters == len(values)
    try:
        if long_first:
            # Deliberately split a multibyte character across protocol packets.
            for chunk in [values[0][:1], values[0][1:]]:
                connection._execute_command(COMMAND.COM_STMT_SEND_LONG_DATA,
                                            struct.pack('<IH', statement, 0) + chunk)
        bitmap = b'\0' * ((parameters + 7) // 8)
        payload = struct.pack('<IBI', statement, 0, 1) + bitmap + b'\1'
        payload += bytes([field_type, 0]) * parameters
        payload += b''.join(lenenc(value) for index, value in enumerate(values)
                            if not (long_first and index == 0))
        connection._execute_command(COMMAND.COM_STMT_EXECUTE, payload)
        columns = connection._read_packet().read_length_encoded_integer()
        fields = [FieldDescriptorPacket(connection._read_packet().get_all_data(), 'utf8')
                  for _ in range(columns)]
        assert connection._read_packet().is_eof_packet()
        result = []
        while True:
            row = connection._read_packet()
            if row.is_eof_packet():
                break
            assert row.read_uint8() == 0
            bitmap = row.read((columns + 9) // 8)
            values = []
            for index, field in enumerate(fields):
                if bitmap[(index + 2) // 8] & (1 << ((index + 2) % 8)):
                    values.append(None)
                else:
                    assert field.type_code in [FIELD_TYPE.STRING, FIELD_TYPE.VAR_STRING,
                                               FIELD_TYPE.VARCHAR, FIELD_TYPE.BLOB, FIELD_TYPE.TINY_BLOB,
                                               FIELD_TYPE.MEDIUM_BLOB, FIELD_TYPE.LONG_BLOB], field.type_code
                    values.append(row.read_length_coded_string())
            assert row._position == len(row.get_all_data())
            result.append(tuple(values))
        return dict(rows=repr(tuple(result)), collations=[field.charsetnr for field in fields])
    except pymysql.Error as error:
        return dict(error=error.args[0])
    finally:
        if owned:
            connection._execute_command(COMMAND.COM_STMT_CLOSE, struct.pack('<I', statement))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', required=True, type=Path)
    parser.add_argument('--mysql-socket', required=True)
    parser.add_argument('--output', required=True, type=Path)
    args = parser.parse_args()
    root = args.output.resolve()
    if not root.is_relative_to(Path('/tmp/mydb').resolve()):
        parser.error('--output must be below /tmp/mydb')
    root.mkdir(parents=True, exist_ok=False)
    (root / 'tmp').mkdir()
    servers = Servers(args.binary.resolve(), root)
    oracle = pymysql.connect(unix_socket=args.mysql_socket, user='root',
                             password=os.environ.get('MYSQL_PWD', ''), charset='utf8mb4',
                             use_unicode=False, autocommit=True)
    database = 'charset_verify_' + uuid.uuid4().hex[:12]
    records = []
    completed = False
    try:
        with oracle.cursor() as cursor:
            cursor.execute('SELECT VERSION()')
            version = cursor.fetchone()[0]
            assert version.startswith(b'8.0.46'), version
        _, candidate = servers.start('candidate', free_port(), dict(WB_DISK_RECOVERY_RESERVE_BYTES='0',TMPDIR=str(root / 'tmp')))
        candidate.use_unicode = False
        for connection in [oracle, candidate]:
            with connection.cursor() as cursor:
                cursor.execute(f'CREATE DATABASE {database}')
                cursor.execute(f'USE {database}')

        def check(label, operation):
            expected, actual = operation(oracle), operation(candidate)
            records.append(dict(case=label, mysql=expected, wodenbase=actual, passed=actual == expected))
            if actual != expected:
                print(label, 'mysql=', expected, 'wodenbase=', actual, flush=True)

        statements = [
            'CREATE TABLE letters(id INT PRIMARY KEY,l VARCHAR(40) CHARACTER SET latin1 COLLATE latin1_bin,g VARCHAR(40) CHARACTER SET gbk,b VARCHAR(40) CHARACTER SET gb18030,KEY il(l),KEY ig(g),KEY ib(b))',
            "INSERT INTO letters VALUES(1,'€','中','😀'),(2,'À','啊','\U00020000'),(3,'µÿé','é','é'),(4,'a','A ','\ue5e5'),(5,NULL,NULL,NULL)",
            'SELECT HEX(l),HEX(g),HEX(b) FROM letters ORDER BY id',
            'SELECT HEX(UPPER(l)),HEX(UPPER(g)),HEX(UPPER(b)) FROM letters ORDER BY id',
            'SELECT HEX(LOWER(l)),HEX(LOWER(g)),HEX(LOWER(b)) FROM letters ORDER BY id',
            'SELECT LENGTH(l),LENGTH(g),LENGTH(b),CHAR_LENGTH(l),CHAR_LENGTH(g),CHAR_LENGTH(b) FROM letters ORDER BY id',
            'SELECT HEX(WEIGHT_STRING(g)),HEX(WEIGHT_STRING(b)) FROM letters ORDER BY id',
            'SELECT COUNT(DISTINCT l),COUNT(DISTINCT g),COUNT(DISTINCT b) FROM letters',
            'SELECT HEX(MIN(l)),HEX(MAX(l)),HEX(MIN(g)),HEX(MAX(g)),HEX(MIN(b)),HEX(MAX(b)) FROM letters',
            "SELECT HEX(CONVERT(_gb18030 0xA3A0 USING utf8mb4)),HEX(CONVERT('€' USING gbk)),HEX(CONVERT('€' USING gb18030))",
            "SELECT (_latin1 0x80 COLLATE latin1_bin)<(_latin1 0xC0 COLLATE latin1_bin)",
            'SELECT _gbk 0x80 AS v', 'SELECT _gb18030 0x80 AS v',
            'SELECT _gb18030 0x8431A530 AS v', 'SELECT _gb18030 0xE3329A36 AS v',
            'SELECT 1 AS still_connected',
            "SELECT CONVERT(UPPER(_gbk 0xA8A6) USING latin1) COLLATE latin1_bin = _latin1 0xE9",
            "SELECT CONVERT(UPPER(_gbk 0xA8A6) USING latin1) COLLATE latin1_bin = _latin1 0xC9",
        ]
        for sql in statements:
            check(sql, lambda connection, sql=sql: execute(connection, sql))
        for column in ['l', 'g', 'b']:
            for access in ['', f' IGNORE INDEX(i{column})']:
                for predicate in [f"{column}>'A'", f"{column} LIKE '%é%'", f"{column} LIKE '中%'", f"{column} IN ('A',NULL)"]:
                    sql = f'SELECT id FROM letters{access} WHERE {predicate} ORDER BY id'
                    check(sql, lambda connection, sql=sql: execute(connection, sql))
            sql = f'SELECT id FROM letters ORDER BY {column},id'
            check(sql, lambda connection, sql=sql: execute(connection, sql))
        for predicate in ["l IN ('中')", "l IN ('a','中')", "l IN (NULL,'中')",
                          "l IN ('a',NULL,'中')", "l BETWEEN 'a' AND '中'",
                          "l BETWEEN NULL AND '中'"]:
            sql = 'SELECT id FROM letters WHERE ' + predicate
            check(sql, lambda connection, sql=sql: execute(connection, sql))
        for expression in ['?', "CONCAT(?,'')"]:
            sql = 'SELECT HEX(l) FROM letters WHERE l LIKE ' + expression
            handles = {connection:prepare(connection,sql)[0] for connection in [oracle,candidate]}
            try:
                for pattern in ['a%', '中%', 'é%', '中%']:
                    check('prepared/rebind/'+expression+'/'+pattern, lambda connection:
                          prepared_values(connection,sql,[pattern.encode()],statement=handles[connection]))
            finally:
                for connection,handle in handles.items():
                    connection._execute_command(COMMAND.COM_STMT_CLOSE, struct.pack('<I',handle))
        for predicate in ["l=?", "l IN (?,NULL)", "l BETWEEN 'a' AND ?", "LOWER(l) LIKE ?"]:
            sql = 'SELECT HEX(l) FROM letters WHERE ' + predicate
            check('prepared/domain/'+predicate, lambda connection:
                  prepared_values(connection,sql,['中%'.encode()]))
        sql = 'SELECT HEX(t.l) FROM letters t JOIN letters u ON t.id=u.id WHERE t.l LIKE ?'
        check('prepared/join-domain', lambda connection:
              prepared_values(connection,sql,['中%'.encode()]))
        for field_type in [FIELD_TYPE.BLOB,FIELD_TYPE.VAR_STRING]:
            for raw in ['中%'.encode(),b'\xff',b'\xe9',b'\xc3\xa9']:
                check(f'prepared/domain/type={field_type}/raw={raw.hex()}', lambda connection:
                      prepared_values(connection,'SELECT HEX(l) FROM letters WHERE l LIKE ?',
                                      [raw],field_type=field_type))
        for field_type in [FIELD_TYPE.BLOB,FIELD_TYPE.VAR_STRING]:
            for raw in [b'ab','é'.encode()]:
                check(f'prepared/functions/type={field_type}/raw={raw.hex()}', lambda connection:
                      prepared_values(connection,'SELECT HEX(UPPER(?)),HEX(CHAR_LENGTH(?)),CHARSET(UPPER(?))',
                                      [raw]*3,field_type=field_type))
        for charset,collation in [('latin1','latin1_bin'),('latin1','latin1_swedish_ci'),
                                  ('gbk','gbk_chinese_ci'),('gb18030','gb18030_chinese_ci'),
                                  ('utf8mb4','utf8mb4_bin'),('utf8mb3','utf8mb3_general_ci'),
                                  ('utf8mb4','utf8mb4_unicode_ci'),('ascii','ascii_general_ci')]:
            for connection in [oracle,candidate]:
                execute(connection,'DROP TABLE IF EXISTS pad_values')
                execute(connection,f'CREATE TABLE pad_values(id INT PRIMARY KEY,s VARCHAR(40) CHARACTER SET {charset} COLLATE {collation},KEY ix(s),KEY px(s(2)))')
                execute(connection,"INSERT INTO pad_values VALUES(1,''),(2,' '),(3,CHAR(0)),(4,CHAR(9)),(5,'a'),(6,CONCAT('a',CHAR(0))),(7,CONCAT('a ',CHAR(0))),(8,CONCAT('a  ',CHAR(0))),(9,'a !'),(10,'a  !')")
                execute(connection,'ANALYZE TABLE pad_values')
            for hint in [' FORCE INDEX(ix)',' IGNORE INDEX(ix)']:
                for tail in ['ORDER BY s,id','ORDER BY s DESC,id',"WHERE s<'a' ORDER BY id","WHERE s='' ORDER BY id"]:
                    sql=f'SELECT id FROM pad_values{hint} {tail}'
                    check('pad/'+collation+'/'+sql,lambda connection,sql=sql:execute(connection,sql))
            for hint in [' FORCE INDEX(ix)', ' FORCE INDEX(px)', ' IGNORE INDEX(ix,px)']:
                for pattern in ['a%', 'a %', 'a  %', ' %', '%']:
                    sql=f"SELECT id FROM pad_values{hint} WHERE s LIKE '{pattern}' AND id>0 ORDER BY id"
                    # MySQL 8.0.46's range access omits NUL suffixes that its
                    # own LIKE predicate accepts. Use its residual as oracle.
                    reference=f"SELECT id FROM pad_values IGNORE INDEX(ix,px) WHERE CONCAT(s,'') LIKE '{pattern}' AND id>0 ORDER BY id"
                    check('pad-like/'+collation+'/'+sql,lambda connection,sql=sql,reference=reference:execute(connection,reference if connection is oracle else sql))
                    records[-1]['mysql_reference_sql']=reference
                sql=f'SELECT HEX(id) FROM pad_values{hint} WHERE s LIKE ? ORDER BY id'
                reference="SELECT HEX(id) FROM pad_values IGNORE INDEX(ix,px) WHERE CONCAT(s,'') LIKE ? ORDER BY id"
                for pattern in [b'a%', b'a  %', b' %', b'a%']:
                    check('pad-like-prepared/'+collation+'/'+hint+'/'+pattern.hex(),lambda connection,sql=sql,pattern=pattern,reference=reference:prepared_values(connection,reference if connection is oracle else sql,[pattern]))
                    records[-1]['mysql_reference_sql']=reference
            check('pad/'+collation+'/distinct',lambda connection:execute(connection,'SELECT COUNT(DISTINCT s) FROM pad_values'))
            check('pad/'+collation+'/find-in-set',lambda connection:execute(connection,"SELECT FIND_IN_SET(s,CONCAT(s,' ,x')) FROM pad_values WHERE id=5"))
        check('ascii/punctuation',lambda connection:execute(connection,"SELECT (_ascii'a' COLLATE ascii_general_ci)<(_ascii'[')"))
        for charset, raw in [('ascii', b'ab'), ('utf8mb3', b'ab'), ('latin1', b'\x80\xe9'), ('gbk', b'\xd6\xd0'),
                             ('gb18030', b'\xa3\xa0'), ('utf8mb4', '😀'.encode())]:
            for connection in [oracle, candidate]:
                execute(connection, f'SET NAMES {charset}')
            sql = 'SELECT HEX(?),CHARSET(?),COLLATION(?)'
            for long_data in [False, True]:
                check(f'prepared/{charset}/long={long_data}',
                      lambda connection: prepared_values(connection, sql, [raw] * 3, long_first=long_data))
            check(f'prepared/{charset}/binary', lambda connection:
                  prepared_values(connection, sql, [b'\xff\0'] * 3, field_type=FIELD_TYPE.BLOB))
            check(f'query/{charset}/raw', lambda connection:
                  execute(connection, b"SELECT HEX('" + raw + b"') AS v"))
            for raw_case in [raw+b'a',b'\xffa', b'a'+ '😀'.encode() + b'z']:
                check(f'prepared/case/{charset}/raw={raw_case.hex()}', lambda connection:
                      prepared_values(connection,'SELECT HEX(UPPER(?)),HEX(LOWER(?)),CHARSET(UPPER(?))',
                                      [raw_case]*3,field_type=FIELD_TYPE.BLOB))
            for connection in [oracle, candidate]:
                execute(connection, 'SET NAMES utf8mb4')
        check('prepared/invalid-utf8-text', lambda connection:
              prepared_values(connection, 'SELECT HEX(?),CHARSET(?),COLLATION(?)', [b'\xff'] * 3))
        check('prepared/still-connected', lambda connection: execute(connection, 'SELECT 1'))
        completed = True
    finally:
        for connection in [oracle] + servers.connections:
            try:
                with connection.cursor() as cursor:
                    cursor.execute(f'DROP DATABASE IF EXISTS {database}')
            except pymysql.Error:
                pass
        oracle.close()
        servers.close()
        (root / 'result.json').write_text(json.dumps(dict(binary_sha256=hashlib.sha256(args.binary.read_bytes()).hexdigest(), mysql_version='8.0.46', completed=completed, cases=records, passed=completed and all(x['passed'] for x in records)), indent=2) + '\n')
    failures = [record['case'] for record in records if not record['passed']]
    print(f'{len(records)} cases, {len(failures)} failures', flush=True)
    if failures:
        raise SystemExit(1)


if __name__ == '__main__':
    main()
