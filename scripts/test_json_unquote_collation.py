#!/usr/bin/env python3
"""Check JSON_UNQUOTE collation through real text and binary clients.

Requires PyMySQL and mysql-connector-python. Build wodenbase first and set
WB_BIN to select a binary. All instances and logs stay under /tmp/mydb.
"""

import os
import tempfile

import mysql.connector

import test_pre_release_audit_202612_protocol as harness


def main():
    root = "/tmp/mydb/json-unquote-collation/clients"
    os.makedirs(root, exist_ok=True)
    harness.BASE_TMP = tempfile.mkdtemp(prefix="run-", dir=root)
    for mode in ["off", "on", "auto"]:
        instance = harness.WbInstance(
            mode,
            env_extra={
                "WB_MEMORY_TARGET": "1G",
                "WB_ROOT_PASSWORD": "root",
                "WB_VECTORIZED": mode,
            },
        )
        try:
            instance.start()
            with instance.connect() as text:
                harness.query(text, "SET character_set_results=NULL")
                harness.query(text, "CREATE TABLE docs(id INT PRIMARY KEY,j JSON)")
                harness.query(text, "INSERT INTO docs VALUES(1,JSON_OBJECT('v','a')),(2,JSON_OBJECT('v','A')),(3,JSON_OBJECT('v','文🙂')),(4,NULL)")
                harness.query(text, "CREATE INDEX unquote_k ON docs ((JSON_UNQUOTE(JSON_EXTRACT(j,'$.v'))))")
                harness.query(text, "CREATE INDEX unquote_partial ON docs(id) WHERE JSON_UNQUOTE(JSON_EXTRACT(j,'$.v'))='A'")
                harness.query(text, "CREATE TABLE unquote_copy AS SELECT id,j->>'$.v' AS v FROM docs")
                for collation in ["utf8mb4_0900_ai_ci", "latin1_swedish_ci", "utf16_unicode_ci"]:
                    harness.query(text, f"SET collation_connection={collation}")
                    with text.cursor() as cursor:
                        cursor.execute("SELECT JSON_UNQUOTE(JSON_EXTRACT(j,'$.v')),j->>'$.v' FROM docs ORDER BY id")
                        assert cursor.fetchall() == (("a", "a"), ("A", "A"), ("文🙂", "文🙂"), (None, None))
                        assert [field.charsetnr for field in cursor._result.fields] == [46, 46]
                    assert harness.query(text, "SELECT id FROM docs WHERE j->>'$.v'='A'") == ((2,),)
                    assert harness.query(text, "SELECT HEX(WEIGHT_STRING(JSON_UNQUOTE(JSON_SET('{}','$',''))))") == (("",),)

            with mysql.connector.connect(
                host="127.0.0.1", port=instance.port, user="root", password="root",
                database="test", charset="utf8mb4", autocommit=True, use_pure=True,
            ) as binary:
                with binary.cursor() as settings:
                    settings.execute("SET character_set_results=NULL")
                for collation in ["utf8mb4_0900_ai_ci", "utf8mb4_bin"]:
                    with binary.cursor() as settings:
                        settings.execute(f"SET collation_connection={collation}")
                    sql = "SELECT JSON_UNQUOTE(%s) AS v,JSON_UNQUOTE(%s)=JSON_UNQUOTE(%s) AS eq"
                    metadata = binary.cmd_stmt_prepare(sql.replace("%s", "?").encode())
                    assert metadata["columns"][0][-1] == 46, metadata
                    binary.cmd_stmt_close(metadata["statement_id"])
                    with binary.cursor(prepared=True) as cursor:
                        for value, other, expected in [
                            ('"a"', '"A"', ("a", 0)),
                            ('"文🙂"', '"文🙂"', ("文🙂", 1)),
                            (None, '"A"', (None, None)),
                            ('""', '""', ("", 1)),
                        ]:
                            cursor.execute(sql, (value, value, other))
                            # This client exposes BINARY_FLAG text as UTF-8 bytes.
                            wire_expected = tuple(v.encode("utf-8") if isinstance(v, str) else v for v in expected)
                            assert cursor.fetchall() == [wire_expected], (mode, collation, value)
                            assert cursor.description[0][-1] == 46, cursor.description
                for collation in ["utf16_unicode_ci", "latin1_swedish_ci", "utf8mb4_0900_ai_ci"]:
                    with binary.cursor() as settings:
                        settings.execute(f"SET collation_connection={collation}")
                    with binary.cursor(prepared=True) as cursor:
                        cursor.execute("SELECT JSON_UNQUOTE(JSON_EXTRACT(j,'$.v')),j->>'$.v' FROM docs WHERE id=%s", (3,))
                        assert cursor.fetchall() == [("文🙂".encode(), "文🙂".encode())]
                        assert cursor.description[0][-1] == 46, cursor.description
                        assert cursor.description[1][-1] == 46, cursor.description
            instance.restart()
            with instance.connect() as text:
                for access in ["FORCE INDEX(unquote_k)", "IGNORE INDEX(unquote_k,unquote_partial)", "FORCE INDEX(unquote_partial)"]:
                    assert harness.query(text, f"SELECT id FROM docs {access} WHERE JSON_UNQUOTE(JSON_EXTRACT(j,'$.v'))='A'") == ((2,),)
                assert harness.query(text, "SELECT id FROM unquote_copy WHERE v='A'") == ((2,),)
                assert harness.query(text, "SELECT COLLATION_NAME FROM information_schema.columns WHERE table_name='unquote_copy' AND column_name='v'") == (("utf8mb4_bin",),)
            print(f"PASS: {mode}: text/binary values, prepare/execute metadata, NULL, parameter rebinding and indexed/CTAS restart", flush=True)
        finally:
            instance.stop()


if __name__ == "__main__":
    main()
