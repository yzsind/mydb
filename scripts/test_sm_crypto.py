#!/usr/bin/env python3
"""Local ShangMi SQL, binary protocol, OpenSSL and recovery acceptance.

Requires scripts/requirements.txt and an OpenSSL 3 or 4 CLI (LibreSSL is rejected).
Build wodenbase and wodenbase-backup with --locked --features tools first.
All processes, ports, data and artifacts are isolated below --output.
"""
import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import statistics
import platform
import subprocess
import time

import mysql.connector
import pymysql

from test_native_readiness import Servers, catch_up, free_port, query

ROOT = Path(__file__).resolve().parents[1]


def command(args, **kwargs):
    return subprocess.run([str(arg) for arg in args], check=True, capture_output=True,
                          timeout=180, **kwargs).stdout


def pem(label, der):
    return f"-----BEGIN {label}-----\n".encode() + base64.encodebytes(der) + f"-----END {label}-----\n".encode()


def evaluate(connection, sql, params=()):
    with connection.cursor() as cursor:
        cursor.execute(sql, params)
        return cursor.fetchone()[0]


def wait_backup(connection, sql):
    job = query(connection, sql)[0][0]
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        row = next(row for row in query(connection, "SHOW WB BACKUP JOBS") if row[0] == job)
        if row[2] == "COMPLETED":
            return row[4]
        assert row[2] == "RUNNING", row
        time.sleep(0.05)
    raise TimeoutError("ShangMi backup did not complete")


def interop(connection, openssl, root, fixture):
    message = bytes.fromhex(fixture["message"])
    secret = bytes.fromhex(fixture["private_key_der"])
    public = bytes.fromhex(fixture["public_key_der"])
    private_file = root / "test-private.pem"
    private_file.write_bytes(pem("PRIVATE KEY", secret))
    private_file.chmod(0o600)
    public_file = root / "test-public.pem"
    public_file.write_bytes(pem("PUBLIC KEY", public))
    message_file = root / "message.bin"
    message_file.write_bytes(message)
    digest = command([openssl, "dgst", "-sm3", "-binary", message_file])
    assert evaluate(connection, "SELECT SM3(%s)", (message,)) == digest.hex()
    for identity in [b"1234567812345678", b"application-id", b""]:
        signature = evaluate(connection, "SELECT SM2_SIGN(%s,%s,%s)", (message, secret, identity))
        signature_file = root / "signature.der"
        signature_file.write_bytes(signature)
        option = "distid:" + identity.decode("ascii")
        command([openssl, "pkeyutl", "-verify", "-pubin", "-inkey", public_file,
                 "-rawin", "-digest", "sm3", "-pkeyopt", option, "-in", message_file,
                 "-sigfile", signature_file])
        external = root / "external-signature.der"
        command([openssl, "pkeyutl", "-sign", "-inkey", private_file, "-rawin",
                 "-digest", "sm3", "-pkeyopt", option, "-in", message_file, "-out", external])
        assert evaluate(connection, "SELECT SM2_VERIFY(%s,%s,%s,%s)",
                        (message, external.read_bytes(), public, identity)) == 1
    encrypted = evaluate(connection, "SELECT SM2_ENCRYPT(%s,%s)", (message, public))
    encrypted_file = root / "ciphertext.der"
    encrypted_file.write_bytes(encrypted)
    assert command([openssl, "pkeyutl", "-decrypt", "-inkey", private_file, "-in", encrypted_file]) == message
    external = root / "external-ciphertext.der"
    command([openssl, "pkeyutl", "-encrypt", "-pubin", "-inkey", public_file,
             "-in", message_file, "-out", external])
    assert evaluate(connection, "SELECT SM2_DECRYPT(%s,%s)", (external.read_bytes(), secret)) == message
    key = bytes.fromhex("0123456789abcdeffedcba9876543210")
    iv = bytes(range(16))
    for mode in ["ecb", "cbc", "ctr", "cfb128", "ofb"]:
        cipher_name = "cfb" if mode == "cfb128" else mode
        args = [openssl, "enc", "-sm4-" + cipher_name, "-K", key.hex(), "-in", message_file]
        sql = "SELECT SM4_ENCRYPT(%s,%s,%s)"
        params = (message, key, mode)
        if mode != "ecb":
            args += ["-iv", iv.hex()]
            sql = "SELECT SM4_ENCRYPT(%s,%s,%s,%s)"
            params += (iv,)
        expected = command(args)
        assert evaluate(connection, sql, params) == expected, mode
    return {"openssl": command([openssl, "version"]).decode().strip(),
            "sm2_bidirectional_ids": 3, "sm4_modes": 5, "sm3": True}


def binary_protocol(port, fixture):
    connection = mysql.connector.connect(host="127.0.0.1", port=port, user="root", password="root",
                                         database="test", autocommit=True, use_pure=True,
                                         ssl_disabled=False)
    key = bytes(range(16))
    try:
        with connection.cursor(prepared=True) as cursor:
            sql = "SELECT SM3(?),SM4_GCM_ENCRYPT(?,?,?,?)"
            results = []
            for n in [1, 2, 1]:
                cursor.execute(sql, (b"abc", b"\x00\xff" + bytes([n]), key, bytes([n]) * 12, b"aad"))
                row = cursor.fetchone()
                assert row[0] == "66c7f0f462eeedd9d1f2d46bdc10e4e24167c4875cf2f7a2297da02b8f4ba8e0"
                assert isinstance(row[1], (bytes, bytearray)), (cursor.description, row)
                results.append(bytes(row[1]))
            assert results[0] == results[2] and results[0] != results[1]
            assert cursor.description[1][1] == 252, cursor.description
            cursor.execute("SELECT SM2_VERIFY(?,SM2_SIGN(?,?),?)", (
                b"m", b"m", bytes.fromhex(fixture["private_key_der"]),
                bytes.fromhex(fixture["public_key_der"])))
            assert cursor.fetchone() == (1,)
            try:
                cursor.execute("SELECT SM4_GCM_DECRYPT(?,?,?)", (b"\x00" * 16, key, b"\x00" * 12))
                cursor.fetchall()
            except mysql.connector.Error:
                pass
            else:
                raise AssertionError("corrupt GCM tag was accepted")
            cursor.execute("SELECT 1")
            assert cursor.fetchone() == (1,)
    finally:
        connection.close()
    return {"tls": True, "rebind": True, "binary_result": True, "error_recovery": True}


def recovery(servers, connection, repl_port, backup_binary, root):
    key = "X'0123456789ABCDEFFEDCBA9876543210'"
    nonce = "X'000102030405060708090A0B'"
    query(connection, "CREATE TABLE sm_recovery(id INT PRIMARY KEY,c BLOB,n VARBINARY(12))")
    query(connection, f"INSERT INTO sm_recovery VALUES(1,SM4_GCM_ENCRYPT(X'00FF00',{key},{nonce}),{nonce})")
    replica_port = free_port()
    _, replica = servers.start("replica", replica_port, {
        "WB_ROLE": "replica", "WB_REPL_PORT": str(free_port()),
        "WB_REPL_MASTER_HOST": "127.0.0.1", "WB_REPL_MASTER_PORT": str(repl_port)})
    query(connection, f"INSERT INTO sm_recovery VALUES(2,NULL,{nonce})")
    # Replicate both generated nonce and ciphertext as values, never replay SQL.
    query(connection, f"UPDATE sm_recovery SET n=RANDOM_BYTES(12) WHERE id=2")
    query(connection, f"UPDATE sm_recovery SET c=SM4_GCM_ENCRYPT(X'0001FF',{key},n) WHERE id=2")
    catch_up(connection, replica)
    expected = query(connection, "SELECT id,HEX(c),HEX(n) FROM sm_recovery ORDER BY id")
    assert query(replica, "SELECT id,HEX(c),HEX(n) FROM sm_recovery ORDER BY id") == expected
    decrypted = query(connection, f"SELECT id,HEX(SM4_GCM_DECRYPT(c,{key},n)) FROM sm_recovery ORDER BY id")
    assert query(replica, f"SELECT id,HEX(SM4_GCM_DECRYPT(c,{key},n)) FROM sm_recovery ORDER BY id") == decrypted
    repository = root / "repository"
    base = wait_backup(connection, f"BACKUP DATABASE TO 'file://{repository}'")
    restored = root / "restored"
    command([backup_binary, "restore", "--repository", repository, "--base", base,
             "--data-dir", restored, "--writable"])
    _, restored_connection = servers.start("restored", free_port())
    assert query(restored_connection, "SELECT id,HEX(c),HEX(n) FROM sm_recovery ORDER BY id") == expected
    assert query(restored_connection, f"SELECT id,HEX(SM4_GCM_DECRYPT(c,{key},n)) FROM sm_recovery ORDER BY id") == decrypted
    return {"native_replica_exact_bytes": True, "backup_restore_decryption": True,
            "rows": len(expected), "base": base}


def benchmarks(connection, fixture):
    records = []
    key, nonce = bytes(range(16)), bytes(range(12))
    private = bytes.fromhex(fixture["private_key_der"])
    public = bytes.fromhex(fixture["public_key_der"])
    for length in [16, 64, 1024, 16384, 65536, 1048576]:
        data = b"a" * length
        cases = [
            ("sm3", "SELECT SM3(%s)", (data,)),
            ("sha256", "SELECT SHA2(%s,256)", (data,)),
            ("aes128ecb", "SELECT AES_ENCRYPT(%s,%s)", (data, key)),
            ("sm4_gcm", "SELECT SM4_GCM_ENCRYPT(%s,%s,%s)", (data, key, nonce)),
        ]
        for mode in ["ecb", "cbc", "ctr", "cfb128", "ofb"]:
            if mode == "ecb":
                cases.append(("sm4_" + mode, "SELECT SM4_ENCRYPT(%s,%s,%s)", (data, key, mode)))
            else:
                cases.append(("sm4_" + mode, "SELECT SM4_ENCRYPT(%s,%s,%s,%s)", (data, key, mode, bytes(range(16)))))
        signature = evaluate(connection, "SELECT SM2_SIGN(%s,%s)", (data, private))
        cases += [("sm2_sign", "SELECT SM2_SIGN(%s,%s)", (data, private)),
                  ("sm2_verify", "SELECT SM2_VERIFY(%s,%s,%s)", (data, signature, public))]
        if length <= 65536:
            ciphertext = evaluate(connection, "SELECT SM2_ENCRYPT(%s,%s)", (data, public))
            cases += [("sm2_encrypt", "SELECT SM2_ENCRYPT(%s,%s)", (data, public)),
                      ("sm2_decrypt", "SELECT SM2_DECRYPT(%s,%s)", (ciphertext, private))]
        for name, sql, params in cases:
            evaluate(connection, sql, params)
            samples = []
            for _ in range(7):
                start = time.perf_counter(); evaluate(connection, sql, params)
                samples.append(time.perf_counter() - start)
            records.append({"function": name, "bytes": length,
                            "median_ms": statistics.median(samples) * 1000,
                            "max_ms": max(samples) * 1000,
                            "samples": len(samples)})
    return records


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("target/debug/wodenbase"))
    parser.add_argument("--backup-binary", type=Path, default=Path("target/debug/wodenbase-backup"))
    parser.add_argument("--openssl", default="openssl")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--benchmark", action="store_true")
    args = parser.parse_args()
    root = args.output.resolve()
    root.mkdir(parents=True, exist_ok=False)
    version = command([args.openssl, "version"]).decode()
    assert version.startswith(("OpenSSL 3.", "OpenSSL 4.")), "OpenSSL 3 or 4 required: " + version
    fixture = json.loads((ROOT / "tests/fixtures/sm-crypto-bc180.json").read_text())
    servers = Servers(args.binary.resolve(), root)
    report = {"source": command(["git", "rev-parse", "HEAD"], cwd=ROOT).decode().strip(),
              "binary_sha256": hashlib.sha256(args.binary.read_bytes()).hexdigest(),
              "profile": "caller-supplied binary; see build log", "platform": platform.platform(),
              "machine": platform.machine(), "rustc": command(["rustc", "--version"], cwd=ROOT).decode().strip()}
    changed = set(command(["git", "diff", "--name-only"], cwd=ROOT).decode().splitlines())
    changed.update(command(["git", "ls-files", "--others", "--exclude-standard"], cwd=ROOT).decode().splitlines())
    report["workspace_sha256"] = {name: hashlib.sha256((ROOT / name).read_bytes()).hexdigest()
                                  for name in sorted(changed) if (ROOT / name).is_file()}
    try:
        port, repl_port = free_port(), free_port()
        _, connection = servers.start("master", port, {"WB_ROLE": "master", "WB_REPL_PORT": str(repl_port)})
        report["interop"] = interop(connection, args.openssl, root, fixture)
        report["binary_protocol"] = binary_protocol(port, fixture)
        report["recovery"] = recovery(servers, connection, repl_port, args.backup_binary.resolve(), root)
        if args.benchmark:
            report["benchmark"] = benchmarks(connection, fixture)
        report["passed"] = True
    finally:
        servers.close()
        (root / "results.json").write_text(json.dumps(report, indent=2, default=str) + "\n")
    print(json.dumps(report, indent=2, default=str))


if __name__ == "__main__":
    main()
