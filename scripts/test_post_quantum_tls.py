#!/usr/bin/env python3
"""Verify real Connector/J hybrid TLS and classical-client compatibility locally.

Requires a PQ-capable JDK (for example JDK 27), an older JDK, Connector/J jars,
and openssl. All connections verify the certificate and hostname. Only the
owned disposable server is stopped. Logs and summary.json remain in --output.
"""

import argparse
import hashlib
import json
import os
import re
import signal
import socket
import subprocess
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=ROOT / "target/debug/wodenbase")
    parser.add_argument("--jdk", type=Path, required=True, help="PQ-capable JDK home")
    parser.add_argument("--legacy-jdk", type=Path, required=True)
    parser.add_argument("--connector-j", type=Path, action="append", required=True)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    Path("/tmp/mydb").mkdir(exist_ok=True)
    out = args.output or Path(tempfile.mkdtemp(prefix="post-quantum-tls-", dir="/tmp/mydb"))
    out = out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    if (out / "data").exists():
        parser.error("--output already contains a data directory; use a fresh directory")
    env = {k: v for k, v in os.environ.items() if not k.startswith("WB_")}
    env.update(WB_ROOT_PASSWORD="root", WB_MEMORY_TARGET="512M")
    results = []

    def digest(path):
        with path.open("rb") as stream:
            return hashlib.file_digest(stream, "sha256").hexdigest()

    (out / "environment.json").write_text(json.dumps(dict(
        binary=str(args.binary.resolve()), binary_sha256=digest(args.binary),
        jdk=str(args.jdk.resolve()), legacy_jdk=str(args.legacy_jdk.resolve()),
        drivers={str(jar.resolve()): digest(jar) for jar in args.connector_j},
    ), indent=2) + "\n")

    def run(command, log, timeout=60):
        with (out / log).open("w") as stream:
            result = subprocess.run([str(arg) for arg in command], stdout=stream,
                                    stderr=subprocess.STDOUT, env=env, timeout=timeout)
        if result.returncode:
            raise RuntimeError(f"Command exited {result.returncode}; see {out / log}")
        return (out / log).read_text()

    run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
         "-keyout", out / "ca.key", "-out", out / "ca.pem", "-days", "1",
         "-subj", "/CN=wodenbase PQ TLS test CA"], "ca.log")
    run(["openssl", "req", "-new", "-newkey", "rsa:2048", "-nodes",
         "-keyout", out / "server.key", "-out", out / "server.csr",
         "-subj", "/CN=localhost"], "csr.log")
    (out / "extensions.cnf").write_text(
        "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\n"
        "extendedKeyUsage=serverAuth\nsubjectAltName=DNS:localhost,IP:127.0.0.1\n")
    run(["openssl", "x509", "-req", "-in", out / "server.csr", "-CA", out / "ca.pem",
         "-CAkey", out / "ca.key", "-CAcreateserial", "-out", out / "server.pem",
         "-days", "1", "-sha256", "-extfile", out / "extensions.cnf"], "sign.log")
    run([args.jdk / "bin/keytool", "-importcert", "-noprompt", "-alias", "wodenbase-test-ca",
         "-file", out / "ca.pem", "-keystore", out / "trust.p12", "-storetype", "PKCS12",
         "-storepass", "test-password"], "keytool.log")
    run([args.jdk / "bin/javac", "--release", "8", "-d", out,
         ROOT / "scripts/fixtures/JdbcPostQuantumTls.java"], "javac.log")
    run([args.jdk / "bin/java", "-version"], "java-pq.log")
    run([args.legacy_jdk / "bin/java", "-version"], "java-legacy.log")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    with (out / "server.log").open("w") as log:
        server = subprocess.Popen(
            [str(args.binary.resolve()), "--host", "127.0.0.1", "--port", str(port),
             "--data-dir", str(out / "data"), "--ssl-cert", str(out / "server.pem"),
             "--ssl-key", str(out / "server.key")], stdout=log, stderr=subprocess.STDOUT, env=env)
        try:
            deadline = time.monotonic() + 60
            while True:
                if server.poll() is not None:
                    raise RuntimeError(f"Server exited; see {out / 'server.log'}")
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=0.5):
                        break
                except OSError:
                    if time.monotonic() >= deadline:
                        raise RuntimeError("Server startup timed out")
                    time.sleep(0.1)
            cases = [
                ("pq-default", args.jdk, "TLSv1.3", None, "x25519mlkem768"),
                ("pq-only", args.jdk, "TLSv1.3", "X25519MLKEM768", "x25519mlkem768"),
                ("classical-only", args.jdk, "TLSv1.3", "x25519", "x25519"),
                ("legacy-tls13", args.legacy_jdk, "TLSv1.3", None, "x25519"),
                ("legacy-tls12", args.legacy_jdk, "TLSv1.2", "secp256r1", None),
            ]
            for index, jar in enumerate(args.connector_j):
                for label, jdk, version, groups, expected_group in cases:
                    command = [jdk / "bin/java", "-Djavax.net.debug=ssl:handshake",
                               f"-Djavax.net.ssl.trustStore={out / 'trust.p12'}",
                               "-Djavax.net.ssl.trustStorePassword=test-password"]
                    if groups:
                        command.append(f"-Djdk.tls.namedGroups={groups}")
                    url = (f"jdbc:mysql://127.0.0.1:{port}/test?sslMode=VERIFY_IDENTITY"
                           f"&tlsVersions={version}")
                    command += ["-cp", os.pathsep.join([str(out), str(jar.resolve())]),
                                "JdbcPostQuantumTls", url, version]
                    log_name = f"jdbc-{index}-{label}.log"
                    output = run(command, log_name)
                    if "PASS JDBC TLS " + version not in output:
                        raise AssertionError(f"JDBC probe did not pass: {log_name}")
                    # Check the server's choice, never the client's advertised groups.
                    shares = [group.lower() for group in re.findall(
                        r'"server_share"\s*:\s*\{\s*"named group"\s*:\s*([^\s,}]+)', output)]
                    if expected_group and shares != [expected_group]:
                        raise AssertionError(f"Wrong ServerHello group {shares}: {log_name}")
                    results.append(dict(driver=jar.name, case=label, tls=version,
                                        server_groups=shares, log=log_name))
                    print(f"PASS {jar.name}: {label}, {version}, server_share={shares}", flush=True)
        finally:
            if server.poll() is None:
                server.send_signal(signal.SIGTERM)
            try:
                server.wait(timeout=20)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait()
            (out / "summary.json").write_text(json.dumps(results, indent=2) + "\n")
    print(f"Evidence: {out}")


if __name__ == "__main__":
    main()
