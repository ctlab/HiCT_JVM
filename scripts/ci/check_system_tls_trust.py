#!/usr/bin/env python3
"""Verify platform trust stores against a disposable loopback certificate."""

import argparse
from contextlib import contextmanager
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import os
from pathlib import Path
import secrets
import shlex
import shutil
import ssl
import subprocess
import sys
import tempfile
import threading


def command(*arguments, **kwargs):
    return subprocess.run(arguments, check=True, timeout=30, **kwargs)


def generate(root):
    openssl = shutil.which("openssl")
    if openssl is None and sys.platform == "win32":
        openssl = str(Path(os.environ["ProgramFiles"]) / "Git/usr/bin/openssl.exe")
    if openssl is None:
        raise RuntimeError("OpenSSL is required for the disposable certificate")
    key, cert = root / "fixture.key", root / "fixture.crt"
    config = root / "fixture.cnf"
    config.write_text(
        "[req]\ndistinguished_name = subject\n[subject]\n"
        "[ca]\nsubjectAltName = DNS:localhost\nbasicConstraints = critical,CA:TRUE\n",
        encoding="ascii",
    )
    command(openssl, "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
            "-config", str(config), "-extensions", "ca", "-subj", "/CN=HiCT temporary TLS test CA",
            "-keyout", str(key), "-out", str(cert),
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    return key, cert


@contextmanager
def system_store(root, cert, env):
    if sys.platform.startswith("linux"):
        yield env | {"SSL_CERT_FILE": str(cert)}
        return
    if os.environ.get("GITHUB_ACTIONS") != "true":
        raise RuntimeError("Run the Windows and macOS store tests on a disposable hosted runner")
    der = ssl.PEM_cert_to_DER_cert(cert.read_text(encoding="ascii"))
    thumbprint = hashlib.sha1(der, usedforsecurity=False).hexdigest()
    if sys.platform == "win32":
        # The Current User Root operation can open an interactive confirmation.
        command("certutil", "-f", "-addstore", "Root", str(cert))
        try:
            yield env
        finally:
            command("certutil", "-delstore", "Root", thumbprint)
        return
    security = "/usr/bin/security"
    original = shlex.split(command(security, "list-keychains", "-d", "user", capture_output=True, text=True).stdout)
    password = secrets.token_hex(20)
    keychain = str(root / "hict-test.keychain-db")
    command(security, "create-keychain", "-p", password, keychain)
    try:
        command(security, "unlock-keychain", "-p", password, keychain)
        command(security, "list-keychains", "-d", "user", "-s", keychain, *original)
        # Import does not grant trust. On the disposable runner, keep the
        # certificate in this keychain so deleting it clears the usable root.
        # Removing admin trust directly requires an interactive confirmation.
        command("sudo", "-n", security, "add-trusted-cert", "-d", "-r", "trustRoot",
                "-p", "ssl", "-k", keychain, str(cert))
        yield env
    finally:
        try:
            command(security, "list-keychains", "-d", "user", "-s", *original)
        finally:
            command(security, "delete-keychain", keychain)


class Response(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Length", "0")
        self.end_headers()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jar", required=True, type=Path)
    args = parser.parse_args()
    jar = args.jar.resolve(strict=True)
    source = Path(__file__).with_name("TlsTrustProbe.java").resolve(strict=True)
    default = {k: v for k, v in os.environ.items() if k not in ("SSL_CERT_FILE", "SSL_CERT_DIR")}
    with tempfile.TemporaryDirectory(prefix="hict-tls-probe-") as temporary:
        root = Path(temporary)
        key, cert = generate(root)
        with ThreadingHTTPServer(("127.0.0.1", 0), Response) as server:
            if server.server_port in (5000, 8080, 8765):
                raise RuntimeError("A reserved port was assigned")
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.load_cert_chain(cert, key)
            server.socket = context.wrap_socket(server.socket, server_side=True)
            worker = threading.Thread(target=server.serve_forever, daemon=True)
            worker.start()

            def probe(mode, allowed, env, host="localhost"):
                url = f"https://{host}:{server.server_port}/"
                command("java", "--class-path", str(jar), str(source), url, mode, str(allowed).lower(), env=env)

            try:
                probe("system", False, default)
                probe("bundled", False, default)
                probe("insecure", True, default, "127.0.0.1")
                with system_store(root, cert, default) as trusted:
                    probe("system", True, trusted)
                    probe("system", False, trusted, "127.0.0.1")
                    probe("bundled", False, trusted)
                probe("system", False, default)
            finally:
                server.shutdown()
                worker.join()


if __name__ == "__main__":
    main()
