#!/usr/bin/env python3
"""Exercise the release installer entry points against an isolated HTTPS mirror."""

import argparse
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import errno
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import lzma
import os
from pathlib import Path
import shutil
import ssl
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
from urllib.parse import urlsplit
import zipfile

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts/release"))
from hict_keyring import installer_table, public_key
from hict_update_manifest import canonical_bytes, manifest_for
from render_installers import render

STABLE = "3.1.0"
DEVELOPMENT = "3.0.93"
CHANNELS = {
    "stable": (STABLE, f"v{STABLE}", "hict3-release-A"),
    "development": (DEVELOPMENT, f"jvm-sfx-native-{DEVELOPMENT}", "hict3-dev-A"),
}
STABLE_BRANCH = "/releases/download/latest-master"
SIGNATURE_FAILURE = "the update information is not signed by the HiCT release key"
LINUX_PAYLOADS = {"linux-x86_64", "darwin-arm64", "darwin-x86_64"}
COMMANDS = ("awk", "base64", "cat", "chmod", "cp", "date", "df", "dd", "dirname", "grep", "getconf", "ln", "mkdir", "mktemp",
            "mv", "od", "paste", "rm", "sed", "sha256sum", "sh", "sleep", "tr", "uname", "wc", "fold")
MANYLINUX = "quay.io/pypa/manylinux2014_x86_64@sha256:f6a6f153c9cf45470507ebbc27013e5db14ce21331b62fd2c540561f25e5f0a5"


def openssl(*args):
    return subprocess.run([config.openssl, *map(str, args)], check=True, capture_output=True).stdout


def detach_macos_test_volume(mount):
    command = ["hdiutil", "detach", mount]
    for delay in (1, 2, 4, 8):
        result = subprocess.run(command, capture_output=True, text=True, timeout=60)
        if result.returncode != errno.EBUSY:
            result.check_returncode()
            return
        print(f"Test volume is busy. Retrying detach in {delay} s. {result.stderr.strip()}",
              file=sys.stderr, flush=True)
        time.sleep(delay)
    subprocess.run(command, check=True, timeout=60)


@contextmanager
def small_volume(work):
    """Mount a disposable small filesystem on a hosted runner."""
    if os.name == "nt":
        mount = next(Path(f"{letter}:/") for letter in "HIJKLMNOPQRSTUVWXYZ" if not Path(f"{letter}:/").exists())
        image = work / "space-test.vhd"
        script = work / "diskpart.txt"

        def diskpart(commands):
            script.write_text("\n".join(commands) + "\n", encoding="ascii")
            result = subprocess.run(["diskpart.exe", "/s", script], capture_output=True, text=True, timeout=90)
            if result.returncode:
                raise RuntimeError(result.stdout + result.stderr)

        try:
            diskpart([f'create vdisk file="{image}" maximum=32 type=expandable',
                      'attach vdisk', 'create partition primary', 'format fs=ntfs quick',
                      f'assign letter={mount.drive[0]}'])
            yield mount
        finally:
            if image.exists():
                diskpart([f'select vdisk file="{image}"', 'detach vdisk'])
    else:
        mount = work / "space-test"
        mount.mkdir()
        macos = sys.platform == "darwin"
        if macos:
            image = work / "space-test.dmg"
            subprocess.run(["hdiutil", "create", "-size", "16m", "-fs", "HFS+", "-volname", "HiCT Space Check", image],
                           check=True, capture_output=True)
            subprocess.run(["hdiutil", "attach", "-nobrowse", "-mountpoint", mount, image],
                           check=True, capture_output=True)
        else:
            subprocess.run(["sudo", "-n", "mount", "-t", "tmpfs", "-o", "size=8m,mode=1777", "tmpfs", mount], check=True)
        try:
            yield mount
        finally:
            if macos:
                detach_macos_test_volume(mount)
            else:
                subprocess.run(["sudo", "-n", "umount", mount], check=True, timeout=60)


class MacosTestVolumeCleanup(unittest.TestCase):
    def test_retries_a_busy_detach(self):
        mount = Path("space-test")
        command = ["hdiutil", "detach", mount]
        busy = subprocess.CompletedProcess(command, errno.EBUSY, stderr="Resource busy")
        success = subprocess.CompletedProcess(command, 0)
        with patch.object(subprocess, "run", side_effect=[busy, success]) as run, \
             patch.object(time, "sleep") as sleep:
            detach_macos_test_volume(mount)
        self.assertEqual(run.call_count, 2)
        self.assertTrue(all(call.args[0] == command for call in run.call_args_list))
        sleep.assert_called_once_with(1)

    def test_other_detach_errors_are_reported_immediately(self):
        failed = subprocess.CompletedProcess(["hdiutil", "detach"], 1, stderr="Invalid mount")
        with patch.object(subprocess, "run", return_value=failed) as run, \
             patch.object(time, "sleep") as sleep:
            with self.assertRaises(subprocess.CalledProcessError) as rejection:
                detach_macos_test_volume(Path("space-test"))
        self.assertEqual(rejection.exception.stderr, "Invalid mount")
        run.assert_called_once()
        sleep.assert_not_called()


class Mirror:
    def __init__(self, root):
        self.root = root
        self.files = {}
        self.overrides = {}
        self.truncated = set()
        self.without_content_length = set()
        self.keys = {}
        self.release_index = []
        self.signed_manifests = {}

    def start(self):
        self.prepare()
        mirror = self

        class Request(BaseHTTPRequestHandler):
            def do_GET(self):
                url = urlsplit(self.path)
                if url.path == "/api/releases":
                    content = json.dumps(mirror.release_index if "page=1" in url.query else [], indent=2).encode()
                else:
                    content = mirror.overrides.get(url.path, mirror.files.get(url.path))
                if content is None:
                    self.send_error(404)
                    return
                self.send_response(200)
                if url.path not in mirror.without_content_length:
                    size = content.stat().st_size if isinstance(content, Path) else len(content)
                    self.send_header("Content-Length", str(size))
                self.end_headers()
                try:
                    if isinstance(content, Path):
                        with content.open("rb") as release:
                            shutil.copyfileobj(release, self.wfile)
                    elif url.path in mirror.truncated:
                        self.wfile.write(content[:len(content) // 2])
                    else:
                        self.wfile.write(content)
                except (BrokenPipeError, ConnectionResetError):
                    return

            def log_message(self, *_args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Request)
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(self.root / "server.crt", self.root / "server.key")
        self.server.socket = context.wrap_socket(self.server.socket, server_side=True)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.url = f"https://127.0.0.1:{self.server.server_port}"

    def stop(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)

    def prepare(self):
        self.unpacker = config.unpacker or self.root / "unused-linux-helper"
        if config.unpacker is None:
            self.unpacker.write_bytes(b"Only the Linux tests use the static signature helper.\n")
        for identifier in ("hict3-release-A", "hict3-dev-A", "hict3-release-B"):
            self.keys[identifier] = self.create_signer(identifier)
        entries = [self.keys[identifier][1] for identifier in ("hict3-release-A", "hict3-dev-A")]
        self.trust = self.root / "trusted.txt"
        self.trust.write_text("\n".join(installer_table({
            "schema": 1, "product": "HiCT", "sequence": 1, "keys": entries, "withdrawn": [],
        })) + "\n", encoding="ascii")
        self.empty_trust = self.root / "empty-trust.txt"
        self.empty_trust.write_text("", encoding="ascii")
        self.make_tls()
        self.installer_dir = self.root / "installer"
        render(CHANNELS["stable"][1], self.unpacker, self.root / "no-embedded-keys", self.installer_dir)
        for channel, (version, tag, identifier) in CHANNELS.items():
            dist = self.root / tag
            dist.mkdir()
            for platform in sorted(LINUX_PAYLOADS) if os.name != "nt" else ():
                if platform == "linux-x86_64" and config.unpacker is None:
                    continue
                self.make_runfile(dist, version, platform)
            package = f"HiCT-{version}-windows-x86_64"
            with zipfile.ZipFile(dist / (package + "-portable.zip"), "w") as archive:
                archive.writestr(package + "/bin/hict.cmd", '@echo off\r\n> "%HICT_INSTALL_FIXTURE_LOG%" echo %*\r\n')
            manifest = manifest_for(dist, channel=channel, tag=tag, version=version, build=151, key_id=identifier)
            payload = canonical_bytes(manifest)
            self.signed_manifests[channel] = manifest
            prefix = f"/releases/download/{tag}"
            name = f"hict-update-{channel}.json"
            self.files[prefix + "/" + name] = payload
            self.files[prefix + "/" + name + ".sig"] = self.sign(payload, identifier)
            for item in dist.iterdir():
                self.files[prefix + "/" + item.name] = item.read_bytes()
            self.release_index.append({
                "tag_name": tag, "prerelease": channel == "development",
                "assets": [{"name": name, "browser_download_url": f"https://github.com/ctlab/HiCT_JVM{prefix}/{name}"}],
            })
            if channel == "stable":
                self.files[STABLE_BRANCH + "/" + name] = payload
                self.files[STABLE_BRANCH + "/" + name + ".sig"] = self.sign(payload, identifier)
                self.files[prefix + "/hict-unpack-linux-x86_64"] = self.unpacker.read_bytes()

    def create_signer(self, identifier):
        secret = self.root / f"test-{identifier}.pem"
        public = self.root / f"{identifier}.pub.pem"
        openssl("ecparam", "-name", "prime256v1", "-param_enc", "named_curve", "-genkey", "-noout", "-out", secret)
        openssl("ec", "-in", secret, "-pubout", "-conv_form", "uncompressed", "-param_enc", "named_curve", "-out", public)
        return secret, public_key(public)

    def sign(self, content, identifier):
        blob = self.root / "sign-this"
        blob.write_bytes(content)
        return openssl("dgst", "-sha256", "-sign", self.keys[identifier][0], blob)

    def make_tls(self):
        conf = self.root / "ca.cnf"
        conf.write_text("""[ req ]
distinguished_name = dn
prompt = no
[ dn ]
CN = HiCT installer fixture
[ ca ]
basicConstraints = critical,CA:TRUE
keyUsage = critical,keyCertSign,cRLSign
[ leaf ]
basicConstraints = critical,CA:FALSE
keyUsage = critical,digitalSignature,keyEncipherment
extendedKeyUsage = serverAuth
subjectAltName = DNS:localhost,IP:127.0.0.1
""", encoding="ascii")
        self.ca = self.root / "ca.crt"
        ca_key = self.root / "ca.key"
        openssl("req", "-new", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2",
                "-config", conf, "-extensions", "ca", "-keyout", ca_key, "-out", self.ca)
        openssl("req", "-new", "-newkey", "rsa:2048", "-nodes", "-config", conf, "-subj", "/CN=localhost",
                "-keyout", self.root / "server.key", "-out", self.root / "server.csr")
        openssl("x509", "-req", "-days", "2", "-in", self.root / "server.csr", "-CA", self.ca,
                "-CAkey", ca_key, "-CAcreateserial", "-extfile", conf, "-extensions", "leaf",
                "-out", self.root / "server.crt")

    def make_runfile(self, dist, version, platform, extra_file_bytes=0):
        package = f"HiCT-{version}-{platform}"
        tar_bytes = io.BytesIO()
        with tarfile.open(fileobj=tar_bytes, mode="w", format=tarfile.USTAR_FORMAT) as archive:
            for directory in (package, package + "/bin"):
                entry = tarfile.TarInfo(directory)
                entry.type = tarfile.DIRTYPE
                entry.mode = 0o755
                archive.addfile(entry)
            launcher = b'#!/bin/sh\nprintf "%s\\n" "$@" > "$HICT_INSTALL_FIXTURE_LOG"\n'
            entry = tarfile.TarInfo(package + "/bin/hict")
            entry.mode = 0o755
            entry.size = len(launcher)
            archive.addfile(entry, io.BytesIO(launcher))
            if extra_file_bytes:
                entry = tarfile.TarInfo(package + "/space-test")
                entry.size = extra_file_bytes
                archive.addfile(entry, io.BytesIO(bytes(extra_file_bytes)))
        payload = dist / "payload.xz"
        plain = tar_bytes.getvalue()
        payload.write_bytes(lzma.compress(plain, check=lzma.CHECK_CRC64))
        command = [sys.executable, str(ROOT / "scripts/portable/build_runfile.py"), "--platform", platform,
                   "--version", version, "--package-name", package, "--payload", str(payload),
                   "--expanded-bytes", str(len(plain)), "--output", str(dist / (package + ".run"))]
        if platform == "linux-x86_64":
            command += ["--unpacker", str(config.unpacker)]
        subprocess.run(command, check=True, capture_output=True)
        payload.unlink()


class InstallerAcceptance(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory(prefix="hict-installer-check-", dir=config.scratch)
        cls.addClassCleanup(cls.temp.cleanup)
        cls.mirror = Mirror(Path(cls.temp.name))
        cls.mirror.start()
        cls.addClassCleanup(cls.mirror.stop)

    def setUp(self):
        self.case = Path(tempfile.mkdtemp(prefix="case-", dir=self.mirror.root))
        self.home = self.case / "home"
        self.scratch = self.case / "scratch"
        self.home.mkdir()
        self.scratch.mkdir()
        self.log = self.case / "install.log"
        self.mirror.overrides.clear()
        self.mirror.truncated.clear()
        self.mirror.without_content_length.clear()

    def executables(self):
        if config.shell and os.name != "nt":
            yield "sh"
        if config.powershell:
            yield "ps"

    def invocation(self, mode, flags, expected=0, trust=None, extra_env=None, prefix=(), cwd=None):
        env = {key: value for key, value in os.environ.items() if not key.startswith("HICT_")}
        if mode == "ps" and os.name == "nt":
            # The runner starts in PowerShell 7. Let Windows PowerShell 5.1
            # initialize its own module search path after the Python hop.
            env = {name: value for name, value in env.items()
                   if name.casefold() not in {"psmodulepath", "psmoduleanalysiscachepath"}}
            # Keep PowerShell's own background cache outside the home under test.
            env["PSModuleAnalysisCachePath"] = str(self.scratch / "PSModuleAnalysisCache")
        env.update(HOME=str(self.home), USERPROFILE=str(self.home), TMPDIR=str(self.scratch), TEMP=str(self.scratch),
                   TMP=str(self.scratch), XDG_DATA_HOME=str(self.home / ".local/share"),
                   XDG_CACHE_HOME=str(self.scratch / "shell-cache"),
                   LOCALAPPDATA=str(self.home / "AppData/Local"),
                   HICT_INSTALL_TEST_MODE="1", HICT_TRUSTED_KEYS_FILE=str(trust or self.mirror.trust),
                   HICT_INSTALL_FIXTURE_LOG=str(self.log))
        env.update(extra_env or {})
        if sys.platform == "darwin" and mode == "sh":
            keep = ("HOME", "TMPDIR", "XDG_DATA_HOME", "HICT_INSTALL_TEST_MODE", "HICT_TRUSTED_KEYS_FILE",
                    "HICT_INSTALL_FIXTURE_LOG", "JAVA_TOOL_OPTIONS")
            env = {name: env[name] for name in keep if name in env}
            env["PATH"] = (extra_env or {}).get("PATH", "/usr/bin:/bin:/usr/sbin:/sbin")
        if mode == "sh":
            command = [config.shell, self.mirror.installer_dir / "install-hict.sh", "--base-url", self.mirror.url,
                       "--cacert", self.mirror.ca, "--no-start", *flags]
        else:
            translated = [("-" + "".join(word.capitalize() for word in item[2:].split("-"))) if item.startswith("--")
                          else item for item in flags]
            command = [config.powershell, "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-File",
                       self.mirror.installer_dir / "install-hict.ps1", "-BaseUrl", self.mirror.url,
                       "-CaCert", self.mirror.ca, "-NoStart", *translated]
        timeout = 360 if config.mac_package and extra_env else 90
        result = subprocess.run([str(value) for value in (*prefix, *command)], env=env, capture_output=True,
                                text=True, errors="replace", timeout=timeout, cwd=cwd)
        self.assertEqual(result.returncode, expected, (command, result.stdout, result.stderr))
        self.assertIn("TEST KEYS", result.stderr)
        if expected:
            self.assertIn("Technical detail:", result.stderr)
            self.assertIn(f"exited with code {expected}.", result.stderr)
        self.assertFalse(list(self.scratch.glob("hict-install*")), list(self.scratch.iterdir()))
        return result

    def ok_flags(self, mode, name):
        # The actual Windows standard-user job invokes the native cmd entry point.
        if mode == "ps" and os.name != "nt":
            return ["--portable", str(self.case / name)]
        return []

    def assert_installed(self, mode, version, output_name):
        if mode == "ps" and os.name != "nt":
            self.assertTrue((self.case / output_name / f"HiCT-{version}-windows-x86_64/bin/hict.cmd").is_file())
        else:
            self.assertIn(f"HiCT-{version}-", self.log.read_text(errors="replace"))

    def test_stable_development_version_and_listing(self):
        for mode in self.executables():
            for label, version, options in (
                ("stable", STABLE, ["--channel", "stable"]),
                ("stable-version", STABLE, ["--channel", "stable", "--version", STABLE]),
                ("development", DEVELOPMENT, ["--channel", "development"]),
                ("version", DEVELOPMENT, ["--version", DEVELOPMENT]),
            ):
                with self.subTest(mode=mode, release=label):
                    self.log.unlink(missing_ok=True)
                    output = f"{mode}-{label}"
                    result = self.invocation(mode, options + self.ok_flags(mode, output))
                    self.assertIn(f"HiCT {version}", result.stdout)
                    self.assert_installed(mode, version, output)
            listed = self.invocation(mode, ["--list"]).stdout
            self.assertIn(f"stable  {STABLE}", listed)
            self.assertIn(f"development  {DEVELOPMENT}", listed)

    def test_sig_tamper_wrong_key_and_absent_keys(self):
        base = STABLE_BRANCH + "/hict-update-stable.json"
        original = self.mirror.files[base]
        for mode in self.executables():
            with self.subTest(mode=mode):
                self.mirror.overrides[base] = original.replace(b'"build":151', b'"build":152')
                self.assertIn(SIGNATURE_FAILURE, self.invocation(mode, ["--channel", "stable"], expected=3).stderr)
                self.mirror.overrides.pop(base)
                self.mirror.overrides[base + ".sig"] = self.mirror.sign(original, "hict3-release-B")
                self.assertIn(SIGNATURE_FAILURE, self.invocation(mode, ["--channel", "stable"], expected=3).stderr)
                self.mirror.overrides.clear()
                self.assertIn("no release keys", self.invocation(mode, [], expected=3, trust=self.mirror.empty_trust).stderr)
                self.assertFalse(self.log.exists())

    def test_bad_asset_expiry_downgrade_and_interrupted_download(self):
        base = STABLE_BRANCH + "/hict-update-stable.json"
        version, tag, signer = CHANNELS["stable"]
        for mode in self.executables():
            with self.subTest(mode=mode):
                platform = "windows-x86_64" if mode == "ps" else ("darwin-" + os.uname().machine if sys.platform == "darwin" else "linux-x86_64")
                suffix = "portable.zip" if mode == "ps" else "run"
                asset = f"HiCT-{version}-{platform}" + ("-" if mode == "ps" else ".") + suffix
                path = f"/releases/download/{tag}/{asset}"
                original = self.mirror.files[path]
                self.mirror.overrides[path] = original[:-1] + bytes([original[-1] ^ 1])
                self.assertIn("SHA-256 mismatch", self.invocation(mode, ["--channel", "stable"], expected=2).stderr)
                self.mirror.overrides.clear()
                expired = dict(self.mirror.signed_manifests["stable"], expiresEpoch=1)
                self.mirror.overrides[base] = canonical_bytes(expired)
                self.mirror.overrides[base + ".sig"] = self.mirror.sign(self.mirror.overrides[base], signer)
                self.assertIn("expired", self.invocation(mode, ["--channel", "stable"], expected=8).stderr)
                self.mirror.overrides.clear()
                if mode == "ps":
                    install = self.home / "AppData/Local/Programs/HiCT"
                elif sys.platform == "darwin":
                    install = self.home / "Library/Application Support/HiCT"
                else:
                    install = self.home / ".local/share/hict"
                install.mkdir(parents=True)
                (install / "current").write_text("9.0.0\n", encoding="ascii")
                self.assertIn("newer HiCT is installed", self.invocation(mode, ["--channel", "stable"], expected=8).stderr)
                shutil.rmtree(install)
                self.mirror.truncated.add(path)
                self.invocation(mode, ["--channel", "stable"], expected=7)
                self.mirror.truncated.clear()
                self.mirror.without_content_length.add(path)
                self.mirror.overrides[path] = original[:len(original) // 2]
                result = self.invocation(mode, ["--channel", "stable"], expected=7)
                self.assertIn("download was interrupted", result.stderr)
                self.mirror.without_content_length.clear()
                self.mirror.overrides[path] = original + b"extra"
                result = self.invocation(mode, ["--channel", "stable"], expected=7)
                self.assertIn("exceeds the signed package size", result.stderr)
                self.mirror.overrides.pop(path)
                self.assertFalse(self.log.exists())

    def test_portable_leaves_the_home_untouched(self):
        for mode in self.executables():
            with self.subTest(mode=mode):
                target = self.case / f"portable {mode}"
                self.invocation(mode, ["--portable", str(target)])
                self.assertTrue(any(target.glob("HiCT-*/bin/*")))
                self.assertFalse(self.log.exists())
                profile_paths = sorted(path.relative_to(self.home) for path in self.home.rglob("*"))
                unexpected = [path for path in profile_paths
                              if not (self.home / path).is_dir() or "hict" in path.as_posix().casefold()]
                self.assertEqual(unexpected, [], profile_paths)

    def test_portable_destination_matrix_and_verified_package_recovery(self):
        for mode in self.executables():
            work = self.case / mode
            work.mkdir()
            nested = work / "nested"
            nested.mkdir()
            (work / "already present").write_text("keep", encoding="ascii")
            cases = (
                ("dot", ".", work),
                ("parent", "../", work),
                ("home", f"~/portable {mode}", self.home / f"portable {mode}"),
                ("missing", "new/folder", nested / "new/folder"),
                ("space", "with a space/", nested / "with a space"),
            )
            for name, option, output in cases:
                with self.subTest(mode=mode, case=name):
                    result = self.invocation(mode, ["--portable", option], cwd=work if name == "dot" else nested)
                    self.assertIn(f"HiCT {STABLE} is ready in", result.stdout)
                    packages = list(output.glob(f"HiCT-{STABLE}-*/bin"))
                    self.assertEqual(len(packages), 1)
                    self.assertFalse(list(output.glob("*.partial")))
                    result = self.invocation(mode, ["--portable", option], expected=4,
                                             cwd=work if name == "dot" else nested)
                    self.assertIn(f"HiCT {STABLE} is already unpacked in", result.stderr)
                    self.assertIn("To unpack it manually", result.stderr)
                    self.assert_verified_package(output, packages[0].parent.name)
                    shutil.rmtree(packages[0].parent)
                    for archive in output.glob(f"HiCT-{STABLE}-*"):
                        archive.unlink()
            self.assertEqual((work / "already present").read_text(encoding="ascii"), "keep")

            denied = work / "read only"
            denied.mkdir()
            if os.name == "nt":
                user = subprocess.check_output(["whoami"], text=True).strip()
                subprocess.run(["icacls", denied, "/deny", f"{user}:(W)"], check=True, capture_output=True)
            else:
                denied.chmod(0o500)
            try:
                result = self.invocation(mode, ["--portable", str(denied)], expected=4)
                self.assertIn("Check that you can write there", result.stderr)
                downloads = self.home / "Downloads"
                archive, = downloads.iterdir()
                self.assert_verified_package(downloads, archive.name.split("-portable.zip")[0].removesuffix(".run"))
                archive.unlink()
            finally:
                if os.name == "nt":
                    subprocess.run(["icacls", denied, "/remove:d", user], check=True, capture_output=True)
                else:
                    denied.chmod(0o700)
            self.assertFalse(list(denied.iterdir()))

    def assert_verified_package(self, folder, package):
        files = list(folder.glob(f"{package}*.zip")) + list(folder.glob(f"{package}.run"))
        self.assertEqual(len(files), 1)
        asset = f"/releases/download/{CHANNELS['stable'][1]}/{files[0].name}"
        self.assertEqual(files[0].read_bytes(), self.mirror.overrides.get(asset, self.mirror.files[asset]))

    def test_insufficient_disk_space_for_download_and_extraction(self):
        if not config.space_test:
            self.skipTest("Run --space-test on a disposable hosted runner")
        base = STABLE_BRANCH + "/hict-update-stable.json"
        with small_volume(self.case) as mount:
            self.assertLess(shutil.disk_usage(mount).free, 64 * 1024 * 1024, mount)
            for mode in self.executables():
                with self.subTest(mode=mode):
                    tier, tag, signer = CHANNELS["stable"]
                    platform = ("windows-x86_64" if mode == "ps" else
                                ("darwin-" + os.uname().machine if sys.platform == "darwin" else "linux-x86_64"))
                    package = f"HiCT-{tier}-{platform}"
                    asset = package + ("-portable.zip" if mode == "ps" else ".run")
                    asset_url = f"/releases/download/{tag}/{asset}"
                    tmp = mount / "temp"
                    tmp.mkdir(exist_ok=True)
                    output = mount / "destination"
                    extra_bytes = 64 * 1024 * 1024

                    def set_manifest(**fields):
                        manifest = self.mirror.signed_manifests["stable"]
                        assets = [entry | fields if entry["platform"] == platform else entry
                                  for entry in manifest["assets"]]
                        raw = canonical_bytes(manifest | {"assets": assets})
                        self.mirror.overrides.update({base: raw, base + ".sig": self.mirror.sign(raw, signer)})

                    set_manifest(size=extra_bytes)
                    result = self.invocation(mode, ["--channel", "stable", "--portable", str(output)], expected=4,
                                             extra_env={"TMPDIR": str(tmp), "TEMP": str(tmp), "TMP": str(tmp)})
                    self.assertIn("There is not enough free space to download HiCT.", result.stderr)
                    self.assertFalse(output.exists())
                    self.assertFalse(list(tmp.iterdir()))

                    if mode == "ps":
                        with zipfile.ZipFile(self.case / asset, "w", compression=zipfile.ZIP_DEFLATED) as archive:
                            archive.writestr(package + "/bin/hict.cmd", "@echo off\r\n")
                            archive.writestr(package + "/space-test", bytes(extra_bytes))
                    else:
                        self.mirror.make_runfile(self.case, tier, platform, extra_file_bytes=extra_bytes)
                    content = (self.case / asset).read_bytes()
                    self.mirror.overrides[asset_url] = content
                    set_manifest(size=len(content), sha256=hashlib.sha256(content).hexdigest())
                    result = self.invocation(mode, ["--channel", "stable", "--portable", str(output)], expected=3)
                    self.assertIn("There is not enough free space to unpack HiCT.", result.stderr)
                    self.assertIn("The verified package was kept at", result.stderr)
                    self.assert_verified_package(output, package)
                    self.assertFalse(list(output.glob("*.partial")))
                    shutil.rmtree(output)

    @unittest.skipUnless(sys.platform.startswith("linux"), "Linux verifier selection")
    def test_wget_and_the_digest_pinned_helper_without_openssl(self):
        if not config.shell or not shutil.which("wget"):
            self.skipTest("POSIX sh and wget are needed")
        commands = self.case / "minimal-path"
        commands.mkdir()
        for name in (*COMMANDS, "wget"):
            executable = shutil.which(name)
            if executable:
                (commands / name).symlink_to(executable)
        result = self.invocation("sh", [], extra_env={"PATH": str(commands)})
        self.assertIn(f"HiCT {STABLE}", result.stdout)
        self.assert_installed("sh", STABLE, "")
        self.log.unlink()
        helper = f"/releases/download/{CHANNELS['stable'][1]}/hict-unpack-linux-x86_64"
        self.mirror.overrides[helper] = b"untrusted helper"
        rejected = self.invocation("sh", [], expected=3, extra_env={"PATH": str(commands)})
        self.assertIn("signature verifier does not match", rejected.stderr)
        self.assertFalse(self.log.exists())

    @unittest.skipUnless(sys.platform.startswith("linux"), "Linux Docker compatibility matrix")
    def test_linux_docker_matrix(self):
        if not config.docker:
            self.skipTest("Pass --docker to exercise the container compatibility matrix")
        images = []
        for base, dependencies in (("ubuntu:24.04", "curl openssl wget"), ("debian:stable-slim", "wget")):
            dockerfile = (f"FROM {base}\nRUN apt-get update && apt-get install -y --no-install-recommends "
                          f"{dependencies} && rm -rf /var/lib/apt/lists/*\n")
            result = subprocess.run(["docker", "build", "--quiet", "-"], input=dockerfile, text=True,
                                    capture_output=True, check=True, timeout=240)
            images.append(result.stdout.strip())
        script = """
            export HOME=/tmp/hict-test-home TMPDIR=/tmp/hict-test-temp
            export HICT_INSTALL_TEST_MODE=1 HICT_TRUSTED_KEYS_FILE=/input/keys
            export HICT_INSTALL_FIXTURE_LOG="$HOME/install.log"
            mkdir -p "$HOME" "$TMPDIR"
            case $2 in
                wget-only) ! command -v curl; ! command -v openssl ;;
                openssl) command -v openssl; command -v curl ;;
            esac
            sh /input/install.sh --base-url "$1" --cacert /input/test-ca.crt --no-start
            grep -F 'HiCT-3.1.0-linux-x86_64' "$HICT_INSTALL_FIXTURE_LOG"
        """
        for image, mode in ((images[0], "openssl"), (images[1], "wget-only"), (MANYLINUX, "openssl")):
            with self.subTest(image=image, mode=mode):
                mounts = (
                    (self.mirror.installer_dir / "install-hict.sh", "/input/install.sh"),
                    (self.mirror.trust, "/input/keys"),
                    (self.mirror.ca, "/input/test-ca.crt"),
                )
                command = ["docker", "run", "--rm", "--network", "host", "--user", "65534:65534"]
                for source, destination in mounts:
                    command += ["--mount", f"type=bind,source={source},target={destination},readonly"]
                command += [image, "sh", "-ec", script, "installer", self.mirror.url, mode]
                result = subprocess.run(command, text=True, capture_output=True, timeout=180)
                self.assertEqual(result.returncode, 0, (image, result.stdout, result.stderr))

    @unittest.skipUnless(sys.platform == "darwin", "native macOS package acceptance")
    def test_native_macos_install_and_dock(self):
        if not config.mac_package:
            self.skipTest("Pass the macOS portable .run to qualify the actual app and Dock entry")
        platform = "darwin-" + os.uname().machine
        package = config.mac_package
        version = package.name.removeprefix("HiCT-").removesuffix(f"-{platform}.run")
        manifest = manifest_for(package.parent, channel="stable", tag=f"main-{version}",
                                version=version, build=152, key_id="hict3-release-A")
        payload = canonical_bytes(manifest)
        base = STABLE_BRANCH + "/hict-update-stable.json"
        self.mirror.overrides[base] = payload
        self.mirror.overrides[base + ".sig"] = self.mirror.sign(payload, "hict3-release-A")
        self.mirror.overrides[f"/releases/download/main-{version}/{package.name}"] = package
        release_key = dict(self.mirror.keys["hict3-release-A"][1])
        release_key["majors"] = sorted({3, int(version.split(".", 1)[0])})
        trust = self.case / "native-test-trust"
        trust.write_text("\n".join(installer_table({
            "schema": 1, "product": "HiCT", "sequence": 1, "keys": [release_key], "withdrawn": [],
        })) + "\n", encoding="ascii")
        domain = f"ru.itmo.ctlab.hict.installer-test.{self.case.name}"
        self.addCleanup(subprocess.run, ["defaults", "delete", domain], capture_output=True)
        env = {"JAVA_TOOL_OPTIONS": "-Dhict.install.dockDomain=" + domain}
        data = self.case / "native-data"
        data.mkdir()
        retained_file = data / "retained.hict.hdf5"
        retained_file.write_bytes(b"keep map bytes")
        self.invocation("sh", ["--channel", "stable", "--data", str(data)], trust=trust, extra_env=env)
        app = self.home / "Applications/HiCT.app"
        subprocess.run(["codesign", "-v", "--strict", str(app)], check=True)
        subprocess.run(["plutil", "-lint", str(app / "Contents/Info.plist")], check=True)
        dock = subprocess.run(["defaults", "read", domain, "persistent-apps"], check=True, capture_output=True, text=True)
        self.assertIn("HiCT.app", dock.stdout)
        self.invocation("sh", ["--uninstall"], trust=trust, extra_env=env)
        dock = subprocess.run(["defaults", "read", domain, "persistent-apps"], capture_output=True, text=True)
        self.assertNotIn("HiCT.app", dock.stdout)
        self.assertFalse(app.exists())
        self.assertEqual(list(data.iterdir()), [retained_file])
        self.assertEqual(retained_file.read_bytes(), b"keep map bytes")


if __name__ == "__main__":
    arguments = argparse.ArgumentParser(description=__doc__)
    arguments.add_argument("--unpacker", type=lambda path: Path(path).resolve(strict=True))
    arguments.add_argument("--openssl", default="openssl")
    arguments.add_argument("--shell", default=shutil.which("sh") if os.name != "nt" else None)
    arguments.add_argument("--powershell")
    arguments.add_argument("--scratch", type=Path)
    arguments.add_argument("--docker", action="store_true")
    arguments.add_argument("--mac-package", type=lambda path: Path(path).resolve(strict=True))
    arguments.add_argument("--space-test", action="store_true")
    config = arguments.parse_args()
    if sys.platform.startswith("linux") and config.shell and not config.unpacker:
        arguments.error("Linux shell tests require --unpacker")
    if config.space_test and os.environ.get("GITHUB_ACTIONS") != "true":
        arguments.error("--space-test mounts a disposable disk and is only intended for hosted runners")
    unittest.main(argv=[sys.argv[0]], verbosity=2)
