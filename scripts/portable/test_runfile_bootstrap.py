#!/usr/bin/env python3
"""Qualify the Linux runfile bootstrap using only disposable files and containers."""

import argparse
import hashlib
import io
import json
import lzma
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile
import unittest

SCRIPTS = Path(__file__).resolve().parent
ERR_DAMAGED = "The download is damaged (checksum mismatch). Download HiCT again."
BUSYBOX = "busybox:1.36-musl"
MANYLINUX = (
    "quay.io/pypa/manylinux2014_x86_64"
    "@sha256:f6a6f153c9cf45470507ebbc27013e5db14ce21331b62fd2c540561f25e5f0a5"
)


def execute(command, **kwargs):
    return subprocess.run(
        command, text=True, capture_output=True, timeout=600, **kwargs
    )


def archive_entries(archive_path):
    with tarfile.open(archive_path, "r:gz") as archive:
        return {item.name.rstrip("/"): item for item in archive}


def make_tar(format_kind, entries):
    stream = io.BytesIO()
    with tarfile.open(fileobj=stream, mode="w", format=format_kind) as tar:
        for name, kind, payload, mode in entries:
            entry = tarfile.TarInfo(name)
            entry.type = kind
            entry.mode = mode
            if kind == tarfile.REGTYPE:
                entry.size = len(payload)
                tar.addfile(entry, io.BytesIO(payload))
            else:
                if payload:
                    entry.linkname = payload
                tar.addfile(entry)
    return stream.getvalue()


def compress(tar_bytes):
    return lzma.compress(
        tar_bytes,
        check=lzma.CHECK_CRC64,
        filters=[{"id": lzma.FILTER_X86}, {"id": lzma.FILTER_LZMA2, "preset": 6}],
    )


class RunfileBootstrap(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory(prefix="hict-bootstrap-")
        cls.addClassCleanup(cls.temp.cleanup)
        cls.work = Path(cls.temp.name)
        cls.home = cls.work / "home"
        cls.home.mkdir()
        cls.env = {**os.environ, "HOME": str(cls.home), "TMPDIR": str(cls.work)}
        cls.docker = shutil.which("docker")
        available = cls.docker and execute([cls.docker, "info", "--format", "{{.ServerVersion}}"]).returncode == 0
        if config.require_docker and not available:
            raise RuntimeError("Docker is required for the release runfile checks")
        if not available:
            cls.docker = None

        cls.unpacker = config.unpacker
        cls.runfile = config.runfile
        cls.tarball = config.tarball
        if not cls.unpacker:
            cls.unpacker = cls.work / "hict-unpack-linux-x86_64"
            result = execute(["bash", SCRIPTS / "build_linux_unpacker.sh", cls.unpacker])
            if result.returncode:
                raise RuntimeError(result.stdout + result.stderr)

        fixture = cls.work / "small-fixture.run"
        package = "HiCT-fixture"
        cls.fixture_package = package
        cls.fixture = fixture
        tar_data = make_tar(tarfile.GNU_FORMAT, [
            (package, tarfile.DIRTYPE, "", 0o755),
            (package + "/bin", tarfile.DIRTYPE, "", 0o755),
            (package + "/bin/hict", tarfile.REGTYPE, b"#!/bin/sh\nprintf 'HiCT bootstrap reached the payload: %s\\n' \"$*\"\n", 0o755),
            (package + "/guide.txt", tarfile.REGTYPE, b"Read this file.\n", 0o644),
            (package + "/bin/guide", tarfile.SYMTYPE, "../guide.txt", 0o777),
        ])
        payload = cls.work / "fixture.tar.xz"
        payload.write_bytes(compress(tar_data))
        packed = execute([
            sys.executable, SCRIPTS / "build_runfile.py", "--platform", "linux-x86_64",
            "--version", "2.0.0-fixture", "--package-name", package, "--payload", payload,
            "--expanded-bytes", str(len(tar_data)), "--unpacker", cls.unpacker, "--output", fixture,
        ])
        if packed.returncode:
            raise RuntimeError(packed.stdout + packed.stderr)
        if not cls.runfile:
            cls.runfile = fixture
            cls.tarball = cls.work / "fixture.tar.gz"
            with tarfile.open(fileobj=io.BytesIO(tar_data), mode="r:") as original:
                with tarfile.open(cls.tarball, "w:gz") as compressed:
                    for item in original:
                        compressed.addfile(item, original.extractfile(item) if item.isreg() else None)

    def assert_returns(self, command, code=0, **kwargs):
        result = execute(command, **kwargs)
        self.assertEqual(result.returncode, code, result.stdout + result.stderr)
        return result

    def assert_tree_matches(self, extracted):
        expected = archive_entries(self.tarball)
        self.assertEqual({str(path.relative_to(extracted)) for path in extracted.rglob("*")}, set(expected))
        for name, entry in expected.items():
            path = extracted / name
            if entry.issym():
                self.assertTrue(path.is_symlink(), name)
                self.assertEqual(os.readlink(path), entry.linkname, name)
            elif entry.islnk():
                self.assertTrue(path.samefile(extracted / entry.linkname), name)
            else:
                self.assertEqual(path.stat().st_mode & 0o777, entry.mode & 0o777, name)
                if entry.isdir():
                    self.assertTrue(path.is_dir(), name)
                else:
                    self.assertEqual(path.stat().st_size, entry.size, name)

    def test_minimal_host_path(self):
        tools = self.work / "minimal-bin"
        tools.mkdir()
        for name in ("sh", "awk", "df", "dd", "chmod", "mkdir", "rm", "mv"):
            source = shutil.which(name)
            self.assertIsNotNone(source, name)
            (tools / name).symlink_to(source)
        output = self.work / "minimal-path-out"
        self.assert_returns(
            [tools / "sh", self.runfile, "--hict-extract-only", output],
            env={"PATH": str(tools), "HOME": str(self.home), "TMPDIR": str(self.work)},
        )
        self.assert_tree_matches(output)

    def test_start_prints_the_release_notice_before_preparing(self):
        result = self.assert_returns(["sh", self.fixture], env=self.env)
        lines = result.stdout.splitlines()
        self.assertEqual(lines[0], "HiCT 2.0.0-fixture")
        copyright_line = next(line for line in (SCRIPTS.parents[1] / "LICENSE").read_text(encoding="utf-8").splitlines()
                              if line.startswith("Copyright (c) "))
        self.assertEqual(lines[1], copyright_line)
        self.assertTrue(lines[2].startswith("MIT License. Third-party components keep their own licenses: "), lines[2])
        self.assertIn("/licenses/ and ", lines[2])
        self.assertTrue(lines[2].endswith("/licenses/THIRD_PARTY_LICENSES.md"), lines[2])
        self.assertTrue(lines[3].startswith("Preparing the portable HiCT package."), lines[3])

    def test_packaged_cli_version_starts_with_the_same_notice(self):
        if not config.version:
            self.skipTest("Pass the release package and version to check its version notice")
        result = self.assert_returns(["sh", self.runfile, "--version"], env=self.env)
        lines = result.stdout.splitlines()
        self.assertEqual(lines.count("HiCT " + config.version), 1)
        version = lines.index("HiCT " + config.version)
        self.assertTrue(lines[version + 1].startswith("Copyright (c) "), lines)
        self.assertTrue(lines[version + 2].endswith("/licenses/THIRD_PARTY_LICENSES.md"), lines)

    def test_payload_damage_is_atomic(self):
        corrupted = self.work / "corrupted.run"
        shutil.copyfile(self.runfile, corrupted)
        with corrupted.open("r+b") as stream:
            stream.seek(-4096, os.SEEK_END)
            lines = stream.read(4096).rstrip(b"\0").decode("ascii").splitlines()
            fields = dict(line.split("=", 1) for line in lines[1:])
            address = int(fields["payload_offset"]) + int(fields["payload_length"]) // 2
            stream.seek(address)
            original = stream.read(1)
            stream.seek(address)
            stream.write(bytes([original[0] ^ 1]))
        output = self.work / "damaged-out"
        result = self.assert_returns(["sh", corrupted, "--hict-extract-only", output], 2, env=self.env)
        self.assertIn(ERR_DAMAGED, result.stderr)
        self.assertEqual(list(output.iterdir()), [])
        self.assertFalse(output.with_suffix(".partial").exists())
        corrupted.unlink()

    def fixture_extract(self, name, entries, format_kind=tarfile.PAX_FORMAT, result=0, **options):
        archive = self.work / f"{name}.tar.xz"
        payload = compress(make_tar(format_kind, entries))
        archive.write_bytes(payload)
        output = self.work / name
        command = [
            self.unpacker, "--self-test-fixture", archive, "--length", str(len(payload)),
            "--sha256", hashlib.sha256(payload).hexdigest(), "--to", output,
        ]
        if "expanded_bytes" in options:
            command += ["--expanded", str(options["expanded_bytes"])]
        response = self.assert_returns(command, result)
        self.assertFalse(output.with_suffix(".partial").exists())
        return output, response

    def test_tar_formats_modes_and_links(self):
        for format_kind in (tarfile.USTAR_FORMAT, tarfile.PAX_FORMAT, tarfile.GNU_FORMAT):
            with self.subTest(format=format_kind):
                leaf = "b" * 97 if format_kind == tarfile.USTAR_FORMAT else "b" * 120
                directory = "a" * 59
                original = directory + "/" + leaf
                target = leaf if format_kind == tarfile.USTAR_FORMAT else "c" * 111
                output, _ = self.fixture_extract(f"valid-tar-{format_kind}", [
                    (directory, tarfile.DIRTYPE, "", 0o750),
                    (directory + "/hard", tarfile.LNKTYPE,
                     "short" if format_kind == tarfile.USTAR_FORMAT else original, 0o644),
                    (original, tarfile.REGTYPE, b"long filename\n", 0o750),
                    ("short", tarfile.REGTYPE, b"short filename\n", 0o644),
                    (directory + "/symlink", tarfile.SYMTYPE, target, 0o777),
                    (directory + "/" + target, tarfile.REGTYPE, b"target\n", 0o644),
                ] if format_kind != tarfile.USTAR_FORMAT else [
                    (directory, tarfile.DIRTYPE, "", 0o750),
                    (directory + "/hard", tarfile.LNKTYPE, "short", 0o644),
                    (original, tarfile.REGTYPE, b"long filename\n", 0o750),
                    ("short", tarfile.REGTYPE, b"short filename\n", 0o644),
                    (directory + "/symlink", tarfile.SYMTYPE, target, 0o777),
                ], format_kind)
                archive_file = output / original
                self.assertEqual(archive_file.read_bytes(), b"long filename\n")
                self.assertEqual(archive_file.stat().st_mode & 0o777, 0o750)
                self.assertEqual((output / directory).stat().st_mode & 0o777, 0o750)
                self.assertEqual(os.readlink(output / directory / "symlink"), target)
                link_source = output / ("short" if format_kind == tarfile.USTAR_FORMAT else original)
                self.assertTrue(link_source.samefile(output / directory / "hard"))

    def test_unsafe_archive_members_are_refused(self):
        for name, entries in {
            "parent-ref": [("../outside", tarfile.REGTYPE, b"reject", 0o644)],
            "absolute-ref": [("/absolute", tarfile.REGTYPE, b"reject", 0o644)],
            "symlink-ref": [("link", tarfile.SYMTYPE, "../outside", 0o777)],
            "link-parent": [
                ("link", tarfile.SYMTYPE, "inner", 0o777),
                ("link/data", tarfile.REGTYPE, b"reject", 0o644),
            ],
            "indirect-link": [
                ("nest", tarfile.DIRTYPE, "", 0o755),
                ("nest/up", tarfile.SYMTYPE, "..", 0o777),
                ("nest/link", tarfile.SYMTYPE, "up/../outside", 0o777),
            ],
            "hardlink-ref": [("hardlink", tarfile.LNKTYPE, "../outside", 0o644)],
        }.items():
            with self.subTest(name=name):
                output, response = self.fixture_extract(name, entries, result=2)
                self.assertIn(ERR_DAMAGED, response.stderr)
                self.assertFalse(output.exists())
        self.assertFalse((self.work / "outside").exists())

    def test_disk_and_destination_failures(self):
        entries = [("file", tarfile.REGTYPE, b"data\n", 0o644)]
        output, response = self.fixture_extract("space-out", entries, result=3, expanded_bytes=1 << 63)
        self.assertIn("bytes free", response.stderr)
        self.assertFalse(output.exists())
        existing = self.work / "nonempty-out"
        existing.mkdir()
        (existing / "keep").write_text("retained", encoding="ascii")
        _, response = self.fixture_extract("nonempty-out", entries, result=4)
        self.assertIn("directory is writable and empty", response.stderr)
        self.assertEqual([path.name for path in existing.iterdir()], ["keep"])

    def in_container(self, image, runfile, command, *options):
        if not self.docker:
            self.skipTest("Docker is unavailable")
        return self.assert_returns([
            self.docker, "run", "--rm", "--network", "none", "--user", "65534:65534",
            "--mount", f"type=bind,source={runfile},target=/input/HiCT.run,readonly",
            *options, image, "sh", "-ec", command,
        ])

    def test_busybox_extracts_exact_file_list(self):
        result = self.in_container(BUSYBOX, self.runfile, """
            export HOME=/tmp/hict-home TMPDIR=/tmp/hict-temp
            mkdir -p "$HOME" "$TMPDIR"
            sh /input/HiCT.run --hict-extract-only /tmp/hict-out >&2
            cd /tmp/hict-out
            find . -mindepth 1 -print
        """)
        self.assertEqual({line.removeprefix("./") for line in result.stdout.splitlines()}, set(archive_entries(self.tarball)))

    def test_noexec_tmpdir_falls_back_to_cache(self):
        result = self.in_container(BUSYBOX, self.fixture, """
            export HOME=/tmp/hict-home XDG_CACHE_HOME=/tmp/hict-cache TMPDIR=/noexec
            mkdir -p "$HOME"
            sh /input/HiCT.run toolbox minimap2 --version
            [ -n "$(find /tmp/hict-cache/hict/portable -name .payload.sha256)" ]
        """, "--tmpfs", "/noexec:rw,noexec,mode=1777")
        self.assertIn("/noexec", result.stderr)
        self.assertIn("HiCT bootstrap reached the payload: toolbox minimap2 --version", result.stdout)

    def test_manylinux_starts_extracted_server(self):
        if not config.version:
            self.skipTest("Pass the release package and version to test server startup")
        result = self.in_container(MANYLINUX, self.runfile, """
            export HOME=/tmp/hict-home TMPDIR=/tmp/hict-runtime DATA_DIR=/tmp/hict-data
            export HICT_PORT=18765 AUTO_OPEN_BROWSER=false HICT_JAVA_OPTS=-Xmx512m
            mkdir -p "$HOME" "$TMPDIR" "$DATA_DIR"
            sh /input/HiCT.run --hict-extract-only /tmp/hict-out >&2
            /tmp/hict-out/HiCT-*/bin/hict verify-update-keyring >&2
            /tmp/hict-out/HiCT-*/bin/hict start-server >/tmp/hict-server.log 2>&1 &
            child=$!
            trap 'kill "$child" 2>/dev/null || true' EXIT
            for attempt in $(seq 1 90); do
                if curl -fsS http://127.0.0.1:18765/version 2>/dev/null; then exit 0; fi
                if ! kill -0 "$child" 2>/dev/null; then break; fi
                sleep 1
            done
            cat /tmp/hict-server.log >&2
            exit 1
        """)
        self.assertEqual(json.loads(result.stdout)["version"], config.version)

    def test_user_install_and_uninstall(self):
        if not config.version:
            self.skipTest("Pass the release package and version to test installation")
        for image in ("ubuntu:24.04", MANYLINUX):
            with self.subTest(image=image):
                self.in_container(image, self.runfile, """
                    export HOME=/tmp/hict-home TMPDIR=/tmp/hict-temp DATA_DIR=/tmp/hict-data
                    unset XDG_DATA_HOME XDG_CONFIG_HOME
                    mkdir -p "$HOME/Desktop" "$TMPDIR" "$DATA_DIR"
                    if [ "$HICT_REQUIRE_NO_XDG_UTILS" = 1 ]; then ! command -v xdg-user-dir; fi
                    printf 'keep this map\\n' > "$DATA_DIR/map.hict.hdf5"
                    sh /input/HiCT.run --install --data "$DATA_DIR"
                    sh /input/HiCT.run --install --data "$DATA_DIR"
                    root="$HOME/.local/share/hict"
                    test "$(cat "$root/current")" = "$HICT_TEST_VERSION"
                    test "$("$HOME/.local/bin/hict" --dry-run)" = "$root/versions/$HICT_TEST_VERSION/bin/hict"
                    test -x "$HOME/Desktop/HiCT.desktop"
                    test -f "$HOME/.local/share/applications/hict.desktop"
                    "$HOME/.local/bin/hict" install-status --json | grep -F "$HICT_TEST_VERSION"
                    sh /input/HiCT.run --uninstall --yes
                    test ! -e "$root/current"
                    test ! -e "$HOME/.local/bin/hict"
                    test ! -e "$HOME/Desktop/HiCT.desktop"
                    test "$(ls -A "$DATA_DIR")" = map.hict.hdf5
                    test "$(cat "$DATA_DIR/map.hict.hdf5")" = 'keep this map'
                """, "--env", f"HICT_TEST_VERSION={config.version}",
                    "--env", f"HICT_REQUIRE_NO_XDG_UTILS={int(image == 'ubuntu:24.04')}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runfile", type=lambda name: Path(name).resolve(strict=True))
    parser.add_argument("--tarball", type=lambda name: Path(name).resolve(strict=True))
    parser.add_argument("--unpacker", type=lambda name: Path(name).resolve(strict=True))
    parser.add_argument("--version")
    parser.add_argument("--require-docker", action="store_true")
    config = parser.parse_args()
    if bool(config.runfile) != bool(config.tarball) or (config.version and not config.runfile):
        parser.error("The release runfile and tarball must be supplied together")
    unittest.main(argv=[sys.argv[0]], verbosity=2)
