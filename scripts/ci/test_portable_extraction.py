"""Exercise first-start cache reuse, recovery and concurrent extraction."""

import hashlib
import lzma
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import time
import unittest

PORTABLE = Path(__file__).resolve().parents[1] / "portable"


@unittest.skipUnless(sys.platform.startswith("linux"), "Linux portable wrapper")
class PortableExtractionTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory(prefix="hict-portable-extraction-")
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.package = "HiCT-2.0.0-linux-x86_64"
        app = self.root / "source" / self.package
        (app / "bin").mkdir(parents=True)
        (app / "complete.txt").write_text("complete\n")
        launcher = app / "bin/hict"
        launcher.write_text(
            '#!/usr/bin/env bash\nset -eu\ntest "$(cat "$(dirname "$0")/../complete.txt")" = complete\nprintf "ready %s\\n" "$*"\n'
        )
        launcher.chmod(0o755)
        payload = self.root / "payload.tar.xz"
        with tarfile.open(payload, "w:xz") as archive:
            archive.add(app, arcname=self.package)
        self.digest = hashlib.sha256(payload.read_bytes()).hexdigest()
        self.wrapper = self.root / "HiCT.run"
        provided_unpacker = os.environ.get("HICT_TEST_RUNFILE_UNPACKER")
        if provided_unpacker:
            unpacker = Path(provided_unpacker).resolve(strict=True)
        else:
            unpacker = self.root / "hict-unpack"
            subprocess.run(
                ["bash", PORTABLE / "build_linux_unpacker.sh", unpacker],
                check=True, capture_output=True, text=True,
            )
        shim = self.root / "unpacker-shim"
        shim.write_text(f"#!{sys.executable}\n" + """import os
from pathlib import Path
import sys
import time

args = sys.argv[1:]
if "--runfile" in args:
    with open(os.environ["HICT_TEST_UNPACK_CALLS"], "a") as stream:
        stream.write("extract\\n")
    if os.environ.get("HICT_TEST_UNPACK_SLOW") == "1":
        Path(os.environ["HICT_TEST_UNPACK_STARTED"]).touch()
        deadline = time.monotonic() + 15
        while not Path(os.environ["HICT_TEST_UNPACK_RELEASE"]).exists():
            if time.monotonic() >= deadline:
                raise RuntimeError("Timed out waiting for concurrent extraction")
            time.sleep(0.01)
real = os.environ["HICT_TEST_REAL_UNPACKER"]
os.execv(real, [real, *args])
""")
        # The production ELF tolerates block padding. Keep the fixture shim valid Python.
        source = shim.read_bytes()
        self.assertLess(len(source), 4094)
        shim.write_bytes(source + b"#" + b" " * (4094 - len(source)) + b"\n")
        subprocess.run([
            sys.executable, PORTABLE / "build_runfile.py",
            "--platform", "linux-x86_64", "--version", "2.0.0", "--package-name", self.package,
            "--payload", payload, "--expanded-bytes", str(len(lzma.decompress(payload.read_bytes()))),
            "--unpacker", shim, "--output", self.wrapper,
        ], check=True)
        self.original = self.wrapper.read_bytes()
        self.calls = self.root / "unpack-calls"
        self.started = self.root / "first-started"
        self.release = self.root / "release-first"
        home = self.root / "home"
        home.mkdir()
        self.environment = {
            **os.environ,
            "HOME": str(home),
            "XDG_CACHE_HOME": str(self.root / "cache"),
            "TMPDIR": str(self.root),
            "HICT_TEST_REAL_UNPACKER": str(unpacker),
            "HICT_TEST_UNPACK_CALLS": str(self.calls),
            "HICT_TEST_UNPACK_STARTED": str(self.started),
            "HICT_TEST_UNPACK_RELEASE": str(self.release),
        }
        self.cache = self.root / "HiCT.portable/payloads"

    def launch(self, **environment):
        return subprocess.run(
            [str(self.wrapper), "test"],
            env={**self.environment, **environment},
            text=True,
            capture_output=True,
            timeout=20,
        )

    def assert_ready(self, result):
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("ready test", result.stdout)

    def test_simultaneous_first_starts_publish_one_complete_cache(self):
        first = subprocess.Popen(
            [str(self.wrapper), "test"],
            env={**self.environment, "HICT_TEST_UNPACK_SLOW": "1"},
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            deadline = time.monotonic() + 10
            while not self.started.exists():
                self.assertIsNone(
                    first.poll(), "First wrapper stopped before extraction"
                )
                self.assertLess(
                    time.monotonic(), deadline, "First extraction did not start"
                )
                time.sleep(0.01)
            second = self.launch()
            self.release.touch()
            stdout, stderr = first.communicate(timeout=20)
            self.assert_ready(second)
            self.assertEqual(first.returncode, 0, stderr)
            self.assertIn("ready test", stdout)
            complete = list(self.cache.glob("*.complete"))
            self.assertEqual(len(complete), 1)
            self.assertEqual(
                (complete[0] / ".payload.sha256").read_text().strip(), self.digest
            )
            self.assertFalse(list(self.cache.glob("*.partial*")))
        finally:
            self.release.touch()
            if first.poll() is None:
                first.kill()
            first.communicate(timeout=20)

    def test_completed_payload_is_reused(self):
        self.assert_ready(self.launch())
        self.assert_ready(self.launch())
        self.assertEqual(self.calls.read_text().splitlines(), ["extract"])

    def test_invalid_existing_cache_is_preserved_and_recovered(self):
        invalid = self.cache / f"{self.package}-{self.digest}.complete"
        invalid.mkdir(parents=True)
        (invalid / "keep-me").write_text("original\n")
        self.assert_ready(self.launch())
        self.assert_ready(self.launch())
        self.assertEqual((invalid / "keep-me").read_text(), "original\n")
        self.assertEqual(self.calls.read_text().splitlines(), ["extract"])
        self.assertTrue(
            (Path(str(invalid) + ".recovered.1") / ".payload.sha256").is_file()
        )

    def test_failed_extraction_removes_only_its_staging_directory(self):
        trailer = self.original[-4096:].rstrip(b"\0").decode("ascii")
        fields = dict(line.split("=", 1) for line in trailer.splitlines()[1:])
        address = int(fields["payload_offset"]) + int(fields["payload_length"]) // 2
        damaged = bytearray(self.original)
        damaged[address] ^= 1
        self.wrapper.write_bytes(damaged)
        failed = self.launch()
        self.assertEqual(failed.returncode, 2, failed.stderr)
        self.assertFalse(list(self.cache.glob("*.complete")))
        self.assertFalse(list(self.cache.glob("*.partial*")))
        self.wrapper.write_bytes(self.original)
        self.assert_ready(self.launch())


if __name__ == "__main__":
    unittest.main()
