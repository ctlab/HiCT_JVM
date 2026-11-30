"""Test release staging, signature scopes and the installer manifest format."""

from datetime import datetime, timezone
import json
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts/release"))
sys.path.insert(0, str(ROOT / "scripts/ci"))

from hict_keyring import public_key
from hict_update_manifest import seal_release, sha256_file, verify_manifest
from publish_versioned_release import release_inventory
from update_branch_release_index import refresh_stable_update_files


class ManifestReleaseTest(unittest.TestCase):
    version = "3.0.42-ci1-0123456"

    def setUp(self):
        scratch = TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name)
        self.keys = self.root / "keys"
        self.dist = self.root / "release-dist"
        self.output = self.root / "signatures"
        self.keys.mkdir()
        self.dist.mkdir()
        self.recovery = self.signer("hict3-recovery")
        self.development = self.signer("hict3-dev-A")
        self.stable = self.signer("hict3-release-A")
        self.write_keyring()
        self.linux = f"HiCT-{self.version}-linux-x86_64.run"
        self.checksum = f"HiCT-{self.version}-release-assets.sha256"
        (self.dist / self.linux).write_bytes(b"Built portable Linux package\n")
        (self.dist / "hict-unpack-linux-x86_64").write_bytes(b"Verified signature helper\n")
        (self.dist / f"HiCT-{self.version}-build-origin.txt").write_bytes(b"Source 0123456\n")
        (self.dist / self.checksum).write_text("".join(
            f"{sha256_file(file)}  {file.name}\n" for file in sorted(self.dist.iterdir())
        ), encoding="ascii")
        self.args = SimpleNamespace(keys=self.keys, dist=self.dist, output=self.output,
                                    version=self.version, tag=f"jvm-sfx-native-{self.version}",
                                    channel="development", build=42,
                                    published=datetime(2026, 11, 30, tzinfo=timezone.utc))

    def openssl(self, *args):
        return subprocess.run(["openssl", *args], check=True, capture_output=True).stdout

    def signer(self, identifier):
        private = self.root / (identifier + ".pem")
        public = self.keys / (identifier + ".pub.pem")
        self.openssl("ecparam", "-name", "prime256v1", "-genkey", "-noout", "-out", str(private))
        self.openssl("pkey", "-in", str(private), "-pubout", "-out", str(public))
        return private, public_key(public)

    def write_keyring(self, withdrawn=()):
        keyring = self.keys / "hict-keyring.json"
        keyring.write_text(json.dumps({
            "schema": 1, "product": "HiCT", "sequence": 1,
            "keys": [entry for _, entry in (self.recovery, self.development, self.stable)],
            "withdrawn": list(withdrawn),
        }) + "\n", encoding="ascii")
        (self.keys / "hict-recovery.spki").write_text(self.recovery[1]["spki"], encoding="ascii")
        self.openssl("dgst", "-sha256", "-sign", str(self.recovery[0]),
                     "-out", str(keyring.with_suffix(".json.sig")), str(keyring))

    def test_seal_signs_the_exact_packages_and_provenance(self):
        seal_release(self.args, self.development[0].read_text())
        manifest = self.output / "hict-update-development.json"
        verify_manifest(manifest, self.keys)
        body = json.loads(manifest.read_bytes())
        self.assertEqual(body["keyId"], "hict3-dev-A")
        self.assertEqual(body["expires"], "2026-12-30T00:00:00Z")
        self.assertEqual({entry["platform"] for entry in body["assets"]},
                         {"linux-x86_64", "linux-x86_64-signature-helper", "installer-sh", "installer-powershell"})
        self.assertEqual((self.output / "hict-keyring.json.sig").read_bytes(),
                         (self.keys / "hict-keyring.json.sig").read_bytes())
        for item in self.output.iterdir():
            shutil.copyfile(item, self.dist / item.name)
        digests = release_inventory(self.dist, self.dist / self.checksum)
        self.assertEqual(set(digests) | {self.checksum}, {file.name for file in self.dist.iterdir()})
        for asset in body["assets"]:
            self.assertEqual(asset["sha256"], digests[asset["name"]])
            line = next(line for line in manifest.read_text().splitlines()
                        if f'"platform":"{asset["platform"]}"' in line)
            self.assertEqual(list(json.loads(line.strip().rstrip(","))),
                             ["platform", "name", "size", "sha256"])
        installer = (ROOT / "scripts/install/install-hict.sh").read_text()
        shell = installer.removesuffix('main "$@"\n') + r"""
line=$(grep -F '"platform":"linux-x86_64"' "$1")
printf '%s\n' "$(hict_scalar version "$1")"
printf '%s\n' "$line" | sed 's/^.*"name":"\([^"]*\)".*$/\1/'
"""
        parsed = subprocess.check_output(["sh", "-c", shell, "installer-parser", str(manifest)], text=True)
        self.assertEqual(parsed.splitlines(), [self.version, self.linux])

        public = self.keys / "hict3-dev-A.pub.pem"
        for path in self.dist.iterdir():
            if not path.name.endswith(".sig"):
                suffix = ".release.sig" if path.name == "hict-keyring.json" else ".sig"
                signature = path.with_name(path.name + suffix)
                self.assertIn(b"Verified OK", self.openssl(
                    "dgst", "-sha256", "-verify", str(public), "-signature", str(signature), str(path),
                ))

    def test_unsigned_build_keeps_the_public_keyring_and_packages(self):
        seal_release(self.args, "")
        self.assertEqual({file.name for file in self.output.iterdir()},
                         {"hict-keyring.json", "hict-keyring.json.sig", self.checksum})

    def test_missing_keyring_publishes_no_update_assets_even_with_a_secret(self):
        self.args.keys = self.root / "missing-keys"
        seal_release(self.args, self.development[0].read_text())
        self.assertEqual({file.name for file in self.output.iterdir()}, {self.checksum})

    def test_a_stable_key_cannot_sign_a_development_release(self):
        with self.assertRaisesRegex(ValueError, "outside the manifest scope"):
            seal_release(self.args, self.stable[0].read_text())

    def test_withdrawn_key_is_refused(self):
        self.write_keyring(("hict3-dev-A",))
        with self.assertRaisesRegex(ValueError, "withdrawn"):
            seal_release(self.args, self.development[0].read_text())

    def test_tampered_package_does_not_get_a_signature(self):
        (self.dist / self.linux).write_bytes(b"Wrong file\n")
        with self.assertRaisesRegex(ValueError, "Staged package checksum differs"):
            seal_release(self.args, self.development[0].read_text())
        self.assertFalse(self.output.exists())

    def test_tampered_manifest_is_refused(self):
        seal_release(self.args, self.development[0].read_text())
        manifest = self.output / "hict-update-development.json"
        manifest.write_bytes(manifest.read_bytes().replace(b'"build":42', b'"build":43'))
        with self.assertRaisesRegex(ValueError, "Invalid signature"):
            verify_manifest(manifest, self.keys)


class StableAliasTest(unittest.TestCase):
    def test_replaces_only_the_stable_pointer_and_preserves_previous_bytes(self):
        with TemporaryDirectory() as scratch:
            root = Path(scratch)
            name = "hict-update-stable.json"
            initial = root / "old.json"
            initial.write_bytes(b"previous manifest")
            incoming = root / "new.json"
            incoming.write_bytes(b"current manifest")

            def asset(identifier, path):
                return {"id": identifier, "state": "uploaded", "size": path.stat().st_size,
                        "digest": f"sha256:{sha256_file(path)}"}

            previous = asset(3, initial)
            source = asset(4, incoming)
            alias_assets = {name: previous, "old-package.run": asset(2, initial)}
            calls = []

            def gh(*args):
                calls.append(args[:2])
                if args[:2] == ("release", "download"):
                    Path(args[args.index("--output") + 1]).write_bytes(incoming.read_bytes())
                elif args[:2] == ("release", "upload"):
                    file = Path(args[-1])
                    self.assertNotIn("--clobber", args)
                    self.assertNotIn(file.name, alias_assets)
                    alias_assets[file.name] = asset(5, file)
                else:
                    raise AssertionError(args)

            def rename(_repo, file, target):
                previous_name = next(key for key, value in alias_assets.items() if value is file)
                self.assertNotIn(target, alias_assets)
                alias_assets[target] = alias_assets.pop(previous_name)
                calls.append(("rename", previous_name))
                return file

            alias = {"id": 1, "tag_name": "latest-master"}
            release = {"id": 8, "tag_name": "v3.1.0"}
            with (
                patch("update_branch_release_index.gh", gh),
                patch("update_branch_release_index.rename_asset", rename),
                patch("update_branch_release_index.uploaded_assets",
                      lambda _repo, identifier: dict(alias_assets) if identifier == 1 else {name: source}),
            ):
                refresh_stable_update_files("ctlab/HiCT_JVM", alias, release)
                self.assertEqual(calls, [("release", "download"), ("release", "upload"),
                                         ("rename", name), ("rename", f"incoming-4-{name}")])
                self.assertEqual(alias_assets[name]["digest"], source["digest"])
                self.assertEqual(alias_assets[f"archive-3-{name}"], previous)
                self.assertIn("old-package.run", alias_assets)
                calls.clear()
                refresh_stable_update_files("ctlab/HiCT_JVM", alias, release)
                self.assertEqual(calls, [])


if __name__ == "__main__":
    unittest.main()
