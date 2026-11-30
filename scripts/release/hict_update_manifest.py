#!/usr/bin/env python3
"""Build the canonical manifest consumed by the HiCT installer and updater."""

import argparse
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile

from hict_keyring import (ALGORITHM, canonical_p256_der, load_verified_keyring,
                          reject_duplicate_members)


ASSET_ROLES = {
    "linux-x86_64.run": "linux-x86_64",
    "darwin-arm64.run": "darwin-arm64",
    "darwin-x86_64.run": "darwin-x86_64",
    "windows-x86_64-portable.zip": "windows-x86_64",
    "windows-x86_64.exe": "windows-x86_64-exe",
    "linux-x86_64.tar.gz": "linux-x86_64-archive",
    "darwin-arm64.tar.gz": "darwin-arm64-archive",
    "darwin-x86_64.tar.gz": "darwin-x86_64-archive",
    "darwin-arm64-app.zip": "darwin-arm64-app",
    "darwin-x86_64-app.zip": "darwin-x86_64-app",
    "x86_64.AppImage": "linux-x86_64-appimage",
}
INSTALLER_ROLES = {
    "install-hict.sh": "installer-sh",
    "install-hict.ps1": "installer-powershell",
    "hict-unpack-linux-x86_64": "linux-x86_64-signature-helper",
}
VERSION = re.compile(r"[0-9]+\.[0-9]+\.[0-9]+(?:[-.+][A-Za-z0-9._+-]+)?")
TAG = re.compile(r"[A-Za-z0-9][A-Za-z0-9._+-]{0,119}")
KEY_ID = re.compile(r"hict[1-9][0-9]*-(?:release-[A-Z]+|dev-[A-Z]+|recovery)")


def utc_timestamp(value):
    return value.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def sha256_file(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def describe_asset(path, platform):
    size = path.stat().st_size
    if not 0 < size <= 4294967296:
        raise ValueError(f"Unsupported size for {path.name}")
    return {"platform": platform, "name": path.name, "size": size, "sha256": sha256_file(path)}


def manifest_for(directory, *, channel, tag, version, build, key_id, published=None):
    if channel not in {"stable", "development"} or not TAG.fullmatch(tag):
        raise ValueError("Invalid HiCT release channel or tag")
    if len(version) > 120 or not VERSION.fullmatch(version) or build <= 0:
        raise ValueError("Invalid HiCT version or build")
    if not KEY_ID.fullmatch(key_id):
        raise ValueError("Invalid HiCT signing key ID")
    published = published or datetime.now(timezone.utc)
    expires = published + timedelta(days=30)
    platform_names = {f"HiCT-{version}-{suffix}": platform for suffix, platform in ASSET_ROLES.items()}
    platform_names.update(INSTALLER_ROLES)
    assets = [describe_asset(directory / name, platform) for name, platform in sorted(platform_names.items())
              if (directory / name).is_file()]
    if not assets:
        raise ValueError("No release assets were found")
    return {
        "schema": 1,
        "product": "HiCT",
        "publisher": "HiCT developers",
        "channel": channel,
        "version": version,
        "build": build,
        "tag": tag,
        "published": utc_timestamp(published),
        "expires": utc_timestamp(expires),
        "expiresEpoch": int(expires.timestamp()),
        "keyId": key_id,
        "assets": assets,
    }


def canonical_bytes(manifest):
    def compact(value):
        return json.dumps(value, ensure_ascii=True, separators=(",", ":"))

    lines = ["{"]
    for name, value in manifest.items():
        if name != "assets":
            lines.append(f"  {compact(name)}:{compact(value)},")
    lines.append('  "assets":[')
    for index, asset in enumerate(manifest["assets"]):
        comma = "," if index + 1 < len(manifest["assets"]) else ""
        lines.append(f"    {compact(asset)}{comma}")
    lines.extend(["  ]", "}", ""])
    return "\n".join(lines).encode("ascii")


def trusted_keyring(directory):
    return load_verified_keyring(directory / "hict-keyring.json",
                                 directory / "hict-keyring.json.sig",
                                 directory / "hict-recovery.spki")


def eligible_keys(keyring, channel, version):
    if channel not in ("stable", "development") or not VERSION.fullmatch(version):
        raise ValueError("Invalid HiCT version or release channel")
    major = int(version.split(".", 1)[0])
    role = "release" if channel == "stable" else "development"
    return [entry for entry in keyring["keys"]
            if entry["alg"] == ALGORITHM and entry["id"] not in keyring["withdrawn"]
            and major in entry["majors"]
            and (entry["role"] == "recovery" or entry["role"] == role and channel in entry["channels"])]


def openssl(*args):
    # Diagnostics can expose unexpected key material. Report only the operation.
    return subprocess.run(["openssl", *args], stdin=subprocess.DEVNULL,
                          capture_output=True, timeout=900, check=False)


def verify_file(path, signature, key, scratch):
    if signature.stat().st_size > 72 or not canonical_p256_der(signature.read_bytes()):
        raise ValueError(f"Invalid signature encoding for {path.name}")
    pem = scratch / "signer.pub.pem"
    spki = key["spki"]
    pem.write_text(f"-----BEGIN PUBLIC KEY-----\n{spki[:64]}\n{spki[64:]}\n-----END PUBLIC KEY-----\n",
                   encoding="ascii")
    if openssl("dgst", "-sha256", "-verify", str(pem), "-signature", str(signature), str(path)).returncode:
        raise ValueError(f"Invalid signature for {path.name}")


def read_signable_manifest(path):
    if not 0 < path.stat().st_size <= 65536:
        raise ValueError("Update manifest exceeds the allowed size")
    result = json.loads(path.read_bytes(), object_pairs_hook=reject_duplicate_members)
    if (result["schema"] != 1 or result["product"] != "HiCT" or result["publisher"] != "HiCT developers"
            or not TAG.fullmatch(result["tag"]) or not KEY_ID.fullmatch(result["keyId"])):
        raise ValueError("Invalid update manifest")
    return result


def verify_manifest(path, keys):
    keyring = trusted_keyring(keys)
    if keyring is None:
        raise ValueError("Updates are not set up for this build")
    manifest = read_signable_manifest(path)
    key = next((entry for entry in eligible_keys(keyring, manifest["channel"], manifest["version"])
                if entry["id"] == manifest["keyId"]), None)
    if key is None:
        raise ValueError("The signing key is outside the manifest scope or withdrawn")
    with tempfile.TemporaryDirectory(prefix="hict-manifest-verify-") as scratch:
        verify_file(path, path.with_suffix(".json.sig"), key, Path(scratch))


def matching_key(private, keyring, channel, version, key_id=None):
    check = openssl("pkey", "-in", str(private), "-pubout", "-outform", "DER")
    if check.returncode:
        raise ValueError("Unreadable signing key")
    digest = hashlib.sha256(check.stdout).hexdigest()
    key = next((entry for entry in eligible_keys(keyring, channel, version)
                if entry["fingerprint"] == digest and (key_id is None or entry["id"] == key_id)), None)
    if key is None:
        raise ValueError("The signing key is outside the manifest scope or withdrawn")
    return key


def write_private(scratch, secret):
    path = scratch / "signer.pem"
    if not secret.isascii():
        raise ValueError("Unreadable signing key")
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="ascii", newline="\n") as pem:
        pem.write(secret)
        pem.write("\n")
    return path


def sign_file(path, signature, private, key, scratch):
    if openssl("dgst", "-sha256", "-sign", str(private), "-out", str(signature), str(path)).returncode:
        raise ValueError(f"Could not sign {path.name}")
    verify_file(path, signature, key, scratch)


def validated_checksums(directory, checksum_file):
    entries = {}
    for line in checksum_file.read_text(encoding="ascii").splitlines():
        match = re.fullmatch(r"([a-f0-9]{64})  ([A-Za-z0-9][A-Za-z0-9._+-]{0,239})", line)
        if not match or match[2] in entries:
            raise ValueError("Invalid checksum inventory")
        entries[match[2]] = match[1]
    names = {path.name for path in directory.iterdir() if path.is_file()}
    if not entries or names != set(entries) | {checksum_file.name}:
        raise ValueError("Package staging and checksum inventory differ")
    for name, digest in entries.items():
        if sha256_file(directory / name) != digest:
            raise ValueError(f"Staged package checksum differs for {name}")
    return entries


def seal_release(args, secret):
    from render_installers import render

    keyring = trusted_keyring(args.keys)
    checksum_name = f"HiCT-{args.version}-release-assets.sha256"
    checksum_file = args.dist / checksum_name
    checksums = validated_checksums(args.dist, checksum_file)
    args.output.mkdir()
    if keyring is not None:
        for name in ("hict-keyring.json", "hict-keyring.json.sig"):
            (args.output / name).write_bytes((args.keys / name).read_bytes())
    if keyring is not None and secret:
        with tempfile.TemporaryDirectory(prefix="hict-release-signing-") as directory:
            scratch = Path(directory)
            private = write_private(scratch, secret)
            key = matching_key(private, keyring, args.channel, args.version)
            render(args.tag, args.dist / "hict-unpack-linux-x86_64", args.keys, args.output)
            manifest = manifest_for(args.dist, channel=args.channel, tag=args.tag, version=args.version,
                                    build=args.build, key_id=key["id"], published=args.published)
            if getattr(args, "notes", None):
                _, _, changes = args.notes.read_text(encoding="utf-8").partition("\n### Changelog\n")
                manifest["notes"] = [line[2:302] for line in changes.splitlines() if line.startswith("- ")][:6]
            for name in ("install-hict.sh", "install-hict.ps1"):
                manifest["assets"].append(describe_asset(args.output / name, INSTALLER_ROLES[name]))
            manifest["assets"].sort(key=lambda asset: asset["name"])
            name = f"hict-update-{args.channel}.json"
            (args.output / name).write_bytes(canonical_bytes(manifest))
            unsigned = [path for path in args.output.iterdir() if not path.name.endswith(".sig")]
            for path in [*sorted(args.dist.iterdir()), *sorted(unsigned)]:
                if path != checksum_file:
                    # The fixed keyring signature belongs to the offline recovery key.
                    suffix = ".release.sig" if path.name == "hict-keyring.json" else ".sig"
                    sign_file(path, args.output / f"{path.name}{suffix}", private, key, scratch)
            write_release_checksums(args.output, checksum_name, checksums)
            sign_file(args.output / checksum_name, args.output / f"{checksum_name}.sig",
                      private, key, scratch)
    else:
        print("::warning::Updates are disabled for this build. The verified keyring or signing secret is missing.")
        write_release_checksums(args.output, checksum_name, checksums)


def write_release_checksums(output, checksum_name, checksums):
    for path in output.iterdir():
        checksums[path.name] = sha256_file(path)
    (output / checksum_name).write_text("".join(f"{digest}  {name}\n" for name, digest in sorted(checksums.items())),
                                         encoding="ascii", newline="\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    subcommands = parser.add_subparsers(dest="command", required=True)
    for command in ("build", "seal"):
        generator = subcommands.add_parser(command)
        generator.add_argument("--channel", choices=["stable", "development"], required=True)
        generator.add_argument("--tag", required=True)
        generator.add_argument("--version", required=True)
        generator.add_argument("--build", required=True, type=int)
        generator.add_argument("--dist", required=True, type=Path)
        generator.add_argument("--published", type=datetime.fromisoformat)
    subcommands.choices["build"].add_argument("--key-id", required=True)
    seal = subcommands.choices["seal"]
    seal.add_argument("--output", required=True, type=Path)
    seal.add_argument("--notes", type=Path)
    for command in ("sign", "verify", "seal"):
        action = subcommands.choices.get(command) or subcommands.add_parser(command)
        action.add_argument("--keys", required=True, type=Path)
        if command != "seal":
            action.add_argument("manifest", type=Path)
        if command != "verify":
            action.add_argument("--key-env", required=True)
    subcommands.choices["sign"].add_argument("--key-id", required=True)
    args = parser.parse_args()
    try:
        if args.command == "verify":
            verify_manifest(args.manifest, args.keys)
        elif args.command == "seal":
            seal_release(args, os.environ.pop(args.key_env, ""))
        elif args.command == "sign":
            secret = os.environ.pop(args.key_env, "")
            keyring = trusted_keyring(args.keys)
            if not secret or keyring is None:
                raise ValueError("Updates are not set up for this build")
            manifest = read_signable_manifest(args.manifest)
            if manifest["keyId"] != args.key_id:
                raise ValueError("The manifest and requested signing key IDs differ")
            with tempfile.TemporaryDirectory(prefix="hict-manifest-sign-") as directory:
                scratch = Path(directory)
                private = write_private(scratch, secret)
                key = matching_key(private, keyring, manifest["channel"], manifest["version"], args.key_id)
                sign_file(args.manifest, args.manifest.with_suffix(".json.sig"), private, key, scratch)
        else:
            result = manifest_for(args.dist, channel=args.channel, tag=args.tag, version=args.version,
                                  build=args.build, key_id=args.key_id, published=args.published)
            (args.dist / f"hict-update-{args.channel}.json").write_bytes(canonical_bytes(result))
    except (OSError, ValueError, KeyError, TypeError, subprocess.TimeoutExpired) as failure:
        parser.error(str(failure))


if __name__ == "__main__":
    main()
