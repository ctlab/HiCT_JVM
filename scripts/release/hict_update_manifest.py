#!/usr/bin/env python3
"""Build the canonical manifest consumed by the HiCT installer and updater."""

import argparse
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import re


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


def describe_asset(path, platform):
    with path.open("rb") as asset:
        checksum = hashlib.file_digest(asset, "sha256").hexdigest()
    size = path.stat().st_size
    if not 0 < size <= 4294967296:
        raise ValueError(f"Unsupported size for {path.name}")
    return {"platform": platform, "name": path.name, "size": size, "sha256": checksum}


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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["build"])
    parser.add_argument("--channel", choices=["stable", "development"], required=True)
    parser.add_argument("--tag", required=True)
    parser.add_argument("--version", required=True)
    parser.add_argument("--build", required=True, type=int)
    parser.add_argument("--key-id", required=True)
    parser.add_argument("--dist", required=True, type=Path)
    args = parser.parse_args()
    try:
        result = manifest_for(args.dist, channel=args.channel, tag=args.tag, version=args.version,
                              build=args.build, key_id=args.key_id)
        (args.dist / f"hict-update-{args.channel}.json").write_bytes(canonical_bytes(result))
    except (OSError, ValueError) as failure:
        parser.error(str(failure))


if __name__ == "__main__":
    main()
