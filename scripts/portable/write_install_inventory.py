#!/usr/bin/env python3
"""Record the files and links in a HiCT portable payload before packaging."""

import argparse
import hashlib
from pathlib import Path, PurePosixPath
import re


def file_sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def safe_link(root, path):
    target = path.readlink()
    if target.is_absolute():
        raise ValueError(f"Absolute link in portable payload: {path}")
    try:
        resolved = path.resolve(strict=True)
        resolved.relative_to(root)
    except (OSError, ValueError) as error:
        raise ValueError(f"Broken or external link in portable payload: {path}") from error
    return PurePosixPath(target).as_posix()


def record(root, version):
    root = root.resolve(strict=True)
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+(?:[-.+][A-Za-z0-9.+_-]+)?", version):
        raise ValueError(f"Invalid HiCT installation version: {version}")
    version_file = root / "install-version.txt"
    version_file.write_text(version + "\n", encoding="ascii", newline="\n")
    inventory = root / "payload-files.sha256"
    lines = []
    for path in sorted(root.rglob("*")):
        if path == inventory:
            continue
        relative = path.relative_to(root).as_posix()
        if any(character in relative for character in "\t\r\n\\"):
            raise ValueError(f"Unsupported portable payload path: {relative!r}")
        if path.is_symlink():
            content = safe_link(root, path).encode("utf-8")
            lines.append(f"L\t{hashlib.sha256(content).hexdigest()}\t{relative}")
        elif path.is_file():
            lines.append(f"F\t{file_sha256(path)}\t{relative}")
        elif not path.is_dir():
            raise ValueError(f"Unsupported portable payload entry: {relative}")
    inventory.write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
    print(f"Recorded {len(lines)} payload entries in {inventory.name}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--version", required=True)
    args = parser.parse_args()
    try:
        record(args.root, args.version)
    except (ValueError, OSError) as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
