#!/usr/bin/env python3
"""Assemble the self-contained release installers from the public keyring."""

import argparse
import hashlib
from pathlib import Path
import tempfile

from hict_keyring import render_verifier
from hict_update_manifest import TAG

ROOT = Path(__file__).resolve().parents[2]


def render(tag, unpacker, keys, output):
    if not TAG.fullmatch(tag):
        raise ValueError("Invalid HiCT release tag")
    with unpacker.open("rb") as helper:
        checksum = hashlib.file_digest(helper, "sha256").hexdigest()
    output.mkdir(parents=True, exist_ok=True)
    templates = ROOT / "scripts/install"
    for language, library in (("sh", "verify.sh"), ("ps1", "Verify.ps1")):
        name = f"install-hict.{language}"
        script = (templates / name).read_text(encoding="utf-8")
        verifier = (templates / "lib" / library).read_text(encoding="utf-8")
        script = script.replace("# HICT_VERIFIER_LIBRARY", verifier, 1)
        script = script.replace("@HICT_INSTALL_TAG@", tag).replace("@HICT_UNPACKER_SHA256@", checksum)
        with tempfile.TemporaryDirectory(prefix="hict-install-render-") as scratch:
            template = Path(scratch) / name
            template.write_text(script, newline="\n", encoding="utf-8")
            rendered = render_verifier(template, keys / "hict-keyring.json", keys / "hict-keyring.json.sig",
                                       keys / "hict-recovery.spki")
        (output / name).write_text(rendered, newline="\n", encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tag", required=True)
    parser.add_argument("--unpacker", type=Path, required=True)
    parser.add_argument("--keys", type=Path, default=ROOT / "src/main/resources/update")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    try:
        render(args.tag, args.unpacker, args.keys, args.output)
    except (OSError, ValueError) as failure:
        parser.error(str(failure))


if __name__ == "__main__":
    main()
