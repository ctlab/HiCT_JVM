#!/usr/bin/env python3
"""Relocate FlatLaf's dylib install ID in the staged macOS fat JAR."""

import argparse
from copy import copy
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import zipfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ci"))
from check_macos_compatibility import library_references


def relocate(jar: Path, arch: str) -> bool:
    selected = f"libflatlaf-macos-{arch}.dylib"
    member = f"com/formdev/flatlaf/natives/{selected}"
    with tempfile.TemporaryDirectory(prefix="flatlaf-", dir=jar.parent) as directory:
        scratch = Path(directory)
        dylib = scratch / selected
        replacement = scratch / "hict.jar"
        with zipfile.ZipFile(jar) as source:
            dylib.write_bytes(source.read(member))
            commands = subprocess.check_output(
                ["otool", "-arch", arch, "-l", str(dylib)], text=True
            )
            ids = [name for kind, name in library_references(commands) if kind == "install name"]
            if len(ids) != 1:
                raise ValueError(f"{member} must have one dylib install ID for {arch}")
            if not ids[0].startswith("/"):
                return False
            relocated_id = f"@rpath/{selected}"
            subprocess.run(["install_name_tool", "-id", relocated_id, str(dylib)], check=True)
            subprocess.run(["codesign", "--force", "--sign", "-", "--timestamp=none", str(dylib)], check=True)
            subprocess.run(["codesign", "--verify", str(dylib)], check=True)
            with zipfile.ZipFile(replacement, "w") as output:
                output.comment = source.comment
                for entry in source.infolist():
                    if entry.filename == member:
                        output.writestr(copy(entry), dylib.read_bytes())
                    else:
                        with source.open(entry) as input_file, output.open(copy(entry), "w") as output_file:
                            shutil.copyfileobj(input_file, output_file, 1024 * 1024)
        replacement.chmod(jar.stat().st_mode & 0o777)
        os.replace(replacement, jar)
        return True


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("jar", type=Path)
    parser.add_argument("arch", choices=("arm64", "x86_64"))
    args = parser.parse_args()
    if relocate(args.jar, args.arch):
        print(f"Relocated and verified the FlatLaf {args.arch} install ID in {args.jar}")


if __name__ == "__main__":
    main()
