#!/usr/bin/env python3
"""Write a POSIX header, optional static unpacker, xz payload and trailer."""
import argparse
import hashlib
from pathlib import Path
import shlex
import shutil
import tempfile

BLOCK_SIZE = 4096
HEADER = Path(__file__).with_name("runfile-header.sh")
LICENSE = HEADER.parents[2] / "LICENSE"


def round_up(size):
    return (size + BLOCK_SIZE - 1) // BLOCK_SIZE * BLOCK_SIZE


def write_runfile(args):
    copyright_line = next(line for line in LICENSE.read_text(encoding="utf-8").splitlines()
                          if line.startswith("Copyright (c) "))
    unpacker_size = args.unpacker.stat().st_size if args.unpacker else 0
    unpacker_blocks = round_up(unpacker_size) // BLOCK_SIZE
    payload_size = args.payload.stat().st_size
    # A zero-padded xz stream is still valid. Whole blocks let BSD dd read
    # exactly the payload from the runfile without sending the trailer to tar.
    payload_padding = round_up(payload_size) - payload_size if not args.unpacker else 0
    if payload_size % 4:
        raise ValueError("An xz stream must end on a four-byte boundary")
    hasher = hashlib.sha256()
    with args.payload.open("rb") as payload:
        for block in iter(lambda: payload.read(1024 * 1024), b""):
            hasher.update(block)
    hasher.update(b"\0" * payload_padding)
    digest = hasher.hexdigest()
    payload_size += payload_padding

    def header(header_blocks):
        fields = {
            "APP_VERSION": args.version,
            "APP_COPYRIGHT": copyright_line,
            "APP_PACKAGE_NAME": args.package_name,
            "RUN_PLATFORM": args.platform,
            "PAYLOAD_OFFSET": (header_blocks + unpacker_blocks) * BLOCK_SIZE,
            "PAYLOAD_LENGTH": payload_size,
            "PAYLOAD_SHA256": digest,
            "PAYLOAD_EXPANDED": args.expanded_bytes,
            "PAYLOAD_BLOCKS": payload_size // BLOCK_SIZE,
            "UNPACKER_SKIP": header_blocks,
            "UNPACKER_BLOCKS": unpacker_blocks,
        }
        text = HEADER.read_text(encoding="utf-8")
        lines = "\n".join(f"{key}={shlex.quote(str(value))}" for key, value in fields.items())
        return text.replace("# @HICT_RUNFILE_FIELDS@", lines).encode("utf-8"), fields

    header_blocks = 1
    while True:
        script, fields = header(header_blocks)
        if len(script) <= header_blocks * BLOCK_SIZE:
            break
        header_blocks = round_up(len(script)) // BLOCK_SIZE
        if header_blocks > 4:
            raise ValueError("Runfile header exceeds 16 KiB")
    trailer = (
        "HICT_RUNFILE_V1\n"
        f"version={args.version}\n"
        f"platform={args.platform}\n"
        f"unpacker_offset={header_blocks * BLOCK_SIZE}\n"
        f"unpacker_length={unpacker_size}\n"
        f"payload_offset={fields['PAYLOAD_OFFSET']}\n"
        f"payload_length={payload_size}\n"
        f"payload_sha256={digest}\n"
        f"expanded_bytes={args.expanded_bytes}\n"
    ).encode("ascii")
    if len(trailer) > BLOCK_SIZE:
        raise ValueError("Runfile trailer exceeds its fixed size")

    args.output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(prefix=".hict-runfile-", dir=args.output.parent, delete=False) as output:
        temporary_path = Path(output.name)
        try:
            output.write(script.ljust(header_blocks * BLOCK_SIZE, b"\n"))
            if args.unpacker:
                with args.unpacker.open("rb") as unpacker:
                    shutil.copyfileobj(unpacker, output)
                output.write(b"\0" * (unpacker_blocks * BLOCK_SIZE - unpacker_size))
            with args.payload.open("rb") as payload:
                shutil.copyfileobj(payload, output)
            output.write(b"\0" * payload_padding)
            output.write(trailer.ljust(BLOCK_SIZE, b"\0"))
            output.close()
            temporary_path.chmod(0o755)
            temporary_path.replace(args.output)
        finally:
            temporary_path.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--platform", required=True, choices=("linux-x86_64", "darwin-arm64", "darwin-x86_64"))
    parser.add_argument("--version", required=True)
    parser.add_argument("--package-name", required=True)
    parser.add_argument("--payload", required=True, type=Path)
    parser.add_argument("--expanded-bytes", required=True, type=int)
    parser.add_argument("--unpacker", type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    if (args.platform == "linux-x86_64") != bool(args.unpacker):
        parser.error("The Linux runfile requires an unpacker. Darwin uses system tar.")
    if args.expanded_bytes <= 0 or not args.payload.stat().st_size or (args.unpacker and not args.unpacker.stat().st_size):
        parser.error("A nonempty payload and a positive expanded payload size are required")
    for value in (args.version, args.package_name):
        if not value or value in (".", "..") or any(
            not (character.isascii() and (character.isalnum() or character in "._-"))
            for character in value
        ):
            parser.error("Version and package name must be filename components")
    write_runfile(args)


if __name__ == "__main__":
    main()
