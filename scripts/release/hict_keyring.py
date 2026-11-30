#!/usr/bin/env python3
"""Prepare HiCT's public keyring. An owner signs the exact output offline."""

import argparse
import base64
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import re
import subprocess
import tempfile

PUBLIC_KEY = re.compile(rb"-----BEGIN PUBLIC KEY-----\r?\n[A-Za-z0-9+/=\r\n]+\r?\n-----END PUBLIC KEY-----\r?\n?")
KEY_ID = re.compile(r"hict([1-9]\d{0,5})-(release-[A-Z]+|dev-[A-Z]+|recovery)")
P256_SPKI_PREFIX = bytes.fromhex("3059301306072a8648ce3d020106082a8648ce3d03010703420004")
ALGORITHM = "ecdsa-p256-sha256"


def public_key(path):
    key_id = path.name.removesuffix(".pub.pem")
    identifier = KEY_ID.fullmatch(key_id)
    if not identifier or path.is_symlink() or not path.is_file() or path.stat().st_size > 1024:
        raise ValueError(f"Invalid public key file {path.name}")
    pem = path.read_bytes()
    if not PUBLIC_KEY.fullmatch(pem):
        raise ValueError(f"{path.name} must contain a single public-key PEM block")
    # PEM already contains the SPKI bytes. Decode those directly so OpenSSL and
    # LibreSSL re-encoding differences cannot change the owner's fingerprint.
    spki = base64.b64decode(b"".join(pem.splitlines()[1:-1]), validate=True)
    if not spki.startswith(P256_SPKI_PREFIX) or len(spki) != len(P256_SPKI_PREFIX) + 64:
        raise ValueError(f"{path.name} must use an uncompressed ECDSA P-256 public key")

    kind = identifier.group(2)
    role = "development" if kind.startswith("dev-") else kind.split("-")[0]
    entry = {"id": key_id, "role": role, "majors": [int(identifier.group(1))],
             "alg": ALGORITHM, "spki": base64.b64encode(spki).decode("ascii"),
             "fingerprint": hashlib.sha256(spki).hexdigest()}
    if role != "recovery":
        entry["channels"] = ["stable" if role == "release" else "development"]
    return entry


def build(directory, sequence, withdrawn):
    keys = [public_key(path) for path in sorted(directory.glob("*.pub.pem"))]
    if {entry["role"] for entry in keys} != {"release", "development", "recovery"}:
        raise ValueError("Provide public keys for release, development and recovery")
    if len({entry["fingerprint"] for entry in keys}) != len(keys):
        raise ValueError("Two key IDs have the same public key")
    if sequence < 1 or len(set(withdrawn)) != len(withdrawn) or any(not KEY_ID.fullmatch(key) for key in withdrawn):
        raise ValueError("Invalid sequence number or withdrawn key IDs")
    return {
        "schema": 1, "product": "HiCT", "sequence": sequence,
        "issued": datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
        "keys": keys, "withdrawn": withdrawn,
    }


def reject_duplicate_members(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"Duplicate JSON member {key}")
        result[key] = value
    return result


def installer_table(keyring):
    if (keyring["schema"] != 1 or keyring["product"] != "HiCT" or
            type(keyring["sequence"]) is not int or keyring["sequence"] < 1):
        raise ValueError("Invalid HiCT keyring")
    withdrawn = keyring["withdrawn"]
    ids, fingerprints, table = set(), set(), []
    for entry in keyring["keys"]:
        identifier = KEY_ID.fullmatch(entry["id"])
        if not identifier or entry["id"] in ids or entry["fingerprint"] in fingerprints:
            raise ValueError("Invalid or duplicate key")
        ids.add(entry["id"])
        fingerprints.add(entry["fingerprint"])
        kind = identifier.group(2)
        role = "development" if kind.startswith("dev-") else kind.split("-")[0]
        channels = {"release": ["stable"], "development": ["development"], "recovery": []}
        majors = entry["majors"]
        if (entry["role"] != role or entry.get("channels", []) != channels[role] or
                any(type(major) is not int or major < 1 or major > 2147483647 for major in majors) or
                len(set(majors)) != len(majors) or int(identifier.group(1)) not in majors):
            raise ValueError(f"Invalid key scope for {entry['id']}")
        if entry["alg"] != ALGORITHM:
            continue
        spki = base64.b64decode(entry["spki"], validate=True)
        if (len(spki) != 91 or not spki.startswith(P256_SPKI_PREFIX) or
                hashlib.sha256(spki).hexdigest() != entry["fingerprint"]):
            raise ValueError(f"Invalid P-256 key for {entry['id']}")
        scope = ",".join(map(str, majors))
        state = "withdrawn" if entry["id"] in withdrawn else "active"
        table.append(f"{entry['id']}|{role}|{scope}|{state}|{entry['spki']}")
    return table


def canonical_p256_der(signature):
    if not 8 <= len(signature) <= 72 or signature[:2] != bytes((0x30, len(signature) - 2)):
        return False
    cursor = 2
    for _ in range(2):
        if cursor + 2 >= len(signature) or signature[cursor] != 0x02:
            return False
        size = signature[cursor + 1]
        cursor += 2
        if not 1 <= size <= 33 or cursor + size > len(signature) or signature[cursor] >= 0x80:
            return False
        has_padding = size > 1 and signature[cursor] == 0
        if (has_padding and signature[cursor + 1] < 0x80) or (size == 33 and not has_padding):
            return False
        cursor += size
    return cursor == len(signature)


def load_verified_keyring(keyring_path, signature, recovery_spki):
    if not any(path.exists() for path in [keyring_path, signature, recovery_spki]):
        return None
    if keyring_path.stat().st_size > 65536 or signature.stat().st_size > 72 or recovery_spki.stat().st_size > 128:
        raise ValueError("Embedded keyring exceeds the allowed size")
    if not canonical_p256_der(signature.read_bytes()):
        raise ValueError("Invalid embedded HiCT keyring signature encoding")
    # Verify the precise JSON bytes before compiling a table for hosts without a JSON parser.
    spki = recovery_spki.read_text(encoding="ascii").strip()
    anchor = base64.b64decode(spki, validate=True)
    if len(anchor) != 91 or not anchor.startswith(P256_SPKI_PREFIX):
        raise ValueError("Invalid embedded recovery public key")
    with tempfile.TemporaryDirectory(prefix="hict-public-") as scratch:
        pem = Path(scratch) / "recovery.pem"
        pem.write_text(f"-----BEGIN PUBLIC KEY-----\n{spki[:64]}\n{spki[64:]}\n-----END PUBLIC KEY-----\n",
                       encoding="ascii")
        keyring_bytes = keyring_path.read_bytes()
        verified = subprocess.run(
            ["openssl", "dgst", "-sha256", "-verify", str(pem), "-signature", str(signature)],
            input=keyring_bytes, capture_output=True, timeout=10,
        )
        if verified.returncode:
            raise ValueError("Invalid embedded HiCT keyring signature")
    keyring = json.loads(keyring_bytes, object_pairs_hook=reject_duplicate_members)
    installer_table(keyring)
    return keyring


def render_verifier(template, keyring_path, signature, recovery_spki):
    marker = "# HICT_EMBEDDED_KEY_TABLE"
    body = template.read_text(encoding="utf-8")
    if body.count(marker) != 1:
        raise ValueError("Expected one installer key table marker")
    keyring = load_verified_keyring(keyring_path, signature, recovery_spki)
    if keyring is None:
        return body
    rows = installer_table(keyring)
    if template.suffix == ".ps1":
        emitted = "\n    ".join(f"'{row}'" for row in rows)
    else:
        lines = "\n".join(rows)
        emitted = f"cat <<'HICT_KEYS'\n{lines}\nHICT_KEYS"
    return body.replace(marker, emitted)

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    subcommands = parser.add_subparsers(dest="command", required=True)
    builder = subcommands.add_parser("build")
    builder.add_argument("--from", dest="directory", type=Path, required=True)
    builder.add_argument("--out", type=Path, required=True)
    builder.add_argument("--sequence", type=int, default=1)
    builder.add_argument("--withdrawn", action="append", default=[])
    renderer = subcommands.add_parser("render-verifier")
    renderer.add_argument("--template", type=Path, required=True)
    renderer.add_argument("--keyring", type=Path, required=True)
    renderer.add_argument("--signature", type=Path, required=True)
    renderer.add_argument("--recovery-spki", type=Path, required=True)
    renderer.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    try:
        if args.command == "render-verifier":
            result = render_verifier(args.template, args.keyring, args.signature, args.recovery_spki)
            args.out.write_text(result, encoding="utf-8", newline="\n")
            return
        keyring = build(args.directory, args.sequence, args.withdrawn)
        with args.out.open("x", encoding="utf-8", newline="\n") as destination:
            destination.write(json.dumps(keyring, indent=2) + "\n")
    except (ValueError, OSError, KeyError, subprocess.TimeoutExpired) as error:
        parser.error(str(error))
    for key in keyring["keys"]:
        print(f"{key['id']}  {key['fingerprint']}")


if __name__ == "__main__":
    main()
