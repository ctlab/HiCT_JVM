#!/usr/bin/env python3
"""Exercise the release verifiers with disposable OpenSSL-generated signatures."""

import argparse
import importlib.util
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[2]
INSTALLER = ROOT / "scripts/install/lib"
KEYRING_MODULE = ROOT / "scripts/release/hict_keyring.py"
SPEC = importlib.util.spec_from_file_location("hict_keyring", KEYRING_MODULE)
KEYRING = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(KEYRING)
KEY_ID = "hict3-release-A"


def run(args, *, env=None, output=None, expected=0, test_warning=False):
    args = [str(arg) for arg in args]
    result = subprocess.run(args, env=env, stdout=output or subprocess.PIPE,
                            stderr=subprocess.PIPE, timeout=30, check=False)
    if result.returncode != expected:
        raise AssertionError(f"{args!r} returned {result.returncode}, expected {expected}: {result.stderr!r}")
    if test_warning and b"\x1b[31mTEST KEYS\x1b[0m" not in result.stderr:
        raise AssertionError(f"{args[0]} did not show the test key warning")


def entry(directory, identifier, openssl):
    private = directory / "disposable.pem"
    public = directory / f"{identifier}.pub.pem"
    run([openssl, "ecparam", "-name", "prime256v1", "-param_enc", "named_curve", "-genkey", "-noout", "-out", private])
    run([openssl, "ec", "-in", private, "-pubout", "-conv_form", "uncompressed",
         "-param_enc", "named_curve", "-out", public])
    return private, KEYRING.public_key(public)


def change_byte(data):
    middle = len(data) // 2
    return data[:middle] + bytes([data[middle] ^ 1]) + data[middle + 1:]


def make_vectors(root, openssl, key):
    for index in range(20):
        data = root / f"message {index}.bin"
        data.write_bytes(secrets.token_bytes(7 + index * 30))
        signature = root / f"message {index}.sig"
        for _ in range(100):
            run([openssl, "dgst", "-sha256", "-sign", key, "-out", signature, data])
            der = signature.read_bytes()
            if index >= 4 or (der[3] == 33 and der[4] == 0):
                break
        else:
            raise AssertionError("Could not generate a DER integer with a leading zero")
        bad_message = root / f"message {index}.changed.bin"
        bad_message.write_bytes(change_byte(data.read_bytes()))
        bad_signature = root / f"message {index}.changed.sig"
        bad_signature.write_bytes(change_byte(der))
        yield str(data), str(signature), 0, "stable", 3, KEY_ID
        yield str(bad_message), str(signature), 3, "stable", 3, KEY_ID
        yield str(data), str(bad_signature), 3, "stable", 3, KEY_ID
        if index == 0:
            yield str(data), str(signature), 3, "development", 3, KEY_ID
            yield str(data), str(signature), 3, "stable", 4, KEY_ID
            yield str(data), str(signature), 3, "stable", 3, "hict3-release-B"
            overlong = root / "trailing.sig"
            overlong.write_bytes(der + b"\x00")
            yield str(data), str(overlong), 3, "stable", 3, KEY_ID


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jar", type=Path, required=True)
    parser.add_argument("--openssl", default="openssl")
    parser.add_argument("--shell", default=None if os.name == "nt" else "sh")
    parser.add_argument("--powershell", default=shutil.which("powershell.exe") or shutil.which("pwsh"))
    parser.add_argument("--require-powershell", action="store_true")
    parser.add_argument("--unpacker", type=Path)
    parser.add_argument("--scratch", type=Path)
    args = parser.parse_args()
    if args.require_powershell and not args.powershell:
        parser.error("PowerShell is required for this run")
    jar = args.jar.resolve(strict=True)

    with tempfile.TemporaryDirectory(prefix="hict-signature-vectors-", dir=args.scratch) as scratch:
        root = Path(scratch)
        private, release = entry(root, KEY_ID, args.openssl)
        keyring = {"schema": 1, "product": "HiCT", "sequence": 1, "keys": [release], "withdrawn": []}
        json_file = root / "keyring.json"
        json_file.write_text(json.dumps(keyring), encoding="utf-8")
        table_file = root / "keys.table"
        table_file.write_text("\n".join(KEYRING.installer_table(keyring)) + "\n", encoding="ascii")
        vectors = list(make_vectors(root, args.openssl, private))
        private.unlink()

        flags = ["--file", "--signature", "--channel", "--major", "--key-id"]
        java = ["java", "-Dhict.update.allowTestKeys=true", "-jar", str(jar), "verify-signature"]
        for data, signature, code, channel, major, key_id in vectors:
            options = [item for pair in zip(flags, (data, signature, channel, str(major), key_id)) for item in pair]
            run(java + options, env={**os.environ, "HICT_TRUSTED_KEYS_FILE": str(json_file)},
                expected=code, test_warning=True)
        print(f"Java: {len(vectors)} vector cases passed")

        test_env = {**os.environ, "HICT_INSTALL_TEST_MODE": "1", "HICT_TRUSTED_KEYS_FILE": str(table_file)}
        if args.shell:
            for data, signature, code, channel, major, key_id in vectors:
                run([args.shell, "-c", '. "$1"; shift; hict_verify_release_signature "$@"', "test-signature",
                     str(INSTALLER / "verify.sh"), data, signature, channel, str(major), key_id],
                    env=test_env, expected=code, test_warning=True)
            print(f"POSIX sh: {len(vectors)} vector cases passed")
        else:
            print("POSIX sh: NOT RUN")

        if args.unpacker:
            helper = args.unpacker.resolve(strict=True)
            cryptographic = [case for case in vectors if case[3:] == ("stable", 3, KEY_ID)]
            for data, signature, code, *_ in cryptographic:
                run([helper, "--verify", "--pubkey-spki-b64", release["spki"], "--sig", signature, "--file", data],
                    expected=code)
            print(f"Static hict-unpack: {len(cryptographic)} cryptographic vector cases passed")

        if args.powershell:
            cases = root / "cases.json"
            cases.write_text(json.dumps([dict(file=file, signature=signature, result=result,
                                              channel=channel, major=major, key=key)
                                         for file, signature, result, channel, major, key in vectors]), encoding="utf-8")
            script = root / "test-vectors.ps1"
            script.write_text("""
param([string]$Verifier, [string]$VectorFile)
$ErrorActionPreference = 'Stop'
. $Verifier
$cases = Get-Content -LiteralPath $VectorFile -Raw | ConvertFrom-Json
foreach ($case in $cases) {
    $result = Get-HiCTReleaseSignatureResult $case.file $case.signature $case.channel $case.major $case.key
    $expected = if ($case.result -eq 0) { 'VERIFIED' } else { 'UNVERIFIABLE' }
    if ($result -cne $expected) { throw "Expected $expected, got $result for $($case.file) and $($case.signature)" }
}
""", encoding="ascii")
            run([args.powershell, "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass",
                 "-File", str(script), str(INSTALLER / "Verify.ps1"), str(cases)], env=test_env, test_warning=True)
            print(f"PowerShell: {len(vectors)} vector cases passed")
        else:
            print("PowerShell: NOT RUN")


if __name__ == "__main__":
    main()
