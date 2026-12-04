#!/usr/bin/env python3
"""Use the signed predecessor's real Launcher to update in installed and portable modes."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
from urllib.request import urlopen
import uuid


REPO = "ctlab/HiCT_JVM"
STAGES = ("Verifying update information", "Downloading", "Size and SHA-256",
          "Unpacking", "Restart HiCT", "Check that the new version starts")


def wait(check, description, seconds=150):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        try:
            if result := check():
                return result
        except (OSError, ValueError):
            pass
        time.sleep(0.2)
    raise AssertionError(f"Timed out waiting for {description}")


def run(executable, args, env=None, timeout=300):
    result = subprocess.run([str(executable), *map(str, args)], env=env, capture_output=True,
                            text=True, encoding="utf-8", errors="replace", timeout=timeout)
    if result.returncode:
        raise RuntimeError(f"{executable} {args} exited {result.returncode}\n{result.stdout}\n{result.stderr}")
    return result.stdout


def sha256(file):
    with file.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def state(directory):
    view = directory / "view.txt"
    if time.time() - view.stat().st_mtime > 4:
        return ""
    return view.read_text(encoding="utf-8")


def find_window(evidence, version, label, previous_window=None):
    for directory in evidence.iterdir():
        if not directory.is_dir() or directory == previous_window:
            continue
        try:
            actual = (directory / "version.txt").read_text(encoding="utf-8")
            if actual == version and label in state(directory):
                return directory
        except OSError:
            continue
    return None


def command(directory, operation, argument=None):
    identifier = uuid.uuid4().hex
    parts = [identifier, operation]
    if argument:
        parts.append(argument)
    partial = directory / "request.partial"
    partial.write_text("\t".join(parts), encoding="utf-8")
    partial.replace(directory / "request.txt")

    def response():
        result = (directory / "result.txt").read_text(encoding="utf-8")
        return result if result.startswith(identifier) else None

    answer = wait(response, f"{operation} {argument}", seconds=20)
    assert answer == identifier + " OK", answer


def windows_job(root, old_file, previous, successor, agent, mode):
    root.mkdir()
    evidence = root / "evidence"
    evidence.mkdir()
    home = root / "home"
    home.mkdir()
    data = root / "maps"
    data.mkdir()
    sentinel = data / "retain.txt"
    sentinel.write_text("Keep this file across updates and rollback.", encoding="ascii")
    digest = sha256(sentinel)
    config = root / "launcher.properties"
    config.write_text("updateCheckOnStart=false\nupdateChannel=development\nverifyUpdateSignatures=true\n", encoding="ascii")
    env = os.environ | {
        "USERPROFILE": str(home), "HOME": str(home),
        "APPDATA": str(home / "AppData/Roaming"), "LOCALAPPDATA": str(home / "AppData/Local"),
        "DATA_DIR": str(data), "HICT_PORTABLE_CACHE_ROOT": str(root / "payloads"),
        "HICT_LAUNCHER_CONFIG": str(config), "HICT_LAUNCHER_NO_FIRST_RUN": "1",
        "HICT_BIND_HOST": "127.0.0.1", "HICT_PORT": "18775", "HICT_JAVA_OPTS": "-Xmx1g",
        "AUTO_OPEN_BROWSER": "false", "JAVA_TOOL_OPTIONS": f'"-javaagent:{agent}={evidence}"',
    }
    for key in ("HICT_UPDATE_DISABLE", "HICT_UPDATE_BASE_URL", "HICT_PORTABLE_PACKAGE_PATH", "HICT_PORTABLE_EXE_PATH"):
        env.pop(key, None)
    installation = Path(env["LOCALAPPDATA"]) / "Programs/HiCT"
    previous_hash = sha256(old_file)
    installed = mode == "installed"
    run(old_file, ["verify-update-keyring"], env)
    run(old_file, ["verify-signature", "--file", old_file, "--signature", str(old_file) + ".sig",
                   "--channel", "DEVELOPMENT", "--major", "3", "--key-id", "hict3-dev-A"], env)
    entry = old_file
    if installed:
        run(old_file, ["--install", "--data", data, "--no-desktop", "--no-menu"], env)
        entry = installation / "HiCT.exe"
    state_lines = run(entry, ["check-update", "--channel", "DEVELOPMENT"], env).splitlines()
    offer = json.loads(next(line for line in state_lines if line.startswith('{"current":')))
    target_name = f"HiCT-{successor}-windows-x86_64" + ("-portable.zip" if installed else ".exe")
    expected_mode = mode if installed else "portable-exe"
    assert (offer["current"], offer["mode"], offer["state"], offer["version"], offer["keyId"], offer["asset"]) == (
        previous, expected_mode, "AVAILABLE", successor, "hict3-dev-A", target_name), offer
    (evidence / "signed-offer.json").write_text(json.dumps(offer, indent=2))

    with (evidence / "predecessor-launch.log").open("wb") as log:
        starter = subprocess.Popen([str(entry), "launcher"], env=env, stdout=log, stderr=subprocess.STDOUT)
    returned = None
    try:
        def predecessor_window():
            if starter.poll() is not None:
                log = (evidence / "predecessor-launch.log").read_text(encoding="utf-8", errors="replace")
                raise RuntimeError(f"The predecessor Launcher exited with status {starter.returncode}\n{log}")
            return find_window(evidence, previous, "Button: Check now")

        old = wait(predecessor_window, "the published predecessor window")
        command(old, "click", "Check now")
        wait(lambda: f"HiCT {successor} is available" in state(old) and "Button: Update" in state(old),
             "the signed offer in the predecessor window")
        command(old, "capture", "signed-offer")
        command(old, "click", "Update")

        def progress():
            for file in sorted(old.glob("update-step-*.txt")):
                content = file.read_text(encoding="utf-8")
                if all(label in content for label in STAGES):
                    image = file.with_suffix(".png")
                    if image.stat().st_size > 1_000:
                        return image.name
            return None

        screenshot = wait(progress, "the live six-step predecessor dialog", seconds=60)
        if not installed:
            wait(lambda: "Button: Restart" in state(old), "the verified portable EXE and Restart", seconds=480)
            command(old, "capture", "ready-to-restart")
            command(old, "click", "Restart")
        new = wait(lambda: find_window(evidence, successor, "All 6 steps passed"),
                   "the successor Launcher confirming all six steps", seconds=600)
        command(new, "capture", "update-complete")

        def server_version():
            with urlopen(f"http://127.0.0.1:{env['HICT_PORT']}/version", timeout=2) as response:
                return json.load(response).get("version")

        wait(lambda: server_version() == successor, "the updated server")
        if installed:
            receipt = installation / "last-update.json"
            update = json.loads(receipt.read_text(encoding="utf-8"))
            assert (update["status"], update["previous"], update["version"]) == ("installed", previous, successor)
            assert not (installation / "pending.json").exists()
            (evidence / "last-update.json").write_bytes(receipt.read_bytes())
            command(new, "click", "Settings")
            wait(lambda: "HiCT Settings" in state(new), "the updated Settings window")
            command(new, "updates")
            rollback_button = f"Go back to {previous}"
            wait(lambda: f"Button: {rollback_button}" in state(new), "the actual Go back button")
            command(new, "capture", "go-back")
            command(new, "click", rollback_button)
            confirm = wait(lambda: "Button: Restart without saving" in state(new) or
                           find_window(evidence, previous, "HiCT Launcher", old), "the rollback restart")
            if confirm is True:
                command(new, "click", "Restart without saving")
            previous_window = wait(lambda: find_window(evidence, previous, "HiCT Launcher", old),
                                   "the predecessor after Go back")
            assert (installation / "current").read_text(encoding="utf-8").strip() == previous
        else:
            updated_file = old_file.with_name(target_name)
            assert updated_file.is_file() and updated_file.with_suffix(".exe.sig").is_file()
            stop_probe(new)
            returned = subprocess.Popen([str(old_file), "launcher"], env=env)
            previous_window = wait(lambda: find_window(evidence, previous, "HiCT Launcher", old),
                                   "the unchanged predecessor EXE")
        command(previous_window, "capture", "previous-version-restored")
        assert sha256(old_file) == previous_hash and sha256(sentinel) == digest
        (evidence / "result.json").write_text(json.dumps({
            "mode": mode, "original": previous, "installedAndStarted": successor, "returnedTo": previous,
            "signingKey": "hict3-dev-A", "dialogScreenshot": screenshot, "dataUnchanged": True,
        }, indent=2))
        print(f"Windows {mode} Launcher GUI updated {previous} to {successor} and returned to {previous}.", flush=True)
    finally:
        for directory in evidence.iterdir():
            if directory.is_dir() and directory.name.isdigit():
                stop_probe(directory)
        for process in (starter, returned):
            if process is not None and process.poll() is None:
                subprocess.run(["taskkill", "/PID", str(process.pid), "/T", "/F"], capture_output=True, timeout=30)


def stop_probe(directory):
    try:
        if state(directory):
            subprocess.run(["taskkill", "/PID", directory.name, "/T", "/F"], capture_output=True, timeout=30)
    except OSError:
        pass


def main():
    if sys.platform != "win32" or os.environ.get("GITHUB_ACTIONS") != "true":
        raise RuntimeError("Run the actual Windows GUI update on a dedicated Windows Actions desktop.")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--previous-tag", required=True)
    parser.add_argument("--next-tag", required=True)
    parser.add_argument("--workspace", required=True, type=Path)
    args = parser.parse_args()
    prefix = "jvm-sfx-native-"
    for tag in (args.previous_tag, args.next_tag):
        assert re.fullmatch(prefix + r"3\.0\.\d+-ci1-[0-9a-f]{7}", tag), tag
    previous = args.previous_tag.removeprefix(prefix)
    successor = args.next_tag.removeprefix(prefix)
    assert previous != successor
    root = args.workspace.resolve()
    root.mkdir()
    name = f"HiCT-{previous}-windows-x86_64.exe"
    run("gh", ["release", "download", args.previous_tag, "--repo", REPO, "--dir", root,
               "--pattern", name, "--pattern", name + ".sig"], timeout=480)
    old_file = root / name
    classes = root / "probe-classes"
    classes.mkdir()
    source = Path(__file__).with_name("LauncherUpdateProbe.java")
    run("javac", ["--release", "21", "-d", classes, source])
    manifest = root / "probe.mf"
    manifest.write_text("Premain-Class: LauncherUpdateProbe\n", encoding="ascii")
    agent = root / "launcher-update-probe.jar"
    run("jar", ["--create", "--file", agent, "--manifest", manifest, "-C", classes, "."])
    # Run portable first so the portable path never detects the installed proof's files.
    for mode in ("portable", "installed"):
        windows_job(root / mode, old_file, previous, successor, agent, mode)


if __name__ == "__main__":
    main()
