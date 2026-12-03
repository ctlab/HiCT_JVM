#!/usr/bin/env python3
"""Kill the server after an unattended autosave and restore the exact session in Chromium."""

import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
from urllib.error import URLError

from playwright.sync_api import expect, sync_playwright

from check_packaged_converter import api, fixture, job

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from sequence_browser_harness import install_download_picker


def wait_for(action, seconds, label):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if result := action():
            return result
        time.sleep(.15)
    raise AssertionError(f"Timed out waiting for {label}")


@contextmanager
def run_server(java, jar, webui, app, scratch, log):
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    assert port not in {5000, 8080, 8765}
    environment = {key: val for key, val in os.environ.items()
                   if not key.startswith("HICT_") and key not in ("JAVA_TOOL_OPTIONS", "JDK_JAVA_OPTIONS",
                       "_JAVA_OPTIONS", "WEBUI_PORT", "VXPORT", "WEBUI_ROOT")}
    environment.update(DATA_DIR=str(scratch / "data"), PROCESSED_DIR=str(scratch / "processed"),
                       HICT_PORT=str(port), HICT_BIND_HOST="127.0.0.1", HICT_AUTOSAVE_MINUTES="1",
                       AUTO_OPEN_BROWSER="false", SERVE_WEBUI="true", WEBUI_ROOT=str(webui),
                       XDG_CONFIG_HOME=str(scratch / "home"), LOCALAPPDATA=str(scratch / "home"),
                       APPDATA=str(scratch / "home"))
    if app:
        environment["HICT_APP_HOME"] = str(app)
    with log.open("w", encoding="utf8") as output:
        process = subprocess.Popen([str(java), "-Xmx1g", f"-Duser.home={scratch / 'home'}",
            f"-Djava.io.tmpdir={scratch / 'runtime'}", "-jar", str(jar), "start-server"],
            cwd=scratch, env=environment, stdout=output, stderr=subprocess.STDOUT)
        try:
            def ready():
                assert process.poll() is None, log
                try:
                    return api(port, "/version")
                except URLError:
                    return False
            wait_for(ready, 25, "server startup")
            yield port, process
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)


def save_fixture(port, work, evidence):
    filename = "recovery.hict.hdf5"
    source = work / "data/recovery.mcool"
    fixture_digest = fixture(source, False)
    assert filename == job(port, evidence, "recovery-import", source.name, filename, require_native=False)
    data = work / "data"
    shutil.copyfile(data / filename, data / "comparison.hict.hdf5")
    fasta = data / "recovery.fa"
    with fasta.open("w", encoding="ascii") as output:
        for chrom, length in [("chrA", 268000), ("chrB", 50000), ("chrC", 11000), ("tiny", 1500)]:
            output.write(f">{chrom}\n")
            output.write(("ACGT" * ((length + 3) // 4))[:length] + "\n")
    (data / "signal.bed").write_text("chrA\t500\t900\trecovery-test\t7\t+\n", encoding="ascii")
    api(port, "/open", {"filename": filename})
    assert api(port, "/link_fasta", {"fastaFilename": fasta.name})["linked"]
    api(port, "/sources/attach", {"path": "comparison.hict.hdf5", "half": "LOWER"})
    api(port, "/tracks/open", {"filename": "signal.bed"})
    api(port, "/reverse_selection_range", {"startBP": 0, "endBP": 268000})
    return filename, fixture_digest


def setup_page(browser, port):
    page = browser.new_page(viewport={"width": 1440, "height": 1000}, accept_downloads=True)
    page.add_init_script("window.__HICT_BENCHMARK_ENABLED__ = true")
    install_download_picker(page)
    page.goto(f"http://127.0.0.1:{port}/", wait_until="domcontentloaded")
    return page


def view_state(page):
    return page.evaluate("""() => { const view = window.__hictBenchmark.manager().getView();
      return {center: view.getCenter(), resolution: view.getResolution()}; }""")


def current_snapshot(port):
    return api(port, "/session/snapshot", {"fingerprintFiles": True})


def same_portable_state(expected, actual):
    for key in ("primary", "secondary", "assemblySource", "layers", "tracks",
                "renderPipeline", "visualizationOptions"):
        assert actual[key] == expected[key], key
    assert actual["workspace"]["workspaceState"] == expected["workspace"]["workspaceState"], "workspace"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--package", type=Path)
    parser.add_argument("--jar", type=Path)
    parser.add_argument("--webui", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    options = parser.parse_args()
    app = options.package.resolve() if options.package else None
    if app is None and (options.jar is None or options.webui is None):
        parser.error("Specify a package or both --jar and --webui")
    java = app / "runtime/bin" / ("java.exe" if os.name == "nt" else "java") if app else shutil.which("java")
    jar = app / "lib/hict.jar" if app else options.jar.resolve()
    webui = app / "webui" if app else options.webui.resolve()
    evidence = options.output.resolve()
    evidence.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="hict-autosave-check-") as temporary, sync_playwright() as playwright:
        work = Path(temporary)
        for name in ("data", "processed", "home", "runtime"):
            (work / name).mkdir()
        browser = playwright.chromium.launch()
        with run_server(java, jar, webui, app, work, evidence / "before-kill.log") as (port, proc):
            filename, fixture_digest = save_fixture(port, work, evidence)
            settings = api(port, "/session/autosave/status")
            assert settings["enabled"] is True and settings["intervalSeconds"] == 60
            page = setup_page(browser, port)
            expect(page.get_by_text("Continued your session", exact=True)).to_be_visible(timeout=15000)
            page.wait_for_function("Boolean(window.__hictBenchmark?.manager())")
            page.evaluate("""() => { const view = window.__hictBenchmark.manager().getView();
              view.setResolution(view.getResolution() / 2);
              const [x, y] = view.getCenter(); view.setCenter([x + 30, y - 40]); }""")
            expected_view = view_state(page)
            expected_client = wait_for(lambda: api(port, "/launcher/session?saveDetails=1").get("clientState"),
                                       10, "debounced client state")
            expected_snapshot = current_snapshot(port)
            page.close()
            # A scheduled capture is allowed to skip a busy assembly executor.
            listed = wait_for(lambda: api(port, "/session/autosave/list")["files"], 130, "unattended autosave")
            first_save_seen = time.monotonic()
            entry = listed[0]
            assert entry["map"] == filename and entry["edits"] == 1
            assert entry["fasta"] and entry["tracks"] == 1 and entry["layers"] == 2, entry
            stored = api(port, "/session/autosave/file?file=" + entry["file"])
            assert stored["snapshot"] == expected_snapshot
            assert stored["client"] == expected_client
            assert (work / "data/autosave" / entry["file"]).is_file()
            names = api(port, "/list_files", {})
            assert not any("autosave" in name for name in names), names
            while time.monotonic() - first_save_seen < 61:
                time.sleep(.2)
            assert api(port, "/session/autosave/list")["files"] == listed, "An unchanged session wrote another file"
            if os.name == "nt":
                subprocess.run(["powershell.exe", "-NoProfile", "-NonInteractive", "-Command",
                                f"Stop-Process -Id {proc.pid} -Force -ErrorAction Stop"], check=True, timeout=15)
            else:
                proc.send_signal(signal.SIGKILL)
            assert proc.wait(timeout=10) != 0
        with run_server(java, jar, webui, app, work, evidence / "after-kill.log") as (port, proc):
            page = setup_page(browser, port)
            errors = []
            page.on("pageerror", lambda error: errors.append(str(error)))
            expect(page.get_by_role("heading", name="Restore your unsaved work?", exact=True)).to_be_visible()
            page.screenshot(path=str(evidence / "recovery.png"))
            page.get_by_role("button", name="Older autosaves…", exact=True).click()
            dialog = page.get_by_role("dialog", name="Autosaved sessions", exact=True)
            expect(dialog.get_by_text(filename, exact=True)).to_be_visible()
            page.screenshot(path=str(evidence / "older-autosaves.png"))
            with page.expect_response("**/session/restore") as restored_response:
                dialog.get_by_role("button", name="Restore", exact=True).click()
            assert restored_response.value.ok, restored_response.value.text()
            page.wait_for_function("Boolean(window.__hictBenchmark?.manager())")
            expect(page.get_by_text("Session restored. Undo history starts from the restored assembly.", exact=True)).to_be_visible()
            same_portable_state(expected_snapshot, current_snapshot(port))
            assert view_state(page) == expected_view, {"expected": expected_view, "restored": view_state(page)}
            assert api(port, "/launcher/session")["pendingEditCount"] == 1
            page.get_by_role("link", name="File", exact=True).click()
            with page.expect_download() as download:
                page.get_by_role("link", name="Save session…", exact=True).click()
            download.value.save_as(evidence / "manually-saved.json")
            wait_for(lambda: not api(port, "/session/autosave/list")["files"], 15, "manual save cleanup")
            assert not list((work / "data/autosave").glob("*.hict-session.json"))
            assert api(port, "/launcher/session")["pendingEditCount"] == 0
            assert not errors, errors
        browser.close()
    (evidence / "results.json").write_text(json.dumps({
        "fixturePixelDigest": fixture_digest, "editedAgpHash": expected_snapshot["primary"]["agpSha256"],
        "intervalSeconds": 60, "unchangedFilesAtSecondTick": 1, "restoredLayers": 2,
        "restoredTracks": 1, "restoredView": expected_view, "filesAfterSave": 0,
        "kill": "Stop-Process -Force" if os.name == "nt" else "SIGKILL",
    }, indent=2), encoding="utf8")
    print("Recovered identical AGP, layers, tracks and view after forced process termination.")


if __name__ == "__main__":
    main()
