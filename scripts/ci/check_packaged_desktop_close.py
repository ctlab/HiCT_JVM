"""Exercise the packaged Electron and WebView2 close window paths on Windows."""

import argparse
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time
from urllib.error import URLError
from urllib.request import urlopen

from playwright.sync_api import expect, sync_playwright

from check_packaged_converter import api, fixture, job, server


def unused_port() -> int:
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        return reservation.getsockname()[1]


def check_window(chromium, base, payload, work, output, engine, filename, *, edit):
    manifest = json.loads((payload / "manifest.json").read_text(encoding="utf8"))
    debug = unused_port()
    endpoint = f"http://127.0.0.1:{debug}"
    debug_argument = f"--remote-debugging-port={debug}"
    profile = work / engine / ("edited" if edit else "clean")
    profile.mkdir(parents=True)
    command = [str(payload / manifest["command"]), *manifest.get("arguments", []), base]
    env = os.environ | {"WEBVIEW2_ADDITIONAL_BROWSER_ARGUMENTS": debug_argument,
                        "WEBVIEW2_USER_DATA_FOLDER": str(profile)}
    if engine == "electron":
        command[1:1] = [debug_argument, f"--user-data-dir={profile}"]
    with (output / f"{engine}-{profile.name}.log").open("w", encoding="utf8") as log:
        process = subprocess.Popen(command, env=env, cwd=payload, stdout=log, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 30
            while True:
                assert time.monotonic() < deadline and process.poll() is None, f"No DevTools endpoint for {engine}"
                try:
                    with urlopen(endpoint + "/json/version", timeout=0.5):
                        break
                except URLError:
                    time.sleep(0.1)
            browser = chromium.connect_over_cdp(endpoint)
            context = browser.contexts[0]
            page = context.pages[0] if context.pages else context.wait_for_event("page", timeout=15000)
            page.wait_for_function("typeof window.hictConfirmDesktopClose === 'function'")
            if edit:
                # The wrapper owns its initial navigation. Reload its loaded page only after startup.
                page.add_init_script("window.__HICT_BENCHMARK_ENABLED__ = true")
                page.reload(wait_until="domcontentloaded")
                page.wait_for_function("typeof window.hictConfirmDesktopClose === 'function'")
            errors = []
            page.on("pageerror", lambda error: errors.append(str(error)))
            quit_app = "void window.hictDesktop.quit()" if engine == "electron" else "void window.__TAURI__.core.invoke('quit_app')"
            if edit:
                page.evaluate("""async ([filename, address]) => {
                    if (!window.__hictBenchmark.manager()) await window.__hictBenchmark.open(filename, address);
                }""", [filename, base.rstrip("/")])
                page.wait_for_function("Boolean(window.__hictBenchmark?.manager())")
                page.evaluate("window.__hictBenchmark.manager().viewAndLayersManager.selectEntityRangeByBp(0, 4000)")
                with page.expect_response("**/reverse_selection_range") as response:
                    page.get_by_role("button", name="Reverse Selection", exact=True).click()
                assert response.value.ok
                page.wait_for_function("window.__hictBenchmark.manager().networkManager.requestManager.hasUnsavedAssemblyEdits()")
                page.evaluate(quit_app)
                prompt = page.get_by_role("alertdialog", name="Close this HiCT window?", exact=True)
                expect(prompt).to_be_visible()
                page.screenshot(path=str(output / f"{engine}-close.png"))
                prompt.get_by_role("button", name="Cancel", exact=True).click()
                expect(prompt).to_be_hidden()
                assert process.poll() is None
                page.evaluate(quit_app)
                button = prompt.get_by_role("button", name="Close window", exact=True)
                expect(button).to_be_visible()
                started = time.monotonic()
                button.click(no_wait_after=True)
            else:
                assert not page.get_by_role("alertdialog", name="Close this HiCT window?", exact=True).count()
                started = time.monotonic()
                page.evaluate(f"setTimeout(() => {{ {quit_app} }}, 25)")
            assert process.wait(timeout=2) == 0
            assert not errors, errors
            return time.monotonic() - started
        finally:
            if process.poll() is None:
                subprocess.run(["taskkill", "/PID", str(process.pid), "/T", "/F"], capture_output=True, check=False)
                process.wait(timeout=10)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--package", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    app, output = args.package.resolve(), args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    results = {}
    with tempfile.TemporaryDirectory(prefix="hict-desktop-close-") as directory, sync_playwright() as playwright:
        work = Path(directory)
        java, jar = app / "runtime/bin/java.exe", app / "lib/hict.jar"
        with server(work, output, java, jar, app, None, "desktop-close") as port:
            source = work / "data/desktop.mcool"
            fixture(source, False)
            filename = job(port, output, "desktop-import", source.name, "desktop.hict.hdf5")
            for engine in ("electron", "tauri"):
                payload = app / "browsers/windows_x86_64" / engine
                for edit in (False, True):
                    elapsed = check_window(playwright.chromium, f"http://127.0.0.1:{port}/", payload,
                                           work, output, engine, filename, edit=edit)
                    results[f"{engine}-{edit}"] = elapsed
                assert api(port, "/session/availability")["filename"] == filename
    (output / "results.json").write_text(json.dumps(results, indent=2), encoding="utf8")


if __name__ == "__main__":
    main()
