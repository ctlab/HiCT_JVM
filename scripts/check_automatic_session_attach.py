#!/usr/bin/env python3
"""Check the startup attach, opt-out and recovery paths on a disposable assembly."""

import argparse
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import subprocess
import threading

from playwright.sync_api import expect, sync_playwright

from sequence_browser_harness import HictTestServer, configure_test_api


class QuietFiles(SimpleHTTPRequestHandler):
    def log_message(self, *_):
        pass


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("jar", "webui", "data-dir", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    args = parser.parse_args()
    args.data_dir.mkdir(parents=True, exist_ok=False)
    args.output.mkdir(parents=True, exist_ok=False)
    fixture = Path(__file__).with_name("SequenceViewBrowserFixture.java")
    with (args.output / "fixture.log").open("w") as log:
        subprocess.run(["java", "--class-path", str(args.jar.resolve()), str(fixture), str(args.data_dir)],
                       check=True, stdout=log, stderr=subprocess.STDOUT)
    web = ThreadingHTTPServer(("127.0.0.1", 0), partial(QuietFiles, directory=args.webui.resolve()))
    url = f"http://127.0.0.1:{web.server_port}/"
    threading.Thread(target=web.serve_forever, daemon=True).start()
    try:
        with HictTestServer(args.jar, args.data_dir, args.output / "server.log") as api, sync_playwright() as playwright:
            filename = "sequence.hict.hdf5"
            api.http("/open", {"filename": filename})
            api.http("/reverse_selection_range", {"startBP": 0, "endBP": 4000})
            original = json.loads(api.http("/assembly/history", {}))["summary"]
            browser = playwright.chromium.launch()

            def new_window():
                page = browser.new_page(viewport={"width": 1440, "height": 1000})
                configure_test_api(page, api.url, auto_attach=True)
                page.add_init_script("window.__HICT_BENCHMARK_ENABLED__ = true")
                return page

            page = new_window()
            paused = []
            page.route("**/attach", lambda route: paused.append(route))
            page.goto(url)
            expect(page.get_by_text(f"Continuing {filename}…", exact=True)).to_be_visible()
            expect(page.get_by_role("button", name="Open map…", exact=True)).not_to_be_visible()
            page.screenshot(path=str(args.output / "continuing.png"))
            assert len(paused) == 1
            paused[0].continue_()
            toast = page.get_by_text("Continued your session", exact=True)
            expect(toast).to_have_count(1)
            expect(page.get_by_text(f"{filename} · 1 edit", exact=True)).to_be_visible()
            assert page.evaluate("window.__hictBenchmark.manager().networkManager.requestManager.hasUnsavedAssemblyEdits()")
            assert json.loads(api.http("/assembly/history", {}))["summary"] == original
            page.screenshot(path=str(args.output / "continued.png"))

            opt_out = new_window()
            opt_out.goto(url + "?attach=0")
            expect(opt_out.get_by_role("button", name=f"Continue with {filename}", exact=True)).to_be_visible()
            assert not opt_out.evaluate("Boolean(window.__hictBenchmark.manager())")

            failed = new_window()
            failed.route("**/attach", lambda route: route.fulfill(status=503, json={"error": "Trial attachment failed"}))
            failed.goto(url)
            fallback = failed.get_by_role("button", name=f"Continue with {filename}", exact=True)
            expect(fallback).to_be_visible()
            expect(failed.locator('.empty-workspace-prompt [role="alert"]')).to_be_visible()
            failed.unroute("**/attach")
            fallback.click()
            failed.wait_for_function("Boolean(window.__hictBenchmark.manager())")
            expect(failed.get_by_text("Continued your session", exact=True)).to_have_count(0)
            browser.close()
    finally:
        web.shutdown()
        web.server_close()
    print("Startup attaches once, preserves the edited revision, respects opt-out and retries from an explicit fallback.")


if __name__ == "__main__":
    main()
