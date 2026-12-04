#!/usr/bin/env python3
"""Exercise a long-open workspace's colour refresh, connection notice and reload."""

import argparse
import functools
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import threading
import time
from urllib.parse import urlsplit

from playwright.sync_api import sync_playwright, TimeoutError as BrowserTimeout

from sequence_browser_harness import BrowserCheck, configure_test_api


STATE = """() => {
  const m = window.__hictBenchmark.manager();
  const pinia = document.querySelector('#app').__vue_app__.config.globalProperties.$pinia;
  return {
    maximum: pinia._s.get('visualizationOptions').colormap.maxSignal,
    renderer: pinia._s.get('layersStore').usesRegisteredRenderer ? 'registered' : 'legacy',
    history: m.networkManager.requestManager.history.applied?.session
  };
}"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api", required=True)
    parser.add_argument("--webui", required=True, type=Path)
    parser.add_argument("--map", required=True)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--reproduce", action="store_true",
                        help="Check for the original stale legacy colour before a fix")
    parser.add_argument("--freeze-seconds", type=int, default=300,
                        help="Use a shorter pause for diagnostic runs only")
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)

    class QuietHandler(SimpleHTTPRequestHandler):
        def log_message(self, *_):
            pass

    static = ThreadingHTTPServer(("127.0.0.1", 0),
                                 functools.partial(QuietHandler, directory=args.webui.resolve()))
    threading.Thread(target=static.serve_forever, daemon=True).start()
    try:
        with sync_playwright() as pw:
            browser = pw.chromium.launch(headless=True)
            context = browser.new_context(viewport={"width": 1480, "height": 980})
            context.add_init_script("window.__HICT_BENCHMARK_ENABLED__ = true")
            configure_test_api(context, args.api)
            old = context.new_page()
            response = old.request.post(args.api + "/open", data={"filename": args.map})
            assert response.ok, response.text()
            old_check = BrowserCheck(old, args.output)
            old.goto(f"http://127.0.0.1:{static.server_port}/")
            old_check.menu("File", "Join running session")
            old_check.settle()
            before = old.evaluate(STATE)
            assert before["renderer"] == "legacy", before
            peer = context.new_page()
            peer_check = BrowserCheck(peer, args.output)
            peer.goto(f"http://127.0.0.1:{static.server_port}/")
            peer_check.menu("File", "Join running session")
            peer_check.settle()

            new_tiles = []
            old.on("request", lambda r: new_tiles.append(r.url) if urlsplit(r.url).path == "/get_tile" else None)
            lifecycle = context.new_cdp_session(old)
            frozen_at = time.monotonic()
            lifecycle.send("Page.setWebLifecycleState", {"state": "frozen"})
            # Real time so a suspended renderer experiences a five-minute pause.
            time.sleep(1 if args.reproduce else args.freeze_seconds)
            options = peer.request.post(args.api + "/get_visualization_options", data={}).json()
            expected = options["colormap"]["maxSignal"] + 0.2593
            options["colormap"]["maxSignal"] = expected
            changed = peer.request.post(args.api + "/set_visualization_options", data=options)
            assert changed.ok, changed.text()
            new_tiles.clear()
            resumed_at = time.monotonic()
            lifecycle.send("Page.setWebLifecycleState", {"state": "active"})
            old.bring_to_front()

            try:
                old.wait_for_function(f"(expected) => ({STATE})().maximum === expected", arg=expected, timeout=10_000)
                refreshed = True
            except BrowserTimeout:
                refreshed = False
            while refreshed and not new_tiles and time.monotonic() - resumed_at < 10:
                old.wait_for_timeout(100)
            evidence = {"before": before, "after": old.evaluate(STATE), "requestedUpper": expected,
                        "frozenSeconds": resumed_at - frozen_at, "refreshSeconds": time.monotonic() - resumed_at,
                        "tileRequests": new_tiles}
            if args.reproduce:
                (args.output / "before-fix.json").write_text(json.dumps(evidence, indent=2))
                assert not refreshed, evidence
                old.screenshot(path=str(args.output / "before-fix.png"))
                return
            (args.output / "refresh.json").write_text(json.dumps(evidence, indent=2))
            assert refreshed and new_tiles, evidence
            old.screenshot(path=str(args.output / "refreshed.png"))

            # An unresponsive poll must time out. Subsequent failures must surface in the workspace.
            lifecycle.send("Fetch.enable", {"patterns": [{"urlPattern": "*/sources/list"}]})
            notice = old.get_by_role("alert").filter(has_text="Connection to HiCT was lost")
            notice.wait_for(timeout=18_000)
            old.screenshot(path=str(args.output / "offline.png"))
            lifecycle.send("Fetch.disable")
            notice.get_by_role("button", name="Reload workspace", exact=True).click()
            notice.wait_for(state="hidden")
            assert old.evaluate(STATE)["maximum"] == expected

            # A same-filename reopen creates a different workspace session.
            reopened = peer.request.post(args.api + "/open", data={"filename": args.map})
            assert reopened.ok, reopened.text()
            replaced = old.get_by_role("alert").filter(has_text="The open workspace changed in another window")
            replaced.wait_for(timeout=12_000)
            old.screenshot(path=str(args.output / "replaced.png"))
            replaced.get_by_role("button", name="Reload workspace", exact=True).click()
            replaced.wait_for(state="hidden")
            assert old.evaluate(STATE)["history"] != before["history"]
            (args.output / "results.json").write_text(json.dumps({
                "refreshedAfterFreeze": True, "offlineNotice": True, "replacedSessionNotice": True,
                "refreshedAfterReload": True,
            }, indent=2))
            browser.close()
    finally:
        static.shutdown()
        static.server_close()


if __name__ == "__main__":
    main()
