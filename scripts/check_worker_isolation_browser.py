#!/usr/bin/env python3
"""Stop and cancel a real track worker while the packaged API and other tracks stay available."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import functools
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import signal
import threading
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from playwright.sync_api import expect, sync_playwright

from check_structural_edits_browser import prepare_fixture
from sequence_browser_harness import BrowserCheck, HictTestServer, configure_test_api


def worker_pids(parent, filename):
    children = set()
    for task in Path(f"/proc/{parent}/task").glob("*/children"):
        try:
            children.update(map(int, task.read_text().split()))
        except FileNotFoundError:
            continue
    for child in children:
        try:
            command = Path(f"/proc/{child}/cmdline").read_bytes().split(b"\0")
        except FileNotFoundError:
            continue
        if b"track-open" in command and os.fsencode(filename) in command:
            yield child


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for option in ("jar", "webui", "data-dir", "output"):
        parser.add_argument("--" + option, type=Path, required=True)
    options = parser.parse_args()
    data = options.data_dir.resolve()
    output = options.output.resolve()
    assert data.is_relative_to("/tmp") and data != Path("/tmp")
    data.mkdir(parents=True, exist_ok=True)
    output.mkdir(parents=True, exist_ok=True)
    prepare_fixture(data, options.jar)
    (data / "small.bed").write_text("one\t10\t100\tVisible feature\n")
    large = data / "large.bed"
    with large.open("w") as track:
        for index in range(500_000):
            position = index % 390_000
            track.write(f"one\t{position}\t{position + 3}\tFeature-{index:07}\n")

    evidence = {"status": "failed", "versionMs": [], "checks": []}
    static = functools.partial(SimpleHTTPRequestHandler, directory=options.webui.resolve())
    with ThreadingHTTPServer(("127.0.0.1", 0), static) as web:
        web_thread = threading.Thread(target=web.serve_forever, daemon=True)
        web_thread.start()
        try:
            with HictTestServer(options.jar, data, output / "server.log", environment={"HICT_WORKER_MEMORY_LIMIT": "96m"}) as api, \
                 sync_playwright() as playwright, ThreadPoolExecutor(max_workers=1) as requests:
                browser = playwright.chromium.launch()
                page = browser.new_page(viewport={"width": 1440, "height": 900})
                page.add_init_script("window.__HICT_BENCHMARK_ENABLED__ = true")
                configure_test_api(page, api.url)
                page.goto(f"http://127.0.0.1:{web.server_port}")
                page.wait_for_function("window.__hictBenchmark")
                page.evaluate("([name, api]) => window.__hictBenchmark.open(name, api)", ["structural.hict.hdf5", api.url])
                BrowserCheck(page, output).settle()
                small = json.loads(api.http("/tracks/open", {"filename": "small.bed"}))

                def open_large():
                    request = Request(api.url + "/tracks/open", data=json.dumps({"filename": large.name}).encode(),
                                      headers={"Content-Type": "application/json"})
                    try:
                        with urlopen(request, timeout=60) as response:
                            return response.status
                    except HTTPError as failure:
                        return failure.code

                def job(job_id=None):
                    candidates = (item for item in json.loads(api.http("/jobs")) if
                                  item["kind"] == "track_open" and item.get("details", {}).get("title") == large.name)
                    return next((item for item in candidates if job_id is None or item["id"] == job_id), None)

                def poll(probe, timeout):
                    deadline = time.monotonic() + timeout
                    while time.monotonic() < deadline:
                        started = time.perf_counter()
                        api.http("/version")
                        evidence["versionMs"].append(round((time.perf_counter()-started) * 1000, 3))
                        result = probe()
                        if result:
                            return result
                        time.sleep(.05)
                    raise TimeoutError("The track worker did not reach the expected state")

                requested = time.perf_counter()
                pending = requests.submit(open_large)
                pid = None
                try:
                    def indexing_worker():
                        current = job()
                        if current and current["message"] == "Indexing track":
                            return next(worker_pids(api.process.pid, large), None)
                        return None

                    pid = poll(indexing_worker, 8)
                    evidence["firstHeartbeatMs"] = round((time.perf_counter() - requested) * 1000, 3)
                    assert evidence["firstHeartbeatMs"] < 2000, evidence
                    os.kill(pid, signal.SIGSTOP)
                    paused = poll(lambda: (item if (item := job()) and item["message"] == "Not responding" else None), 38)
                    page.get_by_role("button", name=re.compile(r"^Jobs(?:\s|$)")).click()
                    row = page.locator(f'[data-job-id="{paused["id"]}"]')
                    expect(row.get_by_text("Not responding", exact=True)).to_be_visible()
                    row.get_by_role("button", name="Keep waiting", exact=True).click()
                    expect(row.get_by_role("button", name="Keep waiting", exact=True)).to_have_count(0)
                    started = time.perf_counter()
                    row.get_by_role("button", name="Cancel", exact=True).click()
                    status = pending.result(timeout=2)
                    assert status == 409, status
                    evidence["cancelMs"] = round((time.perf_counter()-started) * 1000, 3)
                    assert evidence["cancelMs"] < 2000
                    assert pid not in set(worker_pids(api.process.pid, large))
                    poll(lambda: (item if (item := job(paused["id"])) and item["state"] == "cancelled" else None), 2)
                    evidence["checks"].append("A stopped track worker was reported and cancelled from Jobs")
                finally:
                    if pid is not None and pid in set(worker_pids(api.process.pid, large)):
                        os.kill(pid, signal.SIGKILL)

                exhausted = requests.submit(open_large)
                oom = poll(lambda: (item if (item := job()) and item["state"] == "failed" else None), 20)
                assert exhausted.result(timeout=2) >= 400
                assert oom["error"].startswith("This track needed more memory than HiCT allows for one job (96 MB)."), oom
                assert "Technical detail:" in oom["error"], oom
                tracks = json.loads(api.http("/tracks/list", {}))
                assert any(track["trackId"] == small["trackId"] for track in tracks), tracks
                assert all(track["name"] != large.name for track in tracks), tracks
                assert max(evidence["versionMs"]) < 200, evidence
                evidence["checks"].append("Exhausting the track worker heap left the map and the other track available")
                evidence["status"] = "passed"
                browser.close()
        finally:
            (output / "results.json").write_text(json.dumps(evidence, indent=2) + "\n")
            web.shutdown()
            web_thread.join()


if __name__ == "__main__":
    main()
