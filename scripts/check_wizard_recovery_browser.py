#!/usr/bin/env python3
"""Open a converted map with independent optional-file failures and retry in place."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import re
from shutil import copyfile
import signal
from threading import Event

from playwright.sync_api import expect, sync_playwright

from check_worker_isolation_browser import worker_pids
from sequence_browser_harness import BrowserCheck, configure_test_api


def synthetic_files(data):
    import cooler
    import h5py
    import pandas as pd

    matrix = "wizard-source.mcool"
    bins = pd.DataFrame({"chrom": ["one"] * 32, "start": range(0, 320, 10), "end": range(10, 321, 10)})
    pixels = pd.DataFrame({"bin1_id": range(32), "bin2_id": range(32), "count": [5] * 32})
    cooler.create_cooler(str(data / matrix) + "::resolutions/10", bins, pixels, ordered=True)
    with h5py.File(data / matrix, "r+") as file:
        file.attrs["format"] = "HDF5::MCOOL"
        file.attrs["format-version"] = 2
    files = {
        "wizard.fa": ">one\n" + "ACGT" * 80 + "\n",
        "wizard-replaced.fa": ">one\n" + "TGCA" * 80 + "\n",
        "wizard-secondary.fa": ">one\n" + "AGCT" * 80 + "\n",
        "wizard-bad.agp": "test\t1\t100\t1\tW\tone\t1\t100\t+\n"
                          "test\t101\t110\t2\tN\tcontig\tmissing\tno\tna\n",
        "wizard-valid.agp": "test\t1\t320\t1\tW\tone\t1\t320\t+\n",
        "wizard-interrupted.bed": "one\t10\t20\tInterrupted\n",
        "wizard-good.bedGraph": "one\t20\t30\t2.5\n",
        "wizard-replaced.bed": "one\t30\t40\tRemoved\n",
        "wizard-unsupported.bedpe": "one\t10\t20\tone\t20\t30\n",
    }
    for filename, content in files.items():
        (data / filename).write_text(content, encoding="utf-8")
    return matrix, "wizard.fa", "wizard-bad.agp", [
        "wizard-interrupted.bed", "wizard-good.bedGraph",
    ], "wizard-unsupported.bedpe"


def stop_track_worker(server_pid, track, converted, done):
    while not done.is_set():
        for pid in worker_pids(server_pid, track):
            try:
                os.kill(pid, signal.SIGSTOP)
            except ProcessLookupError:
                continue
            try:
                with converted.open("rb") as published:
                    checksum = hashlib.file_digest(published, "sha256").hexdigest()
                os.kill(pid, signal.SIGKILL)
                return {"pid": pid, "publishedSha256": checksum}
            finally:
                try:
                    os.kill(pid, signal.SIGCONT)
                except ProcessLookupError:
                    pass
        done.wait(.02)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("api", "url", "data-dir", "output"):
        parser.add_argument("--" + key, required=True)
    parser.add_argument("--matrix")
    parser.add_argument("--fasta")
    parser.add_argument("--agp")
    parser.add_argument("--tracks", nargs="+")
    parser.add_argument("--bedpe")
    parser.add_argument("--server-pid", type=int, help="Exercise an actual track worker failure on the owned Linux test server")
    args = parser.parse_args()
    data = Path(args.data_dir).absolute()
    assert data == data.resolve() and data.is_relative_to("/tmp"), data
    output = Path(args.output)
    output.mkdir(parents=True, exist_ok=True)
    if args.matrix:
        matrix, fasta, bad_agp, tracks, bedpe = args.matrix, args.fasta, args.agp, args.tracks, args.bedpe
    else:
        matrix, fasta, bad_agp, tracks, bedpe = synthetic_files(data)
        if args.server_pid is not None:
            with (data / tracks[0]).open("w") as track:
                for index in range(500_000):
                    start = index % 300
                    track.write(f"one\t{start}\t{start + 3}\tFeature-{index:07}\n")
    for filename in (matrix, fasta, bad_agp, *tracks, bedpe):
        path = data / filename
        assert path.parent == data and path.is_file() and not path.is_symlink() and path.stat().st_nlink == 1
    converted = (data / matrix).with_suffix(".hict.hdf5")
    assert not converted.exists(), converted
    report = {"source": matrix, "tracks": tracks, "checks": [], "requests": [], "status": "failed"}
    watch_worker = args.server_pid is not None and not args.matrix
    done = Event()
    worker_failure = None

    with sync_playwright() as playwright, ThreadPoolExecutor(max_workers=1) as monitor:
        browser = playwright.chromium.launch(headless=True)
        page = browser.new_page(viewport={"width": 1440, "height": 1000})
        page.set_default_timeout(30000)
        page.add_init_script("window.__HICT_BENCHMARK_ENABLED__=true")
        configure_test_api(page, args.api)
        check = BrowserCheck(page, output)
        requests = report["requests"]

        def capture(request):
            path = request.url.removeprefix(args.api)
            if request.method == "POST" and path in ("/convert/jobs", "/link_fasta", "/check_agp", "/load_agp", "/tracks/open"):
                requests.append({"path": path, "payload": request.post_data_json, "conversionExists": converted.is_file()})

        page.on("request", capture)

        def choose(title, filename):
            picker = page.get_by_role("dialog", name=title, exact=True)
            picker.locator(".file-name-cell").get_by_text(filename, exact=True).dblclick()

        def open_wizard():
            check.menu("File", "Open with options…")
            wizard = page.get_by_role("dialog", name="Open with options", exact=True)
            wizard.get_by_role("button", name="Browse…", exact=True).first.click()
            choose("Select primary matrix source", matrix)
            return wizard

        def open_map(wizard, *, discard_applied_layout=False, agp_decision=None):
            wizard.get_by_role("button", name="Open map", exact=True).click()
            if discard_applied_layout:
                page.get_by_role("button", name="Discard edits", exact=True).click()
            if agp_decision:
                check_agp = page.get_by_role("dialog", name="Check AGP", exact=True)
                expect(check_agp).to_be_visible(timeout=720000)
                check_agp.get_by_role("button", name=agp_decision, exact=True).click()
            summary = page.get_by_role("dialog", name="Map opened", exact=True)
            expect(summary).to_be_visible(timeout=720000)
            return summary

        def replace_file(wizard, label, title, old, new):
            field = wizard.get_by_role("textbox", name=label, exact=True)
            browse = field.locator("..").get_by_role("button", name="Browse…", exact=True)
            remove = wizard.get_by_role("button", name="Remove " + label, exact=True)
            browse.click()
            choose(title, old)
            expect(field).to_have_value(old)
            expect(remove).to_have_attribute("title", "Don't use this file")
            browse.focus()
            page.keyboard.press("Tab")
            expect(remove).to_be_focused()
            page.keyboard.press("Space")
            expect(remove).to_have_count(0)
            expect(field).not_to_have_value(old)
            expect(browse).to_be_focused()
            page.keyboard.press("Enter")
            choose(title, new)
            expect(field).to_have_value(new)

        def select_tracks(wizard, filenames):
            wizard.get_by_role("button", name="Add tracks…", exact=True).click()
            picker = page.get_by_role("dialog", name="Select 1D track files", exact=True)
            for filename in filenames:
                picker.get_by_role("checkbox", name="Select " + filename, exact=True).check()
            picker.get_by_role("button", name="Add selected", exact=True).click()

        def check_outcome(summary, outcome, status):
            row = summary.locator(f'[data-outcome="{outcome}"]')
            expect(row).to_have_attribute("data-status", status)
            return row

        def active_tracks():
            return set(page.evaluate(
                "()=>window.__hictBenchmark.manager().linearTrackManager.getTracksSnapshot().map(t=>t.sourceFile)"
            ))

        def interrupt_track(route):
            if route.request.method != "POST" or route.request.post_data_json["filename"] != tracks[0]:
                route.continue_()
                return
            route.fulfill(status=503, json={"error": "Track preparation stopped before the track could be opened."},
                          headers={"Access-Control-Allow-Origin": "*"})

        def unreadable_fasta(route):
            if route.request.method == "POST":
                route.fulfill(status=400, json={"error": "The FASTA index could not be read."},
                              headers={"Access-Control-Allow-Origin": "*"})
            else:
                route.continue_()

        def restore_cold_coverage_track():
            def post(endpoint, body):
                response = page.request.post(args.api + endpoint, data=body)
                assert response.ok, response.text()
                return response.json()

            before = post("/normalization/coverage/status", {"source": "PRIMARY"})
            assert not before["prepared"] and before["mode"] == "FILE", before
            weights_track = post("/tracks/open_cooler_weights",
                                 {"name": "Coverage in session", "source": "PRIMARY", "mode": "FILE"})
            with page.expect_download() as download:
                check.menu("File", "Save session…")
            session_path = output / "cold-coverage-session.json"
            download.value.save_as(session_path)
            session = json.loads(session_path.read_text())
            definitions = session["snapshot"]["tracks"]
            saved_track = next(track for track in definitions if track["trackId"] == weights_track["trackId"])
            saved_track["sourceFile"] = "__internal__/cooler_weights/PRIMARY/SQRT_COVERAGE"
            assert session["client"]["sourceNormalizationWeights"]["PRIMARY"] == "FILE"
            session_path.write_text(json.dumps(session))
            track_errors = []

            def capture_track_error(message):
                if message.type == "error" and "Track Coverage in session:" in message.text:
                    track_errors.append(message.text)

            page.on("console", capture_track_error)
            with page.expect_file_chooser() as chooser:
                check.menu("File", "Open session…")
            with page.expect_response("**/normalization/coverage/prepare", timeout=60_000) as prepared:
                chooser.value.set_files(session_path)
            assert prepared.value.ok, prepared.value.text()
            page.get_by_text("Session restored. Undo history starts from the restored assembly.", exact=True).wait_for()
            after = post("/normalization/coverage/status", {"source": "PRIMARY"})
            assert after["prepared"] and after["mode"] == "FILE", after
            for sequence in (False, True):
                tracks = post("/tracks/query_1d", {"unit": "BP", "startBP": 0, "endBP": 320,
                    "widthPx": 32, "bpResolution": 10, "sequenceScale": sequence})["tracks"]
                restored = next(track for track in tracks if track["trackId"] == weights_track["trackId"])
                assert restored["bins"] and not restored["error"] and not restored["statusMessage"], restored
            page.remove_listener("console", capture_track_error)
            assert not track_errors, track_errors
            report["checks"].append("Cold coverage track restore computes both track grids and keeps file weights on the map")

        try:
            page.goto(args.url)
            page.wait_for_function("window.__hictBenchmark")
            wizard = open_wizard()
            wizard.get_by_role("button", name="Next", exact=True).click()
            if args.matrix:
                wizard.get_by_role("button", name="Browse…", exact=True).nth(0).click()
                choose("Select primary FASTA", fasta)
                wizard.get_by_role("button", name="Browse…", exact=True).nth(1).click()
                choose("Select primary assembly file", bad_agp)
            else:
                replace_file(wizard, "primary FASTA", "Select primary FASTA", "wizard-replaced.fa", fasta)
                replace_file(wizard, "primary assembly", "Select primary assembly file", "wizard-valid.agp", bad_agp)
            wizard.get_by_role("button", name="Advanced: display mode · conversion · tracks · visualization").click()
            if not args.matrix:
                old_track = "wizard-replaced.bed"
                select_tracks(wizard, [old_track, bedpe])
                for filename in [old_track, bedpe]:
                    remove = wizard.get_by_role("button", name="Remove " + filename, exact=True)
                    expect(remove).to_have_attribute("title", "Don't use this file")
                    remove.focus()
                    page.keyboard.press("Space")
                    expect(remove).to_have_count(0)
                    expect(wizard.get_by_role("button", name="Add tracks…", exact=True)).to_be_focused()
            select_tracks(wizard, [*tracks, bedpe])
            expect(wizard.get_by_text("BEDPE loops aren't supported yet; this file will be skipped", exact=False).first).to_be_visible()
            assert not requests, requests
            if watch_worker:
                worker_failure = monitor.submit(stop_track_worker, args.server_pid, data / tracks[0], converted, done)
            elif not args.matrix:
                page.route("**/tracks/open", interrupt_track)

            summary = open_map(wizard, agp_decision="Keep the map as it is" if args.matrix else "Cancel")
            check_outcome(summary, "primary-conversion", "succeeded")
            check_outcome(summary, "primary-fasta", "succeeded")
            if not args.matrix:
                weights = check_outcome(summary, "primary-conversion-weights", "failed")
                toolchain = page.request.post(args.api + "/convert/toolchain", data={})
                assert toolchain.ok, toolchain.text()
                expect(weights).to_contain_text(
                    "The map was saved, and those resolutions show raw contacts."
                    if toolchain.json()["hictkAvailable"] else
                    "hictk was unavailable. The map was saved with any existing weights."
                )
            agp = check_outcome(summary, "primary-agp", "skipped" if args.matrix else "failed")
            expect(agp).to_contain_text("The AGP objects are already contigs in the map." if args.matrix else
                                       "The gap length on line 2 must be a positive whole number.")
            check_outcome(summary, "track-skipped-0", "skipped")
            for filename in tracks:
                row = summary.locator('[data-outcome^="track-file-"]').filter(has_text=filename)
                expect(row).to_have_attribute("data-status", "failed" if filename == tracks[0] and not args.matrix else "succeeded")
            order = summary.locator("[data-outcome]").evaluate_all("rows=>rows.map(row=>row.dataset.outcome)")
            if "primary-conversion-weights" in order:
                assert order.index("primary-conversion-weights") > order.index("track-skipped-0"), order

            assert converted.stat().st_size > 0
            assert requests[0]["path"] == "/convert/jobs" and not requests[0]["payload"].get("assemblyFilename"), requests
            assert all(request["conversionExists"] for request in requests[1:]), requests
            assert not any(request["payload"].get("filename") == bedpe for request in requests), requests
            assert active_tracks() == set(tracks if args.matrix else tracks[1:])
            if worker_failure is not None:
                failure = worker_failure.result(timeout=3)
                stopped = summary.locator('[data-outcome^="track-file-"]').filter(has_text=tracks[0])
                expect(stopped).to_contain_text("Technical detail: exit code 137")
                assert failure["pid"] not in set(worker_pids(args.server_pid, data / tracks[0]))
                with converted.open("rb") as published:
                    assert hashlib.file_digest(published, "sha256").hexdigest() == failure["publishedSha256"]
                report["realWorkerFailure"] = failure
                report["checks"].append("A killed track worker leaves the converted map byte-for-byte intact and other tracks live")
            if not args.matrix:
                assert [request["payload"]["fastaFilename"] for request in requests
                        if request["path"] == "/link_fasta"] == [fasta], requests
                assert [request["payload"]["agpFilename"] for request in requests
                        if request["path"] == "/check_agp"] == [bad_agp], requests
                assert not any(request["path"] == "/load_agp" for request in requests), requests
                assert sorted(request["payload"]["filename"] for request in requests
                              if request["path"] == "/tracks/open") == sorted(tracks), requests
                report["checks"].append("Only final primary FASTA, assembly and tracks are sent after keyboard removal")
            summary.screenshot(path=output / "wizard-summary.png")
            report["checks"].append("Published conversion before any optional steps; reported AGP and BEDPE and opened healthy tracks")

            if not args.matrix:
                check_agp = page.get_by_role("dialog", name="Check AGP", exact=True)
                agp.get_by_role("button", name="Retry", exact=True).click()
                check_agp.get_by_role("button", name="Cancel", exact=True).click()
                expect(agp).to_have_attribute("data-status", "failed")
                agp.get_by_role("button", name="Retry", exact=True).click()
                check_agp.get_by_role("button", name="Choose another file…", exact=True).click()
                choose("Select primary assembly file", "wizard-valid.agp")
                expect(agp).to_have_attribute("data-status", "succeeded")
                if not watch_worker:
                    page.unroute("**/tracks/open", interrupt_track)
                interrupted = summary.locator('[data-outcome^="track-file-"]').filter(has_text=tracks[0])
                interrupted.get_by_role("button", name="Retry", exact=True).click()
                expect(interrupted).to_have_attribute("data-status", "succeeded")
                assert active_tracks() == set(tracks)
                report["checks"].append("An interrupted track leaves the other track live; retry and replacing the AGP work")

            summary.get_by_role("button", name="Done", exact=True).click()
            previous = converted.stat()
            wizard = open_wizard()
            reuse = wizard.get_by_role("radio", name=re.compile("^Use the converted map from "))
            expect(reuse).to_be_checked()
            wizard.screenshot(path=output / "wizard-reuse.png")
            wizard.get_by_role("button", name="Next", exact=True).click()
            if not args.matrix:
                wizard.get_by_role("button", name="Browse…", exact=True).first.click()
                choose("Select primary FASTA", fasta)
                page.route("**/link_fasta", unreadable_fasta)
            wizard.get_by_role("button", name="Next", exact=True).click()
            summary = open_map(wizard, discard_applied_layout=not args.matrix)
            expect(check_outcome(summary, "primary-conversion", "succeeded")).to_contain_text("Reused the converted map")
            if not args.matrix:
                failed_fasta = check_outcome(summary, "primary-fasta", "failed")
                expect(failed_fasta).to_contain_text("The FASTA index could not be read.")
                page.unroute("**/link_fasta", unreadable_fasta)
                failed_fasta.get_by_role("button", name="Retry", exact=True).click()
                expect(failed_fasta).to_have_attribute("data-status", "succeeded")
                report["checks"].append("An unreadable FASTA leaves the reopened map active and can be retried")
            assert sum(event["path"] == "/convert/jobs" for event in requests) == 1, requests
            assert converted.stat().st_mtime_ns == previous.st_mtime_ns
            summary.get_by_role("button", name="Done", exact=True).click()
            report["checks"].append("Wizard offers dated reuse and opens the same final map without starting a second conversion")

            if not args.matrix:
                secondary_map = "wizard-secondary.hict.hdf5"
                copyfile(converted, data / secondary_map)
                wizard = open_wizard()
                replace_file(wizard, "second map", "Select secondary matrix source", converted.name, secondary_map)
                wizard.get_by_role("button", name="Next", exact=True).click()
                replace_file(wizard, "secondary FASTA", "Select secondary FASTA", fasta, "wizard-secondary.fa")
                replace_file(wizard, "secondary assembly", "Select secondary assembly file", bad_agp, "wizard-valid.agp")
                wizard.get_by_role("button", name=re.compile("^Secondary controls overlay")).click()
                wizard.screenshot(path=output / "wizard-optional-files.png")
                wizard.get_by_role("button", name="Next", exact=True).click()
                start = len(requests)
                summary = open_map(wizard)
                check_outcome(summary, "secondary-fasta", "succeeded")
                check_outcome(summary, "secondary-agp", "succeeded")
                optional_requests = [(event["path"], event["payload"]) for event in requests[start:]]
                assert optional_requests == [
                    ("/link_fasta", {"fastaFilename": "wizard-secondary.fa", "allowMismatch": True, "source": "SECONDARY"}),
                    ("/check_agp", {"agpFilename": "wizard-valid.agp", "source": "SECONDARY"}),
                    ("/load_agp", {"agpFilename": "wizard-valid.agp", "source": "SECONDARY",
                                  "checkedSha256": hashlib.sha256((data / "wizard-valid.agp").read_bytes()).hexdigest()}),
                ], optional_requests
                summary.get_by_role("button", name="Done", exact=True).click()
                report["checks"].append("Only final secondary FASTA and assembly are sent after keyboard removal")
                restore_cold_coverage_track()
            report["status"] = "passed"
        except BaseException:
            page.screenshot(path=output / "failure.png")
            raise
        finally:
            done.set()
            (output / "results.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
            browser.close()


if __name__ == "__main__":
    main()
