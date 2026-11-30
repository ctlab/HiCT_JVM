#!/usr/bin/env python3
"""Verify direct matrix export, hictk rebuild, destination checks and cancellation."""

import argparse
import json
from pathlib import Path
import time

import h5py
import numpy as np
from playwright.sync_api import expect, sync_playwright
from sequence_browser_harness import BrowserCheck, configure_test_api


def read_job(page, api, job_id):
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        response = page.request.get(f"{api}/convert/jobs/{job_id}")
        assert response.ok, response.text()
        job = response.json()
        if job["status"] in ("finished", "failed", "cancelled"):
            return job
        page.wait_for_timeout(100)
    raise TimeoutError(f"Export {job_id} did not finish")


def submit(page, dialog):
    with page.expect_response(lambda response: response.url.endswith("/convert/jobs")) as received:
        dialog.get_by_role("button", name="Export", exact=True).click()
    assert received.value.ok, received.value.text()
    return received.value.json()["jobId"], received.value.request.post_data_json


def output_pixels(group):
    return {
        (int(row), int(column)): int(count)
        for row, column, count in zip(group["pixels/bin1_id"], group["pixels/bin2_id"], group["pixels/count"])
    }


def oracle(resolution, *, edited, rebuilt):
    base = 100 if rebuilt else resolution
    n = 4000 // base
    factor = resolution // base
    contacts = {}
    for row in range(n):
        for column in range(row, n):
            first, second = (n - 1 - column, n - 1 - row) if edited else (row, column)
            key = first // factor, second // factor
            contacts[key] = contacts.get(key, 0) + (row + 1) * 43 + column + 1
    return contacts


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("url", "api", "output", "data-dir"):
        parser.add_argument("--" + name, required=True)
    parser.add_argument("--cancel-source", required=True, help="Name of a disposable map large enough to cancel a running export")
    args = parser.parse_args()
    data = Path(args.data_dir).absolute()
    if data != data.resolve() or not data.is_relative_to("/tmp"):
        raise ValueError("Use a nonsymlinked disposable DATA directory under /tmp")
    source = data / "export-fixture.hict.hdf5"
    if not source.is_file() or source.is_symlink() or source.stat().st_nlink != 1:
        raise ValueError("The server fixture must be an independent physical copy")
    cancel_source = data / args.cancel_source
    if cancel_source.parent != data or cancel_source.is_symlink() or cancel_source.stat().st_nlink != 1:
        raise ValueError("The cancellation fixture must be an independent physical copy")
    output = Path(args.output)
    output.mkdir(parents=True, exist_ok=True)
    custom_agp = data / "control-custom-export.agp"
    custom_agp.write_text("assembly\t1\t4000\t1\tW\tassembly\t1\t4000\t+\n")
    results = []
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(headless=True)
        page = browser.new_page(viewport={"width": 1440, "height": 1000})
        page.set_default_timeout(60000)
        page.add_init_script("window.__HICT_BENCHMARK_ENABLED__=true")
        configure_test_api(page, args.api)
        check = BrowserCheck(page, output)
        dialog = page.get_by_role("dialog").filter(
            has=page.get_by_role("heading", name="Export contact map…", exact=True)
        )

        def open_export():
            check.menu("File", "Export matrix…")
            expect(dialog.locator(".export-summary")).to_be_visible()
            expect(dialog.locator("input[value=direct][name=matrix-export-method]")).to_be_checked()

        def close_export():
            dialog.locator(".modal-header .btn-close").click()
            dialog.wait_for(state="hidden")

        try:
            page.goto(args.url)
            page.wait_for_function("window.__hictBenchmark")
            page.evaluate('async api => {await window.__hictBenchmark.open("export-fixture.hict.hdf5",api);}', args.api)
            check.settle()
            check.reverse()
            check.settle()

            open_export()
            dialog.get_by_role("button", name="Browse…", exact=True).first.click()
            picker = page.get_by_role("dialog").filter(has=page.get_by_role("heading", name="Select source .hict.hdf5", exact=True))
            picker.get_by_role("button", name="Dismiss", exact=True).click()
            assert dialog.locator("#export-source-map").input_value() == source.name
            dialog.get_by_role("button", name="Browse…", exact=True).first.click()
            check.choose_file(source.name)
            picker.get_by_role("button", name="Load", exact=True).click()
            picker.wait_for(state="hidden")
            assert dialog.locator("#export-source-map").input_value() == source.name
            chips = dialog.locator(".export-chip-static")
            expect(chips).to_have_text(["100 bp", "200 bp"])
            first, second = chips.nth(0).bounding_box(), chips.nth(1).bounding_box()
            assert first["x"] + first["width"] <= second["x"], (first, second)
            page.screenshot(path=str(output / "29a-direct.png"))
            comparison = dialog.get_by_role("button", name="Compare export methods")
            comparison.click()
            table = dialog.get_by_role("table")
            expect(table).to_contain_text("Needs hictk")
            table.screenshot(path=str(output / "29e-method-comparison.png"))
            comparison.click()
            check.advanced()
            expect(dialog.locator("#export-matrix-threads")).to_have_attribute("placeholder", "Automatic")
            expect(dialog.get_by_label("Memory limit for this conversion")).to_be_visible()
            compression = dialog.locator("#export-matrix-compression")
            for algorithm in ("zstd", "lzf"):
                assert compression.locator(f"option[value={algorithm}]").is_disabled()
            assert "Cooler export supports Deflate" in dialog.inner_text()
            dialog.locator("#export-matrix-level").fill("4")
            dialog.locator("#export-matrix-threads").fill("1")
            dialog.locator("#export-matrix-memory").fill("1")
            dialog.locator("#export-overwrite").check()
            direct = data / "direct-current.mcool"
            direct.write_bytes(b"Disposable overwritten export sentinel\n")
            dialog.locator("#export-matrix-filename").fill(direct.name)
            job_id, request = submit(page, dialog)
            assert request["exportMode"] == "direct" and request["useCurrentAssembly"] and request["overwrite"], request
            assert request["compression"] == 4 and request["parallelism"] == 1 and request["memoryLimitBytes"] == 2**30, request
            assert not request.get("targetResolutions") and not request["rebalanceDirect"], request
            job = read_job(page, args.api, job_id)
            assert job["status"] == "finished" and job["exportValidation"] == "passed", job
            with h5py.File(direct) as handle:
                assert sorted(map(int, handle["resolutions"])) == [100, 200]
                for level in (100, 200):
                    group = handle[f"resolutions/{level}"]
                    assert output_pixels(group) == oracle(level, edited=True, rebuilt=False)
                    assert group["pixels/count"].compression_opts == 4
                    assert group["bins/start"].shape == (4000 // level,)
                    assert int(group["chroms/length"][:].sum()) == 4000
            expect(dialog.get_by_text("checked with", exact=False)).to_be_visible()
            page.screenshot(path=str(output / "29d-completion.png"))
            results.append({"case": "direct", "levels": [100, 200], "job": job_id})
            close_export()

            open_export()
            dialog.locator('label[for="matrix-order-original"]').click()
            dialog.locator("#export-matrix-filename").fill("direct-single.cool")
            expect(dialog.locator("#matrix-export-single")).to_be_visible()
            dialog.locator("#matrix-export-single").select_option("200")
            page.screenshot(path=str(output / "29c-single.png"))
            job_id, request = submit(page, dialog)
            assert request["baseResolution"] == 200 and not request["useCurrentAssembly"], request
            assert read_job(page, args.api, job_id)["status"] == "finished"
            with h5py.File(data / "direct-single.cool") as handle:
                assert int(handle.attrs["bin-size"]) == 200
                assert "resolutions" not in handle
                assert output_pixels(handle) == oracle(200, edited=False, rebuilt=False)
            results.append({"case": "single", "levels": [200], "job": job_id})
            close_export()

            open_export()
            dialog.locator('label[for="matrix-order-agp"]').click()
            expect(dialog.get_by_role("button", name="Export", exact=True)).to_be_disabled()
            dialog.get_by_role("button", name="Browse…", exact=True).nth(1).click()
            picker = page.get_by_role("dialog").filter(has=page.get_by_role("heading", name="Select custom AGP", exact=True))
            check.choose_file(custom_agp.name)
            picker.get_by_role("button", name="Load", exact=True).click()
            picker.wait_for(state="hidden")
            dialog.locator("input[value=hictk][name=matrix-export-method]").check()
            custom = dialog.get_by_role("button", name="Custom", exact=True)
            custom.click()
            expect(custom).to_have_attribute("aria-pressed", "true")
            dialog.get_by_role("textbox", name="Custom resolutions").fill("100 bp, 250 bp")
            invalid = dialog.get_by_role("button", name="250 bp", exact=True)
            expect(invalid).to_be_disabled()
            expect(invalid).to_have_attribute("title", "250 is not a multiple of the base resolution 100")
            expect(dialog.get_by_role("button", name="Export", exact=True)).to_be_disabled()
            invalid_response = page.request.post(args.api + "/convert/jobs", data={
                "filename": source.name, "direction": "hict-to-mcool", "outputFilename": "invalid.mcool",
                "exportMode": "hictk", "baseResolution": 100, "targetResolutions": [250],
            })
            assert invalid_response.status == 400 and "250 is not a multiple" in invalid_response.text(), invalid_response.text()
            dialog.get_by_role("textbox", name="Custom resolutions").fill("100 bp, 200 bp, 400 bp")
            dialog.locator("#export-matrix-filename").fill("rebuilt.mcool")
            page.screenshot(path=str(output / "29b-rebuild.png"))
            job_id, request = submit(page, dialog)
            assert request["targetResolutions"] == [100, 200, 400] and request["balancing"] == "ice", request
            assert request["assemblyFilename"] == custom_agp.name, request
            job = read_job(page, args.api, job_id)
            assert job["status"] == "finished" and job["exportValidation"] == "passed", job
            with h5py.File(data / "rebuilt.mcool") as handle:
                assert sorted(map(int, handle["resolutions"])) == [100, 200, 400]
                assert "/hict_metadata/assembly/agp_component_name" in handle
                for level in (100, 200, 400):
                    group = handle[f"resolutions/{level}"]
                    assert output_pixels(group) == oracle(level, edited=False, rebuilt=True)
                    weights = group["bins/weight"][:]
                    assert weights.shape == (4000 // level,)
                    # ICE's default minimum-neighbour rule masks all bins in the ten-bin level.
                    if level < 400:
                        assert np.isfinite(weights).any()
                    assert "divisive_weights" in group["bins/weight"].attrs
            results.append({"case": "rebuild", "levels": [100, 200, 400], "job": job_id})
            close_export()

            page.evaluate('async ([source, api]) => {await window.__hictBenchmark.open(source, api);}',
                          [cancel_source.name, args.api])
            check.settle()
            open_export()
            dialog.locator("input[value=hictk][name=matrix-export-method]").check()
            dialog.get_by_role("button", name="hictk default", exact=True).click()
            dialog.locator("#export-matrix-balancing").select_option("none")
            dialog.locator("#export-matrix-filename").fill("cancelled.mcool")
            check.advanced()
            dialog.locator("#export-matrix-threads").fill("4")
            dialog.get_by_label("Memory limit for this conversion").fill("1")
            job_id, _ = submit(page, dialog)
            cancel = dialog.locator(".conversion-job").get_by_role("button", name="Cancel", exact=True)
            expect(cancel).to_be_visible()
            expect(dialog.locator(".conversion-resources")).to_contain_text("4 threads · memory", timeout=30000)
            dialog.locator(".conversion-job").screenshot(path=str(output / "29d-running.png"))
            cancel.click()
            job = read_job(page, args.api, job_id)
            assert job["status"] == "cancelled" and not (data / "cancelled.mcool").exists(), job["status"]
            assert not list(data.glob(".hict-incomplete-" + job_id + "*"))
            results.append({"case": "cancel", "job": job_id})
            close_export()

            page.evaluate('async ([source, api]) => {await window.__hictBenchmark.open(source, api);}',
                          [source.name, args.api])
            check.settle()

            def low_space(route):
                response = route.fetch()
                route.fulfill(response=response, json={**response.json(), "freeBytes": 1})

            page.route("**/convert/export-info", low_space)
            open_export()
            expect(dialog.get_by_text("Not enough free space", exact=False)).to_be_visible()
            expect(dialog.get_by_role("button", name="Export", exact=True)).to_be_disabled()
            page.screenshot(path=str(output / "29a-insufficient-space.png"))
            results.append({"case": "free-space", "blocked": True})
            assert not check.errors, check.errors
        finally:
            page.screenshot(path=str(output / "last-state.png"))
            (output / "results.json").write_text(json.dumps({"checks": results, "errors": check.errors}, indent=2) + "\n")
            browser.close()
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
