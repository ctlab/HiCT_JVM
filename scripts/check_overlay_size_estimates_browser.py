#!/usr/bin/env python3
"""Compare displayed estimates with the two real overlay files on an isolated server."""

import argparse
import json
from pathlib import Path
import re
import tempfile
import time
from urllib.parse import urlsplit

from playwright.sync_api import expect, sync_playwright

from check_region_analysis_browser import open_tool
from sequence_browser_harness import BrowserCheck, configure_test_api


def check_sizes(page, check, args):
    page.evaluate("([name, api, fasta]) => window.__hictBenchmark.open(name, api, fasta)",
                  [args.map, args.api, args.fasta])
    check.settle()
    start, end = args.start, args.end
    region = dict(rowStart=start, rowEnd=end, columnStart=start, columnEnd=end)
    page.evaluate("region => window.__hictBenchmark.manager().viewAndLayersManager.setRegionBounds(region)", region)
    measurements = []
    for kind in ("moddotplot", "dotplot"):
        estimates = []

        def record_estimate(response):
            if response.ok and response.url.endswith(f"/sequence/{kind}/estimate"):
                estimates.append((response.request.post_data_json, response.json()))

        page.on("response", record_estimate)
        dialog = open_tool(page, check, kind, "tools")
        dialog.get_by_label("Analysis scope", exact=True).select_option("selection")
        detail = dialog.get_by_label("Finest detail", exact=True)
        detail.select_option(str(args.resolution))
        option = detail.locator(f'option[value="{args.resolution}"]')
        expect(option).to_have_text(re.compile(r"bp · ≈ .+"))
        size = option.inner_text().split(" · ≈ ")[1].split(" ⚠")[0].strip()
        expect(dialog.get_by_text(f"Result ≈ {size} (at most", exact=False)).to_be_visible()
        page.remove_listener("response", record_estimate)
        estimate = next(result for request, result in reversed(estimates)
                        if request.get("region") == region and request["resolutions"] == [args.resolution])
        assert 0 < estimate["expectedBytes"] <= estimate["worstCaseBytes"], estimate
        assert estimate["temporaryBytes"] > 0, estimate
        expect(dialog.get_by_text(re.compile(r"^Temporary space ≈ .+ \(freed after the job\)$"))).to_be_visible()
        warning = dialog.get_by_role("checkbox", name="Generate anyway", exact=True)
        if warning.is_visible():
            warning.check()
        with page.expect_response(f"**/sequence/{kind}/jobs") as submitted:
            dialog.get_by_role("button", name="Generate", exact=True).click()
        assert submitted.value.ok, submitted.value.text()
        job_id = submitted.value.json()["jobId"]
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            response = page.request.post(args.api + "/sequence/jobs/list", data={})
            assert response.ok, response.text()
            job = next(job for job in response.json() if job["jobId"] == job_id)
            if job["status"] in ("finished", "failed", "cancelled"):
                break
            page.wait_for_timeout(200)
        assert job["status"] == "finished", job
        size_bytes = (args.data / job["outputFile"]).stat().st_size
        measurements.append(dict(kind=kind, measuredBytes=size_bytes, estimate=estimate))
        (args.output / "overlay-estimates.json").write_text(json.dumps(measurements, indent=2), encoding="utf8")
        assert size_bytes / 2 <= estimate["expectedBytes"] <= size_bytes * 2, measurements[-1]
        dialog.get_by_role("button", name="Close", exact=True).last.click()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("url", "api", "map", "fasta"):
        parser.add_argument("--" + name, required=True)
    for name in ("data", "output"):
        parser.add_argument("--" + name, required=True, type=Path)
    parser.add_argument("--start", type=int, required=True)
    parser.add_argument("--end", type=int, required=True)
    parser.add_argument("--resolution", type=int, default=50)
    args = parser.parse_args()
    if any(urlsplit(address).hostname != "127.0.0.1" or urlsplit(address).port in (5000, 8080, 8765)
           for address in (args.url, args.api)):
        parser.error("Use the isolated QA server")
    if not args.data.resolve().is_relative_to(Path(tempfile.gettempdir()).resolve()):
        parser.error("Use copies of the map and FASTA in the temporary directory")
    args.output.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        page = browser.new_page(viewport={"width": 1440, "height": 900})
        page.add_init_script("window.__HICT_BENCHMARK_ENABLED__=true")
        configure_test_api(page, args.api)
        page.goto(args.url)
        page.wait_for_function("window.__hictBenchmark")
        check_sizes(page, BrowserCheck(page, args.output), args)


if __name__ == "__main__":
    main()
