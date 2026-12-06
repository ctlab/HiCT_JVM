#!/usr/bin/env python3
"""Check both AGP review layouts, explicit recovery and a single undoable import."""

import argparse
import json
from pathlib import Path
import re

from playwright.sync_api import expect, sync_playwright

from sequence_browser_harness import BrowserCheck, configure_test_api


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("url", "api", "output", "file", "objects-agp"):
        parser.add_argument("--" + key, required=True)
    parser.add_argument("--skippable-agp")
    parser.add_argument("--aatr", action="store_true")
    args = parser.parse_args()
    output = Path(args.output)
    output.mkdir(parents=True, exist_ok=True)
    results = {"status": "failed", "checks": []}

    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(headless=True)
        page = browser.new_page(viewport={"width": 1440, "height": 900})
        page.set_default_timeout(30000)
        page.add_init_script("window.__HICT_BENCHMARK_ENABLED__ = true")
        configure_test_api(page, args.api)
        ui = BrowserCheck(page, output)

        def post(path, data=None):
            return page.request.post(args.api + path, data=data or {})

        def snapshot():
            return post("/get_agp_for_assembly").text(), post("/assembly/history").json()["summary"]

        def choose(filename):
            picker = page.get_by_role("dialog", name="Load AGP", exact=True)
            picker.locator(".file-name-cell").get_by_text(filename, exact=True).dblclick()
            dialog = page.get_by_role("dialog", name="Check AGP", exact=True)
            expect(dialog).to_be_visible()
            return dialog

        try:
            page.goto(args.url)
            page.wait_for_function("window.__hictBenchmark")
            page.evaluate("([file, api]) => window.__hictBenchmark.open(file, api)", [args.file, args.api])
            ui.settle()
            original_agp, original_history = snapshot()

            rejected = post("/load_agp", {"agpFilename": args.objects_agp})
            assert rejected.status == 400, rejected.text()
            report = rejected.json()["agpCheck"]
            results["objects"] = {key: value for key, value in report.items() if key != "problems"}
            results["problemRows"] = len(report["problems"])
            results["problemErrors"] = [
                {key: issue[key] for key in ("line", "kind", "message")}
                for issue in report["problems"] if issue["severity"] == "ERROR"
            ]
            assert report["objectsAreMapContigs"] and not report["canApply"], report
            assert report["matchingObjects"] == report["objectCount"] and report["unknownNames"] > 0
            if args.aatr:
                actual = [report[key] for key in ("rowsRead", "objectCount", "componentCount", "unknownNames", "finestResolutionBp", "collapsedComponents")]
                assert actual == [2329, 5, 1167, 707, 5000, 3], results["objects"]
                assert report["objectNames"] == ["X", "2R", "2L", "3R", "3L"], report["objectNames"]
                assert report["warningCount"] == 2 and report["errorCount"] == 0
                assert [issue["line"] for issue in report["problems"] if issue["kind"] == "CONTINUOUS_PART_NUMBERS"] == [648, 1089, 1374, 1913]
                assert sum(issue["kind"] == "GAP_COLUMNS_SWAPPED" for issue in report["problems"]) == 1162
            ui.menu("Assembly", "Load AGP…")
            dialog = choose(args.objects_agp)
            expect(dialog.get_by_role("heading", name="How the AGP matches the map", exact=True)).to_be_visible()
            expect(dialog.get_by_role("button", name="Split the map's contigs at these pieces", exact=True)).to_be_disabled()
            if args.aatr:
                expect(dialog.locator(".agp-path-warning")).to_have_text(
                    "This AGP describes how X, 2R, 2L, 3R and 3L were built from 1,167 smaller pieces. "
                    "Your map already contains X, 2R, 2L, 3R and 3L."
                )
                expect(dialog.locator("#agp-split-reason")).to_contain_text("3 pieces would have no length after rounding to 5,000 bp")
            dialog.screenshot(path=output / "objects-are-map-contigs.png")
            if args.skippable_agp:
                dialog.get_by_role("button", name="Choose another file…", exact=True).click()
                dialog = choose(args.skippable_agp)
                expect(dialog.get_by_role("heading", name="Problems found", exact=True)).to_be_visible()
                expect(dialog.locator(".agp-problems")).to_contain_text("The gap length and gap type were swapped.")
                expect(dialog.locator(".agp-problems")).to_contain_text("broken row")
                dialog.screenshot(path=output / "agp-parse-problems.png")
                assert snapshot() == (original_agp, original_history)
                stale = post("/load_agp", {
                    "agpFilename": args.skippable_agp, "skipProblemLines": True, "checkedSha256": "0" * 64,
                })
                assert stale.status == 409, stale.text()
                assert snapshot() == (original_agp, original_history)
                with page.expect_response("**/load_agp") as sent:
                    dialog.get_by_role("button", name=re.compile(r"^Apply, skipping the 1 problem line$")).click()
                assert sent.value.ok, sent.value.text()
                assert sent.value.request.post_data_json["skipProblemLines"] is True
                ui.settle()
                changed_agp, changed_history = snapshot()
                assert changed_agp != original_agp and changed_history["position"] == original_history["position"] + 1
                with page.expect_response("**/assembly/history/restore") as undo:
                    page.get_by_role("button", name="Undo", exact=True).click()
                assert undo.value.ok, undo.value.text()
                assert snapshot()[0] == original_agp
                results["checks"].append("Choose another file applies one explicitly skipped row and one Undo restores the original layout")
            else:
                dialog.get_by_role("button", name="Keep the map as it is", exact=True).click()
                expect(dialog).not_to_be_visible()
                assert snapshot() == (original_agp, original_history)
            results["checks"].append("Object-level mismatch is explained before any assembly edit")
            results["status"] = "passed"
        except BaseException:
            page.screenshot(path=output / "failure.png")
            raise
        finally:
            (output / "results.json").write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
            browser.close()


if __name__ == "__main__":
    main()
