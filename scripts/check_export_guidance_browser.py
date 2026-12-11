#!/usr/bin/env python3
"""Verify save destinations and FASTA guidance without altering the disposable source."""
import argparse
from pathlib import Path

from playwright.sync_api import expect, sync_playwright
from sequence_browser_harness import BrowserCheck, configure_test_api


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("api", "url", "file", "output"):
        parser.add_argument("--" + key, required=True)
    parser.add_argument("--fasta", help="FASTA inside the fixture data directory")
    args = parser.parse_args()
    output = Path(args.output)
    output.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(headless=True)
        page = browser.new_page(viewport={"width": 1440, "height": 900}, accept_downloads=True)
        page.set_default_timeout(30_000)
        page.add_init_script("window.__HICT_BENCHMARK_ENABLED__ = true")
        configure_test_api(page, args.api)
        check = BrowserCheck(page, output)
        page.add_init_script("""(() => {
            window.savePickerCalls = [];
            const original = window.showSaveFilePicker;
            Object.defineProperty(window, "showSaveFilePicker", {
              get: () => async options => {
                window.savePickerCalls.push(options.suggestedName);
                return window.allowSave
                  ? original(options)
                  : Promise.reject(new DOMException("Cancelled", "AbortError"));
              }
            });
        })()""")
        page.goto(args.url)
        page.wait_for_function("window.__hictBenchmark")
        page.evaluate("([file, api]) => window.__hictBenchmark.open(file, api)", [args.file, args.api])
        check.settle()

        check.menu("Assembly", "Export FASTA…")
        prompt = page.get_by_role("alertdialog", name="Link a FASTA file first")
        expect(prompt).to_be_visible()
        assert page.evaluate("window.savePickerCalls") == []
        page.screenshot(path=str(output / "fasta-required.png"))
        prompt.get_by_role("button", name="Link FASTA…").click()
        expect(page.get_by_role("heading", name="Select FASTA file")).to_be_visible()
        page.keyboard.press("Escape")

        check.menu("Assembly", "Export AGP…")
        agp = page.get_by_role("dialog", name="Export AGP", exact=True)
        expect(agp).to_be_visible()
        assert page.evaluate("window.savePickerCalls") == []
        agp.get_by_text("Advanced", exact=True).click()
        renamed = agp.get_by_label("Use renamed contigs as components (pair with the exported FASTA)", exact=True)
        expect(renamed).not_to_be_checked()
        renamed.check()
        expect(agp.get_by_role("button", name="Export matching FASTA…", exact=True)).to_be_visible()
        page.screenshot(path=str(output / "renamed-agp-option.png"))
        renamed.uncheck()
        agp.get_by_role("button", name="Export AGP…", exact=True).click()
        page.wait_for_function("window.savePickerCalls.length === 1")
        assert page.evaluate("window.savePickerCalls[0].endsWith('.agp')")
        page.evaluate("window.allowSave = true")
        with page.expect_download() as download:
            check.menu("Assembly", "Export AGP…")
            agp.get_by_role("button", name="Export AGP…", exact=True).click()
        path = output / download.value.suggested_filename
        download.value.save_as(path)
        assert path.suffix == ".agp" and path.stat().st_size > 0

        if args.fasta:
            check.menu("Assembly", "Link FASTA…")
            check.choose_file(args.fasta)
            with page.expect_response("**/link_fasta") as linked:
                page.get_by_role("button", name="Load", exact=True).click()
            assert linked.value.ok, linked.value.text()
            expect(page.get_by_role("heading", name="Select FASTA file")).to_be_hidden()
            check.menu("Assembly", "Export AGP…")
            agp.get_by_text("Advanced", exact=True).click()
            renamed.check()
            with page.expect_response("**/get_agp_for_assembly") as agp_reply, page.expect_download() as renamed_agp:
                agp.get_by_role("button", name="Export AGP…", exact=True).click()
            assert agp_reply.value.ok and agp_reply.value.request.post_data_json["useRenamedContigs"] is True
            with page.expect_response("**/get_fasta_for_assembly") as fasta_reply, page.expect_download() as matching_fasta:
                agp.get_by_role("button", name="Export matching FASTA…", exact=True).click()
            assert fasta_reply.value.ok and fasta_reply.value.request.post_data_json["useRenamedContigs"] is True
            assert agp_reply.value.request.headers["x-hict-history-revision"] == fasta_reply.value.request.headers["x-hict-history-revision"]
            renamed_agp.value.save_as(output / "components.agp")
            matching_fasta.value.save_as(output / "components.fasta")
            component_rows = [line.split("\t") for line in (output / "components.agp").read_text().splitlines()
                              if not line.startswith("#")]
            component_names = [row[5] for row in component_rows if row[4] not in ("N", "U")]
            fasta_names = [line[1:] for line in (output / "components.fasta").read_text().splitlines() if line.startswith(">")]
            assert component_names == fasta_names and component_names
            agp.get_by_role("button", name="Close", exact=True).last.click()
        assert not check.errors, check.errors
        browser.close()


if __name__ == "__main__":
    main()
