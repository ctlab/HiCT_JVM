#!/usr/bin/env python3
"""Check registered layer outputs, sidebar synchronization, and session persistence."""

import argparse
import io
import json
from pathlib import Path
from urllib.parse import urlencode

from PIL import Image
from playwright.sync_api import expect, sync_playwright

from check_layers_after_reverse_browser import ONE, TWO, fixtures
from sequence_browser_harness import BrowserCheck, configure_test_api


def run(args):
    args.output.mkdir(parents=True, exist_ok=True)
    fixtures(args.data_dir)
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        page = browser.new_page(viewport={"width": 1440, "height": 1100})
        page.add_init_script("window.__HICT_BENCHMARK_ENABLED__=true")
        configure_test_api(page, args.api)
        check = BrowserCheck(page, args.output)

        def post(path, data=None):
            response = page.request.post(args.api + path, data=data or {})
            assert response.ok, (response.status, response.text())
            return response.json()

        def pipeline():
            return post("/render_pipeline/get?layers=true")["layerOutputs"]

        def pixel(source):
            query = urlencode(dict(source=source, half="full", bpResolution=100,
                                   gridBpResolution=100, row=TWO // 100, col=ONE // 100,
                                   format="PNG_BY_PIXELS", rows=1, cols=1))
            response = page.request.get(args.api + "/get_tile?" + query)
            assert response.ok, response.text()
            with Image.open(io.BytesIO(response.body())) as image:
                return image.convert("RGBA").getpixel((0, 0))

        post("/open", {"filename": "structural.hict.hdf5"})
        post("/load_agp", {"agpFilename": "reversal.agp"})
        post("/link_fasta", {"fastaFilename": "reversal.fa"})
        post("/secondary/open", {"filename": "reversal-moddotplot.hict.hdf5"})
        post("/sequence/overlays/open", {"filename": "reversal-dotplot.hict.hdf5"})
        sources = {row["kind"]: row for row in post("/sources/list")["sources"]}
        dotplot, modplot, primary = (sources[k] for k in ("DOTPLOT", "MODDOTPLOT", "HIC"))
        for source in (dotplot, modplot):
            post("/sources/update", {"id": source["id"], "half": "FULL"})
        assert set(pipeline()) == {source["id"] for source in sources.values()}
        assert all(output["mode"] == "STANDARD" for output in pipeline().values())
        dotplot_pixel = pixel(dotplot["id"])

        def join():
            page.goto(args.url)
            page.wait_for_function("window.__hictBenchmark")
            check.menu("File", "Join running session")
            check.settle()

        join()
        layers = page.get_by_role("region", name="Layers", exact=True)
        row = layers.get_by_role("option").filter(has_text=modplot["displayName"])
        sidebar = page.locator(".layer-settings")
        row.click()
        sidebar.get_by_role("combobox", name="Colours", exact=True).select_option("White–Blue–Red")

        def apply(panel, source=modplot):
            with page.expect_response(lambda response: "/set_visualization_options?" in response.url
                                      and source["id"] in response.url) as request:
                panel.get_by_role("button", name="Apply", exact=True).click()
            assert request.value.ok, request.value.text()

        apply(sidebar)
        check.menu("View", "Rendering pipeline…")
        dialog = page.get_by_role("dialog", name="Rendering pipeline", exact=True)
        expect(dialog.get_by_role("region", name="Layer outputs").get_by_role("button")).to_have_count(3)
        expect(dialog.get_by_role("region", name="Layer stack").get_by_role("button").filter(
            has_text=modplot["displayName"])).to_have_attribute("aria-pressed", "true")
        controls = dialog.locator(".layer-settings")
        colours = controls.get_by_role("combobox", name="Colours", exact=True)
        expect(colours).to_have_value("White–Blue–Red")
        colours.select_option("Custom")
        editor = controls.get_by_role("group", name="Gradient stops")
        editor.get_by_role("button", name="Add stop").click()
        editor.get_by_role("slider", name=f"Stop {2} position").press("ArrowRight")
        apply(controls)
        dialog.get_by_role("button", name="Close", exact=True).click()
        expect(sidebar.get_by_role("combobox", name="Colours", exact=True)).to_have_value("Custom")
        expect(sidebar.get_by_role("group", name="Gradient stops").get_by_role("slider")).to_have_count(4)
        standard_pixel = pixel(modplot["id"])

        check.menu("View", "Rendering pipeline…")
        dialog.get_by_role("button", name="Layer output for " + primary["displayName"], exact=True).click()
        dialog.get_by_role("button", name="Displayed signal", exact=True).click()
        transform = controls.get_by_role("group", name="Displayed signal", exact=True)
        transform.get_by_role("button", name="Log2", exact=True).click()
        apply(controls, primary)
        dialog.get_by_role("button", name="Close", exact=True).click()
        expect(sidebar.get_by_role("group", name="Displayed signal", exact=True).get_by_role(
            "button", name="Log2", exact=True)).to_have_attribute("aria-pressed", "true")
        row.click()

        check.menu("View", "Rendering pipeline…")
        dialog.get_by_role("button", name="Edit custom chain…", exact=True).click()
        expression = {"type": "rgb", "rValue": 0, "gValue": 255, "bValue": 0, "aValue": 1}
        dialog.get_by_label("Custom expression").fill(json.dumps(expression))
        with page.expect_response(lambda response: "/render_pipeline/set" in response.url) as request:
            dialog.get_by_role("button", name="Apply", exact=True).click()
        assert request.value.ok, request.value.text()
        expect(dialog.get_by_role("button", name="Reset to standard")).to_be_visible()
        assert pipeline()[modplot["id"]]["expression"] == expression
        assert pixel(modplot["id"]) == (0, 255, 0, 255), pixel(modplot["id"])
        assert pixel(dotplot["id"]) == dotplot_pixel

        dialog.get_by_label("Preset name", exact=True).fill("Green identity")
        dialog.get_by_role("button", name="Save", exact=True).click()
        dialog.get_by_label("Layer pipeline preset").select_option(label="Green identity")
        dialog.get_by_role("button", name="Close", exact=True).click()
        notice = sidebar.get_by_text("Custom pipeline · Edit in Rendering pipeline…")
        expect(notice).to_be_visible()
        expect(sidebar.locator(".layer-apply")).to_be_disabled()
        with page.expect_download() as download:
            check.menu("File", "Save session…")
        session_file = args.output / "layer-pipeline-session.hict.json"
        download.value.save_as(session_file)
        session = json.loads(session_file.read_text())
        assert session["snapshot"]["renderPipeline"]["layerOutputs"][modplot["id"]]["expression"] == expression
        assert any(preset.get("layerPipeline", {}).get("expression") == expression
                   for preset in session["client"]["savedVisualizationPresets"])
        reset = sidebar.get_by_role("button", name="Reset to standard")
        reset.click()
        expect(notice).to_have_count(0)
        assert pixel(modplot["id"]) == standard_pixel
        check.menu("File", "Close map")
        page.get_by_role("heading", name="No contact map open").wait_for()
        with page.expect_file_chooser() as chooser:
            check.menu("File", "Open session…")
        chooser.value.set_files(session_file)
        page.get_by_text("Session restored. Undo history starts from the restored assembly.").wait_for()
        row.click()
        expect(notice).to_be_visible()
        assert pixel(modplot["id"]) == (0, 255, 0, 255), pixel(modplot["id"])
        reset.click()
        expect(notice).to_have_count(0)
        assert pixel(modplot["id"]) == standard_pixel
        assert not check.errors, check.errors
        (args.output / "layer-pipeline.json").write_text(json.dumps({
            "outputs": len(sources), "twoWaySync": True, "customPixel": [0, 255, 0, 255],
            "unchangedOverlay": True, "sessionRoundTrip": True, "reset": True,
        }, indent=2))
        browser.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", required=True)
    parser.add_argument("--api", required=True)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    run(parser.parse_args())
