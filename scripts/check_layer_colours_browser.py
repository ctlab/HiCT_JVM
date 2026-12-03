#!/usr/bin/env python3
"""Exercise per-layer drafts, palette presets, visible histograms and the stop editor."""

import argparse
import io
import json
import math
from pathlib import Path
from urllib.parse import parse_qs, urlencode, urlsplit

from PIL import Image
from playwright.sync_api import TimeoutError as PlaywrightTimeoutError, expect, sync_playwright

from check_layer_pipeline_browser import WATCH_TILE_COVERAGE
from check_layers_after_reverse_browser import ONE, TWO, fixtures
from sequence_browser_harness import BrowserCheck, configure_test_api


PRESETS = {
    "Black": ("00000000", "000000"),
    "Blue–Yellow–Red": ("2c7bb6", "ffffbf", "d7191c"),
    "White–Blue–Red": ("ffffff", "2c7bb6", "d7191c"),
    "Viridis": ("440154", "3b528b", "21918c", "5ec962", "fde725"),
    "Red": ("ffffff", "a70327"),
    "Blue": ("2563eb00", "2563eb"),
    "Grey": ("ffffff", "000000"),
}


def rgba(value):
    return tuple(bytes.fromhex(value + ("ff" if len(value) == 6 else "")))


def blend(stops, position):
    index = next((index for index, (p, _) in enumerate(stops) if p >= position), len(stops) - 1)
    if index == 0:
        return stops[0][1]
    left, a = stops[index - 1]
    right, b = stops[index]
    mix = min(1, (position - left) / (right - left))
    return tuple(math.floor(x + (y - x) * mix + .5) for x, y in zip(a, b))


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

        def options(source):
            return post("/get_visualization_options?" + urlencode({"source": source}))

        def pixel(source, x, y):
            query = urlencode(dict(source=source, half="full", bpResolution=100,
                                   gridBpResolution=100, row=y // 100, col=x // 100,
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
        assert pixel(dotplot["id"], ONE, TWO) == (0, 0, 0, 255)
        primary_before = options(primary["id"])
        dotplot_before = options(dotplot["id"])
        old_dotplot = pixel(dotplot["id"], ONE, TWO)

        page.goto(args.url)
        page.wait_for_function("window.__hictBenchmark")
        check.menu("File", "Join running session")
        page.get_by_text("Attached to session structural.hict.hdf5", exact=True).wait_for()
        page.locator(".open-progress-modal").wait_for(state="hidden")
        layers = page.get_by_role("region", name="Layers", exact=True)
        sidebar = page.locator(".layer-settings")
        row = lambda entry: layers.get_by_role("option").filter(has_text=entry["displayName"])
        colours = sidebar.get_by_role("combobox", name="Colours", exact=True)
        fit = sidebar.get_by_role("button", name="Fit levels", exact=True)

        def centre_on_test_pixels(source):
            page.wait_for_function("""id => window.__hictBenchmark.manager()?.getMap().getLayers().getArray()
                .some(layer => layer.get('layerId') === id && layer.getVisible())""", arg=source["id"])
            page.evaluate("""() => {
                const manager = window.__hictBenchmark.manager();
                const view = manager.viewAndLayersManager;
                view.restoreViewPosition({centerBp: [399000, 399000], resolution: 100 / view.coordinateBaseBp});
                manager.getMap().renderSync();
            }""")
            try:
                page.wait_for_function("""id => {
                    const manager = window.__hictBenchmark.manager(), map = manager.getMap();
                    const current = manager.getView();
                    if (current.getAnimating() ||
                        Math.abs(current.getResolution() * manager.viewAndLayersManager.coordinateBaseBp - 100) > 1e-5) return false;
                    const layer = map.getLayers().getArray().find(layer => layer.get('layerId') === id && layer.getVisible());
                    return layer?.getRenderer().renderedTiles.some(tile => tile.getState() === 2 && tile.getImage()?.width > 0);
                }""", arg=source["id"])
            except PlaywrightTimeoutError as error:
                state = page.evaluate("""id => {
                    const manager = window.__hictBenchmark.manager(), map = manager.getMap(), view = manager.getView();
                    const layer = map.getLayers().getArray().find(layer => layer.get('layerId') === id);
                    return { visible: layer?.getVisible(), center: view.getCenter(), resolution: view.getResolution(),
                        base: manager.viewAndLayersManager.coordinateBaseBp, animating: view.getAnimating(),
                        loadedTiles: layer?.getRenderer().renderedTiles.filter(tile => tile.getState() === 2).length };
                }""", source["id"])
                raise AssertionError(f"No painted {source['kind']} tiles in the detail view: {state}") from error

        def apply_live(action, source=modplot):
            assert page.evaluate(WATCH_TILE_COVERAGE, source["id"]), source
            try:
                with page.expect_response(lambda response: urlsplit(response.url).path == "/set_visualization_options"
                                          and parse_qs(urlsplit(response.url).query).get("source") == [source["id"]]) as response:
                    action()
                assert response.value.ok, response.value.text()
                # The dedicated delayed-request check holds the viewport fixed and
                # requires replacement of every painted tile. This check also
                # changes viewport size, so test the updated layer's paint and
                # compare its exact output pixels below.
                page.wait_for_function("window.__hictTileCoverage.hasReplacement()")
            finally:
                coverage = page.evaluate("window.__hictTileCoverage.finish()")
                with (args.output / "palette-tiles.jsonl").open("a") as log:
                    log.write(json.dumps({"kind": source["kind"], **coverage}) + "\n")

        def check_range_order(source):
            row(source).click()
            lower = sidebar.get_by_label("Lower signal threshold", exact=True)
            upper = sidebar.get_by_label("Upper signal threshold", exact=True)
            rail = sidebar.get_by_role("group", name="Signal thresholds", exact=True)
            histogram = sidebar.get_by_role("group", name="Viewport signal histogram", exact=True)
            knobs = [rail.get_by_role("slider", name=f"{edge} threshold", exact=True)
                     for edge in ("Lower", "Upper")]
            for locator in (lower, upper, rail, histogram, *knobs):
                expect(locator).to_be_visible()
            low, high, slider, chart = (locator.bounding_box()
                                         for locator in (lower, upper, rail, histogram))
            assert max(low["y"] + low["height"], high["y"] + high["height"]) <= slider["y"], (
                low, high, slider,
            )
            for knob in knobs:
                handle = knob.bounding_box()
                assert handle["y"] + handle["height"] <= chart["y"], (handle, chart)
            sidebar.locator(".layer-signal-settings:has(> .signal-range)").screenshot(
                path=str(args.output / f"threshold-order-{source['kind'].lower()}.png"))

        centre_on_test_pixels(primary)
        row(primary).click()
        upper = sidebar.get_by_label("Upper signal threshold", exact=True)
        exact_upper = "159.806896551"
        original_upper = upper.input_value()
        upper.fill(exact_upper)
        apply_live(lambda: upper.press("Enter"), primary)
        upper.blur()
        for width, height in ((1480, 980), (1280, 720)):
            page.set_viewport_size(dict(width=width, height=height))
            title = layers.locator(".hict-layers-head b")
            toggle = page.get_by_role("button", name="Hide side panel", exact=True)
            assert title.bounding_box()["x"] >= toggle.bounding_box()["x"] + toggle.bounding_box()["width"]
            header = sidebar.locator(".hict-layer-settings-head")
            assert header.evaluate("""element => {
                const label = element.querySelector('span:nth-child(2)');
                const range = document.createRange();
                range.selectNodeContents(label);
                return range.getClientRects().length === 1 && element.scrollWidth <= element.clientWidth;
            }""")
            expect(upper).to_have_value("159.8")
            upper.focus()
            expect(upper).to_have_value(exact_upper)
            upper.blur()
            page.screenshot(path=str(args.output / f"layer-settings-{width}x{height}.png"))
        centre_on_test_pixels(primary)
        upper.fill(original_upper)
        apply_live(lambda: upper.press("Enter"), primary)
        upper.blur()
        primary_before = options(primary["id"])
        page.set_viewport_size(dict(width=1440, height=1100))

        for source in (primary, dotplot, modplot):
            check_range_order(source)

        row(dotplot).click()
        expect(colours).to_have_value("Black")
        row(modplot).click()
        expect(colours).to_have_value("Blue–Yellow–Red")
        expect(sidebar.get_by_label("Transparent below Lower")).to_be_checked()
        expect(sidebar.get_by_text("Identity range (%)", exact=True)).to_be_visible()
        expect(sidebar.get_by_label("Normalization", exact=True)).to_have_count(0)
        centre_on_test_pixels(modplot)
        assert page.evaluate("""id => window.__hictBenchmark.manager().getMap().getLayers().getArray()
            .find(layer => layer.get('layerId') === id && layer.getVisible())?.get('projectionKey')""",
                             modplot["id"]), "ModDotPlot should use the primary ruler grid"
        expect(fit).to_be_enabled()
        expect(sidebar.get_by_role("group", name="Visible signal range")).to_be_visible()
        expect(sidebar.get_by_text("Visible area · 4 values", exact=True)).to_be_visible()
        sidebar.get_by_role("group", name="Slider scale").get_by_role("button", name="Log", exact=True).click()
        expect(sidebar.get_by_role("group", name="Slider scale").get_by_role("button", name="Log", exact=True))             .to_have_attribute("aria-pressed", "true")

        verified = {}
        for name, colors in PRESETS.items():
            apply_live(lambda: colours.select_option(name))
            stops = [(index / (len(colors) - 1), rgba(color)) for index, color in enumerate(colors)]
            expected = blend(stops, (91 - 80) / (100 - 80))
            actual = pixel(modplot["id"], ONE, TWO)
            assert all(abs(a - b) <= 1 for a, b in zip(actual, expected)), (name, actual, expected)
            verified[name] = actual

        apply_live(lambda: colours.select_option("Blue–Yellow–Red"))
        colours.select_option("Custom")
        editor = sidebar.get_by_role("group", name="Gradient stops", exact=True)
        apply_live(editor.get_by_role("button", name="Add stop").click)
        apply_live(lambda: editor.get_by_role("slider", name="Stop 2 position").press("ArrowRight"))
        expect(editor.get_by_role("slider")).to_have_count(4)
        custom = options(modplot["id"])["colormap"]
        assert len(custom["stops"]) == 4 and abs(custom["stops"][1]["position"] - .26) < 1e-9, custom
        stops = []
        for stop in custom["stops"]:
            r, g, b, a = map(float, stop["colorRGBAString"][5:-1].split(","))
            stops.append((stop["position"], (int(r), int(g), int(b), math.floor(a * 255 + .5))))
        for signal, point in ((99, (ONE, ONE)), (91, (ONE, TWO)), (96, (TWO, TWO))):
            assert pixel(modplot["id"], *point) == blend(stops, (signal - 80) / 20)
        expect(colours).to_have_value("Custom")
        sidebar.get_by_role("button", name="Manage…", exact=True).click()
        sidebar.get_by_label("Preset name").fill("Four stops")
        sidebar.get_by_role("button", name="Save", exact=True).click()
        apply_live(lambda: colours.select_option("Grey"))
        apply_live(lambda: sidebar.get_by_label("Visualization preset").select_option(label="Four stops"))
        assert options(modplot["id"])["colormap"] == custom

        apply_live(fit.click)
        expect(sidebar.get_by_label("Lower signal threshold")).not_to_have_value("80")
        assert options(modplot["id"])["colormap"]["minSignal"] >= 91
        assert options(primary["id"]) == primary_before
        assert options(dotplot["id"]) == dotplot_before and pixel(dotplot["id"], ONE, TWO) == old_dotplot
        row(dotplot).click()
        expect(sidebar.get_by_label("Visualization preset").locator("option")).to_have_count(1)
        assert not check.errors, check.errors
        (args.output / "layer-colours.json").write_text(json.dumps({
            "palettes": verified, "customStops": custom["stops"],
            "viewportFit": True, "projectedVisibleValues": 4, "layerIsolation": True, "presetScope": True,
        }, indent=2))
        page.locator(".layer-settings").screenshot(path=str(args.output / "layer-colours.png"))
        browser.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", required=True)
    parser.add_argument("--api", required=True)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    run(parser.parse_args())
