#!/usr/bin/env python3
"""Check registered layer outputs, sidebar synchronization, and session persistence."""

import argparse
import io
import json
from time import monotonic
from pathlib import Path
from urllib.parse import parse_qs, urlencode, urlsplit

from PIL import Image
from playwright.sync_api import expect, sync_playwright

from check_layers_after_reverse_browser import ONE, TWO, fixtures
from sequence_browser_harness import BrowserCheck, configure_test_api


WATCH_TILE_COVERAGE = """layerId => {
    const map = window.__hictBenchmark.manager().getMap();
    const mapLayer = () => map.getLayers().getArray().find(layer => layer.get('layerId') === layerId);
    const loaded = () => {
        const layer = mapLayer();
        const tiles = layer?.getVisible() ? layer.getRenderer().renderedTiles : [];
        return new Map(tiles.filter(tile => tile.getState() === 2 && tile.getImage()?.width > 0)
            .map(tile => [tile.tileCoord.join('/'), tile.key]));
    };
    map.renderSync();
    const original = loaded();
    const removed = new Set();
    let frames = 0;
    const sample = () => {
        frames++;
        const current = loaded();
        for (const tile of original.keys()) {
            if (!current.has(tile)) removed.add(tile);
        }
    };
    map.on('postrender', sample);
    const replaced = () => {
        const current = loaded();
        return [...original].filter(([tile, key]) => current.has(tile) && current.get(tile) !== key).length;
    };
    window.__hictTileCoverage = {
        sample,
        hasReplacement: () => replaced() > 0,
        hasReplacements: () => replaced() === original.size,
        finish: () => {
            map.un('postrender', sample);
            return { checkedTiles: original.size, replacedTiles: replaced(), frames, removed: [...removed] };
        },
    };
    return original.size;
}"""


def run(args):
    args.output.mkdir(parents=True, exist_ok=True)
    fixtures(args.data_dir)
    with sync_playwright() as playwright:
        software = getattr(args, "software", False)
        browser = playwright.chromium.launch(args=["--disable-gpu", "--disable-gpu-compositing"] if software else [])
        page = browser.new_page(viewport={"width": 1440, "height": 1100})
        page.add_init_script("window.__HICT_BENCHMARK_ENABLED__=true")
        page.add_init_script("""(() => {
            const urls = new WeakMap();
            const detailTraffic = window.__hictDetailTiles = { pending: new Map(), eventCount: 0 };
            const open = XMLHttpRequest.prototype.open;
            const send = XMLHttpRequest.prototype.send;
            XMLHttpRequest.prototype.open = function(method, url, ...options) {
                urls.set(this, url);
                return open.call(this, method, url, ...options);
            };
            XMLHttpRequest.prototype.send = function(...args) {
                const url = new URL(urls.get(this), location.href);
                if (url.pathname !== '/get_tile') return send.apply(this, args);
                const timing = window.hictThresholdTiming;
                if (timing?.released !== undefined && timing.firstTile === undefined &&
                    url.searchParams.get('source') === timing.id) {
                    timing.firstTile = performance.now();
                }
                detailTraffic.eventCount++;
                const grid = url.searchParams.get('gridBpResolution') ?? url.searchParams.get('bpResolution');
                if (grid !== '100') return send.apply(this, args);
                const finish = () => {
                    detailTraffic.pending.delete(this);
                    detailTraffic.eventCount++;
                };
                detailTraffic.pending.set(this, url.href);
                this.addEventListener('loadend', finish, { once: true });
                try {
                    return send.apply(this, args);
                } catch (error) {
                    this.removeEventListener('loadend', finish);
                    finish();
                    throw error;
                }
            };
        })()""")
        configure_test_api(page, args.api)
        check = BrowserCheck(page, args.output)
        page.set_default_timeout(30000)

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

        requests = []
        tile_urls = []

        def record_live(request):
            url = urlsplit(request.url)
            if url.path == "/get_tile":
                tile_urls.append(request.url)
            if url.path in ("/set_visualization_options", "/get_tile"):
                requests.append((url.path, parse_qs(url.query).get("source", [None])[0], monotonic()))

        page.on("request", record_live)

        def settle_detail_tiles():
            page.locator(".open-progress-modal").wait_for(state="hidden")
            page.wait_for_function("""() => {
                const manager = window.__hictBenchmark.manager();
                if (!manager) return false;
                const map = manager.getMap(), view = map.getView();
                if (view.getAnimating() ||
                    Math.abs(view.getResolution() * manager.viewAndLayersManager.coordinateBaseBp - 100) > 1e-5)
                    return false;
                map.renderSync();
                return true;
            }""", polling=50)
            # Wait for detail requests to finish and for dispatch at all zooms
            # to quiet down. An older overview request can still be in flight.
            deadline = monotonic() + 30
            event_count = None
            quiet_since = monotonic()
            while True:
                traffic = page.evaluate("""() => {
                    const { pending, eventCount } = window.__hictDetailTiles;
                    return { eventCount, pending: [...pending.values()] };
                }""")
                now = monotonic()
                if traffic["pending"] or traffic["eventCount"] != event_count:
                    event_count = traffic["eventCount"]
                    quiet_since = now
                elif now - quiet_since >= 0.25:
                    break
                assert now < deadline, ("Detail tile traffic did not settle", traffic)
                page.wait_for_timeout(50)

        def join():
            page.goto(args.url)
            page.wait_for_function("window.__hictBenchmark")
            check.menu("File", "Join running session")
            page.get_by_text("Attached to session structural.hict.hdf5", exact=True).wait_for()
            page.locator(".open-progress-modal").wait_for(state="hidden")

        join()
        layers = page.get_by_role("region", name="Layers", exact=True)
        row = layers.get_by_role("option").filter(has_text=modplot["displayName"])
        sidebar = page.locator(".layer-settings")
        row.click()
        page.evaluate("""() => {
            const manager = window.__hictBenchmark.manager();
            const view = manager.viewAndLayersManager;
            view.restoreViewPosition({centerBp:[399000,399000], resolution:100/view.coordinateBaseBp});
            manager.getMap().renderSync();
        }""")

        def apply_live(change, source=modplot):
            with page.expect_response(lambda response: urlsplit(response.url).path == "/set_visualization_options"
                                      and parse_qs(urlsplit(response.url).query).get("source") == [source["id"]]) as request:
                change()
            assert request.value.ok, request.value.text()

        expect(sidebar.get_by_text("Changes apply immediately", exact=True)).to_be_visible()
        scale = sidebar.get_by_role("slider", name="Upper threshold")
        scale.scroll_into_view_if_needed()
        settle_detail_tiles()
        page.wait_for_function("""id => {
            const map = window.__hictBenchmark.manager().getMap();
            const layer = map.getLayers().getArray().find(candidate => candidate.get('layerId') === id);
            return layer?.getRenderer().renderedTiles.some(tile => tile.getState() === 2 && tile.getImage()?.width > 0);
        }""", arg=modplot["id"], polling=50)

        def drag(locator, x_offset, y_offset=0, cancel=False):
            settle_detail_tiles()
            bounds = locator.bounding_box()
            x, y = bounds["x"] + bounds["width"] / 2, bounds["y"] + bounds["height"] / 2
            before = sidebar.get_by_role("spinbutton", name="Upper signal threshold", exact=True).input_value()
            requests.clear()
            tile_urls.clear()
            page.mouse.move(x, y)
            page.mouse.down()
            page.mouse.move(x + x_offset, y + y_offset, steps=10)
            page.wait_for_timeout(2000)
            assert requests == [], (requests[:4], tile_urls[:8])
            if locator == scale:
                assert sidebar.get_by_role("spinbutton", name="Upper signal threshold", exact=True).input_value() != before
            if cancel:
                page.keyboard.press("Escape")
                page.mouse.up()
                page.wait_for_timeout(450)
                assert not requests, requests
                expect(sidebar.get_by_role("spinbutton", name="Upper signal threshold", exact=True)).to_have_value(before)
            else:
                # Use one browser clock for pointerup and XHR dispatch. Timing
                # from Playwright also measures runner and transport scheduling.
                page.evaluate("""id => {
                    const timing = window.hictThresholdTiming = {id};
                    document.addEventListener('pointerup', () => { timing.released = performance.now(); },
                                              { capture: true, once: true });
                }""", modplot["id"])
                apply_live(page.mouse.up)
                settle_detail_tiles()
                updates = [source for path, source, _ in requests if path == "/set_visualization_options"]
                tiles = [(source, at) for path, source, at in requests if path == "/get_tile"]
                assert updates == [modplot["id"]], requests
                assert tiles and {source for source, _ in tiles} == {modplot["id"]}, requests
                elapsed_ms = page.evaluate("""() => {
                    const { firstTile, released } = window.hictThresholdTiming;
                    delete window.hictThresholdTiming;
                    return firstTile === undefined ? null : firstTile - released;
                }""")
                assert elapsed_ms is not None, requests
                assert elapsed_ms <= 100, (elapsed_ms, requests)
                print(f"Drag released one update. First tile requested in {elapsed_ms:.1f} ms.", flush=True)
                return elapsed_ms

        # Use a visible data range whose Upper handle can move both ways.
        upper = sidebar.get_by_role("spinbutton", name="Upper signal threshold", exact=True)
        def set_upper():
            upper.fill("95")
            upper.press("Enter")
        apply_live(set_upper)
        settle_detail_tiles()
        workspace_rejections = []
        def record_workspace_conflict(response):
            if urlsplit(response.url).path == "/workspace/state" and response.status == 409:
                workspace_rejections.append(response.request.post_data_json)
        page.on("response", record_workspace_conflict)
        peer = browser.new_page(viewport={"width": 1480, "height": 980})
        peer.add_init_script("window.__HICT_BENCHMARK_ENABLED__=true")
        configure_test_api(peer, args.api)
        peer_check = BrowserCheck(peer, args.output)
        peer.on("response", record_workspace_conflict)
        peer.goto(args.url)
        peer.wait_for_function("window.__hictBenchmark")
        peer_check.menu("File", "Join running session")
        peer_layers = peer.get_by_role("region", name="Layers", exact=True)
        peer_layers.get_by_role("option").filter(has_text=dotplot["displayName"]).click()
        peer.wait_for_timeout(1200)
        peer_layers.get_by_role("option").filter(has_text=modplot["displayName"]).click()
        peer_sidebar = peer.locator(".layer-settings")
        peer_palette = peer_sidebar.get_by_role("combobox", name="Colours", exact=True)
        expect(peer_palette).to_have_value("Blue–Yellow–Red")

        def no_workspace_conflict():
            for current in (page, peer):
                expect(current.locator(".workspace-conflict")).to_have_count(0)
            assert not workspace_rejections, workspace_rejections

        first_tile_ms = drag(scale, -18)
        expect(peer_sidebar.get_by_label("Upper signal threshold", exact=True)).to_have_value(upper.input_value())
        no_workspace_conflict()
        drag(scale, -24, cancel=True)
        requests.clear()
        scale.press("ArrowLeft")
        page.wait_for_timeout(150)
        scale.press("ArrowLeft")
        page.wait_for_timeout(250)
        assert not requests, requests
        page.wait_for_timeout(200)
        assert [source for path, source, _ in requests if path == "/set_visualization_options"] == [modplot["id"]]
        settle_detail_tiles()

        lower = sidebar.get_by_role("spinbutton", name="Lower signal threshold", exact=True)
        requests.clear()
        lower.fill("120")
        lower.press("Enter")
        expect(lower).to_have_attribute("aria-invalid", "true")
        assert not requests, requests
        lower.fill("81")
        apply_live(lambda: lower.press("Enter"))
        expect(lower).not_to_have_attribute("aria-invalid", "true")
        expect(peer_sidebar.get_by_label("Lower signal threshold", exact=True)).to_have_value("81")
        no_workspace_conflict()
        plot = sidebar.locator(".curve-editor")
        x = plot.bounding_box()["width"] / 2
        apply_live(lambda: plot.dblclick(position={"x": x, "y": 30}))
        point = plot.get_by_role("button", name="Histogram curve point 1", exact=True)
        settle_detail_tiles()
        curve_tile_ms = drag(point, 12, -8)

        dotplot_toggle = layers.get_by_role("option").filter(has_text=dotplot["displayName"]).locator(".eye")
        dotplot_toggle.click()
        settle_detail_tiles()
        point_on_page = page.evaluate("""([x,y]) => {
            const m = window.__hictBenchmark.manager(), map = m.getMap();
            const d = m.viewAndLayersManager.getVisibleSourceResolutionDescriptors().primary;
            const h = m.contigDimensionHolder, viewport = map.getViewport().getBoundingClientRect();
            const point = map.getPixelFromCoordinate([
                h.getFractionalPxOfBp(x, d.bpResolution) * d.pixelResolution,
                -h.getFractionalPxOfBp(y, d.bpResolution) * d.pixelResolution]);
            return [Math.floor(point[0] + viewport.x), Math.floor(point[1] + viewport.y)];
        }""", [ONE, TWO])

        def painted_pixel():
            with Image.open(io.BytesIO(page.screenshot())) as frame:
                return frame.convert("RGB").getpixel(tuple(point_on_page))

        previous_pixel = painted_pixel()
        assert previous_pixel == pixel(modplot["id"])[:3], (point_on_page, previous_pixel, pixel(modplot["id"]))
        def change_with_delayed_tiles(source, change, check_pixel=False):
            held = []
            checked = page.evaluate(WATCH_TILE_COVERAGE, source["id"])
            assert checked, f"No visible {source['kind']} tiles to observe"

            def hold_layer_tiles(route):
                requested = parse_qs(urlsplit(route.request.url).query).get("source")
                if requested == [source["id"]]:
                    held.append(route)
                else:
                    route.fallback()

            page.route("**/get_tile?*", hold_layer_tiles)
            try:
                apply_live(change, source)
                deadline = monotonic() + 3
                while not held and monotonic() < deadline:
                    page.wait_for_timeout(20)
                assert held, "The replacement tile requests were not held"
                page.wait_for_timeout(150)
                page.evaluate("window.__hictTileCoverage.sample()")
                if check_pixel:
                    assert painted_pixel() == previous_pixel, "The previous layer disappeared during the update"
            finally:
                page.unroute("**/get_tile?*", hold_layer_tiles)
                for route in held:
                    route.fallback()
            page.wait_for_function("window.__hictTileCoverage.hasReplacements()")
            evidence = page.evaluate("window.__hictTileCoverage.finish()")
            assert evidence["frames"] >= 2 and not evidence["removed"], evidence
            return evidence

        tiles = {"moddotplot": change_with_delayed_tiles(
            modplot, lambda: sidebar.get_by_role("combobox", name="Colours", exact=True).select_option("White–Blue–Red"),
            check_pixel=True)}
        expect(peer_palette).to_have_value("White–Blue–Red", timeout=5000)
        no_workspace_conflict()
        layer_id = modplot["id"]
        histogram_state = """id => {
            const manager = window.__hictBenchmark.manager().viewAndLayersManager;
            const pinia = document.querySelector('#app').__vue_app__.config.globalProperties.$pinia;
            const layer = pinia._s.get('layersStore').layers.find(layer => layer.id === id);
            return { version: layer?.contentVersion, mode: layer?.pipelineMode,
                     max: manager.getLayerVisibleSignalHistogram(id)?.max ?? null };
        }"""
        peer.wait_for_function(f"id => ({histogram_state})(id).max > 0", arg=layer_id)
        before_pipeline = peer.evaluate(histogram_state, layer_id)
        held = []

        def hold_pipeline_tiles(route):
            if parse_qs(urlsplit(route.request.url).query).get("source") == [layer_id]:
                held.append(route)
            else:
                route.fallback()

        peer.route("**/get_tile?*", hold_pipeline_tiles)
        try:
            post("/render_pipeline/set", {"layerOutput": {"id": layer_id, "mode": "CUSTOM",
                "expression": {"type": "binary", "op": "MUL", "left": {"type": "source", "source": "PRIMARY"},
                               "right": {"type": "constant", "value": 2}}}})
            peer.wait_for_function(f"([id, version]) => ({histogram_state})(id).version > version",
                                   arg=[layer_id, before_pipeline["version"]], timeout=10_000)
            fetching = peer.evaluate(histogram_state, layer_id)
            assert fetching["mode"] == "CUSTOM" and fetching["max"] is None, fetching
        finally:
            peer.unroute("**/get_tile?*", hold_pipeline_tiles)
            for route in held:
                route.fallback()
        peer.wait_for_function(f"([id, max]) => ({histogram_state})(id).max === max * 2",
                               arg=[layer_id, before_pipeline["max"]])
        after_pipeline = peer.evaluate(histogram_state, layer_id)
        post("/render_pipeline/set", {"layerOutput": {"id": layer_id, "mode": "STANDARD"}})
        peer.wait_for_function(f"([id, max]) => {{ const state = ({histogram_state})(id);"
                               "return state.mode === 'STANDARD' && state.max === max; }",
                               arg=[layer_id, before_pipeline["max"]], timeout=10_000)
        page.evaluate("window.__hictBenchmark.manager().viewAndLayersManager.refreshRegisteredLayers()")
        settle_detail_tiles()
        (args.output / "pipeline-histogram.json").write_text(json.dumps({
            "before": before_pipeline, "awaitingTiles": fetching, "after": after_pipeline,
        }, indent=2))
        assert not peer_check.errors, peer_check.errors
        peer.close()
        replacement = painted_pixel()
        assert replacement == pixel(modplot["id"])[:3] and replacement != previous_pixel, (replacement, previous_pixel)
        dotplot_toggle.click()
        settle_detail_tiles()
        layers.get_by_role("option").filter(has_text=primary["displayName"]).click()
        tiles["hic"] = change_with_delayed_tiles(primary,
            lambda: sidebar.get_by_role("combobox", name="Colours", exact=True).select_option("Grey"))
        (args.output / "tile-coverage.json").write_text(json.dumps(tiles, indent=2))
        row.click()
        assert sidebar.get_by_role("button", name="Apply", exact=True).count() == 0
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
        apply_live(editor.get_by_role("button", name="Add stop").click)
        apply_live(lambda: editor.get_by_role("slider", name="Stop 2 position").press("ArrowRight"))
        dialog.get_by_role("button", name="Close", exact=True).click()
        expect(sidebar.get_by_role("combobox", name="Colours", exact=True)).to_have_value("Custom")
        expect(sidebar.get_by_role("group", name="Gradient stops").get_by_role("slider")).to_have_count(4)
        standard_pixel = pixel(modplot["id"])

        check.menu("View", "Rendering pipeline…")
        dialog.get_by_role("button", name="Layer output for " + primary["displayName"], exact=True).click()
        dialog.get_by_role("button", name="Displayed signal", exact=True).click()
        transform = controls.get_by_role("group", name="Displayed signal", exact=True)
        apply_live(transform.get_by_role("button", name="Log2", exact=True).click, primary)
        dialog.get_by_role("button", name="Close", exact=True).click()
        expect(sidebar.get_by_role("group", name="Displayed signal", exact=True).get_by_role(
            "button", name="Log2", exact=True)).to_have_attribute("aria-pressed", "true")
        values = sidebar.get_by_role("combobox", name="Matrix values", exact=True)
        apply_live(lambda: values.select_option("EXPECTED"), primary)
        assert post("/get_visualization_options?" + urlencode({"source": primary["id"]}))["signalDisplayMode"] == "EXPECTED"
        apply_live(lambda: values.select_option("OBSERVED"), primary)
        check.menu("View", "Restrict resolutions…")
        restrictions = page.get_by_role("dialog", name="Restrict resolutions", exact=True)
        level = restrictions.get_by_role("switch").first
        initially = level.is_checked()
        enabled = lambda: page.evaluate("window.__hictBenchmark.manager().getLayersManager().getEnabledBpResolutions()")
        before = enabled()
        level.click()
        notice = restrictions.locator(".deferred-visualization")
        expect(notice).to_contain_text("This takes a while to compute. Click Apply to start.")
        assert enabled() == before
        notice.get_by_role("button", name="Revert", exact=True).click()
        assert level.is_checked() == initially
        level.click()
        notice.get_by_role("button", name="Apply", exact=True).click()
        assert enabled() != before
        level.click()
        notice.get_by_role("button", name="Apply", exact=True).click()
        assert enabled() == before
        restrictions.get_by_role("button", name="Done", exact=True).click()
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
        expect(sidebar.get_by_role("button", name="Apply", exact=True)).to_have_count(0)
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
            "releaseToFirstTileMs": {"threshold": first_tile_ms, "curve": curve_tile_ms},
            "outputs": len(sources), "twoWaySync": True, "secondTabSync": True, "deferredRevertAndApply": True, "keptPreviousTiles": True, "customPixel": [0, 255, 0, 255],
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
