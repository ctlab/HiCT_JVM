#!/usr/bin/env python3
"""Verify layer settings, pointer ordering, and hovered tile telemetry."""

import argparse
import json
import re
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from playwright.sync_api import expect, sync_playwright

from check_layers_after_reverse_browser import fixtures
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
        tile_levels = {}

        def record_tile_level(response):
            if urlsplit(response.url).path != "/get_tile":
                return
            headers = response.headers
            source_id = headers.get("x-hict-source-id")
            native_bp = headers.get("x-hict-tile-native-bp")
            if source_id and native_bp and response.ok:
                tile_levels.setdefault(source_id, set()).add(native_bp)

        page.on("response", record_tile_level)

        def post(path, data=None):
            response = page.request.post(args.api + path, data=data or {})
            assert response.ok, (response.status, response.text())
            return response.json()

        post("/open", {"filename": "structural.hict.hdf5"})
        post("/load_agp", {"agpFilename": "reversal.agp"})
        post("/link_fasta", {"fastaFilename": "reversal.fa"})
        post("/secondary/open", {"filename": "reversal-moddotplot.hict.hdf5"})
        post("/sequence/overlays/open", {"filename": "reversal-dotplot.hict.hdf5"})
        sources = post("/sources/list")["sources"]
        for source in sources:
            name = source["displayName"]
            if source["kind"] == "DOTPLOT":
                name = "Dotplot · mm2-plus AVX-512 default · detailed layer"
            post("/sources/update", {"id": source["id"], "displayName": name, "half": "FULL"})
            source["displayName"] = name
        names = {source["id"]: source["displayName"] for source in sources}

        page.goto(args.url)
        page.wait_for_function("window.__hictBenchmark")
        check.menu("File", "Join running session")
        check.settle()
        layers = page.get_by_role("region", name="Layers", exact=True)
        rows = layers.get_by_role("option")
        expect(rows).to_have_count(3)

        def order():
            return rows.evaluate_all("rows=>rows.map(row=>row.dataset.layerId)")

        before = order()
        selected = layers.locator("[aria-selected=true]")
        selected_id = selected.get_attribute("data-layer-id")
        listbox = layers.get_by_role("listbox", name="Layer stack, top layer first")
        index = before.index(selected_id)
        neighbor_index = index + 1 if index + 1 < len(before) else index - 1
        next_key, previous_key = ("ArrowDown", "ArrowUp") if neighbor_index > index else ("ArrowUp", "ArrowDown")
        listbox.press(next_key)
        expect(selected).to_have_attribute("data-layer-id", before[neighbor_index])
        expect(listbox).to_have_attribute("aria-activedescendant", f"hict-layer-option-{before[neighbor_index]}")
        listbox.press(previous_key)
        expect(selected).to_have_attribute("data-layer-id", selected_id)
        expect(listbox).to_have_attribute("aria-activedescendant", f"hict-layer-option-{selected_id}")
        full = page.get_by_role("group", name="Shown", exact=True).get_by_role("button", name="Full", exact=True)
        expect(full).to_have_attribute("aria-pressed", "true")
        contrast = full.evaluate("""button => {
            const style = getComputedStyle(button);
            function luminance(color) {
                const [r, g, b] = color.match(/\\d+(?:\\.\\d+)?/g).map(value => {
                    const rgb = Number(value) / 255;
                    return rgb <= 0.04045 ? rgb / 12.92 : ((rgb + 0.055) / 1.055) ** 2.4;
                });
                return 0.2126 * r + 0.7152 * g + 0.0722 * b;
            }
            const values = [luminance(style.color), luminance(style.backgroundColor)].sort((a, b) => b - a);
            return (values[0] + 0.05) / (values[1] + 0.05);
        }""")
        assert contrast >= 4.5, contrast
        other_id = next(layer_id for layer_id in before if layer_id != selected_id)
        layers.get_by_role("button", name=f"Settings for {names[other_id]}", exact=True).click()
        dialog = page.get_by_role("dialog", name="Layer properties", exact=True)
        expect(dialog.get_by_label("Name", exact=True)).to_have_value(names[other_id])
        expect(selected).to_have_attribute("data-layer-id", selected_id)
        dialog.screenshot(path=str(args.output / "layer-properties.png"))
        dialog.get_by_role("button", name="Close dialog", exact=True).click()

        def drag(src, target, cancel=False):
            a = rows.nth(src).locator(".nm").bounding_box()
            b = rows.nth(target).bounding_box()
            assert a and b, (a, b)
            start = (a["x"] + 10, a["y"] + a["height"] / 2)
            page.mouse.move(*start)
            page.mouse.down()
            page.mouse.move(start[0] + 2, start[1])
            expect(page.locator(".drag-preview")).to_have_count(0)
            page.mouse.move(start[0], b["y"] + 7, steps=12)
            expect(page.locator(".drag-preview")).to_have_css("opacity", "0.65")
            expect(rows.nth(target)).to_have_class(re.compile("drop-before"))
            if cancel:
                page.keyboard.press("Escape")
                expect(page.locator(".drag-preview")).to_have_count(0)
            page.mouse.up()
            expect(page.locator(".drag-preview")).to_have_count(0)

        drag(2, 0, cancel=True)
        assert order() == before
        drag(2, 0)
        after = [before[2], *before[:2]]
        assert order() == after, order()
        zorder = page.evaluate("""() => window.__hictBenchmark.manager().getMap().getLayers().getArray()
            .filter(layer=>layer.get('layerId')).sort((a,b)=>b.getZIndex()-a.getZIndex())
            .map(layer=>layer.get('layerId'))""")
        assert zorder == after, zorder
        with page.expect_download() as download:
            check.menu("File", "Save session…")
        session = args.output / "layer-row-session.hict.json"
        download.value.save_as(session)
        saved = json.loads(session.read_text())
        assert [row["id"] for row in saved["client"]["workspace"]["layerLayout"]["layers"]] == after
        check.menu("File", "Close map")
        page.get_by_role("heading", name="No contact map open").wait_for()
        with page.expect_file_chooser() as chooser:
            check.menu("File", "Open session…")
        chooser.value.set_files(session)
        page.get_by_text("Session restored. Undo history starts from the restored assembly.").wait_for()
        expect(rows).to_have_count(3)
        assert order() == after, order()

        page.evaluate("""() => {
            const manager = window.__hictBenchmark.manager();
            const layers = manager.viewAndLayersManager;
            layers.restoreViewPosition({centerBp:[399000,399000],resolution:100/layers.coordinateBaseBp});
            manager.getMap().renderSync();
        }""")

        def configure_resolutions(on, info_visible=True, initial=False):
            check.menu("View", "Info settings…")
            settings = page.get_by_role("dialog", name="Info settings")
            settings.get_by_label("Show Info overlay", exact=True).set_checked(info_visible)
            advanced = settings.locator("details[data-advanced-id=info-settings]")
            if advanced.get_attribute("open") is None:
                advanced.locator("summary").click()
            switch = settings.get_by_label("Layer resolutions", exact=True)
            if initial:
                expect(switch).to_be_checked()
            switch.set_checked(on)
            settings.get_by_role("button", name="Done", exact=True).click()

        def point_at_map():
            coords = page.evaluate("""() => {
                const m=window.__hictBenchmark.manager();
                const map=m.getMap();
                const v=map.getView(), p=map.getPixelFromCoordinate(v.getCenter());
                const bounds=map.getViewport().getBoundingClientRect();
                return [bounds.x+p[0], bounds.y+p[1]];
            }""")
            page.mouse.move(coords[0] + 1, coords[1] + 1)
            page.mouse.move(*coords)
            return coords

        configure_resolutions(True, initial=True)
        coords = point_at_map()
        info = page.locator("#hic-contact-map .hict-map-info")
        resolutions = info.locator(".hict-layer-resolution")
        expect(resolutions).to_have_count(3)
        for index, layer_id in enumerate(after):
            row = resolutions.nth(index)
            expect(row).to_have_attribute("data-layer-id", layer_id)
            name = row.locator(".layer-resolution-name")
            expect(name).to_have_attribute("title", names[layer_id])
            if len(names[layer_id]) > 24:
                expect(name).to_have_text(names[layer_id][:23] + "…")
            expect(row.locator(".layer-resolution-size")).to_have_text(re.compile(r"^\d+(\.\d+)? (?:bp|kb|Mb)$"))
            expect(row.locator(".layer-resolution-path")).to_have_text(re.compile(r"native|projected|shown at|base-pair"))
            expect(row.locator(".layer-resolution-time")).to_have_text(re.compile(r"^\d+ ms$"))
            expect(layers.locator(f'[data-layer-id="{layer_id}"] [data-layer-resolution]')).to_contain_text(
                re.compile(r"\d+\s+(?:bp|kb|Mb) ·"))
        info.get_by_role("button", name="More…", exact=True).click()
        client = page.context.new_cdp_session(page)
        for width, height, dpr in ((1280, 720, 1), (1536, 864, 1.5), (1920, 1080, 1)):
            page.set_viewport_size({"width": width, "height": height})
            client.send("Emulation.setDeviceMetricsOverride", {
                "width": width, "height": height, "deviceScaleFactor": dpr, "mobile": False,
            })
            assert page.evaluate("devicePixelRatio") == dpr
            for show_info in (True, False):
                configure_resolutions(True, info_visible=show_info)
                coords = point_at_map()
                page.wait_for_function("""showInfo => {
                    const map = document.getElementById('hic-contact-map');
                    const panels = map?.querySelectorAll('.hict-map-info');
                    if (panels?.length !== 1) return false;
                    const popup = panels[0];
                    if (popup.hidden || popup.classList.contains('hict-legend') === showInfo) return false;
                    const rect = popup.getBoundingClientRect();
                    const contains = (outer, inner) => inner.left >= outer.left - 1 && inner.right <= outer.right + 1
                        && inner.top >= outer.top - 1 && inner.bottom <= outer.bottom + 1;
                    const rows = [...popup.querySelectorAll('.hict-layer-resolution')];
                    const section = popup.querySelector('.hict-info-position-section');
                    const visible = section.getClientRects().length > 0;
                    return visible === showInfo && contains(map.getBoundingClientRect(), rect)
                        && rows.length === 3 && rows.every(row => row.dataset.nativeBp
                            && contains(rect, row.getBoundingClientRect())
                            && [...row.querySelectorAll('.layer-resolution-details > span')].every(part =>
                                part.getClientRects().length > 0
                                    && [...part.getClientRects()].every(box => contains(rect, box))
                                    && part.scrollWidth <= part.clientWidth + 1));
                }""", arg=show_info)
                current_levels = page.evaluate("""() => {
                    const manager = window.__hictBenchmark.manager();
                    const center = manager.getMap().getView().getCenter();
                    return Object.fromEntries(manager.viewAndLayersManager.inspectLayersAt(center).map(item =>
                        [item.layer.id, String(item.sample?.metadata?.nativeBp ?? item.nativeBp)]));
                }""")
                for index, layer_id in enumerate(after):
                    native_bp = resolutions.nth(index).get_attribute("data-native-bp")
                    assert native_bp == current_levels[layer_id], (layer_id, native_bp, current_levels)
                    assert native_bp in tile_levels.get(layer_id, ()), (layer_id, native_bp, tile_levels)
                mode = "info" if show_info else "legend"
                page.screenshot(path=str(args.output / f"layers-{width}x{height}-dpr{dpr}-{mode}.png"))
        configure_resolutions(True)
        coords = point_at_map()
        info.screenshot(path=str(args.output / "layer-resolutions.png"))
        requests = []
        def record_layer_request(request):
            url = urlsplit(request.url)
            # The overview map uses the PRIMARY alias and its own queue.
            if url.path == "/get_tile" and parse_qs(url.query).get("source", [""])[0] in names:
                requests.append(request.url)

        page.on("request", record_layer_request)
        page.wait_for_function("""() => {
            const queue = window.__hictBenchmark.manager().getMap().tileQueue_;
            return queue.getCount() === 0 && queue.getTilesLoading() === 0;
        }""")
        before_hover = len(requests)
        for dx in (-3, 1, 2, 3, 4):
            page.mouse.move(coords[0] + dx, coords[1])
        expect(resolutions).to_have_count(3)
        hover_requests = requests[before_hover:]
        assert not hover_requests, hover_requests
        shown = resolutions.all_text_contents()
        configure_resolutions(False)
        point_at_map()
        expect(resolutions).to_have_count(3)
        expect(info.locator(".layer-resolution-size")).to_have_count(0)
        assert not check.errors, check.errors
        page.goto(args.url.rstrip("/") + "/?dev=1")
        page.wait_for_function("window.__hictBenchmark")
        check.menu("File", "Join running session")
        check.menu("View", "Info settings…")
        settings = page.get_by_role("dialog", name="Info settings")
        advanced = settings.locator("details[data-advanced-id=info-settings]")
        if advanced.get_attribute("open") is None:
            advanced.locator("summary").click()
        expect(settings.get_by_label("Layer resolutions", exact=True)).to_be_checked()
        expect(settings.get_by_label("Layer resolutions", exact=True)).to_be_disabled()
        (args.output / "layer-rows.json").write_text(json.dumps({
            "gearPreservesSelection": True, "escapeKeepsOrder": before, "reordered": after,
            "savedAndRestored": True, "layerResolutions": shown, "hoverTileRequests": len(hover_requests),
        }, indent=2))
        browser.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", required=True)
    parser.add_argument("--api", required=True)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    run(parser.parse_args())
