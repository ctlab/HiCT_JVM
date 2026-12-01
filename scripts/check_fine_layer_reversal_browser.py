#!/usr/bin/env python3
"""Measure tile and browser latency as fine overlay levels cross a scaffold edit."""

import argparse
from collections import defaultdict
import io
import json
import math
from pathlib import Path
import time
from urllib.parse import parse_qs, urlencode, urlsplit

from PIL import Image
from playwright.sync_api import expect, sync_playwright

from sequence_browser_harness import BrowserCheck, configure_test_api


FINE_LEVELS = (15, 60, 240, 960)
ZOOM_LEVELS = (2000, 1000, 960, 480, 240, 77.9415067, 60, 29, 15, 2, 1 / 24, 15, 1000)
PROBE_JAVASCRIPT = """() => {
    const data = {longTasks: [], frames: []};
    const tasks = new PerformanceObserver(list => {
        for (const item of list.getEntries()) data.longTasks.push(item.duration);
    });
    tasks.observe({entryTypes: ['longtask']});
    let previous = performance.now(), frame;
    const tick = now => {
        data.frames.push(now - previous);
        previous = now;
        frame = requestAnimationFrame(tick);
    };
    frame = requestAnimationFrame(tick);
    window.finishFineLayerProbe = () => {
        cancelAnimationFrame(frame);
        for (const item of tasks.takeRecords()) data.longTasks.push(item.duration);
        tasks.disconnect();
        return data;
    };
}"""


def percentile(values, quantile=.95):
    values = sorted(values)
    return values[math.ceil(len(values) * quantile) - 1]


def summarize_timings(groups):
    summary = []
    for (phase, zoom, kind), group in sorted(groups.items()):
        summary.append(dict(phase=phase, zoom=zoom, kind=kind, count=len(group),
                            serverP95Ms=percentile(float(tile["headers"]["x-hict-tile-ms"]) for tile in group),
                            wallP95Ms=percentile(tile["elapsedMs"] for tile in group),
                            readCellsP95=percentile(int(tile["headers"]["x-hict-tile-read-cells"]) for tile in group),
                            nativeBp=sorted({int(tile["headers"]["x-hict-tile-native-bp"]) for tile in group}),
                            paths=sorted({tile["headers"]["x-hict-tile-path"] for tile in group})))
    return summary


def assert_timing_limits(summary, browser_timings):
    groups = {(row["phase"], row["zoom"], row["kind"]): row for row in summary}
    assert groups, "No browser tile telemetry collected"
    for (phase, zoom, kind), row in groups.items():
        if phase != "after":
            continue
        previous = groups.get(("before", zoom, kind))
        assert previous, (zoom, kind)
        assert row["serverP95Ms"] <= min(300, 1.5 * previous["serverP95Ms"]), (previous, row)
    assert all(max(report["longTasks"], default=0) <= 200 for report in browser_timings), browser_timings


def run(url, api, evidence, snapshot, start, border, check_limits=False, synthetic=False,
        capture_diagnostics=False):
    evidence.mkdir(parents=True, exist_ok=True)
    tiles, zooms, browser_timings = [], [], {}
    starts = {}
    sparse_tile_requests = {}
    phase, zoom = "attach", None
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        page = browser.new_page(viewport={"width": 1400, "height": 900})
        page.set_default_timeout(45_000)
        configure_test_api(page, api)
        page.add_init_script("window.__HICT_BENCHMARK_ENABLED__=true")
        check = BrowserCheck(page, evidence)

        def post(route, body=None):
            response = page.request.post(api + route, data=body or {}, timeout=120_000)
            assert response.ok, (route, response.status, response.text())
            return response.json()

        def begin_request(request):
            if urlsplit(request.url).path == "/get_tile":
                starts[request] = phase, zoom, time.monotonic()

        def append_tile(edit, scale, begun, params, response, failure=None, probe=False):
            headers = response.headers if response else {}
            tiles.append(dict(phase=edit, zoom=scale, params=params, elapsedMs=(time.monotonic()-begun)*1000,
                              failure=failure, status=response.status if response else None, probe=probe,
                              headers={key: value for key, value in headers.items()
                                       if key.startswith("x-hict-") and key != "x-hict-tile-statistics"}))

        def finish_request(request):
            if request not in starts:
                return
            edit, scale, begun = starts.pop(request)
            params = {key: values[0] for key, values in parse_qs(urlsplit(request.url).query).items()}
            append_tile(edit, scale, begun, params, request.response(), request.failure)

        page.on("request", begin_request)
        page.on("requestfinished", finish_request)
        page.on("requestfailed", finish_request)
        post("/session/restore", snapshot)
        sources = {source["id"]: source for source in post("/sources/list")["sources"]
                   if source["kind"] in {"DOTPLOT", "MODDOTPLOT", "HIC"}}
        by_kind = {source["kind"]: source["id"] for source in sources.values()}
        assert set(by_kind) == {"DOTPLOT", "MODDOTPLOT", "HIC"}, by_kind
        dotplot = sources[by_kind["DOTPLOT"]]
        observed = tuple(sorted(dotplot["compatibility"]["secondaryResolutions"]))
        assert observed[:4] == FINE_LEVELS, observed
        for source in sources.values():
            post("/sources/update", {"id": source["id"], "half": "FULL"})

        def settle():
            page.wait_for_function("""() => {
                const manager = window.__hictBenchmark.manager();
                if (!manager) return false;
                const map = manager.getMap(), queue = map.tileQueue_;
                return !map.getView().getAnimating() && !queue.getCount() && !queue.getTilesLoading()
                    && map.renderComplete_;
            }""")

        def navigate(scale, x, y):
            return page.evaluate("""([scale, x, y]) => {
                const manager = window.__hictBenchmark.manager();
                const layers = manager.viewAndLayersManager;
                layers.restoreViewPosition({centerBp:[x+.5,y+.5], resolution:scale / layers.coordinateBaseBp});
                manager.getMap().renderSync();
                const view = layers.captureViewPosition();
                const renderedLayers = manager.getMap().getLayers().getArray()
                    .filter(layer => layer.getVisible() && layer.get('layerId'))
                    .map(layer => ({id:layer.get('layerId'),
                                   nativeBp:layer.get('bpResolution'), projection:layer.get('projectionKey')}));
                return {displayGrid:view.displayGrid, bpResolution:view.bpResolution,
                        centerBp:view.centerBp, renderedLayers};
            }""", [scale, x, y])

        # This action exercises edit reconciliation and scheduling in the same
        # browser instance that owns the layer stack.
        def reverse_scaffold():
            page.evaluate("""([start, end]) => window.__hictBenchmark.manager()
                .viewAndLayersManager.selectEntityRangeByBp(start, end)""", [start, border])
            with page.expect_response("**/reverse_selection_range") as response:
                page.get_by_role("button", name="Reverse Selection", exact=True).click()
            assert response.value.ok, response.value.text()
            submitted = response.value.request.post_data_json
            assert (submitted["startBP"], submitted["endBP"]) == (start, border), submitted
            settle()

        profile = page.context.new_cdp_session(page)
        profile.send("Profiler.enable")
        profile.send("Profiler.setSamplingInterval", {"interval": 2000})

        def sample_sparse_zoom():
            # A coarse layer can request only one new tile while the finer
            # dotplot zooms. Sample those same tiles on both sides of the edit
            # so a single request cannot stand in for the 95th percentile.
            if phase == "before":
                for (edit, label, kind), samples in group_timings().items():
                    if edit == phase and label == zoom and len(samples) < 32:
                        sparse_tile_requests[label, kind] = sorted(
                            (tile["params"] for tile in samples), key=urlencode)
            for (label, kind), requests in sparse_tile_requests.items():
                if label != zoom:
                    continue
                for index in range(32):
                    params = {**requests[index % len(requests)], "qaSample": f"{phase}-{kind}-{label}-{index}"}
                    began = time.monotonic()
                    response = page.request.get(api + "/get_tile?" + urlencode(params))
                    assert response.ok and response.headers.get("x-hict-cancelled") != "true", params
                    append_tile(phase, label, began, params, response, probe=True)
                    response.dispose()

        def measure_navigation():
            nonlocal zoom
            page.evaluate(PROBE_JAVASCRIPT)
            profile.send("Profiler.start")
            try:
                for index, scale in enumerate(ZOOM_LEVELS):
                    zoom = f"{index}-{scale:.5g}"
                    began = time.monotonic()
                    # Both landmarks are visited at letter scale. The other
                    # grids pan across the same border at the same zoom.
                    offsets = (-32_000, 0, 32_000) if scale < 1 else (-3_500, 11_500)
                    for offset in offsets:
                        view = navigate(scale, border + offset, border + offset)
                        settle()
                    if synthetic:
                        # Sample more distinct tiles near the same scaffold border,
                        # especially when the previous zoom reused the native grid.
                        span = max(1, round(scale * page.viewport_size["width"]))
                        for offset in (-4 * span, -2 * span, 2 * span, 4 * span):
                            navigate(scale, border + offset, border + offset)
                            settle()
                        view = navigate(scale, border + offsets[-1], border + offsets[-1])
                        settle()
                        sample_sparse_zoom()
                    zooms.append(dict(phase=phase, zoom=zoom, targetBpPerPixel=scale,
                                      browserMs=(time.monotonic() - began) * 1000, **view))
                    if scale < 1:
                        assert view["displayGrid"] == "SEQUENCE_BP", view
                    if index in (1, 5, 10, len(ZOOM_LEVELS) - 1):
                        page.locator("#hic-contact-map").screenshot(path=str(evidence / f"{phase}-{index}.png"))
            finally:
                browser_timings[phase] = page.evaluate("window.finishFineLayerProbe()")
                cpu = profile.send("Profiler.stop")["profile"]
                (evidence / f"{phase}.cpuprofile").write_text(json.dumps(cpu))

        def measure_pixels(stage):
            # Read the exact same reference loci and cross-border cells on
            # each side of the edit, at a common level and at letter scale.
            points = {"left": border - 32_000, "right": border + 32_000, "moved": start + 31_999}
            coordinates = (("left", "left"), ("right", "right"),
                           ("left", "right"), ("right", "left"),
                           ("moved", "moved"), ("moved", "right"), ("right", "moved"))
            output = {}
            for kind in ("DOTPLOT", "MODDOTPLOT"):
                result = {}
                for label, level in (("common", 1000), ("letters", 15 if kind == "DOTPLOT" else 1000)):
                    result[label] = {}
                    for x, y in coordinates:
                        px, py = points[x], points[y]
                        query = dict(source=by_kind[kind], bpResolution=level, half="full",
                                     format="PNG_BY_PIXELS", rows=1, cols=1)
                        if label == "letters":
                            query.update(row=py, col=px, sequenceScale="true")
                        else:
                            col, row = page.evaluate("""([x,y,bp]) => {
                                const m = window.__hictBenchmark.manager();
                                return [x,y].map(value =>
                                    Math.floor(m.contigDimensionHolder.getFractionalPxOfBp(value, bp)));
                            }""", [px, py, level])
                            query.update(row=row, col=col, gridBpResolution=level)
                        response = page.request.get(api + "/get_tile?" + urlencode(query))
                        assert response.ok, response.text()
                        with Image.open(io.BytesIO(response.body())) as image:
                            result[label][f"{x}-{y}"] = list(image.convert("RGBA").getpixel((0, 0)))
                output[kind] = result
            (evidence / f"{stage}-pixels.json").write_text(json.dumps(output, indent=2))
            return output

        def group_timings():
            groups = defaultdict(list)
            for tile in tiles:
                headers = tile["headers"]
                if tile["zoom"] is None or tile["status"] != 200 or headers.get("x-hict-cancelled") == "true":
                    continue
                kind = sources.get(tile["params"].get("source", ""), {}).get("kind")
                if kind:
                    groups[(tile["phase"], tile["zoom"], kind)].append(tile)
            return groups

        def verify_diagnostics():
            with page.expect_download(timeout=45_000) as saved:
                check.menu("Help", "Save diagnostics…")
                expect(page.get_by_text("Recording diagnostics for 30 seconds.", exact=False)).to_be_visible()
                for scale in (480, 77.9415067, 15, 1 / 24):
                    navigate(scale, border, border)
                    settle()
            destination = evidence / "map-diagnostics.json"
            saved.value.save_as(destination)
            captured = json.loads(destination.read_text())
            assert captured["durationMs"] >= 30_000
            assert captured["version"]["app"] and captured["version"]["webUi"]
            assert captured["longTasksSupported"] and captured["frames"], captured.keys()
            assert set(FINE_LEVELS).issubset(next(layer["nativeBp"] for layer in captured["layers"]
                                                 if layer["kind"] == "DOTPLOT"))
            assert any(tile["layerId"] == by_kind["DOTPLOT"] and "serverMs" in tile
                       for tile in captured["tiles"]), captured.keys()

        try:
            page.goto(url)
            page.wait_for_function("window.__hictBenchmark")
            check.menu("File", "Join running session")
            settle()
            page.get_by_role("region", name="Layers", exact=True).locator(
                f'[role="option"][data-layer-id="{by_kind["DOTPLOT"]}"]').click()
            expect(page.locator(".dotplot-region-outlines [data-region='2']")).to_be_visible()
            for phase in ("before", "after"):
                zoom = None
                if phase == "after":
                    page.evaluate(PROBE_JAVASCRIPT)
                    started = time.monotonic()
                    try:
                        reverse_scaffold()
                    finally:
                        edit = page.evaluate("window.finishFineLayerProbe()")
                        edit["wallMs"] = (time.monotonic() - started) * 1000
                        (evidence / "reversal-timing.json").write_text(json.dumps(edit, indent=2))
                measure_navigation()
                values = measure_pixels(phase)
                if phase == "before":
                    baseline_pixels = values
                elif synthetic:
                    for kind in ("DOTPLOT", "MODDOTPLOT"):
                        for grid in ("common", "letters"):
                            original, reversed_ = baseline_pixels[kind][grid], values[kind][grid]
                            assert original["left-left"][3] and original["right-right"][3], (kind, grid, original)
                            assert original["left-right"][3] and original["right-left"][3], (kind, grid, original)
                            assert not reversed_["left-left"][3] and reversed_["moved-moved"][3], (kind, grid, reversed_)
                            assert reversed_["right-right"] == original["right-right"], (kind, grid, reversed_)
                            assert reversed_["moved-moved"] == original["left-left"], (kind, grid, reversed_)
                            assert reversed_["moved-right"] == original["left-right"], (kind, grid, reversed_)
                            assert reversed_["right-moved"] == original["right-left"], (kind, grid, reversed_)
            zoom = None
            with page.expect_response("**/assembly/history/restore") as response:
                page.get_by_role("button", name="Undo", exact=True).click()
            assert response.value.ok, response.value.text()
            settle()
            undone = measure_pixels("undo")
            assert undone == json.loads((evidence / "before-pixels.json").read_text())
            if capture_diagnostics:
                verify_diagnostics()
            assert not check.errors, check.errors
        finally:
            (evidence / "tile-requests.json").write_text(json.dumps(tiles, indent=2))
            (evidence / "navigation.json").write_text(json.dumps(zooms, indent=2))
            (evidence / "browser-timings.json").write_text(json.dumps(browser_timings, indent=2))
            groups = group_timings()
            summary = summarize_timings(groups)
            (evidence / "tile-summary.json").write_text(json.dumps(summary, indent=2))
            page.remove_listener("request", begin_request)
            page.remove_listener("requestfinished", finish_request)
            page.remove_listener("requestfailed", finish_request)
            browser.close()
        if check_limits:
            assert_timing_limits(summary, list(browser_timings.values()))
        return groups, browser_timings


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", required=True)
    parser.add_argument("--api", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--snapshot", type=Path, required=True)
    parser.add_argument("--start", type=int, required=True)
    parser.add_argument("--border", type=int, required=True)
    parser.add_argument("--check-limits", action="store_true")
    args = parser.parse_args()
    run(args.url, args.api, args.output, json.loads(args.snapshot.read_text()),
        args.start, args.border, args.check_limits)
