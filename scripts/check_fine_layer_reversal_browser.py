#!/usr/bin/env python3
"""Measure tile and browser latency as fine overlay levels cross a scaffold edit."""

import argparse
from collections import Counter, defaultdict
import io
import json
import math
from pathlib import Path
import time
from urllib.parse import parse_qs, urlencode, urlsplit

from PIL import Image
from playwright.sync_api import TimeoutError as PlaywrightTimeoutError
from playwright.sync_api import expect, sync_playwright

from sequence_browser_harness import BrowserCheck, configure_test_api


FINE_LEVELS = (15, 60, 240, 960)
ZOOM_LEVELS = (2000, 1000, 960, 480, 240, 77.9415067, 60, 29, 15, 2, 1 / 24, 15, 1000)
MIN_BROWSER_TILE_SAMPLES = 60
SPARSE_ZOOM_PROBES = 96
CLIENT_PROFILES = {
    "normal": (1, 1, 1536, 864),
    "software-compositing": (4, 1.5, 1536, 864),
    "stress": (6, 1.25, 1280, 720),
    "gpu-raster": (1, 1, 1536, 864),
}
CLIENT_SCENARIOS = {
    "A": ("HIC",),
    "B": ("HIC", "MODDOTPLOT"),
    "C": ("HIC", "MODDOTPLOT", "DOTPLOT"),
}
CLIENT_PAN = (
    (1000, -3500), (1000, 11500), (480, -6000), (240, 9000),
    (60, -12000), (29, 7000), (15, -6500), (2, 3000),
    (1 / 24, -32000), (1 / 24, 0), (1 / 24, 32000),
    (15, 900), (60, -3000), (240, 6000), (1000, -3500),
)
PROBE_JAVASCRIPT = """() => {
    const data = {startedAtMs: performance.now(), longTasks: [], longTaskStartsMs: [], frames: []};
    const record = entries => {
        for (const item of entries) {
            data.longTasks.push(item.duration);
            data.longTaskStartsMs.push(item.startTime);
        }
    };
    const tasks = new PerformanceObserver(list => record(list.getEntries()));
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
        record(tasks.takeRecords());
        tasks.disconnect();
        return data;
    };
}"""

PAN_REQUEST_PROBE = """() => {
    const map = window.__hictBenchmark.manager().getMap();
    const queue = map.tileQueue_;
    const enqueue = queue.enqueue;
    const open = XMLHttpRequest.prototype.open;
    const send = XMLHttpRequest.prototype.send;
    const urls = new WeakMap();
    const origins = new Map();
    const requests = [];
    const queuedRequests = [];
    const monitor = window.__hictPanRequests = {
        step: null, requests,
        finish() {
            queue.enqueue = enqueue;
            XMLHttpRequest.prototype.open = open;
            XMLHttpRequest.prototype.send = send;
            delete window.__hictPanRequests;
            return {requests, undispatched: queuedRequests.filter(request => !request.sent)};
        },
    };
    queue.enqueue = function(entry) {
        const added = enqueue.call(this, entry);
        if (added && monitor.step && entry[0].src_) {
            const url = new URL(entry[0].src_, location.href);
            if (url.pathname === '/get_tile') {
                const request = {queued: monitor.step, url: url.href, sent: false};
                queuedRequests.push(request);
                origins.set(url.href, request);
            }
        }
        return added;
    };
    XMLHttpRequest.prototype.open = function(method, url, ...options) {
        urls.set(this, new URL(url, location.href));
        return open.call(this, method, url, ...options);
    };
    XMLHttpRequest.prototype.send = function(...args) {
        const url = urls.get(this);
        if (url?.pathname === '/get_tile') {
            const queued = origins.get(url.href);
            if (queued) queued.sent = true;
            if (queued || monitor.step)
                requests.push({queued: queued?.queued, dispatched: monitor.step, url: url.href});
            // A later retry is accounted for by its new queue entry or its actual dispatch step.
            origins.delete(url.href);
        }
        return send.apply(this, args);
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


def cpu_bottom_up(profile):
    nodes = {node["id"]: node for node in profile["nodes"]}
    parents = {child: node_id for node_id, node in nodes.items() for child in node.get("children", ())}
    totals = defaultdict(lambda: [0, 0])
    for node_id, duration in zip(profile.get("samples", ()), profile.get("timeDeltas", ()), strict=True):
        seen = set()
        first = True
        while node_id in nodes:
            frame = nodes[node_id]["callFrame"]
            key = (frame["functionName"], frame["url"], frame["lineNumber"], frame["columnNumber"])
            if key not in seen:
                totals[key][0] += duration if first else 0
                totals[key][1] += duration
                seen.add(key)
            first = False
            node_id = parents.get(node_id)
    return [
        dict(name=name, url=url, line=line, column=column, selfMs=own / 1000, totalMs=total / 1000)
        for (name, url, line, column), (own, total) in sorted(
            totals.items(), key=lambda item: item[1], reverse=True)
    ]


def comparable_pan_requests(traces):
    def by_step(records):
        counts = Counter()
        for request in records:
            step = request.get("queued") or request["dispatched"]
            parameters = parse_qs(urlsplit(request["url"]).query)
            parameters.pop("version", None)
            tile = tuple(sorted((name, tuple(values)) for name, values in parameters.items()))
            counts[step, tile] += 1
        return counts

    counts, wire_counts = Counter(), Counter()
    sent = {phase: by_step(trace["requests"]) for phase, trace in traces.items()}
    for phase, opposite in (("before", "after"), ("after", "before")):
        # A viewport that changed before dispatch can have the same work but
        # send fewer tiles. Match only the unsent work that really went out
        # on the opposite side, at the same step and with the same tile key.
        # Extra tile addresses and repeated requests still count against 1.2x.
        unsent = by_step(traces[phase]["undispatched"])
        matched = unsent & (sent[opposite] - sent[phase])
        for (step, _), count in sent[phase].items():
            wire_counts[phase, step] += count
        for (step, _), count in (sent[phase] + matched).items():
            counts[phase, step] += count
    return counts, wire_counts


def client_metrics(timings, traces, tiles):
    requests, wire_requests = comparable_pan_requests(traces)
    result = {}
    for phase in ("before", "after"):
        frames = timings[phase]["frames"]
        assert frames, phase
        steps = []
        for index, (scale, _) in enumerate(CLIENT_PAN):
            label = f"{index}-{scale:.5g}"
            matched = [tile for tile in tiles if tile["phase"] == phase and tile["zoom"] == label]
            durations = [tile["elapsedMs"] for tile in matched]
            steps.append(dict(
                zoom=label, requested=requests[phase, label], sent=wire_requests[phase, label], completed=len(matched),
                cancelled=sum(bool(tile["failure"]) or tile["headers"].get("x-hict-cancelled") == "true"
                              for tile in matched),
                requestP95Ms=percentile(durations) if durations else None,
            ))
        result[phase] = dict(
            frameP50Ms=percentile(frames, .5), frameP95Ms=percentile(frames),
            frameMaxMs=max(frames), longestTaskMs=max(timings[phase]["longTasks"], default=0),
            requestCount=sum(step["requested"] for step in steps),
            sentCount=sum(step["sent"] for step in steps),
            durationMs=timings[phase]["durationMs"], heapBytes=timings[phase]["heapBytes"], steps=steps,
        )
    before, after = result["before"], result["after"]
    assert before["sentCount"] and after["sentCount"], result
    result["frameP95Ratio"] = after["frameP95Ms"] / before["frameP95Ms"]
    result["requestRatio"] = after["requestCount"] / before["requestCount"]
    result["sentRatio"] = after["sentCount"] / before["sentCount"]
    result["overBudgetSteps"] = [
        dict(zoom=initial["zoom"], before=initial["requested"], after=reversed_step["requested"])
        for initial, reversed_step in zip(before["steps"], after["steps"], strict=True)
        if reversed_step["requested"] > 1.2 * initial["requested"]
    ]
    result["failures"] = [
        name for name, passed in (
            ("frame p95 ≤ 50 ms", max(before["frameP95Ms"], after["frameP95Ms"]) <= 50),
            ("long task ≤ 150 ms", max(before["longestTaskMs"], after["longestTaskMs"]) <= 150),
            ("frame p95 ratio ≤ 1.3", result["frameP95Ratio"] <= 1.3),
            ("tile requests per step ratio ≤ 1.2", not result["overBudgetSteps"]),
        ) if not passed
    ]
    return result


def run(url, api, evidence, snapshot, start, border, check_limits=False, synthetic=False,
        capture_diagnostics=False, *, client_profile=None, scenario="C", enforce_client_limits=True,
        sample_cpu=True, capture_timeline=False, geometry_only=False, require_fine_levels=True):
    evidence.mkdir(parents=True, exist_ok=True)
    tiles, zooms, browser_timings = [], [], {}
    starts = {}
    client_requests = Counter()
    pan_traces = {}
    sparse_tile_requests = {}
    phase, zoom = "attach", None
    rate, dpr, width, height = CLIENT_PROFILES[client_profile] if client_profile else (1, 1, 1400, 900)
    software = client_profile in {"software-compositing", "stress"}
    gpu = client_profile == "gpu-raster"
    with sync_playwright() as playwright:
        args = ["--disable-gpu", "--disable-gpu-rasterization"] if software else []
        if gpu:
            args += ["--enable-gpu-rasterization", "--ignore-gpu-blocklist", "--enable-gpu",
                     "--use-gl=angle", "--use-angle=vulkan"]
        browser = playwright.chromium.launch(args=args, channel="chromium" if gpu else None)
        if gpu:
            gpu_page = browser.new_page()
            gpu_page.goto("chrome://gpu")
            try:
                gpu_page.wait_for_function("""() => [...document.querySelector('info-view')
                    ?.shadowRoot?.querySelectorAll('li') ?? []].some(item =>
                        item.innerText.includes('Rasterization: Hardware accelerated'))""", timeout=15_000)
            except PlaywrightTimeoutError:
                pass
            gpu_text = gpu_page.evaluate("""() => [...document.querySelector('info-view')
                .shadowRoot.querySelectorAll('li')].map(item => item.innerText).join(String.fromCharCode(10))""")
            (evidence / "chrome-gpu.txt").write_text(gpu_text)
            assert "Rasterization: Hardware accelerated" in gpu_text, "Chromium did not confirm hardware rasterization"
            devices = browser.new_browser_cdp_session().send("SystemInfo.getInfo")["gpu"]
            (evidence / "gpu-device.json").write_text(json.dumps(devices, indent=2))
            assert devices["devices"][0]["vendorId"] in {0x10DE, 0x1002, 0x8086}, devices["devices"]
            gpu_page.close()
            capture_timeline = True
        page = browser.new_page(viewport={"width": width, "height": height}, device_scale_factor=dpr)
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
                if client_profile and zoom is not None:
                    client_requests[phase, zoom] += 1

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
        if require_fine_levels:
            assert observed[:4] == FINE_LEVELS, observed
        for source in sources.values():
            post("/sources/update", {"id": source["id"], "half": "FULL"})

        def settle(include_overview=False):
            page.wait_for_function("""includeOverview => {
                const manager = window.__hictBenchmark.manager();
                if (!manager) return false;
                const idle = map => {
                    const queue = map.tileQueue_;
                    return !map.getView().getAnimating() && !queue.getCount() && !queue.getTilesLoading();
                };
                const map = manager.getMap();
                const overview = manager.minimap;
                return idle(map) && map.renderComplete_ && (!includeOverview || !overview?.getTargetElement()
                    || (!overview.animationDelayKey_ && idle(overview)));
            }""", arg=include_overview)

        def navigate(scale, x, y, synchronous=True, request_step=None):
            return page.evaluate("""([scale, x, y, synchronous, step]) => {
                const gestureStartedAtMs = performance.now();
                if (step) window.__hictPanRequests.step = step;
                const manager = window.__hictBenchmark.manager();
                const layers = manager.viewAndLayersManager;
                const map = manager.getMap();
                const targetResolution = scale / layers.coordinateBaseBp;
                if (synchronous) {
                    layers.restoreViewPosition({centerBp:[x+.5,y+.5], resolution:targetResolution});
                    map.renderSync();
                } else {
                    // Use the same coordinate transition and incremental View operations as navigation.
                    // Restoring a session on every gesture also schedules a second fit after DOM layout.
                    const activeView = map.getView();
                    if (activeView.getResolution() !== targetResolution) {
                        layers.transitionDisplayGrid(targetResolution);
                        activeView.adjustResolution(targetResolution / activeView.getResolution());
                    }
                    const descriptor = layers.currentViewState.resolutionDesciptor;
                    const holder = manager.contigDimensionHolder;
                    const current = activeView.getCenter();
                    const targetX = holder.getFractionalPxOfBp(x + .5, descriptor.bpResolution) * descriptor.pixelResolution;
                    const targetY = -holder.getFractionalPxOfBp(y + .5, descriptor.bpResolution) * descriptor.pixelResolution;
                    activeView.adjustCenter([targetX - current[0], targetY - current[1]]);
                }
                const view = layers.captureViewPosition();
                const renderedLayers = map.getLayers().getArray()
                    .filter(layer => layer.getVisible() && layer.get('layerId'))
                    .map(layer => ({id:layer.get('layerId'),
                                   nativeBp:layer.get('bpResolution'), projection:layer.get('projectionKey')}));
                return {displayGrid:view.displayGrid, bpResolution:view.bpResolution,
                        centerBp:view.centerBp, renderedLayers, gestureStartedAtMs};
            }""", [scale, x, y, synchronous, request_step])

        # This action exercises edit reconciliation and scheduling in the same
        # browser instance that owns the layer stack.
        def reverse_scaffold():
            page.evaluate("""([start, end]) => window.__hictBenchmark.manager()
                .viewAndLayersManager.selectEntityRangeByBp(start, end)""", [start, border])
            reverse_button = page.get_by_role("button", name="Reverse Selection", exact=True)
            help_text = reverse_button.get_attribute("title")
            assert help_text and reverse_button.get_attribute("aria-description") == help_text
            assert reverse_button.get_attribute("data-bs-toggle") is None
            with page.expect_response("**/reverse_selection_range") as response:
                reverse_button.click()
            assert response.value.ok, response.value.text()
            submitted = response.value.request.post_data_json
            assert (submitted["startBP"], submitted["endBP"]) == (start, border), submitted
            settle()

        profile = page.context.new_cdp_session(page)
        profile.send("Profiler.enable")
        profile.send("Profiler.setSamplingInterval", {"interval": 2000})
        if client_profile:
            profile.send("Emulation.setCPUThrottlingRate", {"rate": rate})

        def measure_client_navigation():
            nonlocal zoom
            trace_events = []
            trace_finished = []
            if capture_timeline:
                def collect(event):
                    trace_events.extend(event["value"])

                def finish(event):
                    trace_finished.append(event)

                profile.on("Tracing.dataCollected", collect)
                profile.on("Tracing.tracingComplete", finish)
                profile.send("Tracing.start", {
                    "categories": "devtools.timeline,disabled-by-default-devtools.timeline,blink.user_timing,cc,gpu,viz",
                    "transferMode": "ReportEvents",
                })
                page.evaluate("performance.mark('HiCT navigation measurement begins')")
            page.evaluate(PROBE_JAVASCRIPT)
            page.evaluate(PAN_REQUEST_PROBE)
            if sample_cpu:
                profile.send("Profiler.start")
            started = time.monotonic()
            try:
                for index, (scale, offset) in enumerate(CLIENT_PAN):
                    zoom = f"{index}-{scale:.5g}"
                    view = navigate(scale, border + offset, border + offset, synchronous=False, request_step=zoom)
                    zooms.append(dict(phase=phase, zoom=zoom, targetBpPerPixel=scale, **view))
                    if scale < 1:
                        assert view["displayGrid"] == "SEQUENCE_BP", view
                    for x, y in ((width // 2 - 15, height // 2), (width // 2 + 15, height // 2 + 10)):
                        page.mouse.move(x, y, steps=3)
                    remaining = (started + index + 1) - time.monotonic()
                    if remaining > 0:
                        # Keep input cadence fixed rather than letting tile completion drive it.
                        page.wait_for_timeout(remaining * 1000)
            finally:
                report = page.evaluate("window.finishFineLayerProbe()")
                report["durationMs"] = (time.monotonic() - started) * 1000
                report["heapBytes"] = profile.send("Runtime.getHeapUsage")["usedSize"]
                browser_timings[phase] = report
                if sample_cpu:
                    cpu = profile.send("Profiler.stop")["profile"]
                    (evidence / f"{phase}.cpuprofile").write_text(json.dumps(cpu))
                    (evidence / f"{phase}-cpu-bottom-up.json").write_text(json.dumps(cpu_bottom_up(cpu), indent=2))
                if capture_timeline:
                    page.evaluate("performance.mark('HiCT navigation measurement ends')")
                    profile.send("Tracing.end")
                    deadline = time.monotonic() + 10
                    while not trace_finished and time.monotonic() < deadline:
                        page.wait_for_timeout(50)
                    assert trace_finished, "Chromium did not finish writing its timeline"
                    (evidence / f"{phase}-timeline.json").write_text(json.dumps({"traceEvents": trace_events}))
                    if gpu:
                        raster_event = "RasterDecoderImpl::DoRasterCHROMIUM"
                        raster = [event["dur"] for event in trace_events if event.get("ph") == "X"
                                  and event.get("name") == raster_event]
                        report.update(rasterMs=sum(raster) / 1000, rasterCalls=len(raster), rasterEvent=raster_event)
                    profile.remove_listener("Tracing.dataCollected", collect)
                    profile.remove_listener("Tracing.tracingComplete", finish)
            zoom = None
            page.evaluate("window.__hictPanRequests.step = null")
            settle()
            trace = page.evaluate("window.__hictPanRequests.finish()")
            pan_traces[phase] = trace
            requests = trace["requests"]
            (evidence / f"{phase}-pan-requests.json").write_text(json.dumps(requests, indent=2))
            (evidence / f"{phase}-pan-undispatched.json").write_text(json.dumps(trace["undispatched"], indent=2))
            observed = sum(client_requests[phase, f"{index}-{scale:.5g}"]
                           for index, (scale, _) in enumerate(CLIENT_PAN))
            assert len(requests) >= observed, (phase, len(requests), observed)
            page.locator("#hic-contact-map").screenshot(path=str(evidence / f"{phase}.png"))

        def sample_sparse_zoom():
            # Keep all viewport timings. If a trial has fewer than three
            # observations above p95, also probe the same tile addresses on
            # both sides of the edit to reduce sensitivity to one request.
            if phase == "before":
                for (edit, label, kind), samples in group_timings().items():
                    if edit == phase and label == zoom and len(samples) < MIN_BROWSER_TILE_SAMPLES:
                        sparse_tile_requests[label, kind] = sorted(
                            (tile["params"] for tile in samples), key=urlencode)
            for (label, kind), requests in sparse_tile_requests.items():
                if label != zoom:
                    continue
                for index in range(SPARSE_ZOOM_PROBES):
                    params = {**requests[index % len(requests)], "qaSample": f"{phase}-{kind}-{label}-{index}"}
                    began = time.monotonic()
                    response = page.request.get(api + "/get_tile?" + urlencode(params))
                    assert response.ok and response.headers.get("x-hict-cancelled") != "true", params
                    append_tile(phase, label, began, params, response, probe=True)
                    response.dispose()

        def measure_navigation():
            nonlocal zoom
            page.evaluate(PROBE_JAVASCRIPT)
            if sample_cpu:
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
                if sample_cpu:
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
            for kind in CLIENT_SCENARIOS[scenario] if client_profile else ("DOTPLOT", "MODDOTPLOT"):
                result = {}
                levels = (("common", 1000), ("coarse", 10000)) if kind == "HIC" else (
                    ("common", 1000), ("letters", observed[0] if kind == "DOTPLOT" else 1000))
                for label, level in levels:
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
                            query.update(row=row, col=col)
                            if kind != "HIC":
                                query["gridBpResolution"] = level
                        response = page.request.get(api + "/get_tile?" + urlencode(query))
                        assert response.ok, response.text()
                        with Image.open(io.BytesIO(response.body())) as image:
                            result[label][f"{x}-{y}"] = list(image.convert("RGBA").getpixel((0, 0)))
                output[kind] = result
            (evidence / f"{stage}-pixels.json").write_text(json.dumps(output, indent=2))
            return output

        geometry = []

        def check_outline_fragments():
            if scenario == "A":
                return
            visible_ids = {by_kind[kind] for kind in CLIENT_SCENARIOS[scenario]}
            result = next((item for item in post("/sequence/overlays/list")
                           if item.get("layerId") in visible_ids and item["regions"]), None)
            assert result, ("No registered outline for the visible sequence layer", scenario)
            region = result["regions"][-1]
            rows, columns = region["rows"], region["columns"]
            scale = max(1000, (columns["end"] - columns["start"]) / 300, (rows["end"] - rows["start"]) / 240)
            navigate(scale, (columns["start"] + columns["end"]) / 2, (rows["start"] + rows["end"]) / 2)
            page.wait_for_function("""([id, region]) => {
                const manager = window.__hictBenchmark.manager(), map = manager.getMap();
                const display = manager.viewAndLayersManager.currentViewState.resolutionDesciptor;
                const [width, height] = map.getSize();
                const coordinate = bp => manager.contigDimensionHolder.getFractionalPxOfBp(bp, display.bpResolution)
                    * display.pixelResolution;
                const expected = [];
                for (const row of region.rowFragments) for (const col of region.columnFragments) {
                    const a = map.getPixelFromCoordinate([coordinate(col.start), -coordinate(row.start)]);
                    const b = map.getPixelFromCoordinate([coordinate(col.end), -coordinate(row.end)]);
                    if (!a || !b) return false;
                    const box = [Math.max(0,a[0]),Math.max(0,a[1]),Math.min(width,b[0]),Math.min(height,b[1])];
                    if (box[0] < box[2] && box[1] < box[3]) expected.push(box);
                }
                const group = document.querySelector(`.dotplot-region-outlines [data-layer="${CSS.escape(id)}"][data-region="${region.index}"]`);
                const label = group?.querySelector('text');
                if (!label || !expected.length || !label.getBoundingClientRect().width
                    || (region.split && !label.textContent.includes('split by an edit'))) return false;
                const boxes = [...group.querySelectorAll('[data-fragment]')].map(e => e.dataset.bounds.split(',').map(Number));
                return boxes.length === expected.length && boxes.every((box,index) =>
                    box.every((value,axis) => Math.abs(value - expected[index][axis]) <= 1));
            }""", arg=[result["layerId"], region])

        def check_geometry():
            # Inspect the same steps independently of frame and request measurements.
            for scale, offset in CLIENT_PAN:
                navigate(scale, border + offset, border + offset, synchronous=False)
                sample = page.evaluate("""async () => {
                    const benchmark = window.__hictBenchmark, manager = benchmark.manager();
                    const map = manager.getMap();
                    map.renderSync();
                    await new Promise(requestAnimationFrame);
                    const [width, height] = map.getSize();
                    const vectors = benchmark.vectorGeometry();
                    const svg = [...document.querySelectorAll(
                        '#hic-contact-map svg :is(path, polygon, polyline, rect, line, circle, ellipse, text, use)'
                    )].filter(el => el.getClientRects().length).map(el => {
                        const box = el.getBoundingClientRect(), style = getComputedStyle(el);
                        const dash = style.strokeDasharray.split(/[, ]+/).map(Number.parseFloat).filter(Number.isFinite);
                        const period = dash.reduce((sum, length) => sum + length, 0);
                        const dashSegments = period && el instanceof SVGGeometryElement
                            ? Math.ceil(el.getTotalLength() / period) * Math.ceil(dash.length / 2) : 0;
                        return {width:box.width,height:box.height,dashSegments,role:'svg'};
                    });
                    return {width, height, vectors, svg};
                }""")
                drawn = sample["vectors"] + sample["svg"]
                over = [shape for shape in drawn
                        if shape["width"] > 3 * shape.get("viewport", [sample["width"], sample["height"]])[0] + 1
                        or shape["height"] > 3 * shape.get("viewport", [sample["width"], sample["height"]])[1] + 1]
                dashes = sum(shape["dashSegments"] for shape in drawn)
                row = dict(phase=phase, bpPerPixel=scale, viewport=[sample["width"], sample["height"]],
                           selection=sum(shape.get("role") == "entity-selection" for shape in sample["vectors"]),
                           svg=len(sample["svg"]), vectors=len(sample["vectors"]), dashSegments=dashes, over=over)
                geometry.append(row)
                (evidence / "geometry.json").write_text(json.dumps(geometry, indent=2))
                assert not over and dashes <= 20_000, row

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
            layer_list = page.get_by_role("region", name="Layers", exact=True)
            if client_profile:
                assert page.evaluate("window.devicePixelRatio") == dpr
                want = {by_kind[kind] for kind in CLIENT_SCENARIOS[scenario]}
                for row in layer_list.get_by_role("option").all():
                    eye = row.locator("button.eye")
                    visible = eye.get_attribute("aria-label").startswith("Hide ")
                    if visible != (row.get_attribute("data-layer-id") in want):
                        eye.click()
                settle()
                shown = page.evaluate("""() => window.__hictBenchmark.manager().getMap().getLayers().getArray()
                    .filter(layer => layer.getVisible() && layer.get('layerId')).map(layer => layer.get('layerId'))""")
                assert set(shown) == want, (shown, want)
            selected = ("HIC" if scenario == "A" else "MODDOTPLOT") if client_profile else "DOTPLOT"
            layer_list.locator(f'[role="option"][data-layer-id="{by_kind[selected]}"]').click()
            if require_fine_levels and (not client_profile or scenario == "C"):
                expect(page.locator(".dotplot-region-outlines [data-region='2']").first).to_be_visible()
            if client_profile:
                page.evaluate("""([start, end]) => window.__hictBenchmark.manager()
                    .viewAndLayersManager.selectEntityRangeByBp(start, end)""", [start, border])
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
                if client_profile:
                    # Compare the same 1 kb starting viewport on both sides of
                    # the edit. The minimap has its own tile queue and can
                    # still be rebuilding the overview after main-map settle.
                    navigate(CLIENT_PAN[0][0], border, border)
                    settle(include_overview=True)
                    if not geometry_only:
                        measure_client_navigation()
                    check_geometry()
                    check_outline_fragments()
                else:
                    settle(include_overview=True)
                    measure_navigation()
                values = measure_pixels(phase)
                if phase == "before":
                    baseline_pixels = values
                elif synthetic:
                    for kind in ("DOTPLOT", "MODDOTPLOT"):
                        if kind not in values:
                            continue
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
            if client_profile:
                phase = "undo"
                check_geometry()
                check_outline_fragments()
                for stage in ("before", "after", "undo"):
                    for at_letters in (False, True):
                        assert any(row["phase"] == stage and row["selection"]
                                   and (row["bpPerPixel"] < 1 if at_letters else row["bpPerPixel"] == 1000)
                                   for row in geometry), (stage, at_letters, geometry)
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
        if client_profile and not geometry_only:
            metrics = client_metrics(browser_timings, pan_traces, tiles)
            metrics.update(profile=client_profile, scenario=scenario, throttle=rate,
                           devicePixelRatio=dpr, cssViewport=[width, height], softwareCompositing=software,
                           sampledCpu=sample_cpu, capturedTimeline=capture_timeline, exactUndo=True)
            (evidence / "client-metrics.json").write_text(json.dumps(metrics, indent=2))
            if client_profile == "software-compositing" and enforce_client_limits:
                assert not metrics["failures"], metrics["failures"]
            if gpu:
                before = browser_timings["before"]["rasterMs"]
                after = browser_timings["after"]["rasterMs"]
                gpu_metrics = dict(rasterBeforeMs=before, rasterAfterMs=after,
                                   rasterEvent=browser_timings["before"]["rasterEvent"],
                                   rasterCallsBefore=browser_timings["before"]["rasterCalls"],
                                   rasterCallsAfter=browser_timings["after"]["rasterCalls"],
                                   ratio=after / before if before else None, frameP95Ratio=metrics["frameP95Ratio"])
                (evidence / "gpu-raster-metrics.json").write_text(json.dumps(gpu_metrics, indent=2))
                assert before > 0 and 0 < after <= 2 * before and metrics["frameP95Ratio"] <= 1.3, gpu_metrics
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
    parser.add_argument("--client-profile", choices=CLIENT_PROFILES)
    parser.add_argument("--scenario", choices=CLIENT_SCENARIOS, default="C")
    parser.add_argument("--measure-only", action="store_true", help="Record client limits without failing")
    args = parser.parse_args()
    run(args.url, args.api, args.output, json.loads(args.snapshot.read_text()),
        args.start, args.border, args.check_limits, client_profile=args.client_profile,
        scenario=args.scenario, enforce_client_limits=not args.measure_only)
