#!/usr/bin/env python3
"""Exercise packaged navigation, edits, sequence, layers and exports for 30 minutes."""

import argparse
import json
import re
import subprocess
import statistics
import time
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import numpy as np
from playwright.sync_api import expect, sync_playwright
from check_reinforcement_baseline_browser import percentile, settle
from sequence_browser_harness import install_download_picker, configure_test_api


def attach_soak_layers(page, filenames):
    sources = page.evaluate("""async filenames => {
        const manager = window.__hictBenchmark.manager();
        const requests = manager.networkManager.requestManager;
        for (const path of filenames) {
            await requests.manageSources({ path: "/sources/attach", options: { path } });
        }
        await manager.viewAndLayersManager.refreshRegisteredLayers();
        const result = await requests.manageSources({ path: "/sources/list" });
        return result.sources;
    }""", filenames)
    assert len(sources) == len(filenames) + 1, sources
    page.wait_for_function("""ids => {
        const map = window.__hictBenchmark.manager().getMap();
        return ids.every(id => map.getLayers().getArray().some(layer =>
            layer.get("layerId") === id && layer.getVisible()));
    }""", arg=[source["id"] for source in sources])
    return sources


def check_soak_tracks(page, filenames):
    page.wait_for_function("""names => {
        const manager = window.__hictBenchmark.manager().linearTrackManager;
        return ['horizontal', 'vertical'].every(axis => {
            const tracks = manager.lastRenderedSnapshot[axis]?.tracks ?? [];
            return names.every(name => tracks.some(track => track.name === name));
        });
    }""", arg=filenames)


def check_layer_view(page, args, errors, output):
    """Measure a fixed number of visible data layers in one map viewport."""
    duration = min(args.duration_seconds, 60)
    result = {"status": "running", "file": args.files[0], "requestedLayers": args.layers,
              "observedSeconds": duration}
    requests = []

    def record(request):
        url = urlsplit(request.url)
        if url.path.endswith("/get_tile"):
            params = parse_qs(url.query)
            source = params.get("source", [""])[0]
            if source not in {"", "PRIMARY", "SECONDARY"}:
                requests.append(params)

    page.on("request", record)
    try:
        page.evaluate("async ([filename, api]) => window.__hictBenchmark.open(filename, api)", [args.files[0], args.api])
        files = args.layer_file or [args.files[0]] * (args.layers - 1)
        sources = [source["id"] for source in attach_soak_layers(page, files)]
        page.evaluate("() => window.__hictBenchmark.manager().viewAndLayersManager.fitViewToActiveExtent()")
        frames = page.evaluate("""milliseconds => new Promise(resolve => {
            const manager = window.__hictBenchmark.manager();
            const view = manager.getView();
            const center = view.getCenter().slice();
            const resolution = view.getResolution();
            const frames = [];
            let beginning, previous, step = 0;
            function tick(now) {
                beginning ??= now;
                if (previous !== undefined) frames.push(now - previous);
                previous = now;
                const elapsed = now - beginning;
                if (elapsed >= milliseconds) {
                    view.setResolution(resolution);
                    view.setCenter(center);
                    resolve(frames);
                    return;
                }
                if (++step % 3 === 0) {
                    const phase = elapsed / 1000;
                    view.setResolution(resolution * (0.78 + 0.2 * Math.cos(phase)));
                    view.setCenter([center[0] + 40 * resolution * Math.sin(phase),
                        center[1] + 40 * resolution * Math.cos(phase)]);
                }
                requestAnimationFrame(tick);
            }
            requestAnimationFrame(tick);
        })""", duration * 1000)
        assert frames, "The browser did not produce animation frames"
        settle(page)
        requests.clear()
        visible = page.evaluate("""() => new Promise((resolve, reject) => {
            const manager = window.__hictBenchmark.manager();
            const map = manager.getMap();
            const extent = map.getView().calculateExtent(map.getSize());
            const visible = {};
            for (const layer of map.getLayers().getArray()) {
                const id = layer.get("layerId");
                if (!id || !layer.getVisible()) continue;
                const grid = layer.getSource().getTileGrid();
                const range = grid.getTileRangeForExtentAndZ(extent, 0);
                const full = grid.getFullTileRange(0);
                const width = Math.max(0, Math.min(range.maxX, full.maxX) - Math.max(range.minX, full.minX) + 1);
                const height = Math.max(0, Math.min(range.maxY, full.maxY) - Math.max(range.minY, full.minY) + 1);
                visible[id] = width * height;
            }
            const timeout = setTimeout(() => reject(new Error("Layer tiles did not settle")), 30000);
            map.once("rendercomplete", () => { clearTimeout(timeout); resolve(visible); });
            manager.viewAndLayersManager.reloadTiles();
            map.render();
        })""")
        counts = {source: sum(params["source"] == [source] for params in requests) for source in sources}
        result.update(frames=len(frames), frameP95Ms=percentile(frames, 0.95),
                      visibleTiles=visible, requestsPerSource=counts,
                      tileRequests=sum(counts.values()), tileRequestBudget=sum(visible.values()))
        result["tileQueries"] = requests.copy()
        assert set(visible) == set(sources), result
        assert 0 < result["tileRequests"] <= result["tileRequestBudget"], result
        assert all(counts[source] <= visible[source] for source in sources), result
        assert result["frameP95Ms"] <= 33, result
        requests.clear()
        page.evaluate("""async ([hidden, styled]) => {
            const manager = window.__hictBenchmark.manager();
            const layers = manager.viewAndLayersManager;
            layers.updateLayerDisplay(hidden, {visible: false});
            layers.updateLayerDisplay(styled, {half: "UPPER", opacity: 0.42, blend: "multiply"});
            await Promise.resolve();
            const rendered = manager.getMap().getLayers().getArray();
            const visible = rendered.find(layer => layer.get("layerId") === styled);
            if (rendered.find(layer => layer.get("layerId") === hidden)?.getVisible() ||
                !visible?.getVisible() || visible.getOpacity() !== 0.42 || visible.get("blend") !== "multiply")
                throw new Error("Layer display state did not reach the renderer");
            await new Promise((resolve, reject) => {
                const timeout = setTimeout(() => reject(new Error("Style update did not settle")), 30000);
                manager.getMap().once("rendercomplete", () => { clearTimeout(timeout); resolve(); });
                layers.reloadTiles();
            });
        }""", sources[-2:])
        assert not any(params.get("source") == [sources[-2]] for params in requests), requests
        assert any(params.get("source") == [sources[-1]] and params.get("half") == ["upper"]
                   for params in requests), requests
        result.update(hiddenLayerRequests=0, halfOpacityAndBlendApplied=True)
        assert not errors, errors
        result["status"] = "passed"
    except BaseException as failure:
        result.update(status="failed", failure=str(failure))
        raise
    finally:
        result.update(errors=errors, qualifiesSixtySeconds=duration == 60 and result["status"] == "passed")
        (output / "layer-results.json").write_text(json.dumps(result, indent=2))
    print(json.dumps(result))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("url", "api", "output"):
        parser.add_argument("--" + name, required=True)
    parser.add_argument("--files", nargs="+", required=True)
    parser.add_argument("--duration-seconds", type=int, default=1800)
    parser.add_argument("--layers", type=int, choices=range(3, 9),
                        help="Run the frame and tile-budget check or a full soak with this many visible layers")
    parser.add_argument("--layer-file", action="append", default=[],
                        help="Attach a compatible source from the server data directory. Repeat for each extra layer.")
    parser.add_argument("--track-file", action="append", default=[],
                        help="Open a track from the server data directory. Repeat for each track.")
    parser.add_argument("--exercise-live-visualization", action="store_true",
                        help="Carry out a live ModDotPlot threshold drag every 60 seconds.")
    parser.add_argument("--require-fine-dotplot", action="store_true",
                        help="Check native fine-resolution dotplot levels and rendering in the first cycle.")
    parser.add_argument(
        "--server-pid",
        type=int,
        help="Owned Java server process for heap and RSS samples",
    )
    parser.add_argument(
        "--native-memory",
        action="store_true",
        help="Record JVM native-memory categories when tracking is enabled",
    )
    args = parser.parse_args()
    if args.native_memory and not args.server_pid:
        parser.error("--native-memory requires --server-pid")
    if args.duration_seconds <= 0:
        parser.error("--duration-seconds must be positive")
    full_soak = args.duration_seconds >= 1800
    if full_soak and not args.server_pid:
        parser.error("The full release soak requires --server-pid")
    if args.layer_file and (args.layers is None or len(args.layer_file) != args.layers - 1):
        parser.error("Supply one --layer-file for each extra layer")
    if args.layer_file and args.files != ["mixed-primary.hict.hdf5"]:
        parser.error("The mixed-layer soak needs the mixed-pyramid edit fixture")
    if args.track_file and not args.layer_file:
        parser.error("--track-file requires the mixed-layer edit fixture")
    if full_soak and args.layers and not args.layer_file:
        parser.error("The full layer soak needs the mixed-pyramid edit fixture and explicit compatible layers")
    if args.exercise_live_visualization and (args.layers != 4 or not args.layer_file):
        parser.error("The live visualization soak requires the four mixed layers")
    output = Path(args.output)
    output.mkdir(parents=True, exist_ok=True)
    samples, errors, acknowledgements, frames = [], [], [], []
    started = time.monotonic()
    result = {
        "files": args.files,
        "durationRequestedSeconds": args.duration_seconds,
        "method": "One browser context, normal JIT, repeated GC after close, console handles discarded before sampling",
    }
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(headless=True)
        context = browser.new_context(viewport={"width": 1440, "height": 1000})
        context.add_init_script("window.__HICT_BENCHMARK_ENABLED__=true")
        context.add_init_script(
            """window.addEventListener('unhandledrejection', event => {
            console.error('Unhandled promise in release soak', event.reason);
        });"""
        )
        configure_test_api(context, args.api)
        page = context.new_page()
        install_download_picker(page)
        page.set_default_timeout(60000)
        page.on("pageerror", lambda error: errors.append(str(error)))
        def console_error(message):
            if message.type != "error":
                return
            location = message.location.get("url", "")
            # Standalone servers intentionally answer 404 to the Launcher-only status request.
            if urlsplit(location).path.endswith("/update/status") and "404" in message.text:
                return
            errors.append(f"{location}: {message.text}" if location else message.text)

        page.on("console", console_error)
        cdp = context.new_cdp_session(page)
        cdp.send("Performance.enable")
        page.goto(args.url)
        page.wait_for_function("window.__hictBenchmark")
        if args.layers and not args.layer_file:
            check_layer_view(page, args, errors, output)
            browser.close()
            return
        cycle = 0
        overlay_file = None
        warm_opens = []
        live_interactions = []
        next_interaction = started
        try:
            while time.monotonic() - started < args.duration_seconds:
                filename = args.files[cycle % len(args.files)]
                sequence = "mixed.fa" if filename == "mixed-primary.hict.hdf5" else None
                page.evaluate(
                    "async args => {await window.__hictBenchmark.open(args.filename,args.api,args.sequence);}",
                    {"filename": filename, "api": args.api, "sequence": sequence},
                )
                page.locator(".open-progress-modal").wait_for(state="hidden")
                page.evaluate("""() => {
                    const m=window.__hictBenchmark.manager();
                    m.getMap().on('rendercomplete',()=>{});
                    m.viewAndLayersManager.fitViewToActiveExtent();
                }""")
                if sequence:
                    page.evaluate("""async () => {
                        const m=window.__hictBenchmark.manager(),l=m.viewAndLayersManager;
                        const color={type:'colormap',mode:'LINEAR',input:{type:'source',source:'PRIMARY'},
                            minSignal:0,maxSignal:1100,startColor:'#ffffffff',endColor:'#ff0000ff'};
                        await m.networkManager.requestManager.setRenderPipelineConfig({enabled:true,
                            swapUpperLower:false,upperExpression:color,lowerExpression:color});
                        await m.reloadTilesFromBackend();
                        const p=l.getPixelResolutionForBpResolution(4),grid=m.contigDimensionHolder;
                        m.getView().setResolution(p/4);
                        m.getView().setCenter([grid.getFractionalPxOfBp(962,4)*p,-grid.getFractionalPxOfBp(1002,4)*p]);
                        m.getMap().renderSync();
                    }""")
                page.wait_for_function(
                    """knownPoint => {
                    const m=window.__hictBenchmark.manager(),map=m.getMap(),view=map.getView();
                    if (knownPoint) {
                        const l=m.viewAndLayersManager,d=l.getVisibleSourceResolutionDescriptors().primary;
                        const h=m.contigDimensionHolder;
                        const pixel=map.getPixelFromCoordinate([
                            h.getFractionalPxOfBp(962,d.bpResolution)*d.pixelResolution,
                            -h.getFractionalPxOfBp(1002,d.bpResolution)*d.pixelResolution]);
                        const layer=l.getActiveHiCDataLayer(), rgba=layer.getData(pixel);
                        return layer.getVisible() && rgba?.[3]>0 && rgba[0]>rgba[1]+20;
                    }
                    const [left,bottom,right,top]=view.getProjection().getExtent();
                    return Array.from({length:31},(_,i)=>(i+1)/32).some(f=>{
                        const pixel=map.getPixelFromCoordinate([left+(right-left)*f,top+(bottom-top)*f]);
                        const layer=m.viewAndLayersManager.getActiveHiCDataLayer(), rgba=layer.getData(pixel);
                        return layer.getVisible() && rgba?.length>=4 && rgba[3]>0 && Math.min(...rgba.slice(0,3))<240;
                    });
                }""",
                    arg=bool(sequence),
                )
                if args.layers:
                    sources = attach_soak_layers(page, args.layer_file)
                    kinds = sorted(source["kind"] for source in sources)
                    assert kinds == ["DOTPLOT", "HIC", "HIC", "MODDOTPLOT"], kinds
                    result["layerKinds"] = kinds
                    if args.track_file:
                        page.evaluate("""async filenames => {
                            const manager = window.__hictBenchmark.manager().linearTrackManager;
                            for (const filename of filenames) await manager.openTrack(filename, filename);
                            await manager.render();
                        }""", args.track_file)
                        check_soak_tracks(page, args.track_file)
                        result["trackFiles"] = args.track_file
                    if args.exercise_live_visualization and time.monotonic() >= next_interaction:
                        modplot = next(source for source in sources if source["kind"] == "MODDOTPLOT")
                        select = page.get_by_role("region", name="Layers", exact=True).get_by_role("option").filter(
                            has_text=modplot["displayName"])
                        select.click()
                        panel = page.locator(".layer-settings")
                        slider = panel.get_by_role("slider", name="Upper threshold", exact=True)
                        field = panel.get_by_label("Upper signal threshold", exact=True)
                        rail = panel.get_by_role("group", name="Signal thresholds", exact=True)
                        expect(panel.get_by_text("Changes apply immediately", exact=True)).to_be_visible()
                        before = field.input_value()
                        updates = []

                        def record_style(request):
                            url = urlsplit(request.url)
                            if url.path == "/set_visualization_options":
                                updates.append(parse_qs(url.query).get("source", [None])[0])

                        page.on("request", record_style)
                        try:
                            presses = []
                            for _ in range(3):
                                page.evaluate("""() => {
                                    window.soakPress = null;
                                    document.addEventListener('pointerdown', event => {
                                        const handle = event.target.closest('[role=slider]');
                                        window.soakPress = { id: event.pointerId, x: event.clientX, y: event.clientY,
                                            target: event.target.tagName, label: handle?.getAttribute('aria-label') };
                                    }, { capture: true, once: true });
                                }""")
                                slider.hover()
                                page.mouse.down()
                                press = rail.evaluate("""rail => {
                                    const press = window.soakPress;
                                    if (!press) return null;
                                    return { ...press, captured: rail.hasPointerCapture(press.id) };
                                }""")
                                presses.append(press)
                                if press and press.get("label") == "Upper threshold":
                                    assert press["captured"], (cycle, presses)
                                    break
                                # The hit landed outside the requested control while the
                                # sidebar was settling. Cancel the missed press before retrying.
                                page.keyboard.press("Escape")
                                page.mouse.up()
                                assert not updates, (cycle, presses, updates)
                            else:
                                raise AssertionError(f"Upper threshold did not receive a pointer press: {cycle}, {presses}")

                            fraction = slider.evaluate("""slider => {
                                const max = Number(slider.getAttribute('aria-valuemax'));
                                const min = Number(slider.getAttribute('aria-valuemin'));
                                const value = Number(slider.getAttribute('aria-valuenow'));
                                return (value - min) / (max - min);
                            }""")
                            assert 0 <= fraction <= 1, fraction
                            bounds = rail.bounding_box()
                            destination = bounds["x"] + bounds["width"] * (0.9 if fraction < 0.65 else 0.45)
                            page.mouse.move(destination, press["y"], steps=8)
                            page.wait_for_timeout(500)
                            assert not updates, (cycle, updates)
                            draft = field.input_value()
                            assert draft != before and field.get_attribute("aria-invalid") != "true", (
                                cycle, before, draft, fraction, presses, bounds, destination,
                            )
                            with page.expect_response(lambda r: urlsplit(r.url).path == "/set_visualization_options"
                                    and parse_qs(urlsplit(r.url).query).get("source") == [modplot["id"]]) as response:
                                page.mouse.up()
                            assert response.value.ok, response.value.text()
                            assert updates == [modplot["id"]], updates
                        finally:
                            page.remove_listener("request", record_style)
                        live_interactions.append({"seconds": round(time.monotonic() - started, 3),
                                                  "cycle": cycle, "upperBefore": before, "upperDraft": draft,
                                                  "presses": presses})
                        next_interaction += 60
                    if cycle == 0 and args.require_fine_dotplot:
                        dotplot = next(source for source in sources if source["kind"] == "DOTPLOT")
                        levels = dotplot["compatibility"]["secondaryResolutions"]
                        assert {1, 15, 60, 240, 960}.issubset(levels), levels
                        result["fineDotplotResolutions"] = sorted(levels)
                        page.evaluate("""() => {
                            const manager = window.__hictBenchmark.manager(), layers = manager.viewAndLayersManager;
                            layers.restoreViewPosition({centerBp: [1000.5, 1000.5],
                                resolution: 1 / (24 * layers.coordinateBaseBp)});
                            manager.getMap().renderSync();
                        }""")
                        page.wait_for_function("""id => {
                            const manager = window.__hictBenchmark.manager(), map = manager.getMap();
                            const layer = map.getLayers().getArray().find(layer => layer.get('layerId') === id);
                            const pivot = map.getPixelFromCoordinate(map.getView().getCenter());
                            return layer?.getVisible() && layer.get('bpResolution') === 1 && layer.getData(pivot)?.[3] > 0;
                        }""", arg=dotplot["id"])
                        result["fineDotplotNativeTilePainted"] = True
                        page.evaluate("""() => {
                            const manager = window.__hictBenchmark.manager(), layers = manager.viewAndLayersManager;
                            layers.restoreViewPosition({centerBp: [1000.5, 1000.5],
                                resolution: layers.getPixelResolutionForBpResolution(4) / 4});
                        }""")
                elif sequence:
                    if overlay_file is None:
                        cold_start = time.monotonic()
                        response = page.request.post(args.api + "/sequence/dotplot/jobs", data={
                            "scope":"selection", "region":{"rowStart":900,"rowEnd":1100,"columnStart":900,"columnEnd":1100},
                            "mergeCompatible":False, "resolutions":[1], "sampleBp":1, "threads":1,
                        })
                        assert response.ok, response.text()
                        job_id = response.json()["jobId"]
                        while time.monotonic() - cold_start < 180:
                            job = next(j for j in page.request.post(args.api + "/sequence/jobs/list", data={}).json() if j["jobId"] == job_id)
                            if job["status"] == "finished":
                                overlay_file = job["outputFile"]
                                break
                            assert job["status"] not in ("failed", "cancelled"), job
                            time.sleep(0.25)
                        assert overlay_file, "Cold generation timed out"
                        result["coldPyramidSeconds"] = time.monotonic() - cold_start
                        result["fineOverlayFile"] = overlay_file
                    warm_start = time.monotonic()
                    page.evaluate("""async filename => {
                        const m=window.__hictBenchmark.manager(),requests=m.networkManager.requestManager;
                        const status=await requests.openSecondarySource(filename,false);
                        if (!status.attached) throw Error('Mixed-pyramid attachment failed');
                        m.viewAndLayersManager.setSecondaryResolutionModel(status.compatibility);
                        const color=(source,shade)=>({type:'colormap',mode:'LINEAR',input:{type:'source',source},
                            minSignal:0,maxSignal:source==='SECONDARY'?1:1100,startColor:'#ffffff00',endColor:shade});
                        await requests.setRenderPipelineConfig({enabled:true,swapUpperLower:false,
                            upperExpression:color('SECONDARY','#0000ffff'),lowerExpression:color('PRIMARY','#ff0000ff')});
                        await m.reloadTilesFromBackend();
                    }""", overlay_file)
                    warm_opens.append(time.monotonic()-warm_start)
                    result["warmAttachP95Seconds"] = percentile(warm_opens, 0.95)
                    page.evaluate("""() => {
                        const m=window.__hictBenchmark.manager(), l=m.viewAndLayersManager;
                        l.restoreViewPosition({centerBp:[1000.5,1000.5], resolution:l.getPixelResolutionForBpResolution(1)});
                        m.getMap().renderSync();
                    }""")
                    page.wait_for_function("""() => {
                        const m=window.__hictBenchmark.manager(),l=m.viewAndLayersManager;
                        const map=m.getMap(), center=map.getPixelFromCoordinate(m.getView().getCenter());
                        return l.getNativeResolutionDescriptor('SECONDARY').bpResolution===1 &&
                            l.layersHolder.secondaryHiCDataLayers.some(layer=> {
                                if(!layer.getVisible()) return false;
                                for (let y=-3; y<=3; y++) for(let x=-3; x<=3; x++) {
                                    const rgba=layer.getData([center[0]+x,center[1]+y]);
                                    if(rgba?.[3]>0 && rgba[2]>rgba[0]+20) return true;
                                }
                                return false;
                            });
                    }""")
                    result["warmFinePaintSeconds"] = time.monotonic()-warm_start
                page.get_by_role("link", name="View", exact=True).click()
                page.get_by_role(
                    "link", name="Restrict resolutions…", exact=True
                ).click()
                # Transient locator handles retain detached nodes in the inspector.
                # Keep these memory measurements to primitive DOM results and real input.
                page.wait_for_function("""() => {
                    const dialog=document.querySelector('[aria-labelledby="resolution-settings-title"]');
                    return dialog && dialog.getBoundingClientRect().width>0;
                }""")
                page.keyboard.press("Shift+Tab")
                assert page.evaluate(
                    """() => document.querySelector(
                    '[aria-labelledby="resolution-settings-title"]').contains(document.activeElement)"""
                )
                close = page.evaluate("""() => {
                    const button=document.querySelector('[aria-labelledby="resolution-settings-title"] .btn-close');
                    const bounds=button.getBoundingClientRect();
                    const x=bounds.x+bounds.width/2,y=bounds.y+bounds.height/2;
                    return {x,y,hit:document.elementFromPoint(x,y)===button};
                }""")
                assert close["hit"], close
                page.mouse.click(close["x"], close["y"])
                page.wait_for_function(
                    "!document.querySelector('[aria-labelledby=resolution-settings-title]')"
                )
                assert page.evaluate(
                    """() => Array.from(document.querySelectorAll('a.nav-link'))
                    .find(element=>element.textContent.trim()==='View')===document.activeElement"""
                )
                viewport = page.evaluate("""() => {
                    const r=window.__hictBenchmark.manager().getMap().getViewport().getBoundingClientRect();
                    return {x:r.left+r.width/2,y:r.top+r.height/2};
                }""")
                page.evaluate("""() => {
                    window.soakFrames=[];let last=performance.now();
                    const tick=now=>{window.soakFrames.push(now-last);last=now;window.soakRaf=requestAnimationFrame(tick)};
                    window.soakRaf=requestAnimationFrame(tick);
                }""")
                page.mouse.move(viewport["x"], viewport["y"])
                for _ in range(3):
                    page.mouse.wheel(0, -120)
                    page.wait_for_timeout(250)
                page.mouse.down()
                page.mouse.move(viewport["x"] + 70, viewport["y"] + 40, steps=12)
                page.mouse.up()
                page.wait_for_timeout(400)
                frames.extend(
                    page.evaluate(
                        "() => {cancelAnimationFrame(window.soakRaf);return window.soakFrames.slice(1);}"
                    )
                )
                if sequence:
                    before = page.request.post(
                        args.api + "/sequence/region", data={"startBp": 0, "endBp": 100}
                    ).json()["sequence"]
                    # Structural edits use entity selection. A persistent region
                    # belongs to sequence/export tools and must not stand in for it.
                    page.keyboard.down("Shift")
                    try:
                        page.mouse.click(viewport["x"], viewport["y"])
                    finally:
                        page.keyboard.up("Shift")
                    page.wait_for_function(
                        "window.__hictBenchmark.manager().viewAndLayersManager.currentViewState.selectedContigIds.length > 0"
                    )
                    for button, endpoint in [
                        ("Reverse Selection", "/reverse_selection_range"),
                        ("Undo assembly edit", "/assembly/history/restore"),
                    ]:
                        if button == "Undo assembly edit":
                            page.get_by_role(
                                "button", name="Journal", exact=True
                            ).click()
                        action_started = time.monotonic()
                        with page.expect_response(
                            lambda response: response.url.endswith(endpoint)
                        ) as response:
                            page.get_by_role("button", name=button, exact=True).click()
                        assert response.value.ok, response.value.text()
                        acknowledgements.append(
                            (time.monotonic() - action_started) * 1000
                        )
                        if args.track_file:
                            check_soak_tracks(page, args.track_file)
                    page.wait_for_function(
                        "!window.__hictBenchmark.manager().networkManager.requestManager.history.busy"
                    )
                    after = page.request.post(
                        args.api + "/sequence/region", data={"startBp": 0, "endBp": 100}
                    ).json()["sequence"]
                    assert before == after, "Undo changed the linked sequence"
                    page.locator("#export-dropdown-toggle").click()
                    dialog = page.get_by_role(
                        "dialog", name="Export figure", exact=True
                    )
                    expect(dialog.locator("#export-png-button")).to_be_enabled(
                        timeout=90000
                    )
                    with page.expect_download() as download:
                        dialog.locator("#export-png-button").click()
                    exported = output / "latest-viewport.png"
                    download.value.save_as(exported)
                    assert exported.stat().st_size > 500
                    dialog.get_by_role("button", name="Close", exact=True).last.click()
                    expect(dialog).to_have_count(0)
                page.get_by_role("link", name="File", exact=True).click()
                discard = page.get_by_role("alertdialog", name="Discard autosaved work?")
                with page.expect_response(
                    lambda response: response.request.method == "POST"
                    and response.url.endswith("/close")
                ) as close_response:
                    page.get_by_role("link", name="Close map", exact=True).click()
                    page.wait_for_function("""() => !window.__hictBenchmark.manager() ||
                        document.querySelector('.confirm-action [role="alertdialog"]') !== null""")
                    if discard.is_visible():
                        discard.get_by_role("button", name="Discard", exact=True).click()
                        result["autosaveDiscards"] = result.get("autosaveDiscards", 0) + 1
                assert close_response.value.ok, close_response.value.text()
                assert close_response.value.json().get("status") == "closed"
                page.wait_for_function("!window.__hictBenchmark.manager()")
                cdp.send("Runtime.discardConsoleEntries")
                cdp.send("HeapProfiler.collectGarbage")
                cdp.send("HeapProfiler.collectGarbage")
                metrics = {
                    item["name"]: item["value"]
                    for item in cdp.send("Performance.getMetrics")["metrics"]
                }
                sample = {
                    "elapsedSeconds": time.monotonic() - started,
                    "cycle": cycle,
                    "file": filename,
                    "heapBytes": metrics["JSHeapUsedSize"],
                    "nodes": metrics["Nodes"],
                    "listeners": metrics["JSEventListeners"],
                }
                if args.server_pid:
                    subprocess.run(
                        ["jcmd", str(args.server_pid), "GC.run"],
                        check=True,
                        capture_output=True,
                        timeout=15,
                    )
                    heap = subprocess.run(
                        ["jcmd", str(args.server_pid), "GC.heap_info"],
                        check=True,
                        capture_output=True,
                        text=True,
                        timeout=15,
                    )
                    matched = re.search(
                        r"heap\s+total\s+\d+[KMG],\s+used\s+(\d+)([KMG])", heap.stdout
                    )
                    assert matched, heap.stdout
                    sample["serverHeapBytes"] = (
                        int(matched[1])
                        * {"K": 1024, "M": 1024**2, "G": 1024**3}[matched[2]]
                    )
                    status = Path(f"/proc/{args.server_pid}/status").read_text()
                    sample["serverRssBytes"] = (
                        int(re.search(r"^VmRSS:\s+(\d+) kB", status, re.MULTILINE)[1])
                        * 1024
                    )
                    for source, target in (
                        ("RssAnon", "serverAnonymousRssBytes"),
                        ("RssFile", "serverFileRssBytes"),
                    ):
                        matched_rss = re.search(
                            r"^" + source + r":\s+(\d+) kB", status, re.MULTILINE
                        )
                        if matched_rss:
                            sample[target] = int(matched_rss[1]) * 1024
                    sample["serverThreads"] = int(
                        re.search(r"^Threads:\s+(\d+)", status, re.MULTILINE)[1]
                    )
                    committed = re.search(r"heap\s+total\s+(\d+)([KMG])", heap.stdout)
                    if committed:
                        sample["serverHeapCommittedBytes"] = (
                            int(committed[1])
                            * {"K": 1024, "M": 1024**2, "G": 1024**3}[committed[2]]
                        )
                    if args.native_memory:
                        native = subprocess.run(
                            [
                                "jcmd",
                                str(args.server_pid),
                                "VM.native_memory",
                                "summary",
                                "scale=KB",
                            ],
                            check=True,
                            capture_output=True,
                            text=True,
                            timeout=15,
                        )
                        sample["nativeCommittedBytes"] = {
                            match[1].strip(): int(match[3]) * 1024
                            for match in re.finditer(
                                r"-\s+(.+?)\s+\(reserved=(\d+)KB, committed=(\d+)KB",
                                native.stdout,
                            )
                        }
                        assert sample["nativeCommittedBytes"], native.stdout
                samples.append(sample)
                with (output / "samples.jsonl").open("a") as stream:
                    stream.write(json.dumps(sample) + "\n")
                assert not errors, errors
                cycle += 1
                page.wait_for_timeout(5000)
            stable = [
                row
                for row in samples
                if row["elapsedSeconds"] >= min(300, args.duration_seconds / 3)
            ]
            assert len(stable) >= 3, "Need at least three post-warmup measurements"
            third = max(1, len(stable) // 3)
            early, late = stable[:third], stable[-third:]
            heap_growth = statistics.median(
                row["heapBytes"] for row in late
            ) - statistics.median(row["heapBytes"] for row in early)
            slope = float(
                np.polyfit(
                    [row["elapsedSeconds"] / 60 for row in stable],
                    [row["heapBytes"] / 1024**2 for row in stable],
                    1,
                )[0]
            )
            backend_trends = {}
            if args.server_pid:
                for key in ("serverHeapBytes", "serverRssBytes"):
                    backend_trends[key] = {
                        "growthBytes": statistics.median(row[key] for row in late)
                        - statistics.median(row[key] for row in early),
                        "slopeMiBPerMinute": float(
                            np.polyfit(
                                [row["elapsedSeconds"] / 60 for row in stable],
                                [row[key] / 1024**2 for row in stable],
                                1,
                            )[0]
                        ),
                        "minimumBytes": min(row[key] for row in stable),
                        "maximumBytes": max(row[key] for row in stable),
                    }
            if args.exercise_live_visualization:
                result["liveThresholdDrags"] = live_interactions
                assert len(live_interactions) >= (args.duration_seconds + 59) // 60, live_interactions
            result.update(
                status="running",
                backendTrends=backend_trends,
                domTrends={
                    key: {
                        "earlyMaximum": max(row[key] for row in early),
                        "lateMaximum": max(row[key] for row in late),
                    }
                    for key in ("nodes", "listeners")
                },
                elapsedSeconds=time.monotonic() - started,
                cycles=cycle,
                heapGrowthBytes=heap_growth,
                heapSlopeMiBPerMinute=slope,
                frameP95Ms=percentile(frames, 0.95),
                acknowledgementP95Ms=percentile(acknowledgements, 0.95),
                qualifiesThirtyMinutes=args.duration_seconds >= 1800,
            )
            if args.duration_seconds >= 1800:
                assert (
                    backend_trends["serverHeapBytes"]["slopeMiBPerMinute"] <= 0.5
                ), backend_trends
                assert (
                    backend_trends["serverRssBytes"]["slopeMiBPerMinute"] <= 1
                ), backend_trends
                assert heap_growth <= 8 * 1024**2, heap_growth
                assert slope <= 0.2, slope
                assert (
                    max(row["nodes"] for row in late)
                    <= max(row["nodes"] for row in early) + 100
                ), result["domTrends"]
                assert (
                    max(row["listeners"] for row in late)
                    <= max(row["listeners"] for row in early) + 20
                ), result["domTrends"]
                assert percentile(frames, 0.95) <= 33, percentile(frames, 0.95)
                assert (
                    acknowledgements and percentile(acknowledgements, 0.95) <= 100
                ), acknowledgements
            result["status"] = "passed"
        except BaseException as failure:
            result.update(
                status="failed", failure=str(failure), qualifiesThirtyMinutes=False
            )
            raise
        finally:
            result.update(samples=samples, errors=errors)
            (output / "results.json").write_text(json.dumps(result, indent=2))
            browser.close()
    print(json.dumps({key: value for key, value in result.items() if key != "samples"}))


if __name__ == "__main__":
    main()
