#!/usr/bin/env python3
"""Check the rendered triangles with tile requests still in flight."""

import argparse
import functools
import hashlib
import http.server
import json
from pathlib import Path
import re
import subprocess
import threading
from urllib.parse import parse_qs, urlsplit

from playwright.sync_api import expect, sync_playwright

from sequence_browser_harness import BrowserCheck, HictTestServer, configure_test_api


FIXTURE = Path(__file__).resolve().parents[1] / "src/test/java/ru/itmo/ctlab/hict/fixtures/ReinforcementHdf5Fixture.java"
SIDEBAR_BUTTONS = {"FULL": "Full", "UPPER": "◥ Above", "LOWER": "◣ Below"}
PROPERTY_BUTTONS = {"FULL": "Full square", "UPPER": "◥ Above diagonal", "LOWER": "◣ Below diagonal"}


class QuietFiles(http.server.SimpleHTTPRequestHandler):
    def log_message(self, *_):
        pass


PIXELS = """([id,start,end,step,native]) => {
    const m=window.__hictBenchmark.manager(), l=m.viewAndLayersManager, map=m.getMap();
    const canvas=map.getViewport().querySelector('.hict-data-layer-'+CSS.escape(id)+' canvas');
    const source=l.layerStack.layerFor(id).getSource(), current=l.currentViewState.resolutionDesciptor;
    if(!canvas) throw Error('The layer did not render');
    const ctx=canvas.getContext('2d'), bounds=canvas.getBoundingClientRect(), view=map.getViewport().getBoundingClientRect();
    const image=ctx.getImageData(0,0,canvas.width,canvas.height).data;
    const picked = [];
    const sample = (x,y) => {
        const [left,top]=map.getPixelFromCoordinate([x,-y]);
        const i=Math.floor((view.left+left-bounds.left)*canvas.width/bounds.width);
        const j=Math.floor((view.top+top-bounds.top)*canvas.height/bounds.height);
        if(i<0 || j<0 || i>=canvas.width || j>=canvas.height) return null;
        const offset=(j*canvas.width+i)*4;
        return Array.from(image.subarray(offset,offset+4));
    };
    for(let row=start;row<end;row+=step){
        for(let column=row+3*step;column<end;column+=step){
            const [x,y]=[column,row].map(bp=>m.contigDimensionHolder.getFractionalPxOfBp(bp,native)*current.pixelResolution);
            const above=sample(x,y), below=sample(y,x);
            if(above && below) picked.push([above,below]);
        }
    }
    const grid=source.getTileGrid(), viewState=map.getView(), zoom=grid.getZForResolution(viewState.getResolution());
    const full=grid.getFullTileRange(zoom);
    const extent=viewState.calculateExtent(map.getSize());
    const layerExtent=l.layerStack.layerFor(id).getExtent();
    if(layerExtent){
        extent[0]=Math.max(extent[0],layerExtent[0]); extent[1]=Math.max(extent[1],layerExtent[1]);
        extent[2]=Math.min(extent[2],layerExtent[2]); extent[3]=Math.min(extent[3],layerExtent[3]);
    }
    const visible=grid.getTileRangeForExtentAndZ(extent,zoom);
    // OpenLayers also caches EMPTY placeholders just beyond the map edge.
    // Check every map tile in the cache and require every visible tile to exist.
    const cached=source.tileCache.getValues();
    const states=new Map(cached.filter(tile=>full.contains(tile.getTileCoord()))
        .map(tile=>[tile.getTileCoord().join('/'),tile.getState()]));
    const visibleStates=[];
    for(let row=Math.max(full.minY,visible.minY);row<=Math.min(full.maxY,visible.maxY);row++){
        for(let col=Math.max(full.minX,visible.minX);col<=Math.min(full.maxX,visible.maxX);col++){
            visibleStates.push(states.get([zoom,col,row].join('/')) ?? -1);
        }
    }
    return {pairs:picked,tileStates:Array.from(states.values()),visibleStates,
        outsideMapTiles:cached.length-states.size,
        native:source.bpResolution,fullFrame:source.layerRequest.half==='FULL'?canvas.toDataURL('image/png'):null};
}"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("jar", "webui", "data-dir", "output"):
        parser.add_argument("--" + name, required=True, type=Path)
    parser.add_argument("--file")
    parser.add_argument("--overlay")
    parser.add_argument("--session")
    parser.add_argument("--region", type=int, nargs=4, metavar=("R0", "R1", "C0", "C1"))
    args = parser.parse_args()
    data, output = args.data_dir.absolute(), args.output.absolute()
    if data != data.resolve() or not data.is_relative_to("/tmp"):
        parser.error("Use a physical data directory under /tmp")
    output.mkdir(parents=True, exist_ok=False)
    if args.file:
        assert (data / args.file).is_file()
    else:
        data.mkdir(parents=True, exist_ok=False)
        with (output / "fixture.log").open("w") as log:
            subprocess.run(["java", "--class-path", str(args.jar.resolve()), str(FIXTURE),
                            "layer-half", str(data)], check=True, stdout=log, stderr=subprocess.STDOUT)
    filename = args.file or "layer-half.hict.hdf5"
    native = 1000
    region = args.region or [345_000, 935_000, 345_000, 935_000]
    lower, upper = max(region[0], region[2]), min(region[1], region[3])
    # Align samples to actual cell centers and sample both the lattice of
    # nonzero synthetic cells and the intervening background.
    first = ((lower // (3 * native)) + 1) * (3 * native) + native // 2
    step = 15 * native
    handler = functools.partial(QuietFiles, directory=args.webui.resolve())
    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler) as web:
        assert web.server_port not in (5000, 8080, 8765)
        serving = threading.Thread(target=web.serve_forever, daemon=True)
        serving.start()
        try:
            with HictTestServer(args.jar, data, output / "server.log",
                                environment={"HICT_TEST_TILE_DELAY_MS": "300"}) as api, sync_playwright() as pw:
                assert int(urlsplit(api.url).port) not in (5000, 8080, 8765)
                if args.session:
                    api.http("/session/restore", json.loads((data / args.session).read_text()))
                else:
                    api.http("/open", {"filename": filename})
                result = json.loads(api.http("/sources/list", {}))
                layer_id = next(s["id"] for s in result["sources"] if s["assembly"])
                if args.overlay:
                    api.http("/sources/attach", {"path": args.overlay, "half": "FULL"})
                api.http("/sources/update", {"id": layer_id, "half": "FULL"})
                browser = pw.chromium.launch()
                try:
                    qualify(browser, api, f"http://127.0.0.1:{web.server_port}/", output, region,
                            layer_id, native, first, upper, step, args.file is not None)
                finally:
                    browser.close()
        finally:
            web.shutdown()
            serving.join()


def qualify(browser, api, url, output, region, layer_id, native, first, upper, step, real):
    def open_page(name):
        page = browser.new_page(viewport={"width": 1600, "height": 1160}, device_scale_factor=1)
        page.set_default_timeout(30000)
        page.add_init_script("window.__HICT_BENCHMARK_ENABLED__=true")
        configure_test_api(page, api.url)
        check = BrowserCheck(page, output / name)
        check.output.mkdir()
        page.goto(url)
        check.menu("File", "Join running session")
        check.settle()
        layer_rows = page.get_by_role("region", name="Layers", exact=True)
        layer_rows.locator(f'[role="option"][data-layer-id="{layer_id}"]').click()
        if name == "active":
            with page.expect_response(lambda response: response.url.endswith("/workspace/state") and response.ok):
                page.evaluate("""([r,native])=>{
                    const m=window.__hictBenchmark.manager(), l=m.viewAndLayersManager;
                    l.restoreViewPosition({centerBp:[(r[2]+r[3])/2,(r[0]+r[1])/2],
                        resolution:l.getPixelResolutionForBpResolution(native),rotation:0});
                }""", [region, native])
        check.settle()
        return page, check, layer_rows

    page, check, rows = open_page("active")
    shown = page.get_by_role("group", name="Shown", exact=True)
    assert shown.count() == 1
    expected = None
    observations = []
    cancelled = []

    def record(response):
        url = urlsplit(response.url)
        query = parse_qs(url.query)
        if url.path == "/get_tile" and query.get("source") == [layer_id] and "half" in query:
            if response.headers.get("x-hict-cancelled") == "true":
                cancelled.append(response.url)

    page.on("response", record)

    def assert_pixels(step_name, half, *, target=page, checker=check):
        nonlocal expected
        checker.settle()
        target.wait_for_function("""([id,half])=>window.__hictBenchmark.manager().viewAndLayersManager
          .layerStack.layerFor(id)?.getSource()?.layerRequest?.half===half""", arg=[layer_id, half])
        data = target.evaluate(PIXELS, [layer_id, first, upper, step, native])
        assert data["native"] == native, data["native"]
        assert not set(data["tileStates"]) - {2}, data["tileStates"]
        assert len(data["visibleStates"]) >= 9 and set(data["visibleStates"]) == {2}, data["visibleStates"]
        histogram = target.locator(".histogram-caption [role=status]").first
        expect(histogram).to_have_text(re.compile(r"Visible area · [0-9,]+ values"))
        count = int(re.search(r"([0-9,]+) values", histogram.inner_text())[1].replace(",", ""))
        pairs = data["pairs"]
        assert len(pairs) >= 200, len(pairs)
        def unmasked(pixel):
            return pixel[3] != 0 and min(pixel[:3]) < 245

        if expected is None:
            assert half == "FULL"
            assert sum(a == b for a, b in pairs) / len(pairs) >= .99, "Full image is not symmetric"
            assert sum(unmasked(a) for a, b in pairs) >= (5 if real else 100), "Fixture did not paint its signal"
            expected = {"pairs": pairs, "count": count,
                        "frame": hashlib.sha256(data["fullFrame"].encode()).hexdigest()}
        else:
            assert count == expected["count"], (step_name, count, expected["count"])
            if half == "FULL":
                assert pairs == expected["pairs"], f"{step_name} changed Full pixels"
                assert hashlib.sha256(data["fullFrame"].encode()).hexdigest() == expected["frame"], step_name
            else:
                assert len(pairs) == len(expected["pairs"])
                keep = int(half == "LOWER")
                for observed, full in zip(pairs, expected["pairs"]):
                    assert observed[keep] == full[keep] and observed[1 - keep][3] == 0, (step_name, observed, full)
        observations.append({"step": step_name, "half": half, "visibleValues": count,
                             "loadedTiles": len(data["visibleStates"]), "pixelPairs": len(pairs),
                             "outsideMapTiles": data["outsideMapTiles"]})

    def reload_in_flight():
        page.evaluate("""id=>{
            const m=window.__hictBenchmark.manager(), s=m.viewAndLayersManager.layerStack.layerFor(id).getSource();
            s.reloadWithVersion(s.sourceVersion);
            m.getMap().renderSync();
        }""", layer_id)
        page.wait_for_function("window.__hictBenchmark.manager().getMap().tileQueue_.getTilesLoading()>0")

    def sidebar(half):
        shown.get_by_role("button", name=SIDEBAR_BUTTONS[half], exact=True).click()
        expect(shown.get_by_role("button", name=SIDEBAR_BUTTONS[half], exact=True)).to_have_attribute("aria-pressed", "true")

    if shown.get_by_role("button", name="Full", exact=True).get_attribute("aria-pressed") != "true":
        sidebar("FULL")
    check.step("sidebar-full-before", lambda: assert_pixels("sidebar-full-before", "FULL"))
    peer, peer_check, _ = open_page("attached")
    for index, half in enumerate(("UPPER", "LOWER", "FULL", "UPPER", "FULL"), 1):
        step_name = f"sidebar-{index}-{half.lower()}"
        reload_in_flight()
        with page.expect_response(lambda response: response.url.endswith("/sources/update")
                                  and response.request.post_data_json.get("half") == half) as committed:
            sidebar(half)
        assert committed.value.ok, committed.value.text()
        check.step(step_name, lambda: assert_pixels(step_name, half))
        if index == 1:
            peer_shown = peer.get_by_role("group", name="Shown", exact=True)

            def poll_peer():
                peer.evaluate("window.__hictBenchmark.manager().viewAndLayersManager.pollRegisteredLayerUpdates('resume')")
                return peer_shown.get_by_role("button", name=SIDEBAR_BUTTONS[half], exact=True).get_attribute("aria-pressed")

            for _ in range(5):
                if poll_peer() == "true":
                    break
                peer.wait_for_timeout(100)
            else:
                state = peer.evaluate("""id=>{
                    const m=window.__hictBenchmark.manager(), l=m.viewAndLayersManager;
                    return {history:m.networkManager.requestManager.history, connection:l.workspaceConnection.status,
                        writing:l.layerStyleWrites.size, sourceHalf:l.layerStack.layerFor(id).getSource().layerRequest.half};
                }""", layer_id)
                remote = json.loads(api.http("/sources/list", {}))["sources"]
                raise AssertionError(f"Attached window did not update: {state}, server {remote}")
            peer_check.step("attached-window-above", lambda: assert_pixels("attached-window-above", half,
                                                                          target=peer, checker=peer_check))
            joined, joined_check, _ = open_page("joined-after-switch")
            joined_check.step("joined-window-above", lambda: assert_pixels("joined-window-above", half,
                                                                           target=joined, checker=joined_check))
            joined.close()
    peer.close()
    held = []

    def pause_upper(route):
        if route.request.post_data_json.get("half") == "UPPER" and not held:
            held.append(route)
        else:
            route.continue_()

    reload_in_flight()
    page.route("**/sources/update", pause_upper)
    with page.expect_request("**/sources/update"):
        sidebar("UPPER")
    shown.evaluate("""group=>{
        const buttons=group.querySelectorAll('button');
        buttons[2].click(); buttons[0].click();
    }""")
    assert len(held) == 1
    with page.expect_response(lambda response: response.url.endswith("/sources/update")
                              and response.request.post_data_json.get("half") == "FULL") as committed:
        held[0].continue_()
    assert committed.value.ok
    page.unroute("**/sources/update", pause_upper)
    check.step("sidebar-rapid-full", lambda: assert_pixels("sidebar-rapid-full", "FULL"))

    row = rows.locator(f'[role="option"][data-layer-id="{layer_id}"]')
    for index, half in enumerate(("UPPER", "LOWER", "FULL", "UPPER", "FULL"), 1):
        step_name = f"properties-{index}-{half.lower()}"
        row.get_by_role("button", name=re.compile(r"^Settings for ")).click()
        dialog = page.get_by_role("dialog", name="Layer properties", exact=True)
        reload_in_flight()
        dialog.get_by_role("button", name=PROPERTY_BUTTONS[half], exact=True).click()
        dialog.get_by_role("button", name="OK", exact=True).click()
        dialog.wait_for(state="hidden")
        check.step(step_name, lambda: assert_pixels(step_name, half))
    assert not cancelled, cancelled
    assert not check.errors and not peer_check.errors, (check.errors, peer_check.errors)
    (output / "results.json").write_text(json.dumps({"status": "passed", "delayMs": 300, "region": region,
                                                    "checks": observations, "cancelled": cancelled}, indent=2) + "\n")


if __name__ == "__main__":
    main()
