#!/usr/bin/env python3
"""Measure actual sequence glyph spacing and count at three device pixel ratios."""

import argparse
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import subprocess
import threading

from playwright.sync_api import TimeoutError as PlaywrightTimeoutError, sync_playwright

from sequence_browser_harness import BrowserCheck, HictTestServer, configure_test_api


AXIS = "canvas.sequence-axis.horizontal"
MEASURE = """() => {
    const context = CanvasRenderingContext2D.prototype;
    const fillText = context.fillText, fillRect = context.fillRect;
    const rows = new Map();
    window.sequenceGlyphs = rows;
    context.fillRect = function (...args) {
        if (this.canvas.matches("canvas.sequence-axis.horizontal") && args[0] === 0 && args[1] === 0) {
            rows.clear();
        }
        return fillRect.apply(this, args);
    };
    context.fillText = function (text, x, y, ...rest) {
        if (this.canvas.matches("canvas.sequence-axis.horizontal") && /^[ACGTNWRYSKMBDHVX]$/.test(text)) {
            const glyph = this.measureText(text);
            if (!rows.has(y)) rows.set(y, []);
            rows.get(y).push({ x, left: x - glyph.actualBoundingBoxLeft, right: x + glyph.actualBoundingBoxRight });
        }
        return fillText.call(this, text, x, y, ...rest);
    };
}"""


def focus(page, spacing):
    page.evaluate("""spacing => {
        const manager = window.__hictBenchmark.manager();
        const layers = manager.viewAndLayersManager;
        layers.restoreViewPosition({
            centerBp: [2000, 2000],
            resolution: 1 / (spacing * layers.coordinateBaseBp),
            rotation: 0
        });
        manager.getMap().renderSync();
    }""", spacing)


def measure(page, spacing):
    try:
        page.wait_for_function("""spacing => {
            const row = [...window.sequenceGlyphs.values()][0];
            const axis = document.querySelector('canvas.sequence-axis.horizontal');
            return row?.length > 10 && Math.abs(row[1].x - row[0].x - spacing) < .01
                && Math.abs(axis.width - axis.clientWidth * window.devicePixelRatio) <= 1;
        }""", arg=spacing)
    except PlaywrightTimeoutError as error:
        painted = page.evaluate("""() => {
            const row = [...window.sequenceGlyphs.values()][0] ?? [];
            const axis = document.querySelector('canvas.sequence-axis.horizontal');
            const manager = window.__hictBenchmark.manager();
            return { glyphs: row.length, firstXs: row.slice(0, 4).map(glyph => glyph.x),
                dpr: window.devicePixelRatio, clientWidth: axis?.clientWidth, backingWidth: axis?.width,
                font: axis?.dataset.letterFont, resolution: manager.getView().getResolution() };
        }""")
        raise AssertionError(f"No rendered sequence row at {spacing} CSS px per base: {painted}") from error
    return page.locator(AXIS).evaluate("""axis => {
        const row = [...window.sequenceGlyphs.values()][0];
        const width = axis.getBoundingClientRect().width;
        const start = (width - 1000) / 2;
        const glyphs = row.filter(glyph => glyph.x >= start && glyph.x < start + 1000);
        const previousFont = "bold 14px 'HiCT Sans', sans-serif";
        const context = document.createElement('canvas').getContext('2d');
        context.font = previousFont;
        const previousThreshold = Math.max(...[..."ACGTNW"].map(base => context.measureText(base).width)) + 3;
        return {
            count: glyphs.length, width, clientWidth: axis.clientWidth, backingWidth: axis.width,
            overlap: glyphs.slice(1).some((glyph, i) => glyph.left < glyphs[i].right - 1e-6),
            font: axis.dataset.letterFont, fontPx: +axis.dataset.letterFontPx,
            threshold: +axis.dataset.letterThreshold, previousThreshold
        };
    }""")


def check_dpr(browser, url, api, output, dpr, gpu):
    page = browser.new_page(viewport={"width": 1760, "height": 1040}, device_scale_factor=dpr)
    try:
        page.add_init_script("window.__HICT_BENCHMARK_ENABLED__=true")
        page.add_init_script(f"({MEASURE})();")
        configure_test_api(page, api)
        check = BrowserCheck(page, output)
        page.goto(url)
        check.menu("File", "Join running session")
        page.get_by_text("Attached to session sequence.hict.hdf5", exact=True).wait_for()
        check.settle()
        focus(page, 20)
        full = measure(page, 20)
        assert full["count"] == 50 and full["fontPx"] == 14, full
        threshold = full["threshold"]
        assert 0 < threshold <= 6.5, full
        focus(page, threshold * .8)
        page.locator(AXIS).wait_for(state="hidden")
        focus(page, threshold * 1.003)
        dense = measure(page, threshold * 1.003)
        assert dense["width"] >= 1000 and dense["fontPx"] >= 8, dense
        assert dense["count"] >= 2 * int(1000 / full["previousThreshold"]), dense
        assert not dense["overlap"] and abs(dense["backingWidth"] - dpr * dense["width"]) <= 2, dense
        if dpr in (1, 2):
            page.locator(AXIS).screenshot(path=str(output / f"letters-dpr-{dpr}.png"))
        for multiplier in (.95, 1.05, .95):
            focus(page, threshold * multiplier)
            assert page.locator(AXIS).is_visible(), multiplier
            assert not measure(page, threshold * multiplier)["overlap"], multiplier
        if gpu:
            focus(page, threshold * 1.003)
            rectangle = page.locator(AXIS).bounding_box()
            x = rectangle["x"] + rectangle["width"] / 2
            y = rectangle["y"] + rectangle["height"] / 2
            page.mouse.move(x, y)
            page.evaluate("""() => {
                window.panFrames = [];
                requestAnimationFrame(function frame(time) {
                    if (!window.panFrames) return;
                    window.panFrames.push(time);
                    requestAnimationFrame(frame);
                });
            }""")
            page.mouse.down()
            page.mouse.move(x - 240, y, steps=120)
            page.mouse.up()
            frames = page.evaluate("""() => {
                const frames = window.panFrames;
                window.panFrames = null;
                return frames.slice(1).map((time, i) => time - frames[i]).sort((a, b) => a - b);
            }""")
            assert len(frames) >= 30, frames
            dense["frameP95Ms"] = frames[int(.95 * (len(frames) - 1))]
            assert dense["frameP95Ms"] <= 50, dense
        assert not check.errors, check.errors
        return {"dpr": dpr, "dense": dense, "full": full}
    finally:
        page.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("jar", "webui", "data-dir", "output"):
        parser.add_argument("--" + name, required=True, type=Path)
    parser.add_argument("--gpu", action="store_true", help="Require hardware rasterization and enforce the frame budget")
    args = parser.parse_args()
    data, output = args.data_dir.resolve(), args.output.resolve()
    if not data.is_relative_to("/tmp"):
        parser.error("Use a disposable data directory under /tmp")
    data.mkdir(parents=True)
    output.mkdir(parents=True)
    with (output / "fixture.log").open("w") as log:
        subprocess.run(["java", "--class-path", str(args.jar.resolve()),
                        str(Path(__file__).with_name("SequenceViewBrowserFixture.java")), str(data)],
                       stdout=log, stderr=subprocess.STDOUT, check=True)
    http = ThreadingHTTPServer(("127.0.0.1", 0), partial(SimpleHTTPRequestHandler, directory=args.webui.resolve()))
    threading.Thread(target=http.serve_forever, daemon=True).start()
    try:
        with HictTestServer(args.jar, data, output / "server.log") as app, sync_playwright() as playwright:
            app.http("/open", {"filename": "sequence.hict.hdf5"})
            app.http("/link_fasta", {"fastaFilename": "sequence.fa"})
            if args.gpu:
                browser = playwright.chromium.launch(channel="chromium", args=[
                    "--enable-gpu-rasterization", "--ignore-gpu-blocklist", "--enable-gpu",
                    "--use-gl=angle", "--use-angle=vulkan"
                ])
                gpu_page = browser.new_page()
                gpu_page.goto("chrome://gpu")
                gpu_page.wait_for_function("""() => [...document.querySelector('info-view')
                    ?.shadowRoot?.querySelectorAll('li') ?? []].some(item =>
                        item.innerText.includes('Rasterization: Hardware accelerated'))""", timeout=15000)
                gpu_info = browser.new_browser_cdp_session().send("SystemInfo.getInfo")["gpu"]
                assert gpu_info["devices"][0]["vendorId"] in {0x10DE, 0x1002, 0x8086}, gpu_info
                (output / "gpu-device.json").write_text(json.dumps(gpu_info, indent=2))
                gpu_page.close()
            else:
                browser = playwright.chromium.launch(headless=True)
            url = f"http://127.0.0.1:{http.server_port}/"
            results = [check_dpr(browser, url, app.url, output, dpr, args.gpu) for dpr in (1, 1.5, 2)]
            (output / "results.json").write_text(json.dumps(results, indent=2) + "\n")
            browser.close()
    finally:
        http.shutdown()
        http.server_close()


if __name__ == "__main__":
    main()
