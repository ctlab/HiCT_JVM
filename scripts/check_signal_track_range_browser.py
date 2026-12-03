#!/usr/bin/env python3
"""Check range chips, numerical axes, hover and figure rendering for real signal tracks."""

import argparse
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import subprocess
import sys
import threading
import time

from playwright.sync_api import expect, sync_playwright

from sequence_browser_harness import HictTestServer, configure_test_api


CANVAS_RECORDER = """(() => {
  const prototype = CanvasRenderingContext2D.prototype;
  const fillText = prototype.fillText;
  const clearRect = prototype.clearRect;
  window.trackAxisLabels = {};
  window.exportAxisLabels = [];
  const axis = context => context.canvas.parentElement?.id;
  prototype.clearRect = function (...args) {
    if (axis(this)?.endsWith("igv-track-div")) window.trackAxisLabels[axis(this)] = [];
    return Reflect.apply(clearRect, this, args);
  };
  prototype.fillText = function (text, x, y, maxWidth) {
    if (this.font.includes("600 11px HiCT Sans") || this.font.includes('600 11px "HiCT Sans"')) {
      const name = axis(this);
      if (name?.endsWith("igv-track-div") || (window.recordAxisExport && !this.canvas.isConnected)) {
        const rectangle = this.canvas.getBoundingClientRect();
        const sx = rectangle.width / this.canvas.width || 1, sy = rectangle.height / this.canvas.height || 1;
        const natural = this.measureText(text).width;
        const width = maxWidth === undefined ? natural : Math.min(natural, maxWidth);
        const left = this.textAlign === "right" ? x - width : this.textAlign === "center" ? x - width / 2 : x;
        const entry = {text, x: rectangle.left + left * sx, y: rectangle.top + y * sy, width: width * sx, height: 11 * sy};
        if (name) (window.trackAxisLabels[name] ??= []).push(entry);
        else window.exportAxisLabels.push(entry);
      }
    }
    Reflect.apply(fillText, this, maxWidth === undefined ? [text, x, y] : [text, x, y, maxWidth]);
  };
})();"""


class QuietFiles(SimpleHTTPRequestHandler):
    def log_message(self, *_):
        pass


def intersects(a, b):
    return a["x"] < b["x"] + b["width"] and b["x"] < a["x"] + a["width"] and \
        a["y"] < b["y"] + b["height"] and b["y"] < a["y"] + a["height"]


def main():
    import pyBigWig

    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("jar", "webui", "data-dir", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    args = parser.parse_args()
    data, output = args.data_dir.resolve(), args.output.resolve()
    for path in (data, output):
        assert path.is_relative_to("/tmp")
        path.mkdir(parents=True, exist_ok=False)
    scripts = Path(__file__).resolve().parent
    fixture = scripts.parent / "src/test/java/ru/itmo/ctlab/hict/fixtures/ReinforcementHdf5Fixture.java"
    with (output / "fixture.log").open("w") as log:
        subprocess.run(["java", "--class-path", str(args.jar.resolve()), str(fixture), str(data)],
                       check=True, stdout=log, stderr=subprocess.STDOUT)
        subprocess.run([sys.executable, str(scripts / "prepare_reinforcement_sources.py"), "--data-dir", str(data)],
                       check=True, stdout=log, stderr=subprocess.STDOUT)
    with pyBigWig.open(str(data / "signal.bw"), "w") as writer:
        writer.addHeader([("tiny", 20)])
        writer.addEntries(["tiny"] * 3, [0, 7, 12], ends=[2, 10, 14], values=[2., 4., 8.5])
    (data / "signal.bedGraph").write_text("track type=bedGraph\ntiny 0 4 -2.75\ntiny\t8\t12\t9.5\n")
    (data / "signed.bdg").write_text("tiny 0 4 -2.75\n")

    web = ThreadingHTTPServer(("127.0.0.1", 0), partial(QuietFiles, directory=args.webui.resolve()))
    url = f"http://127.0.0.1:{web.server_port}/"
    threading.Thread(target=web.serve_forever, daemon=True).start()
    receipts = []
    try:
        with HictTestServer(args.jar, data, output / "server.log") as server, sync_playwright() as playwright:
            browser = playwright.chromium.launch()
            filename = "tiny-weighted.hict.hdf5"
            weights_name, signal_name = "Map weights (primary map)", "BigWig signal"
            request = {"unit": "BP", "startBP": 0, "endBP": 20, "widthPx": 5, "bpResolution": 4}
            server.http("/open", {"filename": filename})
            bedgraph = json.loads(server.http("/tracks/open", {"filename": "signal.bedGraph"}))
            deadline = time.monotonic() + 12
            while True:
                results = json.loads(server.http("/tracks/query_1d", request))
                values = [value["value"] for value in results["tracks"][0]["bins"] if value["count"] > 0]
                if values or time.monotonic() >= deadline:
                    break
                time.sleep(.1)
            assert values and min(values) == -2.75 and max(values) == 9.5, results
            assert bedgraph["renderStyle"] == "SIGNAL", bedgraph
            assert "signed.bdg" in json.loads(server.http("/tracks/list_files", {}))
            server.http("/close", {})

            for scale in (1, 2):
                page = browser.new_page(viewport={"width": 1440, "height": 1000}, device_scale_factor=scale)
                configure_test_api(page, server.url, auto_attach=True)
                page.add_init_script("window.__HICT_BENCHMARK_ENABLED__ = true;")
                page.add_init_script(CANVAS_RECORDER)
                errors = []
                page.on("pageerror", lambda error: errors.append(str(error)))
                page.goto(url)
                page.evaluate("([file,api]) => window.__hictBenchmark.open(file,api)", [filename, server.url])
                page.evaluate("""async ([weights, signal]) => {
                  const manager = window.__hictBenchmark.manager().linearTrackManager;
                  await manager.openCoolerWeightsTrack(weights, "PRIMARY", "FILE");
                  await manager.openTrack("signal.bw", signal);
                }""", [weights_name, signal_name])
                deadline = time.monotonic() + 12
                while True:
                    server_data = json.loads(server.http("/tracks/query_1d", request))["tracks"]
                    if all(track["bins"] for track in server_data) or time.monotonic() >= deadline:
                        break
                    time.sleep(.1)
                assert {item["name"] for item in server_data} == {weights_name, signal_name}
                assert all(track["bins"] for track in server_data), server_data

                for axis in ("horizontal", "vertical"):
                    host = page.locator(f"#{axis}-igv-track-div")
                    for track in server_data:
                        maximum = max(float(value["value"]) for value in track["bins"])
                        label = f"{maximum:g}"
                        chip = host.get_by_role("button", name=f"Range for {track['name']}: 0 – {label} · auto", exact=True)
                        expect(chip).to_be_visible(timeout=12000)
                        canvas_id = f"{axis}-igv-track-div"
                        page.wait_for_function("""({id,value}) => {
                          const rows=window.trackAxisLabels[id] ?? [];
                          return rows.some(row=>row.text===value) && rows.some(row=>row.text==="0");
                        }""", arg={"id": canvas_id, "value": label})
                    boxes = page.evaluate("(id) => window.trackAxisLabels[id]", canvas_id)
                    controls = host.locator(".track-close-button, .track-signal-range").all()
                    for label in boxes:
                        assert all(not intersects(label, control.bounding_box()) for control in controls), (axis, label)
                    bound = host.bounding_box()
                    if axis == "horizontal":
                        assert all(label["x"] - bound["x"] < 90 for label in boxes)
                    else:
                        assert all(label["y"] - bound["y"] < 100 for label in boxes)
                    receipts.append({"scale": scale, "axis": axis, "labels": boxes})
                    host.screenshot(path=str(output / f"{axis}-{scale}x.png"))

                hover = page.evaluate("""trackName => {
                  const manager = window.__hictBenchmark.manager().linearTrackManager;
                  const element = document.querySelector("#horizontal-igv-track-div");
                  const host = element.getBoundingClientRect();
                  const state = manager.lastRenderedSnapshot.horizontal;
                  const index = state.tracks.findIndex(track => track.name === trackName);
                  const lane = state.laneBounds[index];
                  for (let y = lane.start + 22; y < lane.end - 6; y += 2) {
                    for (let x = 15; x < host.width - 30; x += 2) {
                      const hit = manager.getTrackHoverAt("horizontal", x, y);
                      const target = document.elementFromPoint(host.left + x, host.top + y);
                      if (hit?.kind === "signal" && hit.value > 0 && element.contains(target)
                          && !target.closest(".track-lane-divider, .track-signal-range, .track-close-button")) {
                        return [host.left + x, host.top + y];
                      }
                    }
                  }
                  return null;
                }""", weights_name)
                assert hover, "No visible weighted bin"
                page.mouse.move(*hover)
                hover_text = page.locator(".feature-meta").filter(has_text=" · weight ")
                expect(hover_text).to_be_visible()
                hover_value = hover_text.inner_text().strip()
                assert hover_value.startswith("tiny:") and "–" in hover_value, hover_value

                page.locator("#horizontal-igv-track-div").get_by_role("button", name=f"Range for {signal_name}: 0 – 8.5 · auto").click()
                dialog = page.get_by_role("dialog", name="1D tracks")
                control = dialog.get_by_role("combobox", name=f"Range for {signal_name}", exact=True)
                expect(control).to_be_focused()
                with page.expect_response("**/tracks/update") as mode_saved:
                    control.select_option("manual")
                assert mode_saved.value.ok and mode_saved.value.json()["rangeAuto"] is False
                maximum = dialog.get_by_role("spinbutton", name=f"Maximum for {signal_name}", exact=True)
                with page.expect_response("**/tracks/update") as max_saved:
                    maximum.fill("10000")
                    maximum.press("Enter")
                assert max_saved.value.ok and max_saved.value.json()["rangeMax"] == 10000, max_saved.value.text()
                minimum = dialog.get_by_role("spinbutton", name=f"Minimum for {signal_name}", exact=True)
                with page.expect_response("**/tracks/update") as min_saved:
                    minimum.fill("1")
                    minimum.press("Enter")
                assert min_saved.value.ok and min_saved.value.json()["rangeMin"] == 1, min_saved.value.text()
                with page.expect_response("**/tracks/update") as log_saved:
                    dialog.get_by_role("button", name=f"Log for {signal_name}", exact=True).click()
                assert log_saved.value.ok and log_saved.value.json()["logScale"] is True, log_saved.value.text()
                dialog.get_by_role("button", name="Close manager", exact=True).click()
                fixed_chip = page.locator("#horizontal-igv-track-div").get_by_role("button",
                    name=f"Range for {signal_name}:", exact=False)
                expect(fixed_chip).to_have_text("1 – 10,000 · log10 · fixed")

                page.evaluate("""async () => {
                  window.recordAxisExport = true;
                  await window.__hictBenchmark.manager().linearTrackManager.renderFullExtentCanvasForExport(
                    "horizontal", { bpResolution: 4, startPx: 0, endPx: 300, trackPanelSizePx: 140 });
                  window.recordAxisExport = false;
                }""")
                assert page.evaluate("['0','1','10,000'].every(text => window.exportAxisLabels.some(row => row.text === text))")
                receipts.append({"scale": scale, "hover": hover_value, "exportLabels": page.evaluate("window.exportAxisLabels")})
                assert not errors, errors
                page.close()
                server.http("/close", {})
            browser.close()
    finally:
        web.shutdown()
        web.server_close()
    (output / "results.json").write_text(json.dumps(receipts, indent=2))
    print("Numeric track axes, range controls, common figure renderer and signed bedGraph passed at 1× and 2×.")


if __name__ == "__main__":
    main()
