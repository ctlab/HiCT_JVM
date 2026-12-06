"""Observe the zero-bin edit oracle at the shared letter-scale grid."""

import json
from contextlib import contextmanager
from pathlib import Path
import sys

from playwright.sync_api import expect, sync_playwright

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from check_zero_bin_edits import FEATURES
from sequence_browser_harness import BrowserCheck, configure_test_api


@contextmanager
def geometry_probe(url, api, data, evidence, gpu=False):
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(channel="chromium", args=[
            "--enable-gpu-rasterization", "--ignore-gpu-blocklist", "--enable-gpu",
            "--use-gl=angle", "--use-angle=vulkan",
        ]) if gpu else playwright.chromium.launch()
        if gpu:
            gpu_page = browser.new_page()
            gpu_page.goto("chrome://gpu")
            gpu_page.wait_for_function("""() => [...document.querySelector('info-view')
                ?.shadowRoot?.querySelectorAll('li') ?? []].some(item =>
                    item.innerText.includes('Rasterization: Hardware accelerated'))""", timeout=15000)
            info = browser.new_browser_cdp_session().send("SystemInfo.getInfo")["gpu"]
            assert info["devices"][0]["vendorId"] in {0x10de, 0x1002, 0x8086}, info
            (evidence / "gpu-device.json").write_text(json.dumps(info, indent=2), encoding="utf8")
            gpu_page.close()
        page = browser.new_page(viewport={"width": 1480, "height": 980})
        page.add_init_script("window.__HICT_BENCHMARK_ENABLED__=true")
        configure_test_api(page, api)
        check = BrowserCheck(page, evidence)
        page.goto(url)
        page.wait_for_function("window.__hictBenchmark")
        check.menu("File", "Join running session")
        # The first tile frame can finish before the asynchronous join restores
        # the workspace. Wait for the join before moving to the letter grid.
        page.get_by_text("Attached to session zero-bin.hict.hdf5", exact=True).wait_for()
        check.settle()
        try:
            yield GeometryProbe(page, check, data, evidence, gpu)
        finally:
            browser.close()


class GeometryProbe:
    def __init__(self, page, check, data, evidence, gpu):
        self.page, self.check, self.evidence = page, check, evidence
        self.gpu = gpu
        fasta = (data / "zero-bin.fa").read_text(encoding="ascii").split(">")
        self.sequences = {entry.splitlines()[0]: "".join(entry.splitlines()[1:]) for entry in fasta if entry}
        self.records = []
        self.pan_samples = {}

    def measure_pan(self, label):
        frames = self.page.evaluate("""() => new Promise(resolve => {
            const map = window.__hictBenchmark.manager().getMap();
            const view = map.getView(), center = view.getCenter().slice(), pixel = view.getResolution();
            const frames = [];
            let previous;
            function pan(now) {
                if (previous !== undefined) frames.push(now - previous);
                previous = now;
                if (frames.length < 90) {
                    const angle = frames.length / 10;
                    view.setCenter([center[0] + 34 * pixel * Math.sin(angle),
                                    center[1] + 22 * pixel * Math.cos(angle)]);
                    requestAnimationFrame(pan);
                } else {
                    view.setCenter(center);
                    resolve(frames);
                }
            }
            requestAnimationFrame(pan);
        })""")
        from check_fine_layer_reversal_browser import percentile
        self.pan_samples[label] = {"frameP95Ms": percentile(frames), "samples": frames}
        if label != "baseline":
            baseline = self.pan_samples["baseline"]["frameP95Ms"]
            self.pan_samples[label]["ratio"] = self.pan_samples[label]["frameP95Ms"] / baseline
        (self.evidence / "letter-pan.json").write_text(json.dumps(self.pan_samples, indent=2), encoding="utf8")
        assert self.pan_samples[label]["frameP95Ms"] <= 50, self.pan_samples[label]
        assert self.pan_samples[label].get("ratio", 1) <= 1.3, self.pan_samples[label]

    def check_regenerate(self):
        page = self.page
        expect(page.locator(".hict-layer-list .edited-joins")).to_have_count(2)
        expect(page.locator(".hict-layer-resolutions button[data-regenerate-layer]")).to_have_count(2)
        page.screenshot(path=self.evidence / "edited-joins.png")
        for filename, title in (("dotplot.hict.hdf5", "Dotplot from current assembly"),
                                ("moddotplot.hict.hdf5", "ModDotPlot")):
            row = page.locator(".hict-layer-list .hict-layer[data-layer-id]").filter(
                has=page.get_by_text(filename, exact=True))
            if title == "ModDotPlot":
                layer_id = row.get_attribute("data-layer-id")
                page.locator(f'.hict-layer-resolutions [data-regenerate-layer="{layer_id}"]').click()
            else:
                row.get_by_role("button", name="Regenerate…").click()
            dialog = page.get_by_role("dialog", name=title, exact=True)
            expect(dialog.locator("#moddotplot-scope")).to_have_value("selection")
            expect(dialog.locator("#sequence-overlay-resolutions")).to_have_value("50, 250, 12000")
            dialog.locator("header").get_by_role("button", name="Close").click()

    def check_generation_restored(self):
        self.page.evaluate("() => window.__hictBenchmark.manager().viewAndLayersManager.refreshRegisteredLayers()")
        expect(self.page.locator(".hict-layer-list .edited-joins")).to_have_count(0)
        expect(self.page.locator(".hict-layer-resolutions button[data-regenerate-layer]")).to_have_count(0)

    def observe(self, label, axis, _response):
        page = self.page
        visible = [(piece, raw, compact) for piece, raw, compact in axis.positions() if compact is not None]
        # The oracle supplies the expected compact position for the second visible
        # piece. A hidden fragment can precede it without consuming screen space.
        _, raw, compact = visible[1]
        letters = axis.sequence(self.sequences, compact=True)
        cleared = page.evaluate("""async ([bp]) => {
            const m = window.__hictBenchmark.manager();
            const l = m.viewAndLayersManager;
            const attached = await m.networkManager.requestManager.attachSession();
            m.eventManager.applyAssemblyInfo(attached.response.assemblyInfo);
            const previousBasesVisible = [...document.querySelectorAll('canvas.sequence-axis')]
                .some(axis => axis.dataset.bases);
            await l.refreshRegisteredLayers();
            await m.linearTrackManager.refreshTrackList();
            const coordinateBase = l.coordinateBaseBp;
            l.restoreViewPosition({centerBp:[bp, bp], resolution:1/(20*coordinateBase)});
            m.getMap().renderSync();
            await m.linearTrackManager.render();
            return !previousBasesVisible;
        }""", [raw])
        assert cleared, (label, "The sequence strip still displays the previous assembly after refresh")
        self.check.settle()
        page.wait_for_function("""() => {
            const api = window.__hictBenchmark.manager().networkManager.requestManager;
            const strip = document.querySelector('canvas.sequence-axis.horizontal')?.dataset;
            return strip?.bases && strip.sequenceRevision === String(api.sequenceRevision);
        }""")
        sample = page.evaluate("""() => {
            const b = window.__hictBenchmark, m = b.manager(), map = m.getMap();
            const layerManager = m.viewAndLayersManager, descriptor = layerManager.currentViewState.resolutionDesciptor;
            const base = layerManager.coordinateBaseBp;
            const center = map.getView().getCenter();
            const strip = document.querySelector('canvas.sequence-axis.horizontal')?.dataset;
            const shapes = b.vectorGeometry();
            const layers = map.getLayers().getArray().filter(l => l.getVisible() && l.get('layerId'));
            const boundaries = map.getLayers().getArray().flatMap(l => {
                if (!l.getVisible()) return [];
                return (l.getSource()?.getFeatures?.() ?? []).flatMap(f => {
                    const type = f.get('trackType');
                    if (type !== 'contigBorders' && type !== 'scaffoldBorders') return [];
                    const extent = f.getGeometry()?.getExtent();
                    return extent ? [{type, source:f.get('contigDescriptor')?.contigSourceName, bp:extent[0]*base}] : [];
                });
            });
            const snapshot = m.linearTrackManager.lastRenderedSnapshot.horizontal;
            return {grid:descriptor.displayGrid, center:center.map(value=>value*base),
                first:Number(strip?.firstBp), bases:strip?.bases, size:map.getSize(),
                layers:layers.map(layer => {
                    const tileGrid = layer.getSource().getTileGrid();
                    return {id:layer.get('layerId'), resolution:tileGrid.getResolution(0)*base,
                        tile:tileGrid.getTileCoordForCoordAndZ(center,0).slice(1)};
                }),
                boundaries, shapes, tracks:snapshot?.tracks.map(track=>track.name) ?? [],
                features:snapshot?.featureHits.map(hit=>({start:hit.axisStart,end:hit.axisEnd})) ?? [],
                outlines:[...document.querySelectorAll('.dotplot-region-outlines [data-fragment]')]
                    .map(e=>e.dataset.bounds.split(',').map(Number))
            };
        }""")
        self.records.append({"step": label, "expectedCenterBp": compact, **sample})
        (self.evidence / "browser-coordinates.json").write_text(json.dumps(self.records, indent=2), encoding="utf8")
        if label == "split-in-fine-bin":
            self.check_regenerate()
        if self.gpu and label in {"baseline", "reverse-scaffold", "split-in-fine-bin"}:
            self.measure_pan(label)
        assert sample["grid"] == "SEQUENCE_BP" and abs(sample["center"][0] - compact) <= .5, sample
        assert abs(sample["center"][1] + compact) <= .5, sample
        assert sample.get("bases"), sample
        first = sample["first"]
        assert sample["bases"] == letters[first:first + len(sample["bases"])], (label, sample)
        assert len(sample["layers"]) == 3 and all(layer["resolution"] == 1 for layer in sample["layers"]), sample
        assert len({tuple(layer["tile"]) for layer in sample["layers"]}) == 1, sample
        assert any(edge["type"] == "contigBorders" and abs(edge["bp"] - compact) <= .5
                   for edge in sample["boundaries"]), sample
        assert all(edge["source"] != "unplaced" for edge in sample["boundaries"]), sample
        assert {"Oracle Feature Tracks", "Oracle Coverage", "Oracle Density"} <= set(sample["tracks"]), sample
        width = sample["size"][0]
        expected_hits = []
        for source, low, high in FEATURES.values():
            for start, end in axis.project(source, low, high, compact=True):
                left = max(0, (start - compact) * 20 + width / 2)
                right = min(width, (end - compact) * 20 + width / 2)
                if right > left:
                    expected_hits.append((left, right))
        for left, right in expected_hits:
            assert any(abs(hit["start"] - left) <= 1 and abs(hit["end"] - right) <= 1
                       for hit in sample["features"]), (label, left, right, sample["features"])
        assert all(any(abs(hit["start"] - left) <= 1 and abs(hit["end"] - right) <= 1
                       for left, right in expected_hits) for hit in sample["features"]), (label, sample["features"])
        assert all(shape["width"] <= 3 * shape.get("viewport", sample["size"])[0] + 1
                   and shape["height"] <= 3 * shape.get("viewport", sample["size"])[1] + 1
                   for shape in sample["shapes"]), sample
        assert all(0 <= box[0] <= box[2] <= sample["size"][0] + 1
                   and 0 <= box[1] <= box[3] <= sample["size"][1] + 1 for box in sample["outlines"]), sample
