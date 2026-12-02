#!/usr/bin/env python3
"""Check aligned overlay landmarks in native and base-pair views after reverse and Undo."""

import argparse
import sys
import tempfile
from collections import Counter
import io
import json
from pathlib import Path
import random
from urllib.parse import parse_qs, urlencode, urlsplit

import h5py
from PIL import Image
from playwright.sync_api import expect, sync_playwright

from sequence_analysis.overlay_store import OverlayWriter
from sequence_browser_harness import BrowserCheck, configure_test_api


CHROMOSOME_LENGTH = 400_000
LEVELS = (100, 200)
ONE = 396_050
TWO = 402_150
MOVED_ONE = CHROMOSOME_LENGTH - 1 - ONE


def physical_bin(source, resolution, position):
    chromosome, local = divmod(position, CHROMOSOME_LENGTH)
    ordinal = local // resolution
    root = source[f"resolutions/{resolution}"]
    for source_id, basis_index in root["contigs/atl"][:]:
        if source_id != chromosome:
            continue
        stripe, start, end, direction = root["atl/basis_atu"][basis_index]
        if ordinal < end - start:
            assert direction == 1, "The fixture's original ATUs must run forward"
            return int(stripe), int(start + ordinal)
        ordinal -= end - start
    raise AssertionError(f"Fixture landmark outside chromosome {chromosome}")


def fixtures(data, multi_contig_scaffold=False):
    source = data / "structural.hict.hdf5"
    temp_root = Path(tempfile.gettempdir()).resolve() if sys.platform == "win32" else Path("/tmp")
    assert data == data.resolve() and data.is_relative_to(temp_root) and not source.is_symlink()
    fasta = data / "reversal.fa"
    random_bases = random.Random(217)
    alphabet = bytes(b"ACGT"[index % 4] for index in range(256))
    names = ("one", "two", "three", "four")
    with fasta.open("xb") as stream:
        for name in names:
            stream.write(f">{name}\n".encode())
            seq = random_bases.randbytes(CHROMOSOME_LENGTH).translate(alphabet)
            for start in range(0, len(seq), 80):
                stream.write(seq[start:start + 80] + b"\n")
    agp = data / "reversal.agp"
    with agp.open("x") as stream:
        for index, name in enumerate(names):
            joined = multi_contig_scaffold and index >= 2
            scaffold = "scf_three_four" if joined else f"scf_{name}"
            part = index - 1 if joined else 1
            start = (part - 1) * CHROMOSOME_LENGTH
            stream.write(f"{scaffold}\t{start + 1}\t{start + CHROMOSOME_LENGTH}\t{part}\tW\t"
                         f"{name}\t1\t{CHROMOSOME_LENGTH}\t+\n")
    with h5py.File(source) as template:
        assert list(template["contig_info/contig_name"].asstr()[:]) == list(names)
        for kind, unit, values in (
            ("dotplot", "alignment_sample_count", [[5, 2], [2, 7]]),
            ("moddotplot", "identity_percent", [[99, 91], [91, 96]]),
        ):
            settings = dict(kind=kind, parameters=dict(k=21, identity=80))
            with OverlayWriter(source, data / f"reversal-{kind}.hict.hdf5", LEVELS, settings, unit=unit,
                               scale=1) as writer:
                for resolution in LEVELS:
                    axis = [physical_bin(template, resolution, pos) for pos in (ONE, TWO)]
                    writer.record_coverage(resolution, axis, axis, dict(fixture=True))
                    writer.patch(resolution, axis, axis, values)


def run(args):
    args.output.mkdir(parents=True, exist_ok=True)
    fixtures(args.data_dir, multi_contig_scaffold=True)
    records = []
    entry_points = []
    tile_errors = []
    tiles = []
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        page = browser.new_page(viewport={"width": 1440, "height": 900})
        configure_test_api(page, args.api)
        page.add_init_script("window.__HICT_BENCHMARK_ENABLED__=true")
        check = BrowserCheck(page, args.output)

        def post(path, payload):
            response = page.request.post(args.api + path, data=payload)
            assert response.ok, (path, response.status, response.text())
            return response.json()

        def record_tile(response):
            path = urlsplit(response.url)
            if path.path != "/get_tile":
                return
            params = {name: values[0] for name, values in parse_qs(path.query).items()}
            if not response.ok:
                tile_errors.append((response.status, params))
                return
            if response.headers.get("x-hict-cancelled") != "true":
                tiles.append(params)

        page.on("response", record_tile)
        post("/open", {"filename": "structural.hict.hdf5"})
        post("/load_agp", {"agpFilename": "reversal.agp"})
        post("/link_fasta", {"fastaFilename": "reversal.fa"})
        post("/secondary/open", {"filename": "reversal-moddotplot.hict.hdf5"})
        post("/sequence/overlays/open", {"filename": "reversal-dotplot.hict.hdf5"})
        both = {row["kind"]: row["id"] for row in post("/sources/list", {})["sources"] if not row["assembly"]}
        assert set(both) == {"DOTPLOT", "MODDOTPLOT"}, both
        for layer in both.values():
            post("/sources/update", {"id": layer, "half": "FULL"})

        def pixel(source, x, y, resolution, letters):
            query = dict(source=source, half="full", bpResolution=resolution, format="PNG_BY_PIXELS", rows=1, cols=1)
            if letters:
                query.update(row=y, col=x, sequenceScale="true")
            else:
                query.update(row=y // resolution, col=x // resolution, gridBpResolution=resolution)
            response = page.request.get(args.api + "/get_tile?" + urlencode(query))
            assert response.ok, response.text()
            assert response.headers["x-hict-tile-native-bp"] == str(resolution)
            assert response.headers["x-hict-tile-path"] == ("sequence-bp" if letters else "projected")
            assert float(response.headers["x-hict-tile-ms"]) < 300
            with Image.open(io.BytesIO(response.body())) as image:
                return image.convert("RGBA").getpixel((0, 0))

        def navigate(bp):
            page.evaluate("""([resolution,bp])=>{
                const m=window.__hictBenchmark.manager(), l=m.viewAndLayersManager;
                l.restoreViewPosition({centerBp:[bp+.5,bp+.5],resolution:resolution/l.coordinateBaseBp});
                m.getMap().renderSync();
            }""", bp)
            page.wait_for_function("""([scale, ids]) => {
                const m = window.__hictBenchmark.manager(), l = m.viewAndLayersManager;
                const map = m.getMap(), view = map.getView();
                if (view.getAnimating()) return false;
                map.renderSync();
                const entries = l.inspectLayersAt(view.getCenter());
                return ids.every(id => entries.some(entry => entry.layer.id === id
                    && entry.state === "loaded"
                    && (entry.sample?.metadata?.path === "sequence-bp") === (scale < 1)));
            }""", arg=[bp[0], list(both.values())])

        def observe(phase, reversed_one, original):
            expected = MOVED_ONE if reversed_one else ONE
            empty = ONE if reversed_one else MOVED_ONE
            for scale, center in ((200, CHROMOSOME_LENGTH), (100, CHROMOSOME_LENGTH),
                                  (0.05, TWO), (0.05, expected)):
                navigate([scale, center])
            page.locator("canvas.sequence-axis.horizontal").wait_for(state="visible")
            for kind, identifier in both.items():
                for resolution in LEVELS:
                    for letters in (False, True):
                        actual = tuple(pixel(identifier, *point, resolution, letters) for point in
                                       ((expected, expected), (TWO, TWO), (TWO, expected), (expected, TWO)))
                        missing = pixel(identifier, empty, empty, resolution, letters)
                        key = (kind, resolution, letters)
                        if phase == "before":
                            assert all(value[3] > 0 for value in actual), (key, actual)
                            original[key] = actual
                        else:
                            assert actual == original[key], (phase, key, actual, original[key])
                        assert missing[3] == 0, (phase, key, missing)
                        records.append(dict(phase=phase, layer=kind, bp=resolution, letters=letters, pixels=actual))
            page.locator("#hic-contact-map").screenshot(path=str(args.output / f"{phase}.png"))

        def reverse():
            page.evaluate("""n=>window.__hictBenchmark.manager().viewAndLayersManager.selectEntityRangeByBp(0,n)""",
                          CHROMOSOME_LENGTH)
            with page.expect_response("**/reverse_selection_range") as edit:
                page.get_by_role("button", name="Reverse Selection", exact=True).click()
            assert edit.value.ok, edit.value.text()
            check.settle()

        def undo():
            with page.expect_response("**/assembly/history/restore") as edit:
                page.get_by_role("button", name="Undo", exact=True).click()
            assert edit.value.ok, edit.value.text()
            check.settle()
            return edit.value.json()

        def verify_entry_points():
            sources = post("/sources/list", {})["sources"]
            selected = page.get_by_role("region", name="Layers", exact=True)
            for source in sources:
                row = selected.locator(f'[data-layer-id="{source["id"]}"]')
                row.locator(".thumb").click()
                expect(row).to_have_attribute("aria-selected", "true")
                for kind, (start, end) in {
                    "contig": (800_000, 1_200_000),
                    "scaffold": (800_000, 1_600_000),
                    "multi-scaffold": (0, 800_000),
                }.items():
                    for entry in ("toolbar", "menu", "context", "keyboard"):
                        bp = (start + end) // 2
                        navigate([200, bp])
                        at = page.evaluate("""([start, end, expand]) => {
                            const m = window.__hictBenchmark.manager();
                            const map = m.getMap();
                            m.viewAndLayersManager.selectEntityRangeByBp(start, end, {expand});
                            const bounds = map.getViewport().getBoundingClientRect();
                            const point = map.getPixelFromCoordinate(map.getView().getCenter());
                            return [bounds.x + point[0], bounds.y + point[1]];
                        }""", [start, end, kind != "contig"])
                        expected_range = {"startBP": start, "endBP": end}
                        assert page.evaluate("""() => window.__hictBenchmark.manager()
                            .viewAndLayersManager.getSelectedEntityRange()""") == expected_range
                        with page.expect_response("**/reverse_selection_range") as edit:
                            if entry == "toolbar":
                                page.get_by_role("button", name="Reverse Selection", exact=True).click()
                            elif entry == "menu":
                                check.menu("Assembly", "Reverse selection")
                            elif entry == "context":
                                page.mouse.click(*at, button="right")
                                menu = page.get_by_role("menu", name="Assembly actions", exact=True)
                                menu.get_by_role("menuitem", name="Reverse selection", exact=True).click()
                            else:
                                page.keyboard.press("Shift+R")
                        assert edit.value.ok, edit.value.text()
                        payload = edit.value.request.post_data_json
                        assert {key: payload[key] for key in expected_range} == expected_range, payload
                        assert payload.get("exactContig", False) == (kind == "contig"), payload
                        names = ["one", "two", "three", "four"]
                        first, last = start // CHROMOSOME_LENGTH, end // CHROMOSOME_LENGTH
                        expected = ([(name, 1) for name in names[:first]]
                                    + [(name, 0) for name in reversed(names[first:last])]
                                    + [(name, 1) for name in names[last:]])
                        changed = edit.value.json()["assemblyInfo"]
                        assert [(contig[1], contig[5]) for contig in changed["contigs"]] == expected, changed
                        check.settle()
                        restored = undo()["assemblyInfo"]
                        assert [(contig[1], contig[5]) for contig in restored["contigs"]] == [
                            (name, 1) for name in names
                        ], restored
                        entry_points.append(dict(source=source["kind"], selection=kind, entry=entry,
                                                 startBp=start, endBp=end))

        def rendered_levels():
            return page.evaluate("""() => {
                const manager = window.__hictBenchmark.manager();
                const map = manager.getMap();
                return Object.fromEntries(manager.viewAndLayersManager.inspectLayersAt(map.getView().getCenter())
                    .map(item => [item.layer.kind, [item.nativeBp, item.sample?.metadata?.path, item.state]]));
            }""")

        def compare_fresh_agp(original):
            reverse()
            observe("before-agp-reopen", True, original)
            expected_levels = rendered_levels()
            assert set(expected_levels) == {"HIC", "DOTPLOT", "MODDOTPLOT"}, expected_levels
            agp = page.request.post(args.api + "/get_agp_for_assembly", data={"preserveImportedGaps": True})
            assert agp.ok, agp.text()
            fresh = args.data_dir / "fresh-reversed.agp"
            fresh.write_bytes(agp.body())
            # The fresh-server oracle replaces the working session through the
            # API. Unload the old browser before swapping that session so its
            # autosave and alignment jobs cannot submit the previous revision.
            page.goto("about:blank")
            post("/open", {"filename": "structural.hict.hdf5"})
            post("/load_agp", {"agpFilename": fresh.name})
            post("/link_fasta", {"fastaFilename": "reversal.fa"})
            post("/secondary/open", {"filename": "reversal-moddotplot.hict.hdf5"})
            post("/sequence/overlays/open", {"filename": "reversal-dotplot.hict.hdf5"})
            both.update({row["kind"]: row["id"] for row in post("/sources/list", {})["sources"] if not row["assembly"]})
            for layer in both.values():
                post("/sources/update", {"id": layer, "half": "FULL"})
            page.goto(args.url)
            page.wait_for_function("window.__hictBenchmark")
            check.menu("File", "Join running session")
            check.settle()
            observe("fresh-agp", True, original)
            assert rendered_levels() == expected_levels

        try:
            page.goto(args.url)
            page.wait_for_function("window.__hictBenchmark")
            check.menu("File", "Join running session")
            check.settle()
            original = {}
            observe("before", False, original)
            reverse()
            observe("reversed", True, original)
            undo()
            observe("undo", False, original)
            reverse()
            observe("reversed-again", True, original)
            for identifier in both.values():
                requested = [tile for tile in tiles if tile.get("source") == identifier]
                assert requested and any(t.get("sequenceScale") == "true" for t in requested)
                assert {int(tile["bpResolution"]) for tile in requested} == set(LEVELS)
            undo()
            verify_entry_points()
            compare_fresh_agp(original)
            assert not tile_errors and not check.errors, (tile_errors, check.errors)
        finally:
            (args.output / "layers-after-reverse.json").write_text(json.dumps({
                "landmarks": records, "tileCounts": Counter(tile.get("source") for tile in tiles),
                "tileErrors": tile_errors, "browserErrors": check.errors, "entryPoints": entry_points,
            }, indent=2))
            browser.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", required=True)
    parser.add_argument("--api", required=True)
    parser.add_argument("--data-dir", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    run(parser.parse_args())
