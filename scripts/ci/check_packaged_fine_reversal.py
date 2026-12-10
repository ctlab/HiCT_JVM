#!/usr/bin/env python3
"""Exercise fine-grid reversal and Undo in a packaged runtime on a synthetic assembly."""

import argparse
from collections import defaultdict
import hashlib
import json
import math
from contextlib import contextmanager
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import sys
import tempfile
import threading

import h5py
import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from check_fine_layer_reversal_browser import (
    CLIENT_PROFILES, CLIENT_SCENARIOS, FINE_LEVELS, assert_timing_limits, run, summarize_timings,
)
from check_packaged_converter import api, server
from sequence_analysis.overlay_store import OverlayWriter


COARSE_LEVELS = (1000, 2000, 5000, 10000, 20000, 50000, 100000, 200000,
                 500000, 1000000, 2000000, 5000000, 10000000)
STRIPES = 62_629
WIDTH = 256
LARGE = (4562 * WIDTH * 15, 23113 * WIDTH * 15, 25047 * WIDTH * 15)
SMALL = (255,) * 1759
TOTAL = STRIPES * WIDTH * 15
LENGTHS = (*LARGE, TOTAL - sum(LARGE) - sum(SMALL), *SMALL)
NAMES = ("chrLead", "chrFlip", "chrTail", "chrRemainder",
         *(f"minor{i:04}" for i in range(len(SMALL))))
START = LENGTHS[0]
BORDER = sum(LENGTHS[:2])


def fixture(data):
    template = data / "layout.h5"
    primary = data / "fine-reversal.hict.hdf5"
    plot = data / "fine-dotplot.hict.hdf5"
    mod = data / "fine-moddotplot.hict.hdf5"
    with h5py.File(template, "x") as handle:
        contigs = handle.create_group("contig_info")
        contigs.create_dataset("contig_name", data=np.asarray(NAMES, dtype="S12"))
        contigs.create_dataset("contig_length_bp", data=LENGTHS)
        contigs.create_dataset("contig_direction", data=np.ones(len(NAMES), dtype=np.int64))
        contigs.create_dataset("contig_scaffold_id", data=np.full(len(NAMES), -1, dtype=np.int64))
        contigs.create_dataset("ordered_contig_ids", data=np.arange(len(NAMES), dtype=np.int64))
        handle.create_group("resolutions")

    def axis(level, positions):
        starts = [0, LENGTHS[0], BORDER]
        prefix = [0, math.ceil(LENGTHS[0] / level)]
        prefix.append(prefix[-1] + math.ceil(LENGTHS[1] / level))
        bins = [prefix[chrom] + (position - starts[chrom]) // level
                for position in positions
                for chrom in (1 if position < BORDER else 2,)]
        return [divmod(value, WIDTH) for value in sorted(set(bins))]

    landmarks = [BORDER - 32_000, BORDER + 32_000]
    scaffold = data / "assembly.agp"
    scaffold.write_text("".join(f"scf_{name}\t1\t{length}\t1\tW\t{name}\t1\t{length}\t+\n"
                                for name, length in zip(NAMES, LENGTHS)), encoding="ascii")
    counts = "alignment_sample_count"
    with OverlayWriter(template, primary, COARSE_LEVELS, dict(kind="hic"), unit=counts, scale=1) as writer:
        for bp in COARSE_LEVELS:
            bins = axis(bp, landmarks)
            matrix = np.full((len(bins), len(bins)), 11)
            writer.patch(bp, bins, bins, matrix)
    with h5py.File(primary, "r+") as file:
        del file["sequence_analysis"]
    template.unlink()

    for file, levels, unit, kind, matrix in (
            (plot, FINE_LEVELS + COARSE_LEVELS, counts, "alignment-dotplot", [[8, 4], [4, 12]]),
            (mod, COARSE_LEVELS, "identity_percent", "moddotplot", [[99, 88], [88, 96]])):
        with OverlayWriter(primary, file, levels,
                           dict(kind=kind, parameters=dict(k=21, identity=80)),
                           unit=unit, scale=1) as writer:
            for bp in levels:
                bins = axis(bp, landmarks)
                values = matrix if len(bins) == 2 else [[matrix[0][0]]]
                writer.patch(bp, bins, bins, values)
            for index, margin in enumerate((95_000, 74_000, 67_000, 44_000), 1):
                update = writer.update if index == 1 else writer.update.parent.create_group(f"fixture-{index}")
                update.attrs["ordinal"] = index
                for bp in levels:
                    bounds = axis(bp, [BORDER - margin, *landmarks, BORDER + margin])
                    writer.record_coverage(bp, bounds, bounds, {"fixture": True}, update=update)
        if file == plot:
            with h5py.File(file, "r") as matrix_file:
                stripes = matrix_file["resolutions/15/stripes/stripe_length_bins"].shape[0]
                assert stripes == STRIPES, stripes
    return primary.name, mod.name, plot.name, scaffold.name


def prepare(port, paths):
    primary, mod, dotplot, agp = paths
    api(port, "/open", {"filename": primary})
    api(port, "/load_agp", {"agpFilename": agp})
    api(port, "/sequence/overlays/open", {"filename": mod})
    api(port, "/sequence/overlays/open", {"filename": dotplot})
    snapshot = api(port, "/session/snapshot", {"fingerprintFiles": True})
    registered = next(layer for layer in snapshot["layers"] if layer["kind"] == "DOTPLOT")
    source = registered["source"]
    line = next(row for row in source["agp"].splitlines() if row.startswith("scf_chrFlip\t"))
    assert line.endswith("\t+"), line
    source["agp"] = source["agp"].replace(line, line[:-1] + "-")
    source["agpSha256"] = hashlib.sha256(source["agp"].encode()).hexdigest()
    changed = next(row for row in source["assemblyInfo"]["contigDescriptors"] if row["contigSourceName"] == "chrFlip")
    changed["contigDirection"] = 0
    return snapshot


@contextmanager
def web_url(address, override):
    if override is None:
        yield address
        return
    handler = partial(SimpleHTTPRequestHandler, directory=override)
    with ThreadingHTTPServer(("127.0.0.1", 0), handler) as web:
        assert web.server_port not in (5000, 8080, 8765)
        task = threading.Thread(target=web.serve_forever, daemon=True)
        task.start()
        try:
            yield f"http://127.0.0.1:{web.server_port}"
        finally:
            web.shutdown()
            task.join()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--package", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--measure-only", action="store_true")
    parser.add_argument("--geometry-only", action="store_true",
                        help="Run the reversal and viewport geometry gate for all three layer combinations")
    parser.add_argument("--client-profile", action="append", choices=CLIENT_PROFILES,
                        help="Add the three client scenarios for this profile")
    parser.add_argument("--webui", type=Path, help="Use a local WebUI build during development")
    parser.add_argument("--jar", type=Path, help="Use a local JVM candidate during development")
    args = parser.parse_args()
    app, out = args.package.resolve(strict=True), args.output.resolve()
    out.mkdir(parents=True, exist_ok=True)
    java = app / "runtime" / "bin" / ("java.exe" if sys.platform == "win32" else "java")
    with tempfile.TemporaryDirectory(prefix="hict-fine-layer-reversal-") as folder:
        root = Path(folder)
        data = root / "data"
        data.mkdir()
        paths = fixture(data)
        jar = args.jar.resolve(strict=True) if args.jar else app / "lib/hict.jar"
        with server(root, out, java, jar, app, None, "fine-reversal") as port:
            snapshot = prepare(port, paths)
            address = f"http://127.0.0.1:{port}"
            with web_url(address, args.webui) as web:
                if args.geometry_only:
                    for scenario in CLIENT_SCENARIOS:
                        run(web, address, out / scenario, snapshot, START, BORDER, synthetic=True,
                            client_profile="normal", scenario=scenario, geometry_only=True)
                    return
                if args.measure_only:
                    run(web, address, out, snapshot, START, BORDER, synthetic=True)
                else:
                    groups = defaultdict(list)
                    browser_timings = []
                    # Warm both layouts in the same JVM used for the measured
                    # trials. Keep its diagnostic profiles out of those trials.
                    run(web, address, out / "warmup", snapshot, START, BORDER, synthetic=True)
                    # Sample matched edits with fresh browsers. At some zooms a
                    # single viewport serves fewer than 20 tiles, making p95
                    # the maximum and too sensitive to one delayed request.
                    for index in range(1, 4):
                        trial_groups, trial_browser_timings = run(
                            web, address, out / f"trial-{index}", snapshot, START, BORDER,
                            synthetic=True, sample_cpu=False)
                        for key, samples in trial_groups.items():
                            groups[key].extend(samples)
                        browser_timings.extend(trial_browser_timings.values())
                    summary = summarize_timings(groups)
                    (out / "tile-summary.json").write_text(json.dumps(summary, indent=2))
                    assert_timing_limits(summary, browser_timings)
                for profile in args.client_profile or []:
                    for scenario in CLIENT_SCENARIOS:
                        options = dict(synthetic=True, client_profile=profile, scenario=scenario,
                                       enforce_client_limits=not args.measure_only)
                        if profile != "software-compositing" or args.measure_only:
                            run(web, address, out / profile / scenario, snapshot, START, BORDER, **options)
                            continue
                        # The CPU sampler adds work to the same throttled renderer
                        # whose frame and long-task budgets measure user input.
                        # Keep its bottom-up diagnostics in an independent trial.
                        try:
                            run(web, address, out / profile / scenario, snapshot, START, BORDER,
                                sample_cpu=False, **options)
                        finally:
                            run(web, address, out / "cpu-profile" / profile / scenario,
                                snapshot, START, BORDER, **(options | {"enforce_client_limits": False}))


if __name__ == "__main__":
    main()
