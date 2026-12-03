#!/usr/bin/env python3
"""Run fine overlay generation with the packages' own sequence adapters."""

import argparse
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time

import h5py

from check_packaged_converter import api, server
from check_zero_bin_edits import descriptors, exact_split, restore, run_edit_matrix


def wait_for_overlay(port, data, evidence, kind, request, label=None):
    label = label or kind
    print(f"Submitting overlay job {label}.", flush=True)
    identifier = api(port, f"/sequence/{kind}/jobs", request)["jobId"]
    deadline = time.monotonic() + 90
    while True:
        job = next(job for job in api(port, "/sequence/jobs/list", {}) if job["jobId"] == identifier)
        if job["status"] in ("finished", "failed", "cancelled") or time.monotonic() >= deadline:
            break
        time.sleep(.12)
    (evidence / f"{label}.json").write_text(json.dumps(job, indent=2), encoding="utf8")
    logs = data / Path(job["outputFile"]).parent if job.get("outputFile") else data / "processed/sequence-analysis" / identifier
    for log in logs.glob("*.log"):
        shutil.copyfile(log, evidence / f"{label}-{log.name}")
    assert job["status"] == "finished", job
    return data / job["outputFile"]


def assert_grid(path, levels):
    with h5py.File(path, "r") as handle:
        for level in levels:
            matrix = handle[f"resolutions/{level}"]
            counts = matrix["contigs/contig_length_bins"][:]
            assert len(counts) == 4 and counts[3] == 0 and min(counts[:3]) > 0, (path, level, counts)
            assert 3 not in matrix["contigs/atl"][:, 0], (path, level)
        assert handle["sequence_analysis"].attrs["complete"]


def run(package, evidence):
    java = package / "runtime" / "bin" / ("java.exe" if sys.platform == "win32" else "java")
    fixture_java = shutil.which("java")
    if fixture_java is None:
        raise RuntimeError("A JDK is required to generate the synthetic input fixture")
    jar = package / "lib/hict.jar"
    # The portable launchers point Java to these shipped tools. A raw Java
    # invocation otherwise unpacks another full copy from the JAR on submission.
    manifests = sorted((package / "toolchains").glob("*/manifest.json"))
    if len(manifests) != 1:
        raise RuntimeError(f"Expected one packaged toolchain manifest under {package / 'toolchains'}")
    toolchain = manifests[0].parent
    fixture = (Path(__file__).resolve().parents[2] / "src/test/java/ru/itmo/ctlab/hict/fixtures"
               / "ReinforcementHdf5Fixture.java")
    with tempfile.TemporaryDirectory(prefix="hict-zero-bin-") as work:
        root = Path(work)
        data = root / "data"
        data.mkdir()
        subprocess.run([fixture_java, "--class-path", str(jar), str(fixture), "zero-bin", str(data)],
                       cwd=root, timeout=35, check=True)
        with server(root, evidence, java, jar, package, None, "zero-bin", toolchain_dir=toolchain) as port:
            verify_session(port, data, evidence, browser_url=f"http://127.0.0.1:{port}")


def verify_session(port, data, evidence, browser_url=None, gpu=False):
    api(port, "/open", {"filename": "zero-bin.hict.hdf5"})
    api(port, "/link_fasta", {"fastaFilename": "zero-bin.fa"})
    moved = api(port, "/move_selection_range", dict(startBP=80007, endBP=102320, targetStartBP=25000,
                                                      exactContig=True))
    # Independent source coordinates. The contig at 25,000–47,313 has
    # zero bins at both native levels and adds zero bases to the display.
    start, end = 5000, 55000 + 22313
    region = dict(rowStart=start, rowEnd=end, columnStart=start, columnEnd=end)
    options = dict(scope="selection", region=region, resolutions=[50, 250, 12000], threads=2,
                   mergeCompatible=False)
    overlays = []
    for kind in ("moddotplot", "dotplot"):
        request = options if kind == "moddotplot" else options | {"threads": -1}
        output = wait_for_overlay(port, data, evidence, kind, request)
        assert_grid(output, (50, 250, 5000, 12000))
        job = json.loads((evidence / f"{kind}.json").read_text(encoding="utf8"))
        logs = [line for line in job["logs"] if line.startswith("Threads: ")]
        assert job["requestedThreads"] == request["threads"] and job["effectiveThreads"] > 0, job
        assert logs and all(" used" in line for line in logs), logs
        if kind == "dotplot":
            assert any("by the aligner" in line for line in logs), logs
        overlays.append(output)
    direct = wait_for_overlay(port, data, evidence, "moddotplot",
                              options | {"resolutions": [5000]}, label="moddotplot-direct")
    assert_grid(direct, (5000,))
    direct_job = json.loads((evidence / "moddotplot-direct.json").read_text(encoding="utf8"))
    assert direct_job["effectiveThreads"] == 1, direct_job
    assert any("because this job has only 1 block of work" in line for line in direct_job["logs"]), direct_job
    baseline = restore(port, "undo")
    generation_states = {"beforeUndo": descriptors(moved), "afterUndo": descriptors(baseline), "generated": []}
    for output in overlays:
        with h5py.File(output, "r") as handle:
            generation_states["generated"].append(json.loads(handle["sequence_analysis/hict_generation"][()]))
        api(port, "/sources/attach", {"path": output.relative_to(data).as_posix()})
    generation_states["layers"] = api(port, "/sources/list", {})["sources"]
    (evidence / "generation-states.json").write_text(json.dumps(generation_states, indent=2), encoding="utf8")
    if browser_url:
        from check_zero_bin_browser_geometry import geometry_probe
        with geometry_probe(browser_url, f"http://127.0.0.1:{port}", data, evidence, gpu=gpu) as probe:
            run_edit_matrix(port, data, evidence, baseline, observe=probe.observe)
            restore(port, "undo")  # Scaffold used by the edit matrix.
            restore(port, "undo")  # Split used by the edit matrix.
            probe.check_generation_restored()
    else:
        run_edit_matrix(port, data, evidence, baseline)
        restore(port, "undo")
        restore(port, "undo")
    active = api(port, "/attach", {})["openFileResponse"]
    exact_split(port, descriptors(active)[0]["contigId"], 12998)
    for output in overlays:
        attached = api(port, "/secondary/open", {"filename": output.relative_to(data).as_posix()})
        assert attached["attached"] and attached["compatibility"]["sharedReference"], attached
    restore(port, "undo")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--package", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    run(args.package.resolve(strict=True), args.output.resolve())


if __name__ == "__main__":
    main()
