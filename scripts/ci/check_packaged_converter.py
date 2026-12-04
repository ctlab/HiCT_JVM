#!/usr/bin/env python3
"""Exercise the installed converter via the server API and compare Cooler data."""
import argparse
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import time
from urllib.error import URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import h5py
import numpy as np


LEVELS = (1000, 2000, 4000)
TABLES = ("chroms/name", "chroms/length", "bins/chrom", "bins/start", "bins/end",
          "bins/weight", "pixels/bin1_id", "pixels/bin2_id", "pixels/count")


def fixture(path, floating):
    rng = np.random.default_rng(528421)
    digest = hashlib.sha256()
    lengths = np.array([268000, 50000, 11000, 1500])
    with h5py.File(path, "w") as out:
        out.attrs.update({"format": "HDF5::MCOOL", "format-version": 2})
        for level in LEVELS:
            group = out.create_group(f"resolutions/{level}")
            starts = [np.arange(0, end, level) for end in lengths]
            bins = np.concatenate(starts)
            chrom = np.repeat(np.arange(len(starts)), list(map(len, starts)))
            row, col = np.triu_indices(len(bins))
            keep = ((row < 256) & (col < 256)) | (rng.random(len(row)) < 0.025) | (row == col)
            row, col = row[keep], col[keep]
            counts = rng.integers(1, 30, len(row), dtype=np.int32)
            if floating:
                counts = counts.astype(np.float64) / 7
            weights = 0.125 + (np.arange(len(bins)) % 11) / 16
            weights[::23] = np.nan
            group.attrs.update({"format": "HDF5::Cooler", "format-version": 3,
                                "storage-mode": "symmetric-upper", "bin-type": "fixed",
                                "bin-size": level, "nbins": len(bins), "nchroms": len(lengths),
                                "nnz": len(counts), "sum": float(sum(counts))})
            data = (np.array([b"chrA", b"chrB", b"chrC", b"tiny"]), lengths,
                    chrom.astype(np.int32), bins, np.minimum(bins + level, lengths[chrom]),
                    weights, row, col, counts)
            for name, values in zip(TABLES, data, strict=True):
                group.create_dataset(name, data=values, compression="gzip")
            group.create_dataset("indexes/bin1_offset", data=np.searchsorted(row, np.arange(len(bins) + 1)))
            group.create_dataset("indexes/chrom_offset", data=np.searchsorted(chrom, np.arange(len(lengths) + 1)))
            digest.update(np.asarray([level], dtype="<i8").tobytes())
            for values, dtype in ((row, "<i8"), (col, "<i8"), (counts, "<f8" if floating else "<i4")):
                digest.update(values.astype(dtype).tobytes())
    assert path.stat().st_size < 5_000_000
    return digest.hexdigest()


def api(port, route, payload=None, raw=False):
    request = Request(f"http://127.0.0.1:{port}{route}",
                      data=None if payload is None else json.dumps(payload).encode(),
                      headers={"Content-Type": "application/json"})
    with urlopen(request, timeout=12) as response:
        return response.read() if raw else json.load(response)


@contextmanager
def server(root, evidence, java, jar, app, tool, label, scratch_native=False, *, toolchain_dir=None):
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        port = reservation.getsockname()[1]
    if port in (5000, 8080, 8765):
        raise RuntimeError(f"Reserved port assigned: {port}")
    for name in ("home", "data", "processed", "runtime", "local", "roaming"):
        (root / name).mkdir(exist_ok=True)
    env = {key: value for key, value in os.environ.items()
           if not key.startswith("HICT_") and key not in ("JAVA_TOOL_OPTIONS", "JDK_JAVA_OPTIONS", "_JAVA_OPTIONS", "VXPORT", "WEBUI_PORT", "WEBUI_ROOT")}
    env.update(HOME=str(root / "home"), USERPROFILE=str(root / "home"), LOCALAPPDATA=str(root / "local"),
               APPDATA=str(root / "roaming"), DATA_DIR=str(root / "data"), PROCESSED_DIR=str(root / "processed"),
               TMPDIR=str(root / "runtime"), TEMP=str(root / "runtime"), TMP=str(root / "runtime"),
               HICT_PORT=str(port), HICT_BIND_HOST="127.0.0.1", HICT_NATIVE_PROCESSING="true",
               AUTO_OPEN_BROWSER="false")
    if app:
        env["HICT_APP_HOME"] = str(app)
    # Match the portable Launcher, which uses the extracted tools from its own package.
    # Otherwise each conversion child can unpack the entire embedded sequence toolchain.
    if toolchain_dir is None and tool is not None:
        bundled_dir = tool.parent.parent
        if (bundled_dir / "manifest.json").is_file():
            toolchain_dir = bundled_dir
    if toolchain_dir is not None:
        env["HICT_TOOLCHAIN_DIR"] = str(toolchain_dir)
    if tool:
        env["HICT_HICTK_BIN"] = str(tool)
    command = [str(java), "-Xmx1g", f"-Duser.home={root / 'home'}", f"-Djava.io.tmpdir={root / 'runtime'}"]
    if scratch_native:
        command.append("-Dhict.native.cache.dir=lock-test-native")
    with (evidence / f"{label}-server.log").open("w") as log:
        if toolchain_dir is not None:
            print(f"Using packaged toolchain directory: {toolchain_dir}", file=log, flush=True)
        child = subprocess.Popen(command + ["-jar", str(jar), "start-server"], cwd=root, env=env,
                                 stdout=log, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 25
            while True:
                if child.poll() is not None or time.monotonic() >= deadline:
                    raise RuntimeError(f"Packaged server did not start: {log.name}")
                try:
                    api(port, "/version")
                    break
                except URLError:
                    time.sleep(.15)
            yield port
        finally:
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait(timeout=5)


def job(port, evidence, label, filename, output, while_running=None, require_native=True, expected_warning=False,
        **settings):
    options = dict(filename=filename, outputFilename=output, parallelism=2, memoryLimitBytes=256 << 20,
                   chunkSize=256, buildResolutionPyramid=False, balanceInputCoolers=False,
                   balanceExportedCoolers=False)
    identifier = api(port, "/convert/jobs", options | settings)["jobId"]
    deadline = time.monotonic() + 33
    while True:
        if while_running:
            while_running()
        state = api(port, "/convert/jobs/" + identifier)
        (evidence / f"{label}.json").write_text(json.dumps(state, indent=2), encoding="utf8")
        if state["status"] == "finished":
            break
        if state["status"] in ("failed", "cancelled") or time.monotonic() >= deadline:
            raise AssertionError(f"{label}: {state['status']} {state.get('error')}")
        time.sleep(.08)
    logs = "\n".join(map(str, state["logs"]))
    if require_native:
        assert any("HiCT native processing:" in line and "enabled=true" in line and "source=bundled resource" in line
                   for line in logs.splitlines()), f"{label} did not load the bundled native library"
    if expected_warning:
        assert "Cleanup will retry in the background" in logs, f"{label} did not exercise deferred cleanup"
    return state["outputFilename"]


def open_ready(port, filename):
    # The browser's open-when-ready option invokes /open after the job reports success.
    api(port, "/open", {"filename": filename})


def tile_digests(port, source, floating):
    digests = {}
    with h5py.File(source) as cooler:
        for name, group in cooler["resolutions"].items():
            bins = len(group["bins/start"])
            row, col, count = (group[f"pixels/{key}"][:] for key in ("bin1_id", "bin2_id", "count"))
            expected = np.zeros((bins, bins), dtype=count.dtype)
            expected[row, col] = expected[col, row] = count
            for start in range(0, bins, 256):
                end = min(start + 256, bins)
                values = api(port, "/matrix/query", dict(bpResolution=int(name), unit="BINS",
                             startRowBin=start, endRowBin=end, startColBin=0, endColBin=bins,
                             signalMode="RAW_COUNTS", format="JSON"))["values"]
                actual = np.array(values).reshape((end - start, bins))
                if floating:
                    np.testing.assert_allclose(actual, expected[start:end], atol=1e-10, rtol=1e-9, err_msg=name)
                else:
                    np.testing.assert_array_equal(actual, expected[start:end], err_msg=name)
            # Sample the first and cross-stripe tiles. The numeric query above covers every cell.
            for row_index, col_index in ((0, 0), (0, 1)) if bins > 256 else ((0, 0),):
                query = urlencode(dict(bpResolution=name, row=row_index, col=col_index,
                                       tile_size=256, format="PNG"))
                data = api(port, "/get_tile?" + query, raw=True)
                assert data.startswith(b"\x89PNG\r\n\x1a\n"), data[:80]
                digests[f"{name}/{row_index}/{col_index}"] = hashlib.sha256(data).hexdigest()
    return digests


def compare_coolers(source, exported, floating):
    with h5py.File(source) as left, h5py.File(exported) as right:
        assert sorted(left["resolutions"]) == sorted(right["resolutions"])
        for level in left["resolutions"]:
            for table in TABLES:
                a, b = (item[f"resolutions/{level}/{table}"][:] for item in (left, right))
                if table == "chroms/name":
                    a, b = a.astype("S"), b.astype("S")
                if floating and table == "pixels/count":
                    np.testing.assert_allclose(a, b, atol=1e-10, rtol=1e-9, err_msg=f"{level}/{table}")
                else:
                    np.testing.assert_array_equal(a, b, err_msg=f"{level}/{table}")


def roundtrip(port, root, evidence, name, source, floating, tool, native=True, rebuild=False):
    hict = job(port, evidence, name + "-import", source.name, name + ".hict.hdf5", require_native=native)
    if name != "borrelia":
        with h5py.File(root / "data" / hict) as converted:
            coarse = converted[f"resolutions/{LEVELS[-1]}/contigs/contig_hide_type"][:]
            np.testing.assert_array_equal(coarse, [1, 1, 1, 0])
            blocks = converted[f"resolutions/{LEVELS[0]}/treap_coo"]
            present = blocks["block_offset"][:][blocks["block_length"][:] > 0]
            assert (present < 0).any() and (present >= 0).any(), "Expected both dense and sparse HiCT blocks"
    open_ready(port, hict)
    before = tile_digests(port, source, floating)
    exported = job(port, evidence, name + "-direct", hict, name + "-direct.mcool",
                   require_native=native, exportMode="direct", exportAllResolutions=True)
    compare_coolers(source, root / "data" / exported, floating)
    again = job(port, evidence, name + "-reimport", exported, name + "-roundtrip.hict.hdf5", require_native=native)
    open_ready(port, again)
    assert tile_digests(port, source, floating) == before, "Re-import changed visible tile digests"
    (evidence / f"{name}-tiles.json").write_text(json.dumps(before, indent=2), encoding="utf8")
    if tool and rebuild:
        output = job(port, evidence, name + "-rebuild", hict, name + "-rebuild.mcool",
                     require_native=False, exportMode="hictk", baseResolution=LEVELS[0], targetResolutions=list(LEVELS),
                     balancing="none")
        with (evidence / f"{name}-hictk-validate.log").open("w") as log:
            subprocess.run([str(tool), "validate", str(root / "data" / output)], check=True,
                           timeout=15, stdout=log, stderr=subprocess.STDOUT)


def windows_lock(root, evidence, java, jar, app, tool):
    # Keep a diagnostic copy inside the child's private scratch for this one deliberately locked run.
    # The other runs exercise the default shared versioned cache.
    lock = None
    scratch = None

    def acquire():
        nonlocal lock, scratch
        if lock is None:
            for folder in (root / "runtime").glob("hict-conversion-*"):
                for dll in folder.glob("lock-test-native/**/hict_native*.dll"):
                    try:
                        lock = dll.open("rb")
                    except OSError:
                        continue
                    scratch = folder
                    return

    try:
        with server(root, evidence, java, jar, app, tool, "locked", scratch_native=True) as port:
            output = job(port, evidence, "locked-import", "integers.mcool", "locked.hict.hdf5",
                         while_running=acquire, expected_warning=True)
            assert lock is not None and scratch.is_dir(), "No extracted child DLL was kept locked"
            assert (root / "data" / output).is_file()
            marker = scratch.with_name(scratch.name + ".cleanup")
            assert marker.is_file(), "Locked scratch was not queued for a startup sweep"
        time.sleep(5)
    finally:
        if lock is not None:
            lock.close()
    with server(root, evidence, java, jar, app, tool, "after-lock"):
        assert not scratch.exists() and not marker.exists(), "Startup did not remove retired child scratch"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--package", type=Path)
    source.add_argument("--nightly-jar", type=Path)
    parser.add_argument("--borrelia", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    evidence = args.output.resolve()
    root = evidence / "lab"
    (root / "data").mkdir(parents=True)
    if args.package:
        app = args.package.resolve(strict=True)
        java = app / "runtime/bin" / ("java.exe" if os.name == "nt" else "java")
        jar = app / "lib/hict.jar"
        tool = next(app.glob("toolchains/*/bin/" + ("hictk.exe" if os.name == "nt" else "hictk")), None)
        digests = {name: fixture(root / "data" / (name + ".mcool"), floating)
                   for name, floating in (("integers", False), ("floats", True))}
        (evidence / "pixel-digests.json").write_text(json.dumps(digests, indent=2) + "\n", encoding="utf8")
        print("Fixture pixel SHA-256:", json.dumps(digests), flush=True)
        with server(root, evidence, java, jar, app, tool, "packaged") as port:
            for name in digests:
                roundtrip(port, root, evidence, name, root / "data" / (name + ".mcool"),
                          name == "floats", tool, rebuild=name == "integers")
        if os.name == "nt":
            libraries = list((root / "local/HiCT/native").glob("*/*/hict_native*.dll"))
            assert len(libraries) == 1, f"Expected a single shared converter DLL: {libraries}"
            for name in digests:
                state = json.loads((evidence / f"{name}-import.json").read_text(encoding="utf8"))
                assert any(str(libraries[0]) in line for line in state["logs"]), "Child bypassed the shared DLL cache"
            windows_lock(root, evidence, java, jar, app, tool)
    else:
        if args.borrelia is None:
            parser.error("--nightly-jar requires --borrelia")
        staged = root / "data/borrelia.mcool"
        shutil.copyfile(args.borrelia, staged)
        java = Path(shutil.which("java")).resolve()
        with server(root, evidence, java, args.nightly_jar.resolve(strict=True), None, None, "nightly") as port:
            roundtrip(port, root, evidence, "borrelia", staged, False, None, native=False)
    print("Converter gate passed", flush=True)


if __name__ == "__main__":
    main()
