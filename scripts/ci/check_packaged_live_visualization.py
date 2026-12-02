#!/usr/bin/env python3
"""Run the live-visualization browser gate through the extracted release package."""

import argparse
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace

import h5py
import numpy as np

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS))

from check_layer_pipeline_browser import run
from check_layers_after_reverse_browser import CHROMOSOME_LENGTH, LEVELS, ONE, TWO
from sequence_analysis.overlay_store import OverlayWriter
from check_packaged_converter import server


def make_primary(data):
    layout = data / "layout.h5"
    primary = data / "structural.hict.hdf5"
    with h5py.File(layout, "x") as file:
        contigs = file.create_group("contig_info")
        contigs.create_dataset("contig_name", data=np.asarray(("one", "two", "three", "four"), dtype="S5"))
        contigs.create_dataset("contig_length_bp", data=np.full(4, CHROMOSOME_LENGTH, dtype=np.int64))
        contigs.create_dataset("contig_direction", data=np.ones(4, dtype=np.int64))
        contigs.create_dataset("contig_scaffold_id", data=np.full(4, -1, dtype=np.int64))
        contigs.create_dataset("ordered_contig_ids", data=np.arange(4, dtype=np.int64))
        file.create_group("resolutions")
    with OverlayWriter(layout, primary, LEVELS, {"kind": "hic"}, unit="alignment_sample_count", scale=1) as writer:
        for level in LEVELS:
            bins = [divmod(point // level, 256) for point in (ONE, TWO)]
            writer.patch(level, bins, bins, [[20, 4], [4, 10]])
    with h5py.File(primary, "r+") as file:
        del file["sequence_analysis"]
    layout.unlink()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--package", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    app, output = args.package.resolve(strict=True), args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    java = app / "runtime" / "bin" / ("java.exe" if sys.platform == "win32" else "java")
    jar = app / "lib" / "hict.jar"
    with tempfile.TemporaryDirectory(prefix="hict-live-visualization-") as folder:
        root = Path(folder).resolve()
        data = root / "data"
        data.mkdir()
        make_primary(data)
        with server(root, output, java, jar, app, None, "live-visualization") as port:
            address = f"http://127.0.0.1:{port}"
            run(SimpleNamespace(url=address, api=address, data_dir=data, output=output, software=True))


if __name__ == "__main__":
    main()
