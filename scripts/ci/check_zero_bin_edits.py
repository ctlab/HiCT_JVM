"""Compare edit history, assembly, sequence and feature positions to an independent oracle."""

import hashlib
import json
import math
from pathlib import Path
import shutil
import time
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from check_packaged_converter import api
from zero_bin_axis_oracle import Axis, Piece


FEATURES = {
    "left landmark": ("chr1", 1, 8),
    "across cut": ("chr2", 12002, 12014),
    "right landmark": ("chr3", 30000, 30007),
    "hidden landmark": ("unplaced", 5, 12),
}
COVERAGE = (2, 3, 5, 1000)


def fixture_axis():
    return Axis([Piece(name, 0, length, visible=name != "unplaced") for name, length in (
        ("chr1", 25000), ("chr2", 25000), ("chr3", 30007), ("unplaced", 22313))])


def initialize(port, data):
    source = (data / "zero-bin.fa").read_text(encoding="ascii").split(">")
    sequences = {entry.splitlines()[0]: "".join(entry.splitlines()[1:]) for entry in source if entry}
    (data / "zero-bin.gff3").write_text(
        "##gff-version 3\n"
        "chr1\tfixture\tgene\t2\t8\t.\t+\t.\tID=left;Name=left density\n"
        "chr2\tfixture\tgene\t12003\t12014\t.\t+\t.\tID=cut;Name=cut density\n"
        "chr3\tfixture\tgene\t30001\t30007\t.\t-\t.\tID=tail;Name=right density\n",
        encoding="ascii")
    api(port, "/tracks/open", {"filename": "zero-bin.bed", "name": "Oracle Feature Tracks"})
    api(port, "/tracks/open", {"filename": "zero-bin.gff3", "name": "Oracle Density"})
    fixture = Path(__file__).resolve().parents[2] / "src/test/resources/reinforcement/zero-bin-coverage.bw"
    shutil.copyfile(fixture, data / fixture.name)
    api(port, "/tracks/open", {"filename": fixture.name, "name": "Oracle Coverage"})
    return sequences


def descriptors(response):
    return response["assemblyInfo"]["contigDescriptors"]


def exact_split(port, contig, offset):
    summary = api(port, "/assembly/history", {})["summary"]
    request = Request(f"http://127.0.0.1:{port}/split_contig_at_bp",
                      data=json.dumps(dict(contigId=contig, offsetBp=offset,
                                           expectedRevision=summary["revision"])).encode(),
                      headers={"Content-Type": "application/json",
                               "X-HiCT-History-Session": summary["session"],
                               "X-HiCT-History-Revision": str(summary["revision"])})
    with urlopen(request, timeout=20) as response:
        return json.load(response)


def restore(port, action):
    summary = api(port, "/assembly/history", {})["summary"]
    return api(port, "/assembly/history/restore",
               dict(session=summary["session"], revision=summary["revision"], action=action))


def snapshot(port, axis, response, sequences):
    actual = [(d["contigSourceName"], d["contigOffsetInSource"], d["contigLengthBp"],
               d["contigDirection"], d["contigLengthBins"]["5000"] > 0)
              for d in descriptors(response)]
    expected = [(piece.source, piece.left, piece.length, int(piece.forward), piece.visible)
                for piece in axis.pieces]
    assert actual == expected, (actual, expected)
    length = sum(piece.length for piece in axis.pieces)
    actual_sequence = "".join(api(port, "/sequence/region", dict(startBp=start, endBp=min(length, start + 4096)))["sequence"]
                              for start in range(0, length, 4096))
    assert actual_sequence == axis.sequence(sequences)
    for name, (source, low, high) in FEATURES.items():
        hits = api(port, "/tracks/search_features", {"query": name})["hits"]
        intervals = sorted((hit["startBp"], hit["endBp"]) for hit in hits if hit["label"] == name)
        assert intervals == sorted(axis.project(source, low, high)), (name, intervals, axis.project(source, low, high))
    elapsed = []
    track_digests = []
    matrix_digests = []
    expected_coverage = {
        bp: value
        for (source, lo, hi), value in zip(FEATURES.values(), COVERAGE, strict=True)
        for begin, end in axis.project(source, lo, hi, compact=True)
        for bp in range(begin, end)
    }
    visible_length = sum(piece.length for piece in axis.pieces if piece.visible)
    windows = set()
    for piece, current, start in axis.positions():
        if start is None:
            continue
        windows.update((start, start + piece.length))
        if current > 0:
            start_bp, end_bp = max(0, current - 2500), min(length, current + 2500)
            query = api(port, "/matrix/query", dict(unit="BP", bpResolution=5000, format="JSON",
                signalMode="RAW_COUNTS", startRowBP=start_bp, endRowBP=end_bp, startColBP=start_bp, endColBP=end_bp),
                raw=True)
            matrix_digests.append(hashlib.sha256(query).hexdigest())
    windows.update(expected_coverage)
    for point in sorted(windows):
        window_start = max(0, point - 16)
        window_end = min(visible_length, point + 16)
        tick = time.monotonic()
        raw = api(port, "/tracks/query_1d", dict(unit="BP", bpResolution=5000, sequenceScale=True,
                  start=window_start, end=window_end, widthPx=window_end-window_start), raw=True)
        elapsed.append((time.monotonic() - tick) * 1000)
        track_digests.append(hashlib.sha256(raw).hexdigest())
        tracks = json.loads(raw)["tracks"]
        coverage = next(track for track in tracks if track["name"] == "Oracle Coverage")
        assert coverage["error"] is None, coverage
        for bin in coverage["bins"]:
            assert 0 <= bin["value"] <= 5, (window_start, window_end, bin)
    agp = api(port, "/get_agp_for_assembly", {}, raw=True)
    tile = api(port, "/get_tile?" + urlencode(dict(bpResolution=5000, source="PRIMARY", format="PNG_BY_PIXELS",
                                                  row=0, col=0, rows=17, cols=17)), raw=True)
    return {
        "sequenceSha256": hashlib.sha256(actual_sequence.encode()).hexdigest(),
        "agpSha256": hashlib.sha256(agp).hexdigest(),
        "tileSha256": hashlib.sha256(tile).hexdigest(),
        "trackSha256": track_digests,
        "matrixSha256": matrix_digests,
        "trackMs": elapsed,
    }


def run_edit_matrix(port, data, evidence, response, observe=None):
    axis = fixture_axis()
    sequences = initialize(port, data)
    ledger = []
    states = []
    snapshots = []

    def record(label):
        states.append(axis.copy())
        results = snapshot(port, axis, response, sequences)
        snapshots.append(results)
        ledger.append({"step": label, **results})
        (evidence / "edits-and-coordinates.json").write_text(json.dumps(ledger, indent=2), encoding="utf8")
        if observe is not None:
            observe(label, axis, response)

    def edit(route, first, stop, **parameters):
        return api(port, route, axis.bounds(first, stop) | parameters)

    # Split chr2 at a boundary, then use both pieces as one scaffold. The
    # qualification sequence below starts with the same two-piece scaffold.
    response = exact_split(port, descriptors(response)[1]["contigId"], 10000)
    axis.split(1, 10000)
    response = edit("/group_contigs_into_scaffold", 1, 3, newScaffoldName="chr2", spacerLength=0)
    record("baseline")

    response = edit("/reverse_selection_range", 0, 1, exactContig=True)
    axis.reverse(0, 1)
    record("reverse-contig")

    response = edit("/reverse_selection_range", 1, 3)
    axis.reverse(1, 3)
    record("reverse-scaffold")

    response = edit("/move_selection_range", 0, 1, targetStartBP=axis.begins(3), exactContig=True)
    axis.move(0, 1, 3)
    record("translocate-visible-block")

    response = edit("/move_selection_range", 4, 5, targetStartBP=axis.begins(2), exactContig=True)
    axis.move(4, 5, 2)
    record("move-hidden-contig")

    # Cut the reversed 10 kb chr2 fragment two bp into a fine bin.
    index = 0
    response = exact_split(port, descriptors(response)[index]["contigId"], 12998)
    axis.split(index, 12998)
    record("split-in-fine-bin")

    response = edit("/group_contigs_into_scaffold", 4, 6, newScaffoldName="joined", spacerLength=0)
    record("group")

    response = edit("/ungroup_contigs_from_scaffold", 4, 6)
    record("ungroup")

    response = edit("/move_selection_to_debris", 5, 6)
    del axis.pieces[5:6]
    record("debris")

    def replay(action, order):
        for i in order:
            response = restore(port, action)
            expected = states[i]
            actual = snapshot(port, expected, response, sequences)
            for name, value in snapshots[i].items():
                if name != "trackMs":
                    assert actual[name] == value, (action, i, name, actual[name], value)
            ledger.append({"step": f"{action}-{i}", **actual})
            if observe is not None:
                observe(f"{action}-{i}", expected, response)

    total = len(states)
    replay("undo", reversed(range(total - 1)))
    replay("redo", range(1, total))
    replay("undo", reversed(range(total - 1)))
    observations = sorted(item for report in ledger for item in report["trackMs"])
    p95 = observations[math.ceil(len(observations) * 0.95) - 1]
    assert p95 <= 100, p95
    (evidence / "edits-and-coordinates.json").write_text(json.dumps({"steps": ledger, "trackP95Ms": p95}, indent=2), encoding="utf8")
