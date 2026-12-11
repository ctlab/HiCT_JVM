#!/usr/bin/env python3
"""Prepare disposable fixtures and run browser regressions against one built JAR and WebUI."""
import argparse
from collections import deque
import functools
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import threading

from check_structural_edits_browser import prepare_fixture
from sequence_browser_harness import HictTestServer

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts"


class QuietHandler(SimpleHTTPRequestHandler):
    def log_message(self, *_):
        pass


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("jar", "webui", "output"):
        parser.add_argument("--" + key, required=True, type=Path)
    parser.add_argument("--webui-source", type=Path, default=ROOT.parent / "HiCT_WebUI")
    parser.add_argument("--repeat", type=int, default=1)
    parser.add_argument("--check", action="append", default=[], metavar="SCRIPT",
                        help="Run the named check script instead of the entire suite. Can be repeated.")
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    checks = {
        "check_menu_surfaces_browser.py": ["--file", "structural.hict.hdf5"],
        "check_structural_edits_browser.py": [],
        "check_layers_after_reverse_browser.py": [],
        "check_layer_colours_browser.py": [],
        "check_layer_pipeline_browser.py": [],
        "check_layer_rows_browser.py": [],
        "check_region_analysis_browser.py": [],
        "check_ui_crawl_browser.py": ["--file", "structural.hict.hdf5", "--track", "dense.bed"],
        "check_layout_rules_browser.py": [
            "--file", "structural.hict.hdf5", "--fasta", "structural.fa",
        ],
        "check_isolation_zoom_browser.py": ["--file", "structural.hict.hdf5"],
        "check_idle_coverage_browser.py": ["--file", "structural.hict.hdf5"],
        "check_mixed_pyramids_browser.py": ["--inline-source-info"],
        "check_workspace_controls_browser.py": [],
        "check_failed_primary_open_browser.py": [],
        "check_export_guidance_browser.py": ["--file", "structural.hict.hdf5", "--fasta", "structural.fa"],
        "check_error_feedback_browser.py": ["--file", "structural.hict.hdf5"],
        "check_agp_preflight_browser.py": ["--file", "structural.hict.hdf5", "--objects-agp", "objects.agp",
                                           "--skippable-agp", "skip-invalid.agp"],
        "check_sqrt_zoom_fit_browser.py": ["--files", "structural.hict.hdf5"],
        "check_batch_conversion_browser.py": [],
        "check_wizard_recovery_browser.py": [],
        "check_builtin_presets_browser.py": ["--webui-source", str(args.webui_source.resolve())],
    }
    attached = {
        "check_color_midpoint_browser.py": True,
        "check_figure_print_size_browser.py": False,
        "check_visualization_transactions_browser.py": True,
        "check_tracks_workspace_browser.py": True,
        "check_layer_half_switch_browser.py": True,
        "check_track_formats_browser.py": True,
        "check_signal_track_range_browser.py": True,
        "check_automatic_session_attach.py": True,
        "check_bed_strand_arrows_browser.py": True,
        "check_diagonal_mask_browser.py": True,
        "check_responsive_workspace_browser.py": True,
        "check_selection_modes_browser.py": True,
        "check_hidden_contig_selection_browser.py": True,
        "check_sequence_letter_density_browser.py": True,
        "check_fasta_measurement_browser.py": True,
        "check_expected_figure_browser.py": False,
    }
    if sys.platform == "linux":
        attached["check_worker_isolation_browser.py"] = True
    if args.check:
        selected = set(args.check)
        unknown = selected - (checks.keys() | attached.keys())
        if unknown:
            parser.error("Unknown checks: " + ", ".join(sorted(unknown)))
        checks = {name: options for name, options in checks.items() if name in selected}
        attached = {name: needs_data for name, needs_data in attached.items() if name in selected}
    failures = []
    with tempfile.TemporaryDirectory(prefix="hict-browser-checks-", dir="/tmp") as scratch:
        scratch = Path(scratch)
        fixtures = scratch / "fixtures"
        fixtures.mkdir()
        fixture_source = ROOT / "src/test/java/ru/itmo/ctlab/hict/fixtures/ReinforcementHdf5Fixture.java"
        fixture_command = ["java", "--class-path", str(args.jar.resolve()), str(fixture_source)]
        subprocess.run([*fixture_command, str(fixtures)], check=True)
        subprocess.run([*fixture_command, "mixed-pyramids", str(fixtures)], check=True)
        prepare_fixture(fixtures, args.jar)
        subprocess.run([
            sys.executable, str(SCRIPTS / "prepare_reinforcement_sources.py"),
            "--data-dir", str(fixtures),
        ], check=True)
        (fixtures / "dense.bed").write_text("".join(
            f"one\t0\t400000\tFeature-{i}\t42\t+\n" for i in range(90)))
        (fixtures / "structural.fa").write_text("".join(
            f">{name}\n" + ("ACGT" * 20 + "\n") * 5000
            for name in ("one", "two", "three", "four")
        ))
        (fixtures / "invalid.agp").write_text("# malformed\none\t1\twrong\n")
        (fixtures / "objects.agp").write_text("one 1 300000 1 W former-a 1 300000 +\none 300001 400000 2 W former-b 1 100000 -\n")
        (fixtures / "skip-invalid.agp").write_text(
            "repaired 1 400000 1 W one 1 400000 +\n"
            "repaired 400001 400100 2 N contig 100 no na\n"
            "repaired 400101 800100 3 W two 1 400000 +\n"
            "three-layout 1 400000 1 W three 1 400000 +\n"
            "four-layout 1 400000 1 W four 1 400000 +\n"
            "broken row\n"
        )
        (fixtures / "broken.hict.hdf5").write_text("This is not an HDF5 file.\n")
        handler = functools.partial(QuietHandler, directory=args.webui.resolve())
        with ThreadingHTTPServer(("127.0.0.1", 0), handler) as web:
            thread = threading.Thread(target=web.serve_forever, daemon=True)
            thread.start()
            try:
                for run in range(1, args.repeat + 1):
                    for name, options in checks.items():
                        out = args.output.resolve() / f"run-{run}" / Path(name).stem
                        out.mkdir(parents=True)
                        data = scratch / "data"
                        shutil.copytree(fixtures, data)
                        try:
                            with HictTestServer(args.jar, data, out / "server.log") as server:
                                command = [sys.executable, str(SCRIPTS / name),
                                    "--url", f"http://127.0.0.1:{web.server_port}",
                                    "--api", server.url, "--output", str(out / "screens"), *options]
                                if name in ("check_batch_conversion_browser.py", "check_layers_after_reverse_browser.py",
                                            "check_layer_colours_browser.py", "check_layer_pipeline_browser.py",
                                            "check_layer_rows_browser.py", "check_region_analysis_browser.py",
                                            "check_wizard_recovery_browser.py"):
                                    command += ["--data-dir", str(data)]
                                if name in ("check_idle_coverage_browser.py", "check_wizard_recovery_browser.py") and sys.platform == "linux":
                                    command += ["--server-pid", str(server.process.pid)]
                                if not run_check(command, out):
                                    failures.append(f"{run}: {name}")
                        finally:
                            shutil.rmtree(data)
                    for name, separate_data in attached.items():
                        out = args.output.resolve() / f"run-{run}" / Path(name).stem
                        out.mkdir(parents=True)
                        command = [sys.executable, str(SCRIPTS / name), "--jar", str(args.jar.resolve()),
                            "--webui", str(args.webui.resolve())]
                        if name == "check_track_formats_browser.py":
                            command += ["--signed"]
                        if separate_data:
                            command += ["--data-dir", str(scratch / Path(name).stem)]
                        command += ["--output", str(scratch / (Path(name).stem + "-results"))]
                        if not run_check(command, out):
                            failures.append(f"{run}: {name}")
                        results = Path(command[-1])
                        if results.is_dir():
                            shutil.copytree(results, out / "screens")
                            shutil.rmtree(results)
                        shutil.rmtree(scratch / Path(name).stem, ignore_errors=True)
            finally:
                web.shutdown()
                thread.join()
    if failures:
        sys.exit("Browser checks failed:\n" + "\n".join(failures))


def run_check(command, out):
    log_path = out / "run.log"
    with log_path.open("w") as log:
        try:
            result = subprocess.run(command, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT, timeout=900)
        except subprocess.TimeoutExpired:
            status = "TIMEOUT"
        else:
            status = "PASS" if result.returncode == 0 else "FAIL"
    print(f"{status} {out.name}", flush=True)
    if status != "PASS":
        with log_path.open(encoding="utf-8", errors="replace") as log:
            for line in deque(log, maxlen=32):
                print("    " + line.rstrip(), flush=True)
    return status == "PASS"


if __name__ == "__main__":
    main()
