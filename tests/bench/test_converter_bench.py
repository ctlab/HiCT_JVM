import importlib.util
import io
import json
from contextlib import redirect_stderr
from pathlib import Path
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch


SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "bench" / "converter_bench.py"
spec = importlib.util.spec_from_file_location("converter_bench", SCRIPT)
bench = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bench)


class BenchDiskUsageTest(unittest.TestCase):
    def test_counts_allocated_sibling_spill_excluding_input_and_output(self):
        with tempfile.TemporaryDirectory(prefix="bench[1]-") as root:
            work = Path(root)
            source = work / "input.hict.hdf5"
            target = work / "output.mcool"
            spill = work / "sorted-contacts-1.bin"
            sparse = work / "sparse.bin"
            for path in (source, target, spill):
                path.write_bytes(bytes(128 * 1024))
            with sparse.open("wb") as fh:
                fh.truncate(1 << 26)

            stats = {"temp_peak_bytes": 0, "temp_samples": 0, "temp_incomplete_samples": 0}
            stop = threading.Event()
            stop.set()
            bench.disk_sampler(work, (source, target), 1, stop, stats)
            self.assertEqual(stats["temp_peak_bytes"],
                             sum(path.stat().st_blocks * 512 for path in (work, spill, sparse)))
            self.assertEqual(stats["temp_samples"], 1)
            self.assertEqual(stats["temp_incomplete_samples"], 0)


class SharedHostTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.cli = self.root / "stub-java"
        self.cli.write_text("""#!/bin/sh
for arg do
    case "$arg" in
        --output=*) output=${arg#--output=} ;;
    esac
done
test -n "$output" && test ! -e "$output" || exit 42
echo "stub output" > "$output"
echo "stub log"
""")
        self.cli.chmod(0o700)
        self.jar = self.root / "stub.jar"
        self.jar.touch()
        self.source = self.root / "input"
        self.source.touch()

    def run_import(self, available_bytes, load_peaks):
        # Start and end load is 12. Capture a transient peak in the disk sampler,
        # just as the long-running CLI would. Each launch uses real GNU time.
        samples = [dict(mem_available_bytes=size, load=[12.0, 11.0, 10.0],
                        swap_used_bytes=256, top_processes=[]) for size in available_bytes]
        peaks = iter(load_peaks)

        def sample_disk(directory, excluded_files, interval, stop, stats):
            stats["peak_load_1m"] = next(peaks)
            stats["temp_samples"] += 1

        results = self.root / "result.jsonl"
        argv = [str(SCRIPT), "--java", str(self.cli), "--jar", str(self.jar),
                "--input", str(self.source), "--direction", "import", "--threads", "4",
                "--budget-gib", "1", "--work-dir", str(self.root / "scratch"),
                "--log-dir", str(self.root / "logs"), "--jsonl", str(results),
                "--shared-heap-limit-mib", "1024"]
        with (patch.object(sys, "argv", argv), patch.object(bench, "host_sample", side_effect=samples),
              patch.object(bench, "disk_sampler", sample_disk),
              patch.object(bench.os, "getloadavg", return_value=(12.0, 11.0, 10.0)),
              patch.object(bench.time, "sleep") as wait, redirect_stderr(io.StringIO())):
            code = bench.main()
        self.assertEqual(list((self.root / "scratch").iterdir()), [])
        return code, [json.loads(line) for line in results.read_text().splitlines()], wait

    def test_waits_for_four_gib_headroom_and_accepts_exact_load_boundary(self):
        minimum = (4096 + 256) * bench.MIB
        code, rows, wait = self.run_import([minimum - 1, minimum], [20.0])
        self.assertEqual(code, 0)
        wait.assert_called_once_with(10)
        self.assertEqual([row["status"] for row in rows], ["ok"])
        self.assertEqual(rows[0]["heap_bytes"], 256 * bench.MIB)
        self.assertIn("-Xmx256m", rows[0]["command"])
        self.assertEqual(rows[0]["host_before"]["mem_available_bytes"], minimum)

    def test_transient_load_above_eight_retries_once_and_retains_both_attempts(self):
        available = [8192 * bench.MIB, 4608 * bench.MIB]
        code, rows, _ = self.run_import(available, [20.01, 13.0])
        self.assertEqual(code, 0)
        self.assertEqual([(r["attempt"], r["status"]) for r in rows], [(1, "discarded"), (2, "ok")])
        self.assertEqual(rows[0]["run_id"], rows[1]["run_id"])
        self.assertEqual([r["host_before"]["mem_available_bytes"] for r in rows], available)
        self.assertEqual([r["heap_bytes"] for r in rows], [1024 * bench.MIB, 512 * bench.MIB])
        self.assertEqual([r["peak_load_1m"] for r in rows], [20.01, 13.0])
        self.assertNotEqual(rows[0]["log"], rows[1]["log"])
        for row in rows:
            self.assertEqual(Path(row["log"]).read_text(), "stub log\n")

    def test_two_discarded_attempts_return_exhausted_status_with_host_samples(self):
        code, rows, _ = self.run_import([8192 * bench.MIB] * 2, [21.0, 22.0])
        self.assertEqual(code, 3)
        self.assertEqual([(r["attempt"], r["status"]) for r in rows],
                         [(1, "discarded"), (2, "discarded")])
        for row in rows:
            self.assertEqual(row["discard_reason"], "one-minute load rose by more than 8")
            self.assertEqual(row["host_before"]["load"][0], 12.0)

    def test_operator_interruption_during_a_load_spike_does_not_retry(self):
        with patch.object(bench.subprocess, "Popen", side_effect=KeyboardInterrupt("SIGTERM")):
            code, rows, _ = self.run_import([8192 * bench.MIB], [23.0])
        self.assertEqual(code, 1)
        self.assertEqual(len(rows), 1)
        self.assertTrue(rows[0]["interrupted"])
        self.assertEqual(rows[0]["error"], "SIGTERM")
        self.assertNotIn("discard_reason", rows[0])

    def test_oom_diagnostic_between_log_head_and_tail_triggers_retry(self):
        self.cli.write_text("#!/bin/sh\n" + "echo before\n" * 12
                            + "echo java.lang.OutOfMemoryError\n" + "echo after\n" * 20
                            + "exit 1\n")
        code, rows, _ = self.run_import([8192 * bench.MIB] * 2, [12.0, 12.0])
        self.assertEqual(code, 3)
        self.assertEqual([r["attempt"] for r in rows], [1, 2])
        for row in rows:
            self.assertEqual(row["discard_reason"], "JVM out of memory")
            self.assertNotIn("java.lang.OutOfMemoryError", row["log_head"] + row["log_tail"])
            self.assertIn("java.lang.OutOfMemoryError", Path(row["log"]).read_text())
