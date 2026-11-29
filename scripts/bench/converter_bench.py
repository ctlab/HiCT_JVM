#!/usr/bin/env python3
r"""Measure the HiCT converter on Linux with GNU time and du.

Example (results and optional profiles survive cleanup of the working directory):

  python3 converter_bench.py --jar hict-fat.jar --input example.mcool \
      --direction roundtrip --engine legacy --threads 4 --budget-gib 4 \
      --work-dir /tmp/hict-bench --jsonl results.jsonl --log-dir logs

Import uses the CLI defaults. Export uses all resolutions, internal mode, and
no balancing. Repeat --import-arg or --export-arg for other converter options,
e.g. --import-arg=--no-build-resolution-pyramid --import-arg=--no-balance-input-coolers.
Use --jfr-dir profiles to save a separate recording per JVM.
Set HICT_TOOLCHAIN_DIR when using external hictk binaries.
"""

import argparse
from collections import deque
from contextlib import ExitStack
import glob
import json
import math
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import uuid


STAGE = re.compile(r"\bHICT_STAGE stage=(\S+) progress=([\d.]+)")
RESOLUTION = re.compile(r"\bResolution (\d+ [^:\r\n]+):\s*(\d+)%\s*\(")
TIMESTAMP = re.compile(r"\bt=(\d+)\b")
SHARED_HOST_LABEL = "Shared desktop host, representative, not for publication"
MIB = 1 << 20


def host_sample():
    meminfo = {}
    for line in Path("/proc/meminfo").read_text().splitlines():
        key, value = line.split(":", 1)
        if key in {"MemAvailable", "SwapTotal", "SwapFree"}:
            meminfo[key] = int(value.split()[0]) * 1024
    processes = subprocess.check_output(
        ["ps", "-eo", "pid=,rss=,pcpu=,comm=", "--sort=-rss"], text=True)
    top = []
    for line in processes.splitlines():
        pid, rss, cpu, name = line.split(maxsplit=3)
        if int(pid) == os.getpid():
            continue
        top.append(dict(pid=int(pid), rss_bytes=int(rss) * 1024, cpu_percent=float(cpu), name=name))
        if len(top) == 3:
            break
    return dict(at_ms=time.time_ns() // 1_000_000, load=os.getloadavg(),
                mem_available_bytes=meminfo["MemAvailable"],
                swap_used_bytes=meminfo["SwapTotal"] - meminfo["SwapFree"], top_processes=top)


def shared_heap_mib(available_bytes, limit_mib):
    return min(limit_mib, (available_bytes - 4096 * MIB) // MIB)


def load_increased(before, peak):
    return peak - before > 8


def track_phase(phases, line):
    # Stage details can themselves contain nested resolution progress.
    events = []
    stage = STAGE.search(line)
    if stage:
        events.append((stage[1], float(stage[2]), line.partition(" detail=")[0]))
    resolution = RESOLUTION.search(line)
    if resolution:
        events.append(("Resolution " + resolution[1], int(resolution[2]) / 100,
                       line[resolution.start():]))
    for name, progress, message in events:
        stamp = TIMESTAMP.search(message) or TIMESTAMP.search(line.partition(" detail=")[0])
        now = int(stamp[1]) if stamp else time.time_ns() // 1_000_000
        clock = "cli" if stamp else "observer"
        phase = phases.setdefault(name, {"first_ms": now, "first_progress": progress,
                                         "last_ms": now, "timestamp_source": clock})
        if clock != phase["timestamp_source"]:
            phase["timestamp_source"] = "mixed"
        if now < phase["first_ms"]:
            phase.update(first_ms=now, first_progress=progress)
        if now >= phase["last_ms"]:
            phase.update(last_ms=now, last_progress=progress)
        phase["observed_seconds"] = (phase["last_ms"] - phase["first_ms"]) / 1000


def disk_sampler(directory, excluded_files, interval, stop, stats):
    # Sorters can spill alongside the output as well as into java.io.tmpdir.
    # GNU du counts allocated blocks. A converter can remove a file during a walk.
    exclusions = ["--exclude=" + glob.escape(str(path)) for path in excluded_files]
    while True:
        if "peak_load_1m" in stats:
            stats["peak_load_1m"] = max(stats["peak_load_1m"], os.getloadavg()[0])
        usage = subprocess.run(["du", "-s", "-B1", *exclusions, "--", directory], capture_output=True)
        if usage.stdout:
            size = int(usage.stdout.split(maxsplit=1)[0])
            stats["temp_peak_bytes"] = max(stats["temp_peak_bytes"], size)
            stats["temp_samples"] += 1
        if usage.returncode:
            stats["temp_incomplete_samples"] += 1
        if stop.wait(interval):
            break


def time_metrics(path, threads):
    fields = {}
    for line in path.read_text().splitlines():
        key, sep, value = line.strip().rpartition(": ")
        if sep:
            fields[key] = value
    elapsed = fields["Elapsed (wall clock) time (h:mm:ss or m:ss)"].split(":")
    wall = 0.0
    for part in elapsed:
        wall = wall * 60 + float(part)
    user = float(fields["User time (seconds)"])
    system = float(fields["System time (seconds)"])
    cpu = (user + system) * 100 / wall if wall else None
    return {"wall_seconds": wall, "user_seconds": user, "system_seconds": system,
            "gnu_cpu_percent": fields["Percent of CPU this job got"],
            "cpu_percent": cpu, "cpu_percent_per_thread": cpu / threads if cpu is not None else None,
            "peak_rss_bytes": int(fields["Maximum resident set size (kbytes)"]) * 1024}


def converter_options(args, direction):
    if direction == "import":
        return list(args.import_arg)
    opts = list(args.export_arg)
    keys = {arg.split("=", 1)[0].removeprefix("--").removeprefix("no-") for arg in opts}
    defaults = {"all-resolutions": "--all-resolutions", "export-mode": "--export-mode=internal",
                "balance-exported-coolers": "--no-balance-exported-coolers"}
    return [value for key, value in defaults.items() if key not in keys] + opts


def measure(args, direction, source, output, scratch, run_id, attempt):
    temp = scratch / "tmp"
    home = scratch / "home"
    data = scratch / "data"
    for directory in (temp, home, data):
        directory.mkdir()
    budget = str(int(args.budget_gib * (1 << 30)))
    overrides = {
        "LC_ALL": "C", "HOME": str(home), "DATA_DIR": str(data), "TMPDIR": str(temp),
        "XDG_CACHE_HOME": str(home / ".cache"), "XDG_DATA_HOME": str(home / ".local/share"),
        "XDG_CONFIG_HOME": str(home / ".config"), "HICT_EXPORT_TMPDIR": str(temp),
        "HICT_CONVERTER_ENGINE": args.engine, "HICT_CONVERSION_THREADS": str(args.threads),
        "HICT_CONVERSION_MAX_MEMORY_BYTES": budget,
        "HICT_IMPORT_MAX_MEMORY_BYTES": budget, "HICT_EXPORT_MAX_MEMORY_BYTES": budget,
    }
    env = os.environ | overrides
    java = [args.java, *args.java_arg, f"-Djava.io.tmpdir={temp}", f"-Duser.home={home}"]
    stem = f"{run_id}-{direction}"
    shared = {}
    if args.shared_heap_limit_mib:
        while True:
            before = host_sample()
            heap = shared_heap_mib(before["mem_available_bytes"], args.shared_heap_limit_mib)
            if heap >= 256:
                break
            print("Waiting for JVM heap headroom", file=sys.stderr, flush=True)
            time.sleep(10)
        java.append(f"-Xmx{heap}m")
        shared = dict(shared_host=SHARED_HOST_LABEL, host_before=before,
                      heap_bytes=heap * MIB, peak_load_1m=before["load"][0])
        print(f"{direction} attempt {attempt}: heap {heap} MiB, load {before['load'][0]:.2f}",
              file=sys.stderr, flush=True)
    if attempt > 1:
        stem += f"-attempt{attempt}"
    log = args.log_dir / (stem + ".log") if args.log_dir else None
    recording = args.jfr_dir / (stem + ".jfr") if args.jfr_dir else None
    if recording:
        java.append(f"-XX:StartFlightRecording=filename={recording},settings={args.jfr_settings},dumponexit=true")
    converter = "mcool-to-hict" if direction == "import" else "hict-to-mcool"
    cli = java + ["-jar", str(args.jar), "convert", converter]
    options = converter_options(args, direction)
    if args.engine != "legacy":
        # Picocli rejects unsupported flags on old packages. An environment variable alone
        # would be silently ignored and would misidentify the legacy run as a new engine.
        options.append(f"--converter-engine={args.engine}")
    report = scratch / "time.txt"
    command = ["/usr/bin/time", "-v", "-o", str(report), "--", *cli,
               f"--input={source}", f"--output={output}", f"--parallelism={args.threads}", *options]
    record = {
        **shared, "attempt": attempt,
        "run_id": run_id, "dataset": str(args.input), "direction": direction,
        "engine_requested": args.engine, "threads": args.threads, "budget_bytes": int(budget),
        "input": str(source), "input_bytes": source.stat().st_size, "output": str(output),
        "command": command, "env_overrides": overrides, "started_ms": time.time_ns() // 1_000_000,
        "toolchain_dir": env.get("HICT_TOOLCHAIN_DIR"),
        "phases": {}, "temp_peak_bytes": 0, "temp_samples": 0, "temp_incomplete_samples": 0,
        "temp_sample_interval_seconds": args.sample_interval, "log": str(log) if log else None,
        "jfr": str(recording) if recording else None, "status": "failed",
    }
    stop = threading.Event()
    sampler = threading.Thread(target=disk_sampler, args=(
        scratch.parent, (source, output, report), args.sample_interval, stop, record))
    head = []
    tail = deque(maxlen=16)
    memory_failure = None
    try:
        with ExitStack() as stack:
            logfile = stack.enter_context(log.open("x")) if log else None
            sampler.start()
            stack.callback(sampler.join)
            stack.callback(stop.set)
            with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                  text=True, errors="replace", cwd=scratch, env=env,
                                  start_new_session=True) as process:
                try:
                    for line in process.stdout:
                        if logfile:
                            logfile.write(line)
                        if "OutOfMemoryError" in line:
                            memory_failure = "JVM out of memory"
                        elif "failed with exit code 137" in line:
                            memory_failure = "external converter SIGKILL (possible OOM kill)"
                        track_phase(record["phases"], line)
                        if len(head) < 8:
                            head.append(line.rstrip())
                        tail.append(line.rstrip())
                    record["exit_code"] = process.wait()
                except BaseException:
                    # Stop descendants (including hictk) before removing their files.
                    try:
                        os.killpg(process.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    process.wait()
                    raise
        record.update(time_metrics(report, args.threads))
        if record["exit_code"]:
            raise RuntimeError(f"converter exited with status {record['exit_code']}")
        if not output.is_file() or output.stat().st_size == 0:
            raise RuntimeError("converter did not produce a nonempty output")
        if record["temp_samples"] == 0:
            raise RuntimeError("could not measure temporary disk usage")
        record["status"] = "ok"
    except (OSError, KeyError, ValueError, RuntimeError, KeyboardInterrupt) as exc:
        record["error"] = str(exc) or type(exc).__name__
        if isinstance(exc, KeyboardInterrupt):
            record["interrupted"] = True
        record["log_head"] = head
        record["log_tail"] = list(tail)
    finally:
        if shared and not record.get("interrupted"):
            record["peak_load_1m"] = max(record["peak_load_1m"], os.getloadavg()[0])
            if record.get("exit_code") in (137, -signal.SIGKILL):
                # GNU time returns 128 + signal. A bare SIGKILL cannot identify its sender.
                record["discard_reason"] = "SIGKILL (possible OOM kill)"
            elif memory_failure:
                record["discard_reason"] = memory_failure
            elif load_increased(before["load"][0], record["peak_load_1m"]):
                record["discard_reason"] = "one-minute load rose by more than 8"
            if "discard_reason" in record:
                record["status"] = "discarded"
        record["output_bytes"] = output.stat().st_size if output.exists() else 0
        if recording and not recording.exists():
            record["jfr"] = None
        entry = json.dumps(record, allow_nan=False)
        with args.jsonl.open("a") as results:
            results.write(entry + "\n")
            results.flush()
        print(f"{direction} {record['status']}: {record.get('error', str(record.get('wall_seconds')) + ' s')} "
              f"({args.jsonl})", file=sys.stderr, flush=True)
    return record["status"]


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--jar", required=True, type=Path)
    parser.add_argument("--input", required=True, type=Path)
    parser.add_argument("--direction", choices=["import", "export", "roundtrip"], required=True)
    parser.add_argument("--engine", default="legacy", help="legacy for old CLIs or an engine supported by this build")
    parser.add_argument("--threads", required=True, type=int)
    parser.add_argument("--budget-gib", required=True, type=float)
    parser.add_argument("--work-dir", required=True, type=Path, help="parent for a disposable private run directory")
    parser.add_argument("--jsonl", required=True, type=Path, help="append one JSON line per converter invocation")
    parser.add_argument("--log-dir", type=Path)
    parser.add_argument("--jfr-dir", type=Path)
    parser.add_argument("--jfr-settings", default="profile", help="JFR settings name or absolute .jfc path")
    parser.add_argument("--java", default="java", help="Java binary on PATH or explicit path")
    parser.add_argument("--java-arg", action="append", default=[], help="repeatable JVM argument, e.g. --java-arg=-Xmx5g")
    parser.add_argument("--shared-heap-limit-mib", type=int,
                        help="measure on a shared host with an adaptive heap up to this size and 4 GiB of headroom")
    parser.add_argument("--import-arg", action="append", default=[])
    parser.add_argument("--export-arg", action="append", default=[])
    parser.add_argument("--sample-interval", type=float, default=0.25, help="seconds between du samples")
    args = parser.parse_args()
    if args.shared_heap_limit_mib is not None and (
            args.shared_heap_limit_mib < 256 or any(a.startswith("-Xmx") for a in args.java_arg)):
        parser.error("shared-host runs require a heap limit of at least 256 MiB and supply their own -Xmx")
    if (args.threads <= 0 or not math.isfinite(args.budget_gib) or args.budget_gib < 2**-30
            or not math.isfinite(args.sample_interval) or args.sample_interval <= 0):
        parser.error("threads, budget (at least one byte), and sample interval must be positive")
    for option in args.import_arg + args.export_arg:
        if option.split("=", 1)[0] in {"-i", "--input", "-o", "--output", "--parallelism", "--converter-engine"}:
            parser.error(f"the benchmark supplies {option}")
    args.jar = args.jar.resolve()
    args.input = args.input.resolve()
    if not args.jar.is_file() or not args.input.is_file():
        parser.error("both --jar and --input must be files")
    if not (shutil.which(args.java) and shutil.which("du") and Path("/usr/bin/time").is_file()):
        parser.error("the benchmark requires Java, GNU du, and GNU /usr/bin/time")
    args.java = str(Path(shutil.which(args.java)).resolve())
    args.jsonl = args.jsonl.resolve()
    if args.jsonl in (args.jar, args.input):
        parser.error("--jsonl must be a separate results file")
    args.work_dir = args.work_dir.resolve()
    for key in ("jfr_dir", "log_dir"):
        if getattr(args, key):
            setattr(args, key, getattr(args, key).resolve())
    for directory in (args.work_dir, args.jsonl.parent, args.log_dir, args.jfr_dir):
        if directory:
            directory.mkdir(parents=True, exist_ok=True)
    run_id = uuid.uuid4().hex
    with tempfile.TemporaryDirectory(dir=args.work_dir, prefix="converter-bench-") as directory:
        run_dir = Path(directory)
        source = args.input
        directions = ["import", "export"] if args.direction == "roundtrip" else [args.direction]
        for direction in directions:
            output = run_dir / ("out.hict.hdf5" if direction == "import" else "out.mcool")
            for attempt in (1, 2):
                with tempfile.TemporaryDirectory(dir=run_dir, prefix=direction + "-") as scratch:
                    status = measure(args, direction, source, output, Path(scratch), run_id, attempt)
                if status == "ok":
                    break
                if status != "discarded":
                    return 1
                output.unlink(missing_ok=True)
            else:
                return 3  # Shared-host measurement discarded twice.
            source = output
    return 0


if __name__ == "__main__":
    def interrupted(signum, frame):
        raise KeyboardInterrupt(signal.Signals(signum).name)

    signal.signal(signal.SIGTERM, interrupted)
    sys.exit(main())
