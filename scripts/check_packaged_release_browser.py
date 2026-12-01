#!/usr/bin/env python3
"""Run sequential browser gates on an extracted Linux package and its own runtime/assets."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import sys
import time
from urllib.request import urlopen
from zipfile import ZipFile

from sequence_analysis.overlay_store import OverlayWriter, SEQUENCE_STRIPE_WIDTH


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def prepare_fine_soak_dotplot(primary, output):
    import h5py
    import numpy as np

    with h5py.File(primary, "r") as source:
        assert len(source["contig_info/contig_length_bp"]) == 1
        resolutions = sorted({1, 15, 60, 240, 960, *map(int, source["resolutions"])})
        with OverlayWriter(primary, output, resolutions, {"kind": "alignment-dotplot"},
                           unit="alignment_sample_count", scale=1) as writer:
            for level in resolutions:
                base = f"resolutions/{level}"
                width = (int(source[f"{base}/treap_coo"].attrs["dense_submatrix_size"])
                         if base in source else SEQUENCE_STRIPE_WIDTH)
                bins = [divmod(index, width) for index in range(900 // level, 1100 // level + 1)]
                writer.patch(level, bins, bins, np.full((len(bins), len(bins)), 10))
                writer.record_coverage(level, bins, bins, {"fixture": "fine-grid-soak"})
    return resolutions


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--app", required=True, help="Fresh extracted Linux package root"
    )
    parser.add_argument("--output", required=True, help="Fresh physical /tmp directory")
    parser.add_argument(
        "--source-map",
        action="append",
        default=[],
        help="Physically copy a map into disposable DATA",
    )
    parser.add_argument("--borrelia-dir", type=Path, default=Path(os.environ.get("HICT_BORRELIA_DIR", "/mnt/Models/HiCT/examples/geo-borrelia")), help="Prepared Borrelia example directory")
    parser.add_argument("--webui-commit", required=True)
    parser.add_argument(
        "--browser-python",
        default=sys.executable,
        help="Python with Playwright and NumPy for browser child processes",
    )
    parser.add_argument("--soak-seconds", type=int, default=1800)
    parser.add_argument("--layers", type=int, choices=(4,), help="Run the mixed-source soak with four visible layers")
    args = parser.parse_args()
    app, out = Path(args.app).absolute(), Path(args.output).absolute()
    for path in (app, out):
        assert path == path.resolve() and path.is_relative_to("/tmp"), path
    assert args.soak_seconds > 0
    out.mkdir(exist_ok=False)
    data = out / "data"
    data.mkdir()
    required = sum(Path(source).stat().st_size for source in args.source_map) + 2 * (1 << 30)
    assert shutil.disk_usage(out).free >= required, (
        f"Release qualification needs {required} free bytes for physical input copies "
        "and 2 GiB of working headroom; free space before starting"
    )
    jar = app / "lib/hict.jar"
    assert jar.is_file() and (app / "webui/index.html").is_file()
    with ZipFile(jar) as archive:
        packaged_version = archive.read("version.txt").decode("utf-8").splitlines()[0].strip()
        webui_version = json.loads(archive.read("webui-package.json"))["version"]
        packaged_changelog = archive.read("CHANGELOG.md").decode("utf-8").strip()
    assert packaged_version and webui_version and packaged_changelog
    (data / "version.txt").write_text("unrelated-data-directory-version\n")
    (data / "CHANGELOG.md").write_text("# Unrelated data directory changelog\n")
    evidence = {
        "status": "preparing",
        "jarSha256": sha256(jar),
        "app": str(app),
        "stages": [],
    }

    def save():
        pending = out / ".qualification.json.tmp"
        try:
            pending.write_text(json.dumps(evidence, indent=2))
            pending.replace(out / "qualification.json")
        finally:
            pending.unlink(missing_ok=True)

    save()
    with (out / "fixture.log").open("w") as log:
        subprocess.run(
            [
                "java",
                "--class-path",
                str(jar),
                "src/test/java/ru/itmo/ctlab/hict/fixtures/ReinforcementHdf5Fixture.java",
                "mixed-pyramids",
                str(data),
            ],
            check=True,
            stdout=log,
            stderr=subprocess.STDOUT,
        )
    subprocess.run(["java", "--class-path", str(jar),
                    "src/test/java/ru/itmo/ctlab/hict/fixtures/ReinforcementHdf5Fixture.java",
                    str(data)], check=True)
    from check_structural_edits_browser import prepare_fixture

    prepare_fixture(data, jar)
    (data / "mixed.fa").write_text(">tiny\n" + ("ACGTTGCA" * 1503)[:12017] + "\n")
    import h5py

    with h5py.File(data / "incomplete.hict.hdf5", "w") as partial:
        partial.create_dataset("resolutions/100000/treap_coo/block_length", data=[1])
    layer_files = []
    if args.layers:
        for name, units in (("mixed-soak-contacts", None), ("mixed-soak-dotplot", "ALIGNMENT_SAMPLE_COUNT"),
                            ("mixed-soak-identity", "IDENTITY_PERCENT")):
            filename = f"{name}.hict.hdf5"
            if units == "ALIGNMENT_SAMPLE_COUNT":
                evidence["fineDotplotResolutions"] = prepare_fine_soak_dotplot(
                    data / "mixed-primary.hict.hdf5", data / filename)
                layer_files.extend(("--layer-file", filename))
                continue
            shutil.copyfile(data / "mixed-primary.hict.hdf5", data / filename)
            if units is not None:
                with h5py.File(data / filename, "r+") as layer:
                    layer.attrs.create("hict_source_metadata_version", 1, dtype="i4")
                    layer.attrs["hict_source_units"] = units
                    layer.attrs["contact_data_state"] = "ABSENT"
                    if units == "IDENTITY_PERCENT":
                        layer.attrs["hict_score_scale"] = 1.0
            layer_files.extend(("--layer-file", filename))
    for filename in ("borrelia.hict.hdf5", "borrelia-matching.fa"):
        shutil.copyfile(args.borrelia_dir / filename, data / filename)
    names = ["mixed-primary.hict.hdf5"]
    inputs = []
    for source in map(Path, args.source_map):
        assert source.is_file() and not source.is_symlink()
        target = data / source.name
        assert not target.exists(), target
        shutil.copyfile(source, target)
        source_hash = sha256(source)
        assert sha256(target) == source_hash, f"Source changed while copying: {source}"
        inputs.append(
            {
                "filename": source.name,
                "sha256": source_hash,
                "bytes": target.stat().st_size,
            }
        )
        names.append(source.name)
    evidence["inputSources"] = inputs
    hashes = {p.name: sha256(p) for p in data.glob("*.hdf5")}
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    api = web = f"http://127.0.0.1:{port}"
    env = {
        **os.environ,
        "DATA_DIR": str(data),
        "PROCESSED_DIR": str(out / "processed"),
        "HICT_PORT": str(port),
        "HICT_BIND_HOST": "127.0.0.1",
        "AUTO_OPEN_BROWSER": "false",
        "WEBUI_ROOT": str(app / "webui"),
        "HICT_TOOLCHAIN_DIR": str(app / "toolchains/linux_x86_64"),
        "JDK_JAVA_OPTIONS": "-Xmx2g -XX:NativeMemoryTracking=summary",
        "HICT_JAVA_OPTS": "",
    }
    env.pop("HICT_JHDF5_NATIVES_ARCHIVE", None)
    server = None
    try:
        with (out / "server.log").open("w") as log:
            server = subprocess.Popen(
                [str(app / "bin/hict"), "start-server", "--serve-webui=true"],
                env=env,
                cwd=data,
                stdout=log,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
            evidence.update(status="starting", api=api, url=web, pid=server.pid)
            save()
            deadline = time.monotonic() + 60
            while True:
                assert server.poll() is None, "Packaged server exited during startup"
                try:
                    with urlopen(api + "/version", timeout=2) as response:
                        version = json.load(response)
                    with urlopen(web + "/", timeout=2) as response:
                        index = response.read()
                    break
                except OSError:
                    if time.monotonic() > deadline:
                        raise TimeoutError("Packaged API/WebUI startup timed out")
                    time.sleep(0.1)
            assert version["version"] == packaged_version, version
            with urlopen(api + "/changelog", timeout=2) as response:
                assert json.load(response)["text"] == packaged_changelog
            assert index == (app / "webui/index.html").read_bytes()
            assets = []
            for asset in sorted((app / "webui/assets").rglob("*")):
                if not asset.is_file():
                    continue
                relative = asset.relative_to(app / "webui").as_posix()
                with urlopen(web + "/" + relative, timeout=20) as response:
                    actual = response.read()
                assert hashlib.sha256(actual).hexdigest() == sha256(asset), relative
                assets.append(
                    {"path": relative, "sha256": sha256(asset), "bytes": len(actual)}
                )
            evidence.update(
                status="running", version=version, assetCount=len(assets),
                packagedMetadataVerified=True,
            )
            (out / "served-assets.json").write_text(json.dumps(assets, indent=2))
            save()
            common = ["--url", web, "--api", api]

            def stage(name, script, arguments):
                target = out / name
                print("Starting", name, flush=True)
                row = {"stage": name, "status": "running", "startedAt": time.time()}
                evidence["stages"].append(row)
                save()
                with (out / (name + ".log")).open("w") as stage_log:
                    result = subprocess.run(
                        [
                            args.browser_python,
                            "scripts/" + script,
                            *common,
                            "--output",
                            str(target),
                            *arguments,
                        ],
                        stdout=stage_log,
                        stderr=subprocess.STDOUT,
                    )
                row.update(
                    status="passed" if result.returncode == 0 else "failed",
                    exitCode=result.returncode,
                    elapsedSeconds=time.time() - row["startedAt"],
                )
                save()
                assert (
                    result.returncode == 0
                ), f'{name} failed; inspect {out/(name+".log")}'
                print("Passed", name, flush=True)

            stage(
                "metadata",
                "check_release_metadata_browser.py",
                [
                    "--webui-version",
                    webui_version,
                    "--webui-commit",
                    args.webui_commit,
                    "--file",
                    "mixed-primary.hict.hdf5",
                ],
            )
            stage(
                "menus",
                "check_menu_surfaces_browser.py",
                ["--file", "structural.hict.hdf5"],
            )
            stage("fine-overlay", "check_fine_sequence_overlay_browser.py", [])
            stage("legacy-overview", "check_legacy_overview_browser.py", [
                "--data-dir", str(data),
                "--session", str(out / "fine-overlay/fine-overlay-session.json"),
            ])
            stage("boundaries", "check_release_boundaries.py", ["--data-dir", str(data)])
            stage("structural", "check_structural_edits_browser.py", [])
            stage("incomplete-open", "check_incomplete_map_browser.py", [])
            stage("offline", "check_offline_browser.py", [])
            for name in ["structural.hict.hdf5", *names[1:]]:
                stage(
                    "performance-" + Path(name).stem,
                    "check_reinforcement_baseline_browser.py",
                    ["--filename", name, "--release-gate"],
                )
            stage(
                "soak",
                "check_release_soak_browser.py",
                [
                    "--files",
                    *(["mixed-primary.hict.hdf5"] if args.layers else names),
                    "--duration-seconds",
                    str(args.soak_seconds),
                    "--server-pid",
                    str(server.pid),
                    "--native-memory",
                ] + (["--layers", str(args.layers), "--require-fine-dotplot", *layer_files] if args.layers else []),
            )
            assert hashes == {
                p.name: sha256(p) for p in data.glob("*.hdf5")
            }, "Native source bytes changed"
            assert sha256(jar) == evidence["jarSha256"], "Packaged JAR changed"
            evidence.update(
                status="passed",
                sourceHashes=hashes,
                qualifiesThirtyMinuteSoak=args.soak_seconds >= 1800,
            )
            save()
    except BaseException as error:
        evidence.update(status="failed", error=str(error))
        save()
        raise
    finally:
        if server and server.poll() is None:
            os.killpg(server.pid, signal.SIGTERM)
            try:
                server.wait(timeout=20)
            except subprocess.TimeoutExpired:
                os.killpg(server.pid, signal.SIGKILL)
                server.wait(timeout=10)


if __name__ == "__main__":
    main()
