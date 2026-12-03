"""Exercise the GUI and redirected CLI entry points from the real Windows package."""

import argparse
import ctypes as ct
import json
import os
from pathlib import Path
import struct
import subprocess
import tempfile
import time
from ctypes import wintypes as wt


def pe_subsystem(path: Path) -> int:
    with path.open("rb") as stream:
        assert stream.read(2) == b"MZ", path
        stream.seek(0x3C)
        offset, = struct.unpack("<I", stream.read(4))
        stream.seek(offset)
        assert stream.read(4) == b"PE\0\0", path
        stream.seek(offset + 24 + 68)
        return struct.unpack("<H", stream.read(2))[0]


def icon_sizes(path: Path) -> list[int]:
    kernel = ct.windll.kernel32
    kernel.LoadLibraryExW.argtypes = (wt.LPCWSTR, wt.HANDLE, wt.DWORD)
    kernel.LoadLibraryExW.restype = wt.HMODULE
    kernel.FindResourceW.argtypes = (wt.HMODULE, ct.c_void_p, ct.c_void_p)
    kernel.FindResourceW.restype = wt.HRSRC
    kernel.SizeofResource.argtypes = (wt.HMODULE, wt.HRSRC)
    kernel.SizeofResource.restype = wt.DWORD
    kernel.LoadResource.argtypes = (wt.HMODULE, wt.HRSRC)
    kernel.LoadResource.restype = wt.HGLOBAL
    kernel.LockResource.argtypes = (wt.HGLOBAL,)
    kernel.LockResource.restype = ct.c_void_p
    kernel.FreeLibrary.argtypes = (wt.HMODULE,)

    module = kernel.LoadLibraryExW(str(path), None, 0x22)  # AS_DATAFILE | AS_IMAGE_RESOURCE
    assert module, path
    try:
        group = kernel.FindResourceW(module, 1, 14)  # Resource ID 1, RT_GROUP_ICON
        assert group, path
        resource = kernel.LoadResource(module, group)
        address = kernel.LockResource(resource)
        assert address, path
        data = ct.string_at(address, kernel.SizeofResource(module, group))
        reserved, image_type, count = struct.unpack_from("<HHH", data)
        assert (reserved, image_type, len(data)) == (0, 1, 6 + 14 * count), path
        sizes = []
        for index in range(count):
            width, height = struct.unpack_from("<BB", data, 6 + 14 * index)
            assert width == height, (path, width, height)
            sizes.append(width or 256)
        return sorted(sizes)
    finally:
        kernel.FreeLibrary(module)


def windows() -> list[dict]:
    result = []
    user = ct.windll.user32
    callback_type = ct.WINFUNCTYPE(wt.BOOL, wt.HWND, wt.LPARAM)

    @callback_type
    def collect(handle, _):
        if user.IsWindowVisible(wt.HWND(handle)):
            pid = wt.DWORD()
            title = ct.create_unicode_buffer(256)
            class_name = ct.create_unicode_buffer(256)
            user.GetWindowThreadProcessId(wt.HWND(handle), ct.byref(pid))
            user.GetWindowTextW(wt.HWND(handle), title, len(title))
            user.GetClassNameW(wt.HWND(handle), class_name, len(class_name))
            result.append(dict(handle=handle, pid=pid.value, title=title.value, class_name=class_name.value))
        return True

    user.EnumWindows(collect, 0)
    return result


def dialog_message(handle: int) -> str:
    parts = []
    user = ct.windll.user32
    callback_type = ct.WINFUNCTYPE(wt.BOOL, wt.HWND, wt.LPARAM)

    @callback_type
    def collect(child, _):
        class_name = ct.create_unicode_buffer(32)
        user.GetClassNameW(wt.HWND(child), class_name, len(class_name))
        if class_name.value.casefold() == "static":
            text = ct.create_unicode_buffer(2048)
            user.GetWindowTextW(wt.HWND(child), text, len(text))
            if text.value.strip():
                parts.append(text.value.strip())
        return True

    user.EnumChildWindows(wt.HWND(handle), collect, 0)
    return " ".join(parts)


def desktop_launch(executable: Path, env: dict, *, cold=False) -> dict:
    kernel = ct.windll.kernel32
    # Launch as Explorer would, from a GUI parent without a console or redirection.
    kernel.FreeConsole()
    before = {item["handle"] for item in windows()}
    child = subprocess.Popen([str(executable)], env=env)
    seen = {}
    try:
        cutoff = time.monotonic() + (150 if cold else 45)
        while time.monotonic() < cutoff:
            assert child.poll() is None, f"{executable} exited before opening its Swing window"
            current = [item for item in windows() if item["handle"] not in before]
            for item in current:
                seen[item["handle"]] = item
                assert item["class_name"] != "ConsoleWindowClass", current
                if item["pid"] == child.pid and item["title"] == "HiCT" and item["class_name"] == "#32770":
                    message = dialog_message(item["handle"])
                    raise AssertionError(f"{executable} displayed a startup error: {message or current}")
            launcher = next((item for item in current if item["title"] == "HiCT Launcher"
                             and item["class_name"] == "SunAwtFrame"), None)
            if launcher:
                for pid in {child.pid, launcher["pid"]}:
                    if kernel.AttachConsole(pid):
                        kernel.FreeConsole()
                        raise AssertionError(f"HiCT process {pid} received a console")
                if cold:
                    assert any(item["pid"] == child.pid and item["title"] == "HiCT"
                               and item["class_name"].casefold() == "static" for item in seen.values()), seen
                return {"launcher": launcher, "observed_windows": list(seen.values())}
            time.sleep(0.05)
        raise AssertionError(f"No HiCT Swing window appeared for {executable}: {list(seen.values())}")
    finally:
        if child.poll() is None:
            subprocess.run(["taskkill", "/PID", str(child.pid), "/T", "/F"], check=True,
                           capture_output=True, creationflags=subprocess.CREATE_NO_WINDOW)
        child.wait(timeout=15)


def redirected_command(executable: Path, env: dict, arguments: list[str], expected: str) -> str:
    completed = subprocess.run([str(executable), *arguments], env=env, capture_output=True,
                               timeout=60, check=True)
    output = completed.stdout.decode("utf-8", errors="replace")
    assert expected in output, (executable, arguments, output, completed.stderr)
    return output.strip()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--package", required=True, type=Path)
    parser.add_argument("--exe", required=True, type=Path)
    parser.add_argument("--version", required=True)
    parser.add_argument("--check-system-install", action="store_true")
    args = parser.parse_args()
    package = args.package.resolve()
    portable = args.exe.resolve()
    extracted = package / "bin" / "hict-cli.exe"
    starter = package / "bin" / "HiCT-starter.exe"
    result = {"pe_subsystems": {item.name: pe_subsystem(item) for item in (portable, extracted, starter)}}
    assert set(result["pe_subsystems"].values()) == {2}, result
    for item in (portable, extracted, starter):
        sizes = icon_sizes(item)
        assert sizes == [16, 20, 24, 30, 32, 36, 40, 48, 64, 96, 128, 256], (item, sizes)
        result.setdefault("icon_sizes", {})[item.name] = sizes

    with tempfile.TemporaryDirectory(prefix="hict-launcher-console-") as temporary:
        work = Path(temporary)
        env = os.environ | {"HICT_PORTABLE_CACHE_ROOT": str(work / "cache"),
                            "LOCALAPPDATA": str(work / "local"), "APPDATA": str(work / "roaming"),
                            "DATA_DIR": str(work / "data"), "HICT_LAUNCHER_CONFIG": str(work / "launcher.properties")}
        Path(env["DATA_DIR"]).mkdir()
        Path(env["HICT_LAUNCHER_CONFIG"]).write_text("updateCheckOnStart=false\n", encoding="ascii")
        root = Path(env["LOCALAPPDATA"]) / "Programs" / "HiCT"
        version_dir = root / "versions" / args.version
        version_dir.parent.mkdir(parents=True)
        # Exercise Windows text files as well as the LF format written by InstallManager.
        (root / "current").write_bytes((args.version + "\r\n").encode("ascii"))
        subprocess.run(["cmd.exe", "/d", "/c", "mklink", "/J", str(version_dir), str(package)],
                       check=True, capture_output=True, creationflags=subprocess.CREATE_NO_WINDOW)

        try:
            result["redirected_help"] = redirected_command(portable, env, ["--hict-run-help"], "Usage:")
            result["portable_desktop"] = desktop_launch(portable, env, cold=True)
            result["installed_desktop"] = desktop_launch(starter, env)
            (root / "current").write_bytes((args.version + "\n").encode("ascii"))
            result["redirected_version"] = redirected_command(starter, env, ["--version"], "HiCT " + args.version)
            if args.check_system_install:
                result["system_install"] = installed_for_everyone(portable, args.version, env, work)
        finally:
            version_dir.rmdir()
    print(json.dumps(result, indent=2))


def installed_for_everyone(portable: Path, version: str, env: dict, work: Path) -> dict:
    assert ct.windll.shell32.IsUserAnAdmin(), "The Windows packaging runner must have an elevated token for this check"
    root = Path(os.environ["ProgramFiles"]) / "HiCT"
    assert not root.exists(), f"The packaging test needs an unused system install root: {root}"
    before = work / "data" / "existing-map.hict.hdf5"
    before.write_bytes(b"Existing user data")
    starter = root / "HiCT.exe"

    def command(path: Path, *args: str) -> subprocess.CompletedProcess:
        return subprocess.run([str(path), *args], env=env, check=True, capture_output=True, timeout=180,
                              creationflags=subprocess.CREATE_NO_WINDOW)

    try:
        command(portable, "--hict-install-for-everyone", "0", "0")
        runtime = root / "versions" / version / "bin" / "hict-cli.exe"
        assert runtime.is_file(), runtime
        actual = command(starter, "--dry-run").stdout.decode("utf-8", errors="replace").strip()
        assert Path(actual) == runtime, (actual, runtime)
        assert not (root / "data" / version).exists(), "System-wide installation stored per-user data in Program Files"
        command(starter, "--hict-manage-system", "uninstall")
        deadline = time.monotonic() + 45
        while root.exists() and time.monotonic() < deadline:
            time.sleep(.15)
        assert not root.exists(), f"The system-wide installation was not removed: {root}"
        assert before.read_bytes() == b"Existing user data"
        return {"program_root": str(root), "active_version": version, "user_data_preserved": True, "uninstalled": True}
    except subprocess.CalledProcessError as failure:
        raise AssertionError(f"{failure.cmd} returned {failure.returncode}\n"
                             f"{failure.stdout!r}\n{failure.stderr!r}") from failure
    finally:
        if starter.is_file() and not (root / ".pending-uninstall").exists():
            subprocess.run([str(starter), "--hict-manage-system", "uninstall"], env=env, timeout=60,
                           creationflags=subprocess.CREATE_NO_WINDOW)


if __name__ == "__main__":
    main()
