#!/usr/bin/env python3
"""Install an exact published build with the documented terminal command."""

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from tempfile import TemporaryDirectory


ROOT = Path(__file__).resolve().parents[2]
INSTALLERS = ("install-hict.sh", "install-hict.sh.sig", "install-hict.ps1", "install-hict.ps1.sig")


def release(repo, path):
    return json.loads(subprocess.check_output(["gh", "api", f"repos/{repo}/releases/{path}"]))


def release_assets(repo, detail):
    endpoint = f"repos/{repo}/releases/{detail['id']}/assets?per_page=100"
    pages = json.loads(subprocess.check_output(["gh", "api", "--paginate", "--slurp", endpoint]))
    return {asset["name"]: asset["digest"] for page in pages for asset in page if asset["state"] == "uploaded"}


def documentation_command(channel, language):
    docs = (ROOT / "docs/install.md").read_text(encoding="utf-8")
    section = rf"^<!-- installer-check: {channel} {language} -->\s*```{language}\n([^`]+)\n```$"
    match = re.search(section, docs, re.MULTILINE)
    if not match:
        raise RuntimeError(f"The {channel} {language} command is missing from docs/install.md")
    return match[1]


def verify_download_alias(repo, tag, channel, staging):
    exact = release(repo, f"tags/{tag}")
    if exact["draft"] or exact["tag_name"] != tag:
        raise RuntimeError(f"Expected a published release for {tag}")
    if staging:
        alias = exact
    elif channel == "stable":
        alias = release(repo, "latest")
        if alias["prerelease"] or alias["tag_name"] not in {tag, "latest-master"}:
            raise RuntimeError(f"GitHub releases/latest resolves to {alias['tag_name']} instead of the Stable release")
    else:
        alias = release(repo, "tags/latest-jvm-sfx-native")
    exact_assets = release_assets(repo, exact)
    alias_assets = exact_assets if alias is exact else release_assets(repo, alias)
    for name in INSTALLERS:
        if not exact_assets.get(name) or alias_assets.get(name) != exact_assets[name]:
            raise RuntimeError(f"{alias['tag_name']} does not expose the verified {name} from {tag}")
    print(f"{alias['tag_name']} has the installer assets from {tag}", flush=True)


def run_installer(repo, channel, tag, version, staging):
    windows = os.name == "nt"
    language = "powershell" if windows else "sh"
    command = documentation_command(channel, language)
    if staging:
        live_url = f"https://github.com/{repo}/releases/latest/download/"
        if live_url not in command:
            raise RuntimeError("The Stable command no longer resolves the latest release")
        command = command.replace(live_url, f"https://github.com/{repo}/releases/download/{tag}/")
    elif f"https://github.com/{repo}/" not in command:
        raise RuntimeError(f"The documented command does not target {repo}")

    with TemporaryDirectory(prefix="hict-published-installer-", dir=os.environ.get("RUNNER_TEMP")) as folder:
        scratch = Path(folder)
        home = scratch / "home"
        home.mkdir()
        temp = scratch / "temp"
        temp.mkdir()
        environment = {
            **os.environ,
            "HOME": str(home),
            "USERPROFILE": str(home),
            "XDG_DATA_HOME": str(home / "share"),
            "XDG_CACHE_HOME": str(home / "cache"),
            "XDG_CONFIG_HOME": str(home / "config"),
            "LOCALAPPDATA": str(home / "AppData/Local"),
            "APPDATA": str(home / "AppData/Roaming"),
            "TMPDIR": str(temp),
            "TEMP": str(temp),
            "TMP": str(temp),
            "JAVA_TOOL_OPTIONS": f'-Duser.home="{home}" -Dhict.install.dockDomain=ru.itmo.ctlab.hict.{scratch.name}',
        }
        if windows:
            environment = {key: value for key, value in environment.items()
                           if key.casefold() not in {"psmodulepath", "psmoduleanalysiscachepath"}}
            environment["PSModuleAnalysisCachePath"] = str(temp / "PSModuleAnalysisCache")
            argv = ["powershell.exe", "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass",
                    "-Command", "$ErrorActionPreference = 'Stop'\n" + command]
            installed = home / "AppData/Local/Programs/HiCT"
        else:
            argv = ["sh", "-ec", command]
            installed = home / ("Library/Application Support/HiCT" if sys.platform == "darwin" else "share/hict")
        print(command, flush=True)
        subprocess.run(argv, cwd=scratch, env=environment, check=True, timeout=1200)
        actual = (installed / "current").read_text(encoding="utf-8").strip()
        if actual != version:
            raise RuntimeError(f"The documented command installed {actual} instead of {version}")
        print(f"Installed and checked HiCT {actual} under a temporary home.", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", required=True)
    parser.add_argument("--tag", required=True)
    parser.add_argument("--version", required=True)
    parser.add_argument("--channel", choices=("stable", "development"), required=True)
    parser.add_argument("--staging", action="store_true",
                        help="Exercise the Stable command against a specific signed staging release")
    args = parser.parse_args()
    if args.staging and args.channel != "stable":
        parser.error("The staging check applies to the documented Stable command")
    verify_download_alias(args.repo, args.tag, args.channel, args.staging)
    run_installer(args.repo, args.channel, args.tag, args.version, args.staging)


if __name__ == "__main__":
    main()
