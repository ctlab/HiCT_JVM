#!/usr/bin/env python3
"""Update channel downloads after an exact release is verified."""

import argparse
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory

from portable_release_notes import QUICK_DOWNLOADS
from publish_versioned_release import file_digest, gh, matches, uploaded_assets


CHANNELS = {"main": ("latest-master", "Main"),
            "jvm-sfx-native": ("latest-jvm-sfx-native", "Development")}
START = "<!-- hict-current-downloads"
END = "<!-- /hict-current-downloads -->"
VERSION = r"\d+\.\d+\.\d+(?:-ci1-[a-f0-9]{7})?"
DOWNLOADS = {
    "Windows x64 installer": "windows-x86_64.exe",
    "macOS Apple Silicon": "darwin-arm64.run",
    "macOS Intel": "darwin-x86_64.run",
    "Linux x64 runfile": "linux-x86_64.run",
    "Linux x64 AppImage": "x86_64.AppImage",
    "Windows x64 portable ZIP": "windows-x86_64-portable.zip",
}
KEYRING_ASSETS = ("hict-keyring.json.sig", "hict-keyring.json")
INSTALLER_ASSETS = ("install-hict.sh", "install-hict.ps1")
STABLE_UPDATE_ASSETS = ("hict-update-stable.json.sig", "hict-update-stable.json")


def release_by_tag(repo, tag):
    release = json.loads(gh("api", f"repos/{repo}/releases/tags/{tag}"))
    if release["tag_name"] != tag or release["draft"]:
        raise RuntimeError(f"Expected a published release at {tag}")
    return release


def verified_links(repo, release, version):
    tag = release["tag_name"]
    prefix = f"HiCT-{version}-"
    manifest_name = prefix + "release-assets.sha256"
    assets = uploaded_assets(repo, release["id"])
    names = {title: prefix + suffix for title, suffix in DOWNLOADS.items()}
    with TemporaryDirectory() as directory:
        manifest = Path(directory) / manifest_name
        gh("release", "download", tag, "--repo", repo, "--pattern", manifest_name,
           "--output", str(manifest))
        if not matches(assets[manifest_name], manifest, file_digest(manifest)):
            raise RuntimeError(f"Manifest checksum differs on {tag}")
        digests = {name: digest for digest, name in
                   (line.split(maxsplit=1) for line in manifest.read_text().splitlines())}
    expected = set(names.values()) | {prefix + suffix for suffix in (
        "linux-x86_64.tar.gz", "linux-x86_64.sha256", "x86_64.AppImage.sha256",
        "windows-x86_64.sha256", "darwin-arm64.tar.gz", "darwin-arm64.sha256", "darwin-arm64-app.zip",
        "darwin-x86_64.tar.gz", "darwin-x86_64.sha256", "darwin-x86_64-app.zip", "build-origin.txt",
    )} | {f"hict_server-{version}-fat.jar", "hict-unpack-linux-x86_64"}
    if set(KEYRING_ASSETS) & digests.keys():
        expected.update(KEYRING_ASSETS)
    manifest = "hict-update-development.json" if release["prerelease"] else "hict-update-stable.json"
    if manifest in digests:
        expected.update((*INSTALLER_ASSETS, manifest))
        expected.update(f"{name}.sig" for name in expected - set(KEYRING_ASSETS))
        expected.add("hict-keyring.json.release.sig")
    if set(digests) != expected:
        raise RuntimeError(f"Manifest does not list all platform files for {tag}")
    for name in expected:
        asset = assets.get(name)
        if not asset or not digests.get(name) or asset["state"] != "uploaded" or asset["size"] <= 0 or (
            asset["digest"] != f"sha256:{digests[name]}"
        ):
            raise RuntimeError(f"Missing or unverified release asset: {name}")
    names["SHA-256 checksums"] = manifest_name
    return {title: assets[name]["browser_download_url"] for title, name in names.items()}


def rename_asset(repo, asset, name):
    return json.loads(gh("api", "--method", "PATCH", f"repos/{repo}/releases/assets/{asset['id']}",
                         "-f", f"name={name}"))


def refresh_channel_files(repo, alias, release, channel):
    # Publish the small signed channel files at the fixed URLs. Keep every
    # former asset under an archival name, and leave package assets untouched.
    source = uploaded_assets(repo, release["id"])
    names = [*INSTALLER_ASSETS, *(f"{name}.sig" for name in INSTALLER_ASSETS)]
    if channel == "main":
        names = [*KEYRING_ASSETS, *STABLE_UPDATE_ASSETS, *names]
    selected = [name for name in names if name in source]
    present = uploaded_assets(repo, alias["id"])
    pending = []
    with TemporaryDirectory() as directory:
        for name in selected:
            asset = source[name]
            if name in present and present[name]["digest"] == asset["digest"]:
                continue
            staged_name = f"incoming-{asset['id']}-{name}"
            staged = Path(directory) / staged_name
            gh("release", "download", release["tag_name"], "--repo", repo, "--pattern", name,
               "--output", str(staged))
            digest = file_digest(staged)
            if not matches(asset, staged, digest):
                raise RuntimeError(f"Unexpected channel file contents for {name}")
            if staged_name not in present:
                gh("release", "upload", alias["tag_name"], "--repo", repo, str(staged))
            pending.append((name, staged, digest))

        present = uploaded_assets(repo, alias["id"])
        for _, staged, digest in pending:
            if staged.name not in present or not matches(present[staged.name], staged, digest):
                raise RuntimeError(f"Could not validate staged channel file {staged.name}")
        for name, staged, digest in pending:
            if name in present:
                retained = present[name]
                rename_asset(repo, retained, f"archive-{retained['id']}-{name}")
            if not matches(rename_asset(repo, present[staged.name], name), staged, digest):
                raise RuntimeError(f"Could not validate channel file {name}")


def index_body(repo, channel, version, release, links, previous_body):
    alias, title = CHANNELS[channel]
    other_tag, other_title = next(value for key, value in CHANNELS.items() if key != channel)
    body = previous_body or ""
    if body.startswith(START):
        marker, separator, original = body.partition(END)
        if not separator:
            raise RuntimeError("Incomplete previous build index marker")
        previous = re.match(rf"{re.escape(START)} ({VERSION}) -->", marker)
        if not previous:
            raise RuntimeError("Invalid previous build index version")
        version_key = lambda value: tuple(map(int, value.split("-", 1)[0].split(".")))
        if version_key(previous[1]) > version_key(version):
            return body
        body = original.lstrip("\n")
    lines = [f"{START} {version} -->", f"## Latest {title} build",
             f"Current build: **{version}** · [Release and downloads]({release['html_url']})", "",
             f"[Latest {other_title} build](https://github.com/{repo}/releases/tag/{other_tag})", ""]
    _, heading, instructions = (release.get("body") or "").partition(QUICK_DOWNLOADS)
    if heading:
        lines.extend([heading + instructions.rstrip(), ""])
    else:
        lines.extend(f"- [{label}]({url})" for label, url in links.items())
    if release["tag_name"] != alias:
        lines.extend(["", "The Assets section preserves the files originally attached to this channel page."])
    return "\n".join([*lines, END, "", body])


def update(repo, channel, tag, version):
    alias, title = CHANNELS[channel]
    core_tag = channel == "main" and re.fullmatch(r"[1-9]\d*\.(0|[1-9]\d*)\.0", version) and tag == f"v{version}"
    legacy_tag = "-ci1-" in version and tag in (f"{channel}-{version}", alias)
    if not re.fullmatch(VERSION, version) or not (core_tag or legacy_tag):
        raise RuntimeError("Expected a versioned release for the selected channel")
    current = release_by_tag(repo, alias)
    release = current if tag == alias else release_by_tag(repo, tag)
    links = verified_links(repo, release, version)
    body = index_body(repo, channel, version, release, links, current["body"])
    marker = re.match(rf"{re.escape(START)} ({VERSION}) -->", body)
    if marker is None or marker[1] != version:
        return
    if tag != alias:
        refresh_channel_files(repo, current, release, channel)
    options = ("--prerelease=false", "--latest=true") if channel == "main" else ("--latest=false",)
    with TemporaryDirectory() as directory:
        notes = Path(directory) / "notes.md"
        notes.write_text(body, encoding="utf-8")
        gh("release", "edit", alias, "--repo", repo, "--title", f"Latest {title} build",
           "--notes-file", str(notes), *options)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", required=True)
    parser.add_argument("--channel", choices=CHANNELS, required=True)
    parser.add_argument("--tag", required=True)
    parser.add_argument("--version", required=True)
    args = parser.parse_args()
    update(args.repo, args.channel, args.tag, args.version)
