#!/usr/bin/env python3
"""Assign stable release tags or run-specific portable package versions."""

import argparse
import json
import os
from pathlib import Path
import re
import subprocess

STABLE_VERSION_PATTERN = r"(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)"
VERSION_PATTERN = re.compile(rf"(?:v|jvm-sfx-native-|main-)?{STABLE_VERSION_PATTERN}(?:[-+][\w.+-]+)?")
STABLE_TAG = re.compile(rf"v{STABLE_VERSION_PATTERN}")
DEVELOPMENT_TAG = re.compile(rf"jvm-sfx-native-{STABLE_VERSION_PATTERN}-ci1-[a-f0-9]{{7}}")
SHA = re.compile(r"[0-9a-f]{7,40}")


def release_version(base: str, run_number: str, sha: str) -> str:
    match = re.fullmatch(r"(\d+)\.(\d+)\.(\d+)(?:-[\w.-]+)?", base.strip())
    if not match or not run_number.isdecimal() or int(run_number) < 1:
        raise ValueError(
            "Expected a semantic base version and positive GitHub run number"
        )
    if not SHA.fullmatch(sha):
        raise ValueError("Invalid GitHub source SHA")
    major, minor, patch = map(int, match.groups())
    # A retried job must use the release version of its successful siblings.
    # Keep the historical ci1 filename form. Provenance records the actual attempt.
    return f"{major}.{minor}.{patch + int(run_number)}-ci1-{sha[:7]}"


def version_number(value: str) -> tuple[int, int, int] | None:
    match = VERSION_PATTERN.fullmatch(value)
    return tuple(map(int, match.groups())) if match else None


def release_tag_commits() -> dict[str, str]:
    output = subprocess.check_output([
        "git", "for-each-ref", "--format=%(refname:short)%09%(objectname)%09%(*objectname)", "refs/tags",
    ], text=True)
    commits = {}
    for line in output.splitlines():
        tag, sha, peeled = line.split("\t")
        commits[tag] = peeled or sha
    return commits


def series_version(channel: str, major: int, run: str, sha: str, tags: dict[str, str]) -> str:
    if channel not in {"stable", "development"} or major < 1 or not SHA.fullmatch(sha):
        raise ValueError("Invalid release series, channel or commit")
    stable = [(tag, version_number(tag)) for tag in tags if STABLE_TAG.fullmatch(tag)]
    stable = [(tag, number) for tag, number in stable if number and number[0] == major]
    current = [number for tag, number in stable if tags[tag] == sha and number[2] == 0]
    latest_minor = max((number[1] for _, number in stable), default=0)
    if channel == "stable":
        return ".".join(map(str, max(current, default=(major, latest_minor + 1, 0))))
    existing = [tag for tag, commit in tags.items() if commit == sha and DEVELOPMENT_TAG.fullmatch(tag)
                and version_number(tag)[0] == major]
    if existing:
        return max(existing, key=version_number).removeprefix("jvm-sfx-native-")
    if not run.isdecimal() or int(run) < 1:
        raise ValueError("Expected a positive GitHub run number")
    return f"{major}.{latest_minor}.{int(run)}-ci1-{sha[:7]}"


def release_versions(repository: str) -> list[tuple[str, str]]:
    """Use published release tags and numbered archives on older rolling releases."""
    pages = json.loads(subprocess.check_output([
        "gh", "api", "--paginate", "--slurp", f"repos/{repository}/releases?per_page=100",
    ], text=True))
    versions = []
    for page in pages:
        for release in page:
            if release["draft"]:
                continue
            tag = release["tag_name"]
            if version_number(tag):
                versions.append((tag, tag))
            else:
                for asset in release.get("assets", []):
                    archive = re.fullmatch(r"HiCT-(.+)-(?:release-assets\.sha256|build-origin\.txt)", asset["name"])
                    if archive and version_number(archive[1]):
                        versions.append((tag, archive[1]))
    return versions


def guard_publication(version: str, destination: str, sha: str, tags: dict[str, str],
                      releases: list[tuple[str, str]]) -> None:
    candidate = version_number(version)
    if candidate is None or version_number(destination) != candidate or not SHA.fullmatch(sha):
        raise ValueError("Invalid release version or commit")
    retry = tags.get(destination) == sha
    conflicts = []
    for tag, label in [(tag, tag) for tag in tags] + releases:
        existing = version_number(label)
        if existing is None:
            continue
        if existing > candidate or (existing == candidate and not (retry and tag == destination)):
            conflicts.append(existing)
    if conflicts:
        proposed = ".".join(map(str, candidate))
        published = ".".join(map(str, max(conflicts)))
        raise ValueError(f"Version {proposed} would not be newer than the published {published}; nothing was published")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--version", help="Assign an explicit stable semantic release version"
    )
    parser.add_argument("--channel", choices=("development", "stable"))
    parser.add_argument("--publication-guard", metavar="TAG", help="Check the candidate against published versions without changing version.txt")
    parser.add_argument(
        "--github-env",
        action="store_true",
        help="Record HICT_BUILD_VERSION for exact CI artifact paths",
    )
    args = parser.parse_args()
    if args.publication_guard:
        if not args.version:
            parser.error("--publication-guard requires --version")
        try:
            guard_publication(args.version, args.publication_guard, os.environ["GITHUB_SHA"],
                              release_tag_commits(), release_versions(os.environ["GITHUB_REPOSITORY"]))
        except ValueError as error:
            parser.error(str(error))
        print(f"Publication version verified: {args.version}")
        raise SystemExit(0)
    if args.github_env and not os.environ.get("GITHUB_ENV"):
        parser.error("--github-env requires GITHUB_ENV")
    path = Path("version.txt")
    release_tag = os.environ.get("GITHUB_REF_NAME", "").removeprefix("v")
    if (
        args.version is None
        and os.environ.get("GITHUB_EVENT_NAME") == "release"
        and re.fullmatch(STABLE_VERSION_PATTERN, release_tag)
    ):
        args.version = release_tag
    if args.version is not None:
        if not re.fullmatch(STABLE_VERSION_PATTERN, args.version):
            parser.error("--version must be a stable semantic version such as 2.0.0")
        version = args.version
    elif args.channel:
        major = Path("version-series.txt").read_text().strip()
        if not re.fullmatch(r"[1-9]\d{0,8}", major):
            parser.error("version-series.txt must contain a positive integer major version")
        version = series_version(args.channel, int(major), os.environ["GITHUB_RUN_NUMBER"],
                                 os.environ["GITHUB_SHA"], release_tag_commits())
    else:
        version = release_version(
            path.read_text(),
            os.environ["GITHUB_RUN_NUMBER"],
            os.environ["GITHUB_SHA"],
        )
    path.write_text(version + "\n")
    if args.github_env:
        with Path(os.environ["GITHUB_ENV"]).open("a", encoding="utf-8") as env_file:
            env_file.write(f"HICT_BUILD_VERSION={version}\n")
    print(f"Portable release version: {version}")
