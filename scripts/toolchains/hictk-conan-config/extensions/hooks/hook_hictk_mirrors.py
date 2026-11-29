"""Add verified upstream mirrors to the recipe's own list of source URLs."""
import json
import os
from pathlib import Path


def pre_source(conanfile):
    if os.environ.get("HICTK_USE_SOURCE_MIRRORS") != "1":
        return
    lock = Path(__file__).with_name("source-mirrors.lock")
    mirrors = json.loads(lock.read_text(encoding="utf-8"))
    version = str(conanfile.version)
    mirror = mirrors.get(f"{conanfile.name}/{version}")
    if mirror is None:
        return
    source = (conanfile.conan_data or {}).get("sources", {}).get(version, {})
    if source.get("sha256") != mirror["sha256"]:
        return
    urls = source["url"]
    if isinstance(urls, str):
        urls = [urls]
    if mirror["url"] not in urls:
        source["url"] = [*urls, mirror["url"]]
