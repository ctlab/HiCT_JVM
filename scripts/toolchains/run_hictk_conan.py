"""Run Conan with the download policy for the bundled hictk build."""
import os
import subprocess
import sys
from pathlib import Path


def main():
    config = Path(__file__).resolve().with_name("hictk-conan-config")
    subprocess.run(["conan", "config", "install", str(config)], check=True)
    cache = Path(os.environ["CONAN_HOME"]).resolve() / "downloads"
    settings = [
        "core.net.http:max_retries=8",
        "core.net.http:timeout=60",
        'core.sources:download_urls=["origin", "https://c3i.jfrog.io/artifactory/conan-center-backup-sources/"]',
        f"core.download:download_cache={cache}",
        f"core.sources:download_cache={cache}",
    ]
    args = ["conan", *sys.argv[1:]]
    for setting in settings:
        args.extend(["--core-conf", setting])
    # Conan homes can be reused. Activate the hook only for this invocation.
    return subprocess.call(args, env={**os.environ, "HICTK_USE_SOURCE_MIRRORS": "1"})


if __name__ == "__main__":
    sys.exit(main())
