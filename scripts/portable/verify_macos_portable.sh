#!/usr/bin/env bash
set -euo pipefail

scripts="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
root="${1:?Provide the portable app directory}"
arch="${2:?Provide arm64 or x86_64}"
report="${3:?Provide an audit report path}"
target="${4:-12.0}"
manifest="$root/toolchains/darwin_$arch/manifest.json"
set -- "$root" --arch "$arch" --target "$target" --report "$report"
if [[ -f "$manifest" ]] && python3 - "$manifest" <<'PY'
import json
import sys

with open(sys.argv[1]) as manifest:
    sys.exit(json.load(manifest).get("macosModDotPlotMinimum") != "12.3")
PY
then
  set -- "$@" --allow-moddotplot-macos-12-3
fi
python3 "$scripts/../ci/check_macos_compatibility.py" "$@"
