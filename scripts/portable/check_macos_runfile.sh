#!/usr/bin/env bash
set -euo pipefail

scripts="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
runfile="$(cd "$(dirname "${1:?Provide a runfile}")" && pwd -P)/$(basename "$1")"
version="${2:?Provide the exact release version}"
arch="${3:?Provide arm64 or x86_64}"
report="${4:?Provide an audit report path}"
python="$(command -v python3)"
work="$(mktemp -d "${RUNNER_TEMP:-${TMPDIR:-/tmp}}/hict-darwin-bootstrap.XXXXXX")"
trap 'rm -rf "$work"' EXIT
mkdir "$work/home" "$work/tmp"
restricted_path=/usr/bin:/bin:/usr/sbin:/sbin

env -i HOME="$work/home" TMPDIR="$work/tmp" PATH="$restricted_path" \
  /bin/sh "$runfile" --hict-extract-only "$work/extracted"
root="$work/extracted/HiCT-$version-darwin-$arch"
test -x "$root/bin/hict"
env -i HOME="$work/home" TMPDIR="$work/tmp" PATH="$restricted_path" \
  "$root/bin/hict" verify-update-keyring
env -i HOME="$work/home" TMPDIR="$work/tmp" PATH="$restricted_path" \
  "$python" "$scripts/check_packaged_server.py" "$root/bin/hict" "$version"
bash "$scripts/verify_macos_portable.sh" "$root" "$arch" "$report" 12.0
