#!/usr/bin/env bash
set -euo pipefail

runfile="$(cd "$(dirname "$1")" && pwd -P)/$(basename "$1")"
app_zip=$2
version=$3
platform=$4
scratch=$(mktemp -d "${RUNNER_TEMP:-${TMPDIR:-/tmp}}/hict-install.XXXXXX")
export HOME="$scratch/home"
export DATA_DIR="$scratch/data"
domain="ru.itmo.ctlab.hict.install-test.${scratch##*.}"
export JAVA_TOOL_OPTIONS="-Dhict.install.dockDomain=$domain"
cleanup() {
  defaults delete "$domain" >/dev/null 2>&1 || true
  rm -rf "$scratch"
}
trap cleanup EXIT
mkdir "$HOME" "$DATA_DIR"
printf 'map data\n' > "$DATA_DIR/keep"
before=$(shasum -a 256 "$DATA_DIR/keep")

ditto -x -k "$app_zip" "$scratch/download"
download="$scratch/download/HiCT.app"
codesign -v --strict "$download"
plutil -lint "$download/Contents/Info.plist"
"$download/Contents/MacOS/HiCT" --dry-run | grep -F "/HiCT-$version-$platform/bin/hict"

mkdir -p "$scratch/portable files/child"
printf '%s\n' 'existing file' > "$scratch/portable files/keep"
(
  cd "$scratch/portable files/child"
  sh "$runfile" --hict-extract-only ../
  test -x "../HiCT-$version-$platform/bin/hict"
  test "$(cat ../keep)" = 'existing file'
  status=0
  sh "$runfile" --hict-extract-only ../ > "$scratch/collision.log" 2>&1 || status=$?
  test "$status" = 4
  grep -F "HiCT $version is already unpacked" "$scratch/collision.log"
  grep -F 'Technical detail:' "$scratch/collision.log"
)
rm -rf "$scratch/portable files"

sh "$runfile" --install --data "$DATA_DIR"
root="$HOME/Library/Application Support/HiCT"
installed="$HOME/Applications/HiCT.app"
codesign -v --strict "$installed"
plutil -lint "$installed/Contents/Info.plist"
test "$("$installed/Contents/MacOS/HiCT" --dry-run)" = "$root/versions/$version/bin/hict"
defaults read "$domain" persistent-apps | grep -F HiCT.app

sh "$runfile" --uninstall --yes
test ! -e "$installed"
test ! -e "$root/current"
if defaults read "$domain" persistent-apps 2>/dev/null | grep -qF HiCT.app; then
  echo 'Uninstall left the HiCT Dock entry behind.' >&2
  exit 1
fi
test "$(shasum -a 256 "$DATA_DIR/keep")" = "$before"
test "$(find "$DATA_DIR" -mindepth 1 | wc -l | tr -d ' ')" = 1
printf '%s\n' 'macOS installation, signatures, Dock and data preservation passed.'
