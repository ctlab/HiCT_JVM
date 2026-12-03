#!/usr/bin/env bash
# Exercise the signed updater through both launch paths on a fresh Linux runner.
set -euo pipefail

[[ "${GITHUB_ACTIONS:-}" == true && "${RUNNER_OS:-}" == Linux ]]
previous_tag=$1
next_tag=$2
tag_pattern='^jvm-sfx-native-3\.0\.[0-9]+-ci1-[0-9a-f]{7}$'
[[ "$previous_tag" =~ $tag_pattern && "$next_tag" =~ $tag_pattern && "$previous_tag" != "$next_tag" ]]
previous=${previous_tag#jvm-sfx-native-}
next=${next_tag#jvm-sfx-native-}
scratch=$(mktemp -d "${RUNNER_TEMP:?}/hict-linux-published-updater.XXXXXX")
export DATA_DIR="$scratch/data" HICT_PORTABLE_DATA_DIR="$scratch/data"
export XDG_DATA_HOME="$scratch/share" XDG_CONFIG_HOME="$scratch/config" XDG_CACHE_HOME="$scratch/cache"
export HICT_PORTABLE_CACHE_ROOT="$scratch/payloads" TMPDIR="$scratch/tmp"
export HICT_LAUNCHER_NO_FIRST_RUN=1 HICT_UPDATE_DISABLE=1 HICT_BIND_HOST=127.0.0.1
export AUTO_OPEN_BROWSER=false HICT_JAVA_OPTS=-Xmx1g
unset HICT_UPDATE_BASE_URL HICT_PORTABLE_PACKAGE_PATH HICT_PORTABLE_EXE_PATH
starter="$HOME/.local/bin/hict"
[[ ! -e "$starter" && ! -L "$starter" ]]
mkdir -p "$DATA_DIR" "$TMPDIR"
printf '%s\n' 'Keep these data across update and Go back.' > "$DATA_DIR/retained.txt"
sha256sum "$DATA_DIR/retained.txt" > "$scratch/data.sha256"
cd -- "$scratch"

archive="HiCT-$previous-linux-x86_64.run"
next_archive="HiCT-$next-linux-x86_64.run"
gh release download "$previous_tag" --repo "$GITHUB_REPOSITORY" --dir "$scratch" \
  --pattern "$archive" --pattern "$archive.sig"
runfile="$scratch/$archive"
sha256sum "$runfile" > "$scratch/original.sha256"

read_status() {
  local logfile=$1
  shift
  "$@" | tee "$logfile"
  grep -F '{"current":' "$logfile" | tail -1 > "$scratch/status.json"
}

assert_offer() {
  local mode=$1
  shift
  for attempt in {1..12}; do
    read_status "$scratch/$mode-offer.log" "$@" check-update --channel DEVELOPMENT
    jq -e --arg previous "$previous" --arg mode "$mode" '.current == $previous and .mode == $mode' "$scratch/status.json" > /dev/null
    if jq -e --arg next "$next" --arg asset "$next_archive" \
      '.state == "AVAILABLE" and .version == $next and .asset == $asset and .keyId == "hict3-dev-A"' \
      "$scratch/status.json" > /dev/null; then
      return
    fi
    jq -e '.state == "CURRENT"' "$scratch/status.json" > /dev/null
    sleep 5
  done
  echo "GitHub did not expose the expected signed Development update." >&2
  return 1
}

sh "$runfile" verify-update-keyring
sh "$runfile" verify-signature --file "$runfile" --signature "$runfile.sig" \
  --channel DEVELOPMENT --major 3 --key-id hict3-dev-A
assert_offer portable sh "$runfile" --portable
read_status "$scratch/portable-apply.log" sh "$runfile" --portable check-update --channel DEVELOPMENT --apply-version "$next"
jq -e --arg path "$scratch/$next_archive" '.saved == $path' "$scratch/status.json"
test -s "$scratch/$next_archive.sig"
sh "$runfile" verify-signature --file "$scratch/$next_archive" --signature "$scratch/$next_archive.sig" \
  --channel DEVELOPMENT --major 3 --key-id hict3-dev-A
sh "$scratch/$next_archive" --portable --version | grep -Fx "HiCT $next"
sh "$runfile" --portable --version | grep -Fx "HiCT $previous"
sha256sum -c "$scratch/original.sha256"

sh "$runfile" --install --data "$DATA_DIR" --no-menu --no-desktop
test -x "$starter"
"$starter" --version | grep -Fx "HiCT $previous"
assert_offer installed "$starter"
read_status "$scratch/installed-apply.log" "$starter" check-update --channel DEVELOPMENT --apply-version "$next"
jq -e --arg next "$next" '.applied == $next' "$scratch/status.json"

xvfb-run -a python3 - "$scratch" "$starter" "$previous" "$next" <<'PY'
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import time
from urllib.request import urlopen

scratch, starter, previous, version = sys.argv[1:]
root = Path(os.environ["XDG_DATA_HOME"]) / "hict"
with socket.socket() as reservation:
    reservation.bind(("127.0.0.1", 0))
    port = reservation.getsockname()[1]
assert port not in (5000, 8080, 8765)
with (Path(scratch) / "launcher-startup.log").open("w") as log:
    launcher = subprocess.Popen(
        [starter, "launcher"], env={**os.environ, "HICT_PORT": str(port)},
        stdout=log, stderr=subprocess.STDOUT, start_new_session=True,
    )
    try:
        deadline = time.monotonic() + 120
        receipt = root / "last-update.json"
        while not receipt.exists() or (root / "pending.json").exists():
            assert launcher.poll() is None, "The Launcher exited before acknowledging its server."
            assert time.monotonic() < deadline, "The Launcher did not acknowledge startup."
            time.sleep(0.5)
        result = json.loads(receipt.read_text())
        assert (result["status"], result["previous"], result["version"]) == ("installed", previous, version), result
        with urlopen(f"http://127.0.0.1:{port}/version", timeout=5) as response:
            assert json.load(response)["version"] == version
        print(json.dumps(result))
    finally:
        try:
            os.killpg(launcher.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        launcher.wait(timeout=20)
PY
"$starter" verify-update-keyring
gh release download "$next_tag" --repo "$GITHUB_REPOSITORY" --dir "$scratch" \
  --pattern hict-keyring.json --pattern hict-keyring.json.sig
installed_jar="$XDG_DATA_HOME/hict/versions/$next/lib/hict.jar"
for asset in hict-keyring.json hict-keyring.json.sig; do
  unzip -p "$installed_jar" "update/$asset" | cmp - "$scratch/$asset"
done
"$starter" use-version "$previous"
"$starter" --version | grep -Fx "HiCT $previous"
sha256sum -c "$scratch/data.sha256"
printf '%s\n' "Linux portable and installed updates passed from $previous to $next. The original runfile and installed Go back both started $previous."
