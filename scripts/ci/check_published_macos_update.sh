#!/usr/bin/env bash
set -euo pipefail

[[ "${GITHUB_ACTIONS:-}" == true && "${RUNNER_OS:-}" == macOS && "$(uname -m)" == arm64 ]]
previous_tag=$1
next_tag=$2
pattern='^jvm-sfx-native-3\.0\.[0-9]+-ci1-[0-9a-f]{7}$'
[[ "$previous_tag" =~ $pattern && "$next_tag" =~ $pattern && "$previous_tag" != "$next_tag" ]]
previous=${previous_tag#jvm-sfx-native-}
next=${next_tag#jvm-sfx-native-}
scratch=$(mktemp -d "${RUNNER_TEMP:?}/hict-published-updater.XXXXXX")
export HOME="$scratch/home"
export DATA_DIR="$scratch/maps"
export HICT_PORTABLE_CACHE_ROOT="$scratch/payloads"
export HICT_LAUNCHER_NO_FIRST_RUN=1 HICT_UPDATE_DISABLE=1 HICT_BIND_HOST=127.0.0.1
export AUTO_OPEN_BROWSER=false HICT_JAVA_OPTS=-Xmx1g
unset HICT_UPDATE_BASE_URL HICT_PORTABLE_PACKAGE_PATH HICT_PORTABLE_EXE_PATH
mkdir "$HOME" "$DATA_DIR"
printf '%s\n' 'Keep this data across the macOS update.' > "$DATA_DIR/retain.txt"
data_hash=$(shasum -a 256 "$DATA_DIR/retain.txt")
asset="HiCT-$previous-darwin-arm64.run"
gh release download "$previous_tag" --repo "$GITHUB_REPOSITORY" --dir "$scratch" \
  --pattern "$asset" --pattern "$asset.sig"
runfile="$scratch/$asset"

sh "$runfile" verify-update-keyring
sh "$runfile" verify-signature --file "$runfile" --signature "$runfile.sig" \
  --channel DEVELOPMENT --major 3 --key-id hict3-dev-A
sh "$runfile" --install --data "$DATA_DIR" --no-dock
starter="$HOME/Applications/HiCT.app/Contents/MacOS/HiCT"
"$starter" --version | grep -Fx "HiCT $previous"

rate_limit_deadline=$((SECONDS + 720))
attempt=1
while :; do
  check_status=0
  offer_output=$("$starter" check-update --channel DEVELOPMENT) || check_status=$?
  printf '%s\n' "$offer_output" | tee -a "$scratch/offer.log"
  offer=$(grep -F '{"current":' <<< "$offer_output" | tail -1)
  jq -e --arg previous "$previous" '.current == $previous and .mode == "installed"' <<< "$offer" > /dev/null
  if ((check_status == 0)) && jq -e --arg version "$next" --arg asset "HiCT-$next-darwin-arm64.run" \
    '.state == "AVAILABLE" and .version == $version and .asset == $asset and .keyId == "hict3-dev-A"' \
    <<< "$offer" > /dev/null; then
    break
  fi
  if jq -e '.state == "RATE_LIMITED"' <<< "$offer" > /dev/null; then
    if ((SECONDS >= rate_limit_deadline)); then
      echo "GitHub rate-limited the signed $next update check for 12 minutes." >&2
      exit 1
    fi
    sleep 30
    continue
  fi
  if ((check_status != 0)); then
    exit "$check_status"
  fi
  jq -e '.state == "CURRENT"' <<< "$offer" > /dev/null
  if [[ "$attempt" == 12 ]]; then
    echo "GitHub did not list the signed $next update." >&2
    exit 1
  fi
  attempt=$((attempt + 1))
  sleep 5
done

"$starter" check-update --channel DEVELOPMENT --apply-version "$next" | tee "$scratch/apply.log"
grep -F '{"current":' "$scratch/apply.log" | tail -1 | jq -e --arg version "$next" '.applied == $version'
python3 - "$scratch" "$starter" "$previous" "$next" <<'PY'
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
root = Path(os.environ["HOME"]) / "Library/Application Support/HiCT"
with socket.socket() as reservation:
    reservation.bind(("127.0.0.1", 0))
    port = reservation.getsockname()[1]
    assert port not in (5000, 8080, 8765)
with (Path(scratch) / "startup.log").open("w") as log:
    launcher = subprocess.Popen([starter, "launcher"], env={**os.environ, "HICT_PORT": str(port)},
                                stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
    try:
        deadline = time.monotonic() + 120
        receipt = root / "last-update.json"
        while not receipt.exists() or (root / "pending.json").exists():
            assert launcher.poll() is None, "The updated Launcher exited before acknowledging startup."
            assert time.monotonic() < deadline, "The updated Launcher did not acknowledge startup."
            time.sleep(.5)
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
test "$(shasum -a 256 "$DATA_DIR/retain.txt")" = "$data_hash"
printf '%s\n' "Apple Silicon Launcher updated from $previous to $next and confirmed a healthy server."
