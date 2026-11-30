#!/usr/bin/env bash
set -euo pipefail

src="$(cd "$(dirname "${BASH_SOURCE[0]}")/unpack" && pwd -P)"
output="${1:?Usage: build_linux_unpacker.sh OUTPUT [--container | --from BINARY]}"
mkdir -p "$(dirname "$output")"
temporary="$(mktemp "$output.XXXXXX")"
trap 'rm -f "$temporary"' EXIT

check_unpacker() {
  local binary="$1"
  local size dynamic program verify_status=0
  size="$(wc -c < "$binary")" || return 1
  dynamic="$(readelf -d "$binary")" || return 1
  program="$(readelf -l "$binary")" || return 1
  if [[ "$size" -gt 400000 || "$dynamic" == *NEEDED* || "$program" == *INTERP* ]]; then
    printf 'Static hict-unpack must be at most 400 KB and need no loader (got %s bytes).\n' "$size" >&2
    return 1
  fi
  chmod 0755 "$binary" && "$binary" --self-test || return 1
  "$binary" --verify >/dev/null 2>&1 || verify_status=$?
  if [[ "$verify_status" != 3 ]]; then
    printf 'Static hict-unpack does not provide release signature verification.\n' >&2
    return 1
  fi
  printf 'Verified static hict-unpack (%s bytes).\n' "$size"
}

if [[ "${2:-}" == --container && "$#" == 2 ]]; then
  manylinux=quay.io/pypa/manylinux2014_x86_64@sha256:f6a6f153c9cf45470507ebbc27013e5db14ce21331b62fd2c540561f25e5f0a5
  if docker run --rm --network none -v "$src:/src:ro" "$manylinux" \
      sh -ec 'sh /src/compile.sh /tmp/hict-unpack >&2 && cat /tmp/hict-unpack' > "$temporary" &&
      check_unpacker "$temporary"; then
    printf '%s\n' 'Built with manylinux2014 glibc.'
  else
    printf '%s\n' 'The manylinux build could not satisfy the static size gate. Building with Alpine musl.'
    docker run --rm -v "$src:/src:ro" alpine:3.20 \
      sh -ec 'apk add --no-cache build-base >&2 && sh /src/compile.sh /tmp/hict-unpack >&2 && cat /tmp/hict-unpack' > "$temporary"
    check_unpacker "$temporary"
  fi
elif [[ "${2:-}" == --from && "$#" == 3 ]]; then
  cp "$3" "$temporary"
  check_unpacker "$temporary"
elif [[ "$#" == 1 ]]; then
  compiler="${CC:-cc}"
  if [[ -z "${CC:-}" ]] && command -v musl-gcc >/dev/null; then
    compiler=musl-gcc
  fi
  if CC="$compiler" sh "$src/compile.sh" "$temporary" && check_unpacker "$temporary"; then
    :
  elif [[ -z "${CC:-}" ]] && command -v docker >/dev/null; then
    bash "$0" "$temporary" --container
  else
    printf '%s\n' 'A static musl compiler or the container build is required.' >&2
    exit 1
  fi
else
  printf 'Unknown unpacker build option %s\n' "$2" >&2
  exit 5
fi

mv -f "$temporary" "$output"
