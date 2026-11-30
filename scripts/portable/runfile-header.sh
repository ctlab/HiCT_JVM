#!/bin/sh
set -eu

# @HICT_RUNFILE_FIELDS@

case $0 in
  /*) self_path=$0 ;;
  *) self_path=$PWD/$0 ;;
esac
self_dir=$(CDPATH= cd -P "${self_path%/*}" && pwd -P)

usage() {
  printf '%s\n' \
    'HiCT portable launcher' \
    '' \
    "  ./HiCT-$APP_VERSION-$RUN_PLATFORM.run [HiCT CLI args...]" \
    "  ./HiCT-$APP_VERSION-$RUN_PLATFORM.run toolbox hictk <hictk arguments...>" \
    "  ./HiCT-$APP_VERSION-$RUN_PLATFORM.run toolbox minimap2 <minimap2 arguments...>" \
    "  ./HiCT-$APP_VERSION-$RUN_PLATFORM.run toolbox mm2-plus <mm2-plus arguments...>" \
    "  ./HiCT-$APP_VERSION-$RUN_PLATFORM.run --help" \
    "  ./HiCT-$APP_VERSION-$RUN_PLATFORM.run --hict-extract-only <directory>" \
    '' \
    'DATA_DIR defaults to the directory containing this .run file. Set DATA_DIR' \
    'explicitly to use a different data directory.' \
    'The toolbox command forwards arguments to bundled or configured tools.'
}

extract_only=0
case ${1:-} in
  --help|--hict-run-help) usage; exit 0 ;;
  --hict-extract-only)
    if [ "$#" != 2 ] || [ -z "$2" ]; then
      printf '%s\n' '--hict-extract-only requires a target directory.' >&2
      exit 5
    fi
    extract_only=1
    ;;
esac

previous_umask=$(umask)
umask 077
bootstrap_dir=
cleanup() {
  if [ -n "$bootstrap_dir" ]; then
    rm -rf "$bootstrap_dir"
  fi
}
trap cleanup 0
trap 'exit 4' HUP INT TERM

can_execute_from_directory() {
  mkdir -p "$1" 2>/dev/null || return 1
  probe_dir=$(CDPATH= cd -P "$1" && pwd -P)/.hict-bootstrap-$$
  mkdir "$probe_dir" 2>/dev/null || return 1
  probe="$probe_dir/exec-test.sh"
  if printf '#!/bin/sh\nexit 0\n' > "$probe" &&
     chmod 0700 "$probe" && "$probe" >/dev/null 2>&1; then
    bootstrap_dir=$probe_dir
    return 0
  fi
  rm -rf "$probe_dir"
  return 1
}

home_dir=${HOME:-/tmp}
local_cache_root="$self_dir/HiCT.portable/payloads"
temporary_cache_root="${TMPDIR:-/tmp}/hict-${USER:-user}/portable"
preferred_cache_root="${XDG_CACHE_HOME:-$home_dir/.cache}/hict/portable"
cache_root=
for candidate in "$local_cache_root" "$temporary_cache_root" "$preferred_cache_root"; do
  if can_execute_from_directory "$candidate"; then
    cache_root=${bootstrap_dir%/*}
    break
  fi
  printf 'WARNING: HiCT payload cache candidate is not executable, trying fallback: %s\n' "$candidate" >&2
done
if [ -z "$cache_root" ]; then
  printf '%s\n' 'No executable HiCT payload cache directory is available. Check the .run directory, XDG cache, and /tmp.' >&2
  exit 4
fi

unpacker="$bootstrap_dir/hict-unpack"
if ! dd if="$self_path" of="$unpacker" bs=4096 skip="$UNPACKER_SKIP" count="$UNPACKER_BLOCKS" 2>/dev/null ||
   ! chmod 0700 "$unpacker"; then
  printf '%s\n' 'Cannot prepare the HiCT unpacker. Check that the cache directory is writable.' >&2
  exit 4
fi
if ! "$unpacker" --self-test; then
  printf '%s\n' 'The download is damaged (checksum mismatch). Download HiCT again.' >&2
  exit 2
fi

extract_payload() {
  "$unpacker" --runfile --self "$self_path" --offset "$PAYLOAD_OFFSET" --length "$PAYLOAD_LENGTH" \
    --sha256 "$PAYLOAD_SHA256" --expanded "$PAYLOAD_EXPANDED" --to "$1" ${2:+"$2"}
}

if [ "$extract_only" = 1 ]; then
  case $2 in
    /*) extract_to=$2 ;;
    *) extract_to=$PWD/$2 ;;
  esac
  while [ "${extract_to%/}" != "$extract_to" ] && [ "$extract_to" != / ]; do
    extract_to=${extract_to%/}
  done
  mkdir -p "${extract_to%/*}/" || exit 4
  printf 'Extracting HiCT to %s. Please wait...\n' "$extract_to" >&2
  extract_payload "$extract_to"
  printf 'Extracted HiCT to %s/%s\n' "$extract_to" "$APP_PACKAGE_NAME"
  exit 0
fi

self_dir=$("$unpacker" --source-dir "$self_path")
if [ "$cache_root" != "$local_cache_root" ]; then
  HICT_PORTABLE_NOTICE="The directory containing the .run file could not be used as an executable payload cache; using $cache_root."
  export HICT_PORTABLE_NOTICE
fi

payload_ready() {
  [ ! -L "$1" ] && [ -x "$1/$APP_PACKAGE_NAME/bin/hict" ] &&
    [ -f "$1/.payload.sha256" ] && [ ! -L "$1/.payload.sha256" ] &&
    IFS= read -r stored_hash < "$1/.payload.sha256" &&
    [ "$stored_hash" = "$PAYLOAD_SHA256" ]
}

printf '%s\n\n' 'HiCT - Hi-C scaffolding and visualization workstation' \
  'Preparing the portable HiCT package. The first start extracts the application payload and can take a while.'

extract_base="$cache_root/$APP_PACKAGE_NAME-$PAYLOAD_SHA256.complete"
extract_root=$extract_base
cache_attempt=0
while ! payload_ready "$extract_root"; do
  if [ ! -e "$extract_root" ] && [ ! -L "$extract_root" ] &&
     [ ! -e "$extract_root.partial" ] && [ ! -L "$extract_root.partial" ]; then
    printf 'Extracting HiCT to %s. Please wait...\n' "$extract_root" >&2
    if extraction_output=$(extract_payload "$extract_root" --cache-marker 2>&1); then
      if ! payload_ready "$extract_root"; then
        printf '%s\n' 'The extracted HiCT payload is incomplete.' >&2
        exit 2
      fi
      break
    else
      status=$?
      if [ "$status" = 4 ] && payload_ready "$extract_root"; then
        break
      fi
      if [ "$status" != 4 ] || [ ! -d "$extract_root" ]; then
        printf '%s\n' "$extraction_output" >&2
        exit "$status"
      fi
    fi
  fi
  cache_attempt=$((cache_attempt + 1))
  extract_root="$extract_base.recovered.$cache_attempt"
done

cleanup
bootstrap_dir=
trap - 0 HUP INT TERM
umask "$previous_umask"
HICT_PORTABLE_DATA_DIR=${DATA_DIR:-$self_dir}
export HICT_PORTABLE_DATA_DIR
exec "$extract_root/$APP_PACKAGE_NAME/bin/hict" "$@"
