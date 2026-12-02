#!/bin/sh
set -eu

# @HICT_RUNFILE_FIELDS@

notice() {
  printf '%s\n' "HiCT $APP_VERSION" "$APP_COPYRIGHT" \
    "MIT License. Third-party components keep their own licenses: $1/licenses/ and $1/licenses/THIRD_PARTY_LICENSES.md"
}

case $0 in
  /*) self_path=$0 ;;
  *) self_path=$PWD/$0 ;;
esac
case $RUN_PLATFORM in
  darwin-*)
    link_count=0
    while [ -L "$self_path" ]; do
      link_count=$((link_count + 1))
      [ "$link_count" -le 40 ] || exit 5
      link=$(/usr/bin/readlink "$self_path") || exit 4
      case $link in
        /*) self_path=$link ;;
        *) self_path=${self_path%/*}/$link ;;
      esac
    done
    ;;
esac
self_dir=$(CDPATH= cd -P "${self_path%/*}/" && pwd -P)

usage() {
  printf '%s\n' \
    'HiCT portable launcher' \
    '' \
    "  ./HiCT-$APP_VERSION-$RUN_PLATFORM.run [HiCT CLI args...]" \
    "  ./HiCT-$APP_VERSION-$RUN_PLATFORM.run toolbox hictk <hictk arguments...>" \
    "  ./HiCT-$APP_VERSION-$RUN_PLATFORM.run toolbox minimap2 <minimap2 arguments...>" \
    "  ./HiCT-$APP_VERSION-$RUN_PLATFORM.run toolbox mm2-plus <mm2-plus arguments...>" \
    "  ./HiCT-$APP_VERSION-$RUN_PLATFORM.run --help" \
    "  ./HiCT-$APP_VERSION-$RUN_PLATFORM.run --install [options...]" \
    "  ./HiCT-$APP_VERSION-$RUN_PLATFORM.run --portable [HiCT CLI args...]" \
    "  ./HiCT-$APP_VERSION-$RUN_PLATFORM.run --uninstall [options...]" \
    "  ./HiCT-$APP_VERSION-$RUN_PLATFORM.run --hict-extract-only <directory>" \
    '' \
    'DATA_DIR defaults to the directory containing this .run file. Set DATA_DIR' \
    'explicitly to use a different data directory.' \
    'The toolbox command forwards arguments to bundled or configured tools.'
}

extract_only=0
install_mode=0
case ${1:-} in
  --help|--hict-run-help) usage; exit 0 ;;
  --install) install_mode=1; shift ;;
  --portable) HICT_EXPLICIT_PORTABLE=1; export HICT_EXPLICIT_PORTABLE; shift ;;
  --uninstall)
    shift
    case $RUN_PLATFORM in
      darwin-*)
        root="$HOME/Library/Application Support/HiCT"
        if ! IFS= read -r version < "$root/current"; then
          printf '%s\n' 'HiCT is not installed for this user.' >&2; exit 8
        fi
        case $version in ''|.*|*[!A-Za-z0-9._+-]*) exit 8 ;; esac
        exec "$root/versions/$version/bin/hict" uninstall "$@"
        ;;
      *)
        launcher="${XDG_DATA_HOME:-$HOME/.local/share}/hict/hict"
        if [ ! -x "$launcher" ]; then
          printf '%s\n' 'HiCT is not installed for this user.' >&2; exit 8
        fi
        exec "$launcher" uninstall "$@"
        ;;
    esac
    ;;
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
prepare_cache() {
  for candidate in "$local_cache_root" "$temporary_cache_root" "$preferred_cache_root"; do
    if can_execute_from_directory "$candidate"; then
      cache_root=${bootstrap_dir%/*}
      return
    fi
    printf 'WARNING: HiCT payload cache candidate is not executable, trying fallback: %s\n' "$candidate" >&2
  done
  printf '%s\n' 'No executable HiCT payload cache directory is available. Check the .run directory, XDG cache, and /tmp.' >&2
  exit 4
}

prepare_unpacker() {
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
}

darwin_payload_stream() {
  dd if="$self_path" bs=4096 skip="$UNPACKER_SKIP" count="$PAYLOAD_BLOCKS" 2>/dev/null
}

darwin_damaged_download() {
  printf '%s\n' 'The download is damaged (checksum mismatch). Download HiCT again.' >&2
  exit 2
}

extract_darwin() (
  destination=$1
  case $destination in
    /|*/.|*/..) exit 5 ;;
  esac
  partial="$destination.partial"
  mkdir "$partial" || exit 4
  trap 'rm -rf "$partial"' 0
  trap 'exit 4' HUP INT TERM
  if [ -x /usr/bin/shasum ]; then
    checksum=$(darwin_payload_stream | /usr/bin/shasum -a 256) || darwin_damaged_download
    [ "${checksum%% *}" = "$PAYLOAD_SHA256" ] || darwin_damaged_download
  fi
  # Continue through the tar end markers so libarchive checks the full CRC64 stream.
  darwin_payload_stream |
    /usr/bin/tar -xf - --options tar:read_concatenated_archives -C "$partial" ||
    darwin_damaged_download
  [ -x "$partial/$APP_PACKAGE_NAME/bin/hict" ] || darwin_damaged_download
  if [ -n "${2:-}" ]; then
    printf '%s\n' "$PAYLOAD_SHA256" > "$partial/.payload.sha256" || exit 4
  fi
  if [ -L "$destination" ]; then
    exit 4
  fi
  if [ -e "$destination" ]; then
    rmdir "$destination" || exit 4
  fi
  mv "$partial" "$destination" || exit 4
  trap - 0 HUP INT TERM
)

extract_payload() {
  case $RUN_PLATFORM in
    darwin-*) extract_darwin "$@" ;;
    *)
      "$unpacker" --runfile --self "$self_path" --offset "$PAYLOAD_OFFSET" --length "$PAYLOAD_LENGTH" \
        --sha256 "$PAYLOAD_SHA256" --expanded "$PAYLOAD_EXPANDED" --to "$1" ${2:+"$2"}
      ;;
  esac
}

case $RUN_PLATFORM in
  darwin-*) [ "$extract_only" = 1 ] || prepare_cache ;;
  *) prepare_cache; prepare_unpacker ;;
esac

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

if [ "$install_mode" = 1 ]; then
  extract_to="$bootstrap_dir/install"
  notice "$extract_to/$APP_PACKAGE_NAME"
  printf '%s\n' 'Extracting HiCT for installation. Please wait...' >&2
  extract_payload "$extract_to"
  "$extract_to/$APP_PACKAGE_NAME/bin/hict" install --from "$extract_to/$APP_PACKAGE_NAME" --yes "$@"
  exit $?
fi

case $RUN_PLATFORM in
  linux-*) self_dir=$("$unpacker" --source-dir "$self_path") ;;
esac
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

extract_base="$cache_root/$APP_PACKAGE_NAME-$PAYLOAD_SHA256.complete"
extract_root=$extract_base
case ${1:-} in
  --version|-V) ;; # The CLI prints the same notice with its build revisions.
  *) notice "$extract_base/$APP_PACKAGE_NAME" ;;
esac
printf '%s\n\n' 'Preparing the portable HiCT package. The first start extracts the application payload and can take a while.'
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
HICT_PORTABLE_PACKAGE_PATH="$self_dir/${self_path##*/}"
export HICT_PORTABLE_DATA_DIR HICT_PORTABLE_PACKAGE_PATH
exec "$extract_root/$APP_PACKAGE_NAME/bin/hict" "$@"
