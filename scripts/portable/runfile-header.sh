#!/bin/sh
set -eu

# @HICT_RUNFILE_FIELDS@

fail() {
  printf '%s\n' "$2" >&2
  printf 'Technical detail: %s exited with code %s. Command: %s. Path: %s.\n' \
    "$3" "$1" "$4" "$5" >&2
  exit "$1"
}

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
      [ "$link_count" -le 40 ] || fail 5 'The HiCT shortcut points to itself. Open the downloaded package directly.' 'Read package path' readlink "$self_path"
      link=$(/usr/bin/readlink "$self_path") || fail 4 'Could not find the HiCT package. Open the downloaded package directly.' 'Read package path' readlink "$self_path"
      case $link in
        /*) self_path=$link ;;
        *) self_path=${self_path%/*}/$link ;;
      esac
    done
    ;;
esac
self_dir=$(CDPATH= cd -P "${self_path%/*}/" && pwd -P) ||
  fail 4 'Could not open the package folder. Check that you can read it and try again.' 'Open package folder' cd "${self_path%/*}"

usage() {
  printf '%s\n' \
    'HiCT portable launcher' \
    '' \
    'Extraction creates the folder if needed and unpacks a versioned HiCT folder inside it.' \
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
          fail 8 'HiCT is not installed for this user.' 'Read installed version' read "$root/current"
        fi
        case $version in ''|.*|*[!A-Za-z0-9._+-]*) fail 8 'Could not read the installed version. Reinstall HiCT and try again.' 'Check installed version' read "$root/current" ;; esac
        exec "$root/versions/$version/bin/hict" uninstall "$@"
        ;;
      *)
        launcher="${XDG_DATA_HOME:-$HOME/.local/share}/hict/hict"
        if [ ! -x "$launcher" ]; then
          fail 8 'HiCT is not installed for this user.' 'Find installed launcher' test "$launcher"
        fi
        exec "$launcher" uninstall "$@"
        ;;
    esac
    ;;
  --hict-extract-only)
    if [ "$#" != 2 ] || [ -z "$2" ]; then
      fail 5 '--hict-extract-only requires a target directory.' 'Read options' sh "$self_path"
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
trap 'fail 4 "The installer was interrupted. Run the command again." "Unpack package" sh "$self_path"' HUP INT TERM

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
  fail 4 'No executable HiCT payload cache directory is available. Check the .run directory, XDG cache, and /tmp.' 'Find executable cache' mkdir "$self_dir"
}

prepare_unpacker() {
  unpacker="$bootstrap_dir/hict-unpack"
  if ! dd if="$self_path" of="$unpacker" bs=4096 skip="$UNPACKER_SKIP" count="$UNPACKER_BLOCKS" 2>/dev/null ||
     ! chmod 0700 "$unpacker"; then
    fail 4 'Cannot prepare the HiCT unpacker. Check that the cache directory is writable.' 'Prepare unpacker' 'dd and chmod' "$unpacker"
  fi
  if ! "$unpacker" --self-test; then
    fail 2 'The download is damaged (checksum mismatch). Download HiCT again.' 'Check unpacker' 'hict-unpack --self-test' "$unpacker"
  fi
}

darwin_payload_stream() {
  dd if="$self_path" bs=4096 skip="$UNPACKER_SKIP" count="$PAYLOAD_BLOCKS" 2>/dev/null
}

darwin_damaged_download() {
  fail 2 'The download is damaged (checksum mismatch). Download HiCT again.' 'Verify package' shasum "$self_path"
}

extract_darwin() (
  destination=$1
  case $destination in
    /|*/.|*/..) fail 5 'Choose a folder for HiCT and run the command again.' 'Check extraction path' tar "$destination" ;;
  esac
  partial="$destination.partial"
  mkdir "$partial" || fail 4 'Could not create the portable folder. Check that you can write there and try again.' 'Create partial folder' mkdir "$partial"
  trap 'rm -rf "$partial"' 0
  trap 'fail 4 "The installer was interrupted. Run the command again." "Unpack package" tar "$partial"' HUP INT TERM
  if [ -x /usr/bin/shasum ]; then
    checksum=$(darwin_payload_stream | /usr/bin/shasum -a 256) || darwin_damaged_download
    [ "${checksum%% *}" = "$PAYLOAD_SHA256" ] || darwin_damaged_download
  fi
  # Continue through the tar end markers so libarchive checks the full CRC64 stream.
  darwin_payload_stream |
    /usr/bin/tar -xf - --options tar:read_concatenated_archives -C "$partial" ||
    fail 4 'macOS could not unpack HiCT. Check the available space and folder permissions, then download HiCT again if the problem persists.' 'Unpack package' /usr/bin/tar "$partial"
  [ -x "$partial/$APP_PACKAGE_NAME/bin/hict" ] || darwin_damaged_download
  if [ -n "${2:-}" ]; then
    printf '%s\n' "$PAYLOAD_SHA256" > "$partial/.payload.sha256" ||
      fail 4 'Could not finish unpacking HiCT. Check that you can write to the folder and try again.' 'Write package checksum' printf "$partial"
  fi
  if [ -L "$destination" ]; then
    fail 4 'Choose a different folder for HiCT and try again.' 'Check destination' test "$destination"
  fi
  if [ -e "$destination" ]; then
    rmdir "$destination" || fail 4 'Choose an empty folder for HiCT and try again.' 'Clear destination' rmdir "$destination"
  fi
  mv "$partial" "$destination" || fail 4 'Could not finish unpacking HiCT. Check that you can write to the folder and try again.' 'Publish extracted files' mv "$destination"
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
    '~') extract_to=$home_dir ;;
    '~/'*) extract_to="$home_dir/${2#\~/}" ;;
    /*) extract_to=$2 ;;
    *) extract_to=$PWD/$2 ;;
  esac
  mkdir -p "$extract_to" &&
    extract_to=$(CDPATH= cd -P "$extract_to" && pwd -P) ||
    fail 4 'Could not create the portable folder. Check that you can write there and try again.' 'Open destination' mkdir "$extract_to"
  final_package="${extract_to%/}/$APP_PACKAGE_NAME"
  if [ -e "$final_package" ] || [ -L "$final_package" ]; then
    fail 4 "HiCT $APP_VERSION is already unpacked in $final_package. Start it with \"$final_package/bin/hict\" or remove that folder." 'Check destination' test "$final_package"
  fi
  free_kib=$(df -Pk "$extract_to" | awk 'END { print $4 }')
  case $free_kib in ''|*[!0-9]*) fail 4 'Could not check the available disk space. Check the folder permissions and try again.' 'Check extraction space' df "$extract_to" ;; esac
  [ "$free_kib" -ge "$(((PAYLOAD_EXPANDED + 1023) / 1024))" ] ||
    fail 3 "There is not enough free space to unpack HiCT. Free $PAYLOAD_EXPANDED bytes in $extract_to and try again." 'Check extraction space' df "$extract_to"
  staging="$final_package.partial"
  mkdir "$staging" || fail 4 'Could not create the portable folder. Check that you can write there and try again.' 'Create partial folder' mkdir "$staging"
  trap 'rm -rf "$staging"; cleanup' 0
  printf 'Extracting HiCT to %s. Please wait...\n' "$extract_to" >&2
  extract_payload "$staging/files" ||
    fail "$?" 'Could not unpack the verified HiCT package. Check that the destination has enough space and that you can write there, then try again.' 'Extract payload' tar "$staging"
  if [ -e "$final_package" ] || [ -L "$final_package" ]; then
    fail 4 "HiCT $APP_VERSION is already unpacked in $final_package. Start it with \"$final_package/bin/hict\" or remove that folder." 'Check destination' test "$final_package"
  fi
  mv "$staging/files/$APP_PACKAGE_NAME" "$final_package" ||
    fail 4 'Could not finish unpacking HiCT. Check that you can write to the folder and try again.' 'Publish extracted files' mv "$final_package"
  printf 'HiCT %s is ready in %s.\n' "$APP_VERSION" "$final_package"
  exit 0
fi

if [ "$install_mode" = 1 ]; then
  extract_to="$bootstrap_dir/install"
  notice "$extract_to/$APP_PACKAGE_NAME"
  printf '%s\n' 'Extracting HiCT for installation. Please wait...' >&2
  extract_payload "$extract_to" ||
    fail "$?" 'Could not unpack the verified HiCT package. Check that the destination has enough space and that you can write there, then try again.' 'Extract payload' tar "$extract_to"
  "$extract_to/$APP_PACKAGE_NAME/bin/hict" install --from "$extract_to/$APP_PACKAGE_NAME" --yes "$@" ||
    fail "$?" 'HiCT could not finish installing. Check that you can write to the installation folder and try again.' 'Install package' 'bin/hict install' "$extract_to"
  exit 0
fi

case $RUN_PLATFORM in
  linux-*) self_dir=$("$unpacker" --source-dir "$self_path") ||
    fail 4 'Could not open the package folder. Check that you can read it and try again.' 'Open package folder' 'hict-unpack --source-dir' "$self_path" ;;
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
        fail 2 'The extracted HiCT payload is incomplete. Download HiCT again and try again.' 'Check extracted package' test "$extract_root"
      fi
      break
    else
      status=$?
      if [ "$status" = 4 ] && payload_ready "$extract_root"; then
        break
      fi
      if [ "$status" != 4 ] || [ ! -d "$extract_root" ]; then
        printf '%s\n' "$extraction_output" >&2
        fail "$status" 'Could not unpack HiCT. Check the available space and folder permissions and try again.' 'Extract payload' tar "$extract_root"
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
