#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu

# HICT_VERIFIER_LIBRARY

hict_usage() {
    printf '%s\n' \
        'Usage: install-hict.sh [--channel stable|development] [--version VERSION]' \
        '                      [--portable DIR] [--data DIR] [--no-start]' \
        '                      [--no-dock] [--no-desktop] [--no-menu]' \
        '                      [--list | --uninstall]' \
        '' \
        'Portable mode creates DIR if needed and unpacks HiCT into a versioned folder inside it.'
}

hict_die() {
    status=$1
    shift
    printf '%s\n' "$*" >&2
    printf 'Technical detail: %s exited with code %s. Command: %s. Path: %s.\n' \
        "${step:-Read options}" "$status" "${command_detail:-install-hict.sh}" "${path_detail:-$PWD}" >&2
    exit "$status"
}

hict_space() {
    space_path=$1
    required=$2
    free_kib=$(df -Pk "$space_path" | awk 'END { print $4 }')
    case $free_kib in ''|*[!0-9]*) hict_die 4 'Could not check the available disk space. Check the folder permissions and try again.' ;; esac
    [ "$free_kib" -ge "$(((required + 1023) / 1024))" ] ||
        hict_die 4 "There is not enough free space to download HiCT. Free $required bytes in $space_path and try again."
}

hict_keep_package() {
    kept=$verified
    for keep_dir in "$1" "$HOME/Downloads"; do
        [ -n "$keep_dir" ] || continue
        keep_path="$keep_dir/$asset"
        mkdir -p "$keep_dir" 2>/dev/null || continue
        keep_partial=$(mktemp "$keep_dir/.hict-package.XXXXXXXX" 2>/dev/null) || continue
        if cp "$verified" "$keep_partial" && ln "$keep_partial" "$keep_path" 2>/dev/null; then
            rm -f "$keep_partial"
            kept=$keep_path
            break
        fi
        rm -f "$keep_partial"
    done
    if [ "$kept" = "$verified" ]; then
        keep_scratch=1
    fi
    printf 'The verified package was kept at %s.\n' "$kept" >&2
    printf 'To unpack it manually, run sh "%s" --hict-extract-only "%s".\n' "$kept" "$2" >&2
}

hict_platform() {
    machine=$(uname -m)
    case $(uname -s):$machine in
        Darwin:arm64|Darwin:x86_64)
            version_os=$(sw_vers -productVersion)
            [ "${version_os%%.*}" -ge 12 ] || hict_die 6 'This installer requires macOS 12 or newer.'
            target=darwin-$machine
            system_name="macOS $version_os"
            if [ "$machine" = arm64 ]; then architecture='Apple silicon'; else architecture='Intel'; fi
            installed="$HOME/Library/Application Support/HiCT"
            ;;
        Linux:x86_64)
            glibc=$(getconf GNU_LIBC_VERSION 2>/dev/null) || hict_die 6 'This installer requires Linux x86-64 with glibc 2.17 or newer.'
            printf '%s\n' "$glibc" | awk '
                $1 == "glibc" { split($2, version, "."); if (version[1] > 2 || (version[1] == 2 && version[2] >= 17)) supported=1 }
                END { exit !supported }' || hict_die 6 'This installer requires glibc 2.17 or newer.'
            target=linux-x86_64
            system_name="Linux ($glibc)"
            architecture=x86-64
            installed="${XDG_DATA_HOME:-$HOME/.local/share}/hict"
            ;;
        *) hict_die 6 'This installer supports macOS 12 or newer and Linux x86-64 with glibc 2.17 or newer.' ;;
    esac
}

hict_has_safe_version() {
    printf '%s\n' "$1" | awk 'length($0) <= 120 && $0 ~ /^[0-9]+\.[0-9]+\.[0-9]+([-.+][A-Za-z0-9_.+-]+)?$/ { valid=1 } END { exit (!valid || NR != 1) }'
}

hict_download() {
    case $1 in https://*) ;; *) return 7 ;; esac
    if command -v curl >/dev/null 2>&1; then
        if [ -n "$ca_file" ]; then
            set -- "$1" "$2" "$3" --cacert "$ca_file"
        fi
        download_url=$1 output=$2 maximum=$3
        shift 3
        curl --fail --silent --show-error --location --max-redirs 5 --retry 3 --connect-timeout 10 \
            --proto '=https' --proto-redir '=https' --max-filesize "$maximum" \
            "$@" --output "$output" "$download_url"
    elif command -v wget >/dev/null 2>&1; then
        if [ -n "$ca_file" ]; then
            set -- "$1" "$2" "$3" --ca-certificate="$ca_file"
        fi
        download_url=$1 output=$2
        shift 3
        wget --https-only --max-redirect=5 --tries=4 --timeout=30 -q "$@" -O "$output" "$download_url"
    else
        hict_die 7 'curl or wget is required to download HiCT.'
    fi
}

hict_size() {
    wc -c < "$1" | awk '{print $1}'
}

hict_sha256() {
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum < "$1" | awk '{print $1}'
    elif command -v shasum >/dev/null 2>&1; then
        shasum -a 256 < "$1" | awk '{print $1}'
    else
        hict_die 6 'The installer requires sha256sum or shasum.'
    fi
}

hict_scalar() {
    sed -n "s/^  \"$1\":\"\([A-Za-z0-9_.:+-]*\)\",\{0,1\}$/\1/p" "$2"
}

hict_integer() {
    sed -n "s/^  \"$1\":\([0-9][0-9]*\),\{0,1\}$/\1/p" "$2"
}

hict_public_keys() {
    if [ "${HICT_INSTALL_TEST_MODE:-}" = 1 ] && [ -n "${HICT_TRUSTED_KEYS_FILE:-}" ]; then
        cat < "$HICT_TRUSTED_KEYS_FILE"
    else
        hict_embedded_key_table
    fi
}

hict_key_banner() {
    key="$1"
    key_spki=$(hict_public_keys | awk -F '|' -v key="$key" '$1==key && $4=="active" {print $5; exit}')
    [ -n "$key_spki" ] || return 0
    if command -v openssl >/dev/null 2>&1; then
        printf '%s' "$key_spki" | openssl base64 -d -A > "$scratch/key.spki"
    else
        printf '%s' "$key_spki" | base64 -d > "$scratch/key.spki"
    fi
    fingerprint=$(hict_sha256 "$scratch/key.spki" | tr '[:lower:]' '[:upper:]' | fold -w 4 | paste -sd ' ' -)
    printf '\nHiCT release key  %s\n                  (compare with the key in the HiCT paper or the lab web page)\n\n' "$fingerprint"
}

hict_prepare_verifier() {
    command -v openssl >/dev/null 2>&1 && return 0
    if [ "$target" != linux-x86_64 ] || [ -z "$default_tag" ] || [ "${#unpacker_hash}" != 64 ]; then
        hict_die 3 'The installer could not find a trusted signature verifier.'
    fi
    helper="$scratch/hict-unpack"
    hict_download "$downloads/$default_tag/hict-unpack-linux-x86_64" "$helper" 400000 \
        || hict_die 7 'Could not download the HiCT signature verifier.'
    if [ "$(hict_size "$helper")" -gt 400000 ] || [ "$(hict_sha256 "$helper")" != "$unpacker_hash" ]; then
        hict_die 3 'The HiCT signature verifier does not match the release checksum.'
    fi
    chmod 0700 "$helper" || hict_die 4 'Cannot start the signature verifier from the temporary folder.'
    HICT_INSTALL_UNPACKER=$helper
    export HICT_INSTALL_UNPACKER
}

hict_release_index() {
    hict_download "$api?per_page=30&page=$1" "$scratch/releases.json" 4194304 || return 7
    [ "$(hict_size "$scratch/releases.json")" -le 4194304 ] || return 7
    awk '
        /^  \{/ { tag=""; prerelease=""; stable=0; development=0 }
        /^[[:space:]]*"tag_name":/ {
            tag=$0; sub(/^.*"tag_name":[[:space:]]*"/, "", tag); sub(/".*$/, "", tag)
        }
        /^[[:space:]]*"prerelease":/ {
            prerelease=$0; sub(/^.*"prerelease":[[:space:]]*/, "", prerelease); sub(/[,[:space:]].*$/, "", prerelease)
        }
        /^[[:space:]]*"browser_download_url":/ && /\/hict-update-stable\.json"/ { stable=1 }
        /^[[:space:]]*"browser_download_url":/ && /\/hict-update-development\.json"/ { development=1 }
        /^  \}[,[:space:]]*$/ && tag ~ /^[A-Za-z0-9][A-Za-z0-9._+-]*$/ && length(tag)<=120 {
            if (prerelease=="true" && development && tag ~ /^jvm-sfx-native-/) print "development|" tag
            if (prerelease=="false" && stable) print "stable|" tag
        }' "$scratch/releases.json"
}

hict_fetch_manifest() {
    manifest_channel=$1
    manifest_tag=$2
    manifest="$scratch/manifest.json"
    signature="$scratch/manifest.sig"
    url="$downloads/$manifest_tag/hict-update-$manifest_channel.json"
    step='Download release manifest' command_detail='curl or wget' path_detail=$url
    if hict_download "$url" "$manifest" 65536 && hict_download "$url.sig" "$signature" 73; then
        :
    else
        manifest_download_status=$?
        command_detail="curl or wget (exit $manifest_download_status)"
        case $manifest_download_status in 22|8) return 22 ;; esac
        return 7
    fi
    step='Verify release manifest' command_detail='verify P-256 release signature' path_detail=$manifest
    [ "$(hict_size "$manifest")" -le 65536 ] && [ "$(hict_size "$signature")" -le 72 ] || return 3
    manifest_version=$(hict_scalar version "$manifest")
    key=$(hict_scalar keyId "$manifest")
    hict_has_safe_version "$manifest_version" && [ -n "$key" ] || return 3
    hict_verify_release_signature "$manifest" "$signature" "$manifest_channel" "${manifest_version%%.*}" "$key" || return 3

    [ "$(hict_integer schema "$manifest")" = 1 ] && [ "$(hict_scalar product "$manifest")" = HiCT ] \
        && [ "$(hict_scalar channel "$manifest")" = "$manifest_channel" ] || return 8
    expires=$(hict_integer expiresEpoch "$manifest")
    [ -n "$expires" ] || return 8
    tag=$(hict_scalar tag "$manifest")
    case $tag in ''|.*|-*|*[!A-Za-z0-9._+-]*) return 8 ;; esac
    [ "$tag" = "$manifest_tag" ] || { [ "$manifest_channel" = stable ] && [ "$manifest_tag" = latest-master ]; } || return 8
}

hict_failure() {
    case $1 in
        3) hict_die 3 'Signature check failed: the update information is not signed by the HiCT release key. Nothing was installed.' ;;
        8) hict_die 8 'This HiCT release information has expired or does not match the requested release.' ;;
        22) hict_die 7 'GitHub refused the download. Check the release address and try again.' ;;
        *) hict_die 7 'Could not connect to GitHub to download HiCT release information. Check your connection and run the command again.' ;;
    esac
}

hict_find_manifest() {
    if [ "$list_only" = 0 ] && [ -z "$wanted" ]; then
        if [ -n "$default_tag" ] && { [ "$channel_set" = 0 ] ||
                                     { [ "$channel" = development ] && [ "$default_channel" = development ]; }; }; then
            hict_fetch_manifest "$channel" "$default_tag" || hict_failure "$?"
        elif [ "$channel" = stable ]; then
            hict_fetch_manifest stable latest-master || hict_failure "$?"
        else
            hict_release_index 1 > "$scratch/tags" || hict_failure 7
            candidate=$(awk -F '|' '$1 == "development" { print $2; exit }' "$scratch/tags")
            [ -n "$candidate" ] || hict_die 7 'No signed Development release was found.'
            hict_fetch_manifest development "$candidate" || hict_failure "$?"
        fi
        return
    fi
    found=0
    for page in 1 2 3; do
        hict_release_index "$page" > "$scratch/tags" || hict_failure 7
        [ -s "$scratch/tags" ] || break
        while IFS='|' read -r candidate_channel candidate; do
            if [ "$channel_set" = 1 ] && [ "$candidate_channel" != "$channel" ]; then continue; fi
            if [ -n "$wanted" ]; then
                case $candidate in "v$wanted"|*-"$wanted"|*-"$wanted"-*) ;; *) continue ;; esac
            fi
            hict_fetch_manifest "$candidate_channel" "$candidate" || hict_failure "$?"
            if [ "$list_only" = 1 ]; then
                [ "$expires" -gt "$(date -u +%s)" ] || continue
                printf '%s  %s  %s\n' "$candidate_channel" "$manifest_version" "$candidate"
                found=1
            elif [ "$manifest_version" = "$wanted" ]; then
                return
            fi
        done < "$scratch/tags"
    done
    [ "$found" = 1 ] || hict_die 7 'No signed HiCT release matched the requested version.'
}

hict_check_version() {
    [ -z "$portable" ] && [ -z "$wanted" ] && [ -f "$installed/current" ] || return 0
    IFS= read -r current < "$installed/current" || return 0
    hict_has_safe_version "$current" || hict_die 8 'The installed HiCT version could not be read.'
    awk -v new="$manifest_version" -v old="$current" 'BEGIN {
        split(new, a, /[^0-9]+/); split(old, b, /[^0-9]+/);
        for (i=1; i<=3; i++) if (a[i]+0 != b[i]+0) exit (a[i]+0 < b[i]+0);
    }' || hict_die 8 'A newer HiCT is installed. Use --version to choose an older release.'
}

hict_asset() {
    line=$(grep -F "\"platform\":\"$target\"" "$manifest") || hict_die 6 'This release has no package for this platform.'
    asset=$(printf '%s\n' "$line" | sed -n 's/^.*"name":"\([A-Za-z0-9._+-]*\)".*$/\1/p')
    bytes=$(printf '%s\n' "$line" | sed -n 's/^.*"size":\([0-9][0-9]*\).*$/\1/p')
    checksum=$(printf '%s\n' "$line" | sed -n 's/^.*"sha256":"\([0-9a-f]*\)".*$/\1/p')
    case $asset in "HiCT-$manifest_version-$target.run") ;; *) hict_die 8 'The release package name is invalid.' ;; esac
    if [ -z "$bytes" ] || [ "$bytes" -le 0 ] || [ "$bytes" -gt 4294967296 ] || [ "${#checksum}" != 64 ]; then
        hict_die 8 'The release package size or checksum is invalid.'
    fi
}

hict_uninstall() {
    [ -f "$installed/current" ] || hict_die 8 'HiCT is not installed for this user.'
    IFS= read -r current < "$installed/current" || hict_die 8 'HiCT is not installed for this user.'
    hict_has_safe_version "$current" || hict_die 8 'The installed HiCT version could not be read.'
    step='Uninstall HiCT' command_detail='bin/hict uninstall --yes' path_detail="$installed/versions/$current"
    "$path_detail/bin/hict" uninstall --yes ||
        hict_die "$?" 'HiCT could not finish uninstalling. Check that you can write to the installation folder and try again.'
}

hict_unpack_failure() {
    unpack_status=$1
    shift
    keep_dir=''
    manual_dir=$HOME/Downloads
    if [ -n "$portable" ]; then keep_dir=$output; manual_dir=$output; fi
    hict_keep_package "$keep_dir" "$manual_dir"
    hict_die "$unpack_status" "$@"
}

hict_install() {
    [ "$expires" -gt "$(date -u +%s)" ] || hict_failure 8
    hict_check_version
    hict_asset
    hict_key_banner "$key"
    label=Stable
    if [ "$manifest_channel" = development ]; then label=Development; fi
    printf '✓ %s channel: HiCT %s, signed by HiCT release key %s\n' "$label" "$manifest_version" "$key"
    part="$scratch/$asset.part"
    mb=$(awk -v size="$bytes" 'BEGIN {printf "%.1f", size / 1000000}')
    step='Check download space' command_detail='df -Pk' path_detail=$scratch
    hict_space "$scratch" "$bytes"
    step='Download package' command_detail='curl or wget' path_detail="$downloads/$tag/$asset"
    printf 'Downloading HiCT %s (%s MB)…\n' "$manifest_version" "$mb"
    interrupted='The download was interrupted. Run the command again.'
    too_large='The download exceeds the signed package size. Run the command again.'
    hict_download "$downloads/$tag/$asset" "$part" "$bytes" || {
        download_status=$?
        command_detail="curl or wget (exit $download_status)"
        if [ "$download_status" = 63 ]; then hict_die 7 "$too_large"; fi
        if [ -f "$part" ] && [ "$(hict_size "$part")" -lt "$bytes" ]; then hict_die 7 "$interrupted"; fi
        if [ "$download_status" = 22 ] || [ "$download_status" = 8 ]; then
            hict_die 7 'GitHub refused the download. Check the release address and try again.'
        fi
        hict_die 7 'Could not connect to GitHub to download HiCT. Check your connection and run the command again.'
    }
    step='Verify package' command_detail='wc -c and SHA-256' path_detail=$part
    printf '%s\n' 'Verifying the downloaded package…'
    downloaded_bytes=$(hict_size "$part")
    if [ "$downloaded_bytes" -lt "$bytes" ]; then hict_die 7 "$interrupted"; fi
    if [ "$downloaded_bytes" -gt "$bytes" ]; then hict_die 7 "$too_large"; fi
    if [ "$(hict_sha256 "$part")" != "$checksum" ]; then
        hict_die 2 'The download is damaged (SHA-256 mismatch). Run the command again.'
    fi
    verified="$scratch/$asset"
    mv "$part" "$verified" || hict_die 4 'Could not prepare the verified package. Check the temporary folder permissions and try again.'
    printf '✓ Downloaded %s (%s MB)\n✓ Size and SHA-256 match the signed manifest\n' "$asset" "$mb"
    output=$scratch/extracted
    if [ -n "$portable" ]; then
        case $portable in
            '~') output=$HOME ;;
            '~/'*) output="$HOME/${portable#\~/}" ;;
            /*) output=$portable ;;
            *) output="$PWD/$portable" ;;
        esac
    fi
    package_name="HiCT-$manifest_version-$target"
    package="$output/$package_name"
    extraction=$output
    if [ -n "$portable" ]; then
        step='Open destination' command_detail=mkdir path_detail=$output
        mkdir -p "$output" && resolved=$(CDPATH='' cd -P "$output" && pwd -P) ||
            hict_unpack_failure 4 'Could not create the portable folder. Check that you can write there and try again.'
        output=$resolved
        package="${output%/}/$package_name"
        path_detail=$package
        if [ -e "$package" ] || [ -L "$package" ]; then
            hict_unpack_failure 4 "HiCT $manifest_version is already unpacked in $package. Start it with \"$package/bin/hict\" or remove that folder."
        fi
        partial="$package.partial"
        mkdir "$partial" ||
            hict_unpack_failure 4 'Could not create the portable folder. Check that you can write there and try again.'
        staging=$partial
        # Historical runfiles require a fresh, empty extraction directory.
        extraction="$staging/files"
    fi
    step='Unpack package' command_detail="sh $verified --hict-extract-only" path_detail=$output
    printf 'Unpacking HiCT into %s…\n' "$output"
    sh "$verified" --hict-extract-only "$extraction" ||
        hict_unpack_failure "$?" 'Could not unpack the verified HiCT package. Check that the destination has enough space and that you can write there, then try again.'
    case $target in
        darwin-*)
            step='Check macOS quarantine' command_detail=/usr/bin/xattr path_detail="$extraction/$package_name"
            attributes=$(/usr/bin/xattr -r "$path_detail") ||
                hict_unpack_failure 4 'macOS could not clear quarantine on HiCT. Check the folder permissions and try again.'
            if printf '%s\n' "$attributes" | grep -qF com.apple.quarantine; then
                /usr/bin/xattr -rd com.apple.quarantine "$path_detail" ||
                    hict_unpack_failure 4 'macOS could not clear quarantine on HiCT. Check the folder permissions and try again.'
            fi
            printf '%s\n' '✓ Unpacked with the system tar'
            ;;
    esac
    [ -x "$extraction/$package_name/bin/hict" ] ||
        hict_unpack_failure 2 'The unpacked HiCT package is incomplete. Download HiCT again and try again.'
    if [ -n "$portable" ]; then
        step='Publish extracted files' command_detail=mv path_detail=$package
        if [ -e "$package" ] || [ -L "$package" ]; then
            hict_unpack_failure 4 "HiCT $manifest_version is already unpacked in $package. Start it with \"$package/bin/hict\" or remove that folder."
        fi
        mv "$extraction/$package_name" "$package" ||
            hict_unpack_failure 4 'Could not finish unpacking HiCT. Check that you can write to the folder and try again.'
        printf 'HiCT %s is ready in %s.\n' "$manifest_version" "$package"
        return
    fi
    set -- install --from "$package" --yes
    if [ -n "$data" ]; then set -- "$@" --data "$data"; fi
    if [ "$no_dock" = 1 ]; then set -- "$@" --no-dock; fi
    if [ "$no_menu" = 1 ]; then set -- "$@" --no-menu; fi
    if [ "$no_desktop" = 1 ]; then set -- "$@" --no-desktop; fi
    step='Install package' command_detail="$package/bin/hict install" path_detail=$installed
    "$package/bin/hict" "$@" || hict_die "$?" 'HiCT could not finish installing. Check that you can write to the installation folder and try again.'
    printf 'HiCT %s is ready in %s.\n' "$manifest_version" "$installed"
    [ "$no_start" = 0 ] || return 0
    printf '%s\n' 'Starting HiCT…'
    case $target in
        darwin-*)
            if [ -d "$HOME/Applications/HiCT.app" ]; then
                step='Start HiCT' command_detail=open path_detail="$HOME/Applications/HiCT.app"
                open "$path_detail" || hict_die "$?" 'HiCT was installed but could not start. Open HiCT from the application menu or start it from the terminal.'
                return
            fi
            ;;
    esac
    "$installed/versions/$manifest_version/bin/hict" launcher </dev/null >/dev/null 2>&1 &
}

main() {
    default_tag='@HICT_INSTALL_TAG@'
    unpacker_hash='@HICT_UNPACKER_SHA256@'
    case $default_tag in @*) default_tag= ;; esac
    channel=stable channel_set=0 wanted='' data='' portable='' ca_file='' base=''
    case $default_tag in jvm-sfx-native-*) channel=development ;; esac
    default_channel=$channel
    no_start=0 no_dock=0 no_menu=0 no_desktop=0 list_only=0 remove=0
    while [ "$#" -gt 0 ]; do
        case $1 in
            --help|-h) hict_usage; return ;;
            --channel|--version|--data|--portable|--base-url|--cacert)
                if [ "$#" -lt 2 ] || [ -z "$2" ]; then hict_die 5 "Missing value for $1."; fi
                case $1 in
                    --channel) channel=$2; channel_set=1 ;;
                    --version) wanted=$2 ;;
                    --data) data=$2 ;;
                    --portable) portable=$2 ;;
                    --base-url) base=$2 ;;
                    --cacert) ca_file=$2 ;;
                esac
                shift ;;
            --no-start) no_start=1 ;;
            --no-dock) no_dock=1 ;;
            --no-menu) no_menu=1 ;;
            --no-desktop) no_desktop=1 ;;
            --list) list_only=1 ;;
            --uninstall) remove=1 ;;
            *) hict_die 5 "Unknown option $1." ;;
        esac
        shift
    done
    case $channel in stable|development) ;; *) hict_die 5 'Use --channel stable or --channel development.' ;; esac
    [ -z "$wanted" ] || hict_has_safe_version "$wanted" || hict_die 5 'Enter a valid HiCT version.'
    if [ -n "$base$ca_file${HICT_TRUSTED_KEYS_FILE:-}" ] && [ "${HICT_INSTALL_TEST_MODE:-}" != 1 ]; then
        hict_die 8 'Installer test options require HICT_INSTALL_TEST_MODE=1.'
    fi
    if [ "${HICT_INSTALL_TEST_MODE:-}" = 1 ]; then printf '\033[31mTEST KEYS\033[0m\n' >&2; fi
    downloads=https://github.com/ctlab/HiCT_JVM/releases/download
    api=https://api.github.com/repos/ctlab/HiCT_JVM/releases
    if [ -n "$base" ]; then
        downloads="${base%/}/releases/download"
        api="${base%/}/api/releases"
    fi
    unset HICT_INSTALL_UNPACKER
    hict_platform
    [ "$remove" = 0 ] || { hict_uninstall; return; }
    if ! command -v hict_verify_release_signature >/dev/null 2>&1; then
        script_dir=$(CDPATH='' cd "$(dirname "$0")" && pwd -P)
        # shellcheck source=scripts/install/lib/verify.sh
        . "$script_dir/lib/verify.sh"
    fi
    [ -n "$(hict_public_keys)" ] || hict_die 3 'This build has no release keys. Download HiCT from the release page.'
    printf 'HiCT installer 1 · %s · %s · no administrator rights needed\n' "$system_name" "$architecture"
    umask 077
    scratch=$(mktemp -d "${TMPDIR:-/tmp}/hict-install.XXXXXXXX") || hict_die 4 'Could not create a temporary folder.'
    trap 'hict_cleanup' EXIT
    trap 'hict_die 7 "The installer was interrupted. Run the command again."' HUP INT TERM
    step='Check release' command_detail='download and verify the release manifest' path_detail=$downloads
    printf '%s\n' 'Checking the HiCT release…'
    hict_prepare_verifier
    hict_find_manifest
    [ "$list_only" = 1 ] || hict_install
}

hict_cleanup() {
    if [ -n "${staging:-}" ]; then rm -rf "$staging"; fi
    if [ "${keep_scratch:-0}" = 0 ]; then rm -rf "$scratch"; fi
}

main "$@"
