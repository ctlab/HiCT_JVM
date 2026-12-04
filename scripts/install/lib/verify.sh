# shellcheck shell=sh
# Sourced by the installer. The release build inlines a table from the signed keyring.
hict_embedded_key_table() {
    # HICT_EMBEDDED_KEY_TABLE
    :
}

hict_is_canonical_p256_der() {
    # OpenSSL's CLI can accept bytes after a valid DER object.
    od -An -v -tu1 -N 73 < "$1" | awk '
        { for (i = 1; i <= NF; i++) bytes[++count] = $i + 0 }
        END {
            if (count < 8 || count > 72 || bytes[1] != 48 || bytes[2] != count - 2) exit 1
            pos = 3
            for (part = 0; part < 2; part++) {
                if (pos + 2 > count || bytes[pos] != 2) exit 1
                size = bytes[pos + 1]
                pos += 2
                if (size < 1 || size > 33 || pos + size - 1 > count || bytes[pos] > 127) exit 1
                if (size > 1 && bytes[pos] == 0 && bytes[pos + 1] < 128) exit 1
                if (size == 33 && bytes[pos] != 0) exit 1
                pos += size
            }
            if (pos != count + 1) exit 1
        }
    '
}

hict_verify_p256() (
    hict_data=$1 hict_signature=$2 hict_spki=$3
    case $hict_data in /*) ;; *) hict_data=./$hict_data ;; esac
    case $hict_signature in /*) ;; *) hict_signature=./$hict_signature ;; esac

    hict_is_canonical_p256_der "$hict_signature" || exit 1
    if ! command -v openssl >/dev/null 2>&1; then
        [ -n "${HICT_INSTALL_UNPACKER:-}" ] || exit 1
        "$HICT_INSTALL_UNPACKER" --verify --pubkey-spki-b64 "$hict_spki" --sig "$hict_signature" --file "$hict_data"
        exit $?
    fi

    umask 077
    hict_pem=$(mktemp "${TMPDIR:-/tmp}/hict-public-key.XXXXXXXX") || exit 1
    trap 'rm -f "$hict_pem"' EXIT
    trap 'exit 1' HUP INT TERM
    {
        printf '%s\n' '-----BEGIN PUBLIC KEY-----'
        printf '%s\n' "$hict_spki" | fold -w 64
        printf '%s\n' '-----END PUBLIC KEY-----'
    } > "$hict_pem" || exit 1
    openssl dgst -sha256 -verify "$hict_pem" -signature "$hict_signature" "$hict_data" >/dev/null 2>&1
)

hict_verify_release_signature() (
    hict_data=$1 hict_signature=$2 hict_channel=$3 hict_major=$4 hict_claimed_id=${5:-}
    if [ "${HICT_INSTALL_TEST_MODE:-}" = 1 ] && [ -n "${HICT_TRUSTED_KEYS_FILE:-}" ]; then
        printf '\033[31mTEST KEYS\033[0m\n' >&2
        hict_keys=$(cat < "$HICT_TRUSTED_KEYS_FILE") || exit 3
    else
        hict_keys=$(hict_embedded_key_table)
    fi

    if [ -z "$hict_keys" ]; then
        printf '%s\n' 'This build has no release keys. Download HiCT from the release page.' >&2
        printf 'Technical detail: Load release keys exited with code 3. Command: hict_embedded_key_table. Path: %s.\n' "$hict_data" >&2
        exit 3
    fi

    while IFS='|' read -r hict_id hict_role hict_majors hict_state hict_spki; do
        case "$hict_role:$hict_channel" in
            release:stable|development:development|recovery:stable|recovery:development) ;;
            *) continue ;;
        esac
        case ",$hict_majors," in
            *,"$hict_major",*) ;;
            *) continue ;;
        esac
        hict_verify_p256 "$hict_data" "$hict_signature" "$hict_spki" || continue
        if [ "$hict_state" = withdrawn ]; then
            printf '%s\n' 'HiCT signing key has been withdrawn.' >&2
            printf 'Technical detail: Check key status exited with code 3. Command: hict_verify_p256. Path: %s.\n' "$hict_signature" >&2
            exit 3
        fi
        if [ "$hict_state" = active ] && { [ -z "$hict_claimed_id" ] || [ "$hict_claimed_id" = "$hict_id" ]; }; then
            exit 0
        fi
    done <<EOF_KEYS
$hict_keys
EOF_KEYS
    printf '%s\n' 'HiCT signature verification failed.' >&2
    printf 'Technical detail: Verify release signature exited with code 3. Command: hict_verify_p256. Path: %s.\n' "$hict_signature" >&2
    exit 3
)
