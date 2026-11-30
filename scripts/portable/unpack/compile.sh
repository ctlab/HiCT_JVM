#!/bin/sh
set -eu

src=$(CDPATH= cd -P "$(dirname "$0")" && pwd -P)
"${CC:-cc}" -std=c99 -static -Os -Wall -Wextra -Wformat=2 -ffunction-sections -fdata-sections \
  -Wl,--gc-sections -D XZ_USE_CRC64 -D XZ_DEC_X86 \
  -D uECC_SUPPORTS_secp160r1=0 -D uECC_SUPPORTS_secp192r1=0 -D uECC_SUPPORTS_secp224r1=0 \
  -D uECC_SUPPORTS_secp256k1=0 -D uECC_SUPPORT_COMPRESSED_POINT=0 \
  -I "$src/xz-embedded" -I "$src/sha256" -I "$src/micro-ecc" \
  "$src/hict_unpack.c" "$src/verify_release.c" "$src"/xz-embedded/*.c "$src/sha256/sha256.c" \
  "$src/micro-ecc/uECC.c" -o "$1"
strip "$1"
