#!/bin/sh
set -eu

src=$(CDPATH= cd -P "$(dirname "$0")" && pwd -P)
"${CC:-cc}" -std=c99 -static -Os -Wall -Wextra -Wformat=2 -ffunction-sections -fdata-sections \
  -Wl,--gc-sections -D XZ_USE_CRC64 -D XZ_DEC_X86 \
  -I "$src/xz-embedded" -I "$src/sha256" \
  "$src/hict_unpack.c" "$src"/xz-embedded/*.c "$src/sha256/sha256.c" -o "$1"
strip "$1"
