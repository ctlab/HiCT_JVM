/* SPDX-License-Identifier: MIT */
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>

#include "sha256.h"
#include "uECC.h"

static int base64_value(char byte)
{
    if (byte >= 'A' && byte <= 'Z') return byte - 'A';
    if (byte >= 'a' && byte <= 'z') return byte - 'a' + 26;
    if (byte >= '0' && byte <= '9') return byte - '0' + 52;
    if (byte == '+') return 62;
    if (byte == '/') return 63;
    return -1;
}

static bool read_p256_spki(const char *base64, uint8_t point[64])
{
    static const uint8_t prefix[] = {
        0x30, 0x59, 0x30, 0x13, 0x06, 0x07, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02, 0x01,
        0x06, 0x08, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x03, 0x01, 0x07, 0x03, 0x42, 0x00, 0x04
    };
    uint8_t spki[sizeof(prefix) + 64];
    if (strlen(base64) != 124 || strcmp(base64 + 122, "==") != 0) return false;
    for (size_t cursor = 0, offset = 0; cursor < 120; cursor += 4, offset += 3) {
        int a = base64_value(base64[cursor]);
        int b = base64_value(base64[cursor + 1]);
        int c = base64_value(base64[cursor + 2]);
        int d = base64_value(base64[cursor + 3]);
        if (a < 0 || b < 0 || c < 0 || d < 0) return false;
        spki[offset] = (uint8_t)((a << 2) | (b >> 4));
        spki[offset + 1] = (uint8_t)((b << 4) | (c >> 2));
        spki[offset + 2] = (uint8_t)((c << 6) | d);
    }
    int a = base64_value(base64[120]);
    int b = base64_value(base64[121]);
    if (a < 0 || b < 0 || (b & 15) != 0) return false;
    spki[90] = (uint8_t)((a << 2) | (b >> 4));
    if (memcmp(spki, prefix, sizeof(prefix)) != 0) return false;
    memcpy(point, spki + sizeof(prefix), 64);
    return true;
}

static bool read_p256_signature(const char *name, uint8_t p1363[64])
{
    FILE *file = fopen(name, "rb");
    if (!file) return false;
    uint8_t der[73];
    size_t length = fread(der, 1, sizeof(der), file);
    bool readable = !ferror(file);
    if (fclose(file) != 0) readable = false;
    if (!readable || length < 8 || length > 72 || der[0] != 0x30 || der[1] != length - 2) return false;

    memset(p1363, 0, 64);
    size_t offset = 2;
    for (size_t part = 0; part < 2; ++part) {
        if (offset + 2 >= length || der[offset++] != 0x02) return false;
        size_t bytes = der[offset++];
        if (bytes == 0 || bytes > 33 || offset + bytes > length || der[offset] >= 128) return false;
        if (bytes > 1 && der[offset] == 0) {
            if (der[offset + 1] < 128) return false;
            ++offset;
            --bytes;
        }
        if (bytes > 32) return false;
        memcpy(p1363 + 32 * (part + 1) - bytes, der + offset, bytes);
        offset += bytes;
    }
    return offset == length;
}

static bool sha256_file(const char *name, uint8_t digest[32])
{
    FILE *file = fopen(name, "rb");
    if (!file) return false;
    SHA256_CTX sha;
    sha256_init(&sha);
    uint8_t buffer[65536];
    size_t count;
    while ((count = fread(buffer, 1, sizeof(buffer), file)) > 0) sha256_update(&sha, buffer, count);
    bool readable = !ferror(file);
    if (fclose(file) != 0) readable = false;
    if (readable) sha256_final(&sha, digest);
    return readable;
}

int hict_verify_release(int argc, char **argv)
{
    const char *key = NULL;
    const char *signature = NULL;
    const char *content = NULL;
    if (argc != 8) return 3;
    for (int index = 2; index < argc; index += 2) {
        const char *flag = argv[index];
        const char *value = argv[index + 1];
        if (!key && strcmp(flag, "--pubkey-spki-b64") == 0) key = value;
        else if (!signature && strcmp(flag, "--sig") == 0) signature = value;
        else if (!content && strcmp(flag, "--file") == 0) content = value;
        else return 3;
    }

    uint8_t point[64], p1363[64], digest[32];
    const uECC_Curve curve = uECC_secp256r1();
    if (!key || !signature || !content || !read_p256_spki(key, point)
        || !uECC_valid_public_key(point, curve) || !read_p256_signature(signature, p1363)
        || !sha256_file(content, digest) || !uECC_verify(point, digest, sizeof(digest), p1363, curve)) {
        return 3;
    }
    return 0;
}
