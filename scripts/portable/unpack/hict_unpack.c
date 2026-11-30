/* SPDX-License-Identifier: MIT */
#define _POSIX_C_SOURCE 200809L
#define _XOPEN_SOURCE 700
#define _FILE_OFFSET_BITS 64

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <unistd.h>

#include "sha256.h"
#include "xz.h"

int hict_verify_release(int argc, char **argv);

enum { OK, DAMAGED = 2, NO_SPACE, NOT_WRITABLE, USAGE };
enum { TAR_BLOCK = 512, TRAILER_SIZE = 4096, BUFFER_SIZE = 65536, MAX_DICTIONARY = 64 * 1024 * 1024 };

struct payload {
    FILE *file;
    struct xz_dec *decoder;
    struct xz_buf xz;
    SHA256_CTX sha;
    unsigned char input[BUFFER_SIZE];
    uint64_t remaining;
    uint64_t produced;
    uint64_t expanded_limit;
    bool finished;
};

struct entry {
    struct entry *next;
    char *path;
    char *target;
    mode_t mode;
    char type;
};

struct tar {
    int root;
    struct entry *links;
    struct entry *directories;
};

struct extensions {
    char path[PATH_MAX];
    char target[PATH_MAX];
    uint64_t size;
    bool has_size;
    bool pending;
};

struct options {
    const char *self;
    const char *directory;
    const char *digest;
    uint64_t offset;
    uint64_t length;
    uint64_t expanded;
    bool cache_marker;
    bool runfile;
};

static int io_error(void)
{
    return errno == ENOSPC || errno == EDQUOT ? NO_SPACE : NOT_WRITABLE;
}

static bool number(const char *text, size_t length, unsigned base, uint64_t *value)
{
    *value = 0;
    for (size_t i = 0; i < length; ++i) {
        const unsigned digit = (unsigned char)text[i] - '0';
        if (digit >= base || *value > (UINT64_MAX - digit) / base)
            return false;
        *value = *value * base + digit;
    }
    return length != 0;
}

static bool tar_number(const unsigned char *text, size_t length, uint64_t *value)
{
    if (text[0] & 0x80) {
        if (text[0] & 0x40)
            return false;
        *value = text[0] & 0x3f;
        for (size_t i = 1; i < length; ++i) {
            if (*value > UINT64_MAX >> 8)
                return false;
            *value = (*value << 8) | text[i];
        }
        return true;
    }

    while (length && *text == ' ') {
        ++text;
        --length;
    }
    size_t digits = 0;
    while (digits < length && text[digits] >= '0' && text[digits] <= '7')
        ++digits;
    for (size_t i = digits; i < length; ++i)
        if (text[i] != '\0' && text[i] != ' ')
            return false;
    *value = 0;
    return !digits || number((const char *)text, digits, 8, value);
}

static bool hex_digest(const char *text, const unsigned char digest[SHA256_BLOCK_SIZE])
{
    static const char alphabet[] = "0123456789abcdef";
    for (size_t i = 0; i < SHA256_BLOCK_SIZE; ++i) {
        if (text[2 * i] != alphabet[digest[i] >> 4] ||
            text[2 * i + 1] != alphabet[digest[i] & 15])
            return false;
    }
    return true;
}

static int pull(struct payload *payload, void *output, size_t length, size_t *received)
{
    struct xz_buf *xz = &payload->xz;
    xz->out = output;
    xz->out_pos = 0;
    xz->out_size = length;

    while (!payload->finished && xz->out_pos < length) {
        if (xz->in_pos == xz->in_size && payload->remaining) {
            const size_t count = payload->remaining > BUFFER_SIZE
                ? BUFFER_SIZE : (size_t)payload->remaining;
            if (fread(payload->input, 1, count, payload->file) != count)
                return DAMAGED;
            sha256_update(&payload->sha, payload->input, count);
            payload->remaining -= count;
            xz->in_pos = 0;
            xz->in_size = count;
        }
        const size_t before_in = xz->in_pos;
        const size_t before_out = xz->out_pos;
        const enum xz_ret status = xz_dec_run(payload->decoder, xz);
        if (status == XZ_STREAM_END) {
            payload->finished = true;
            if (xz->in_pos != xz->in_size || payload->remaining)
                return DAMAGED;
        } else if (status != XZ_OK || (before_in == xz->in_pos && before_out == xz->out_pos)) {
            return DAMAGED;
        }
    }

    if (xz->out_pos > payload->expanded_limit - payload->produced)
        return DAMAGED;
    payload->produced += xz->out_pos;
    *received = xz->out_pos;
    return OK;
}

static int read_exact(struct payload *payload, void *output, size_t count)
{
    size_t received = 0;
    const int result = pull(payload, output, count, &received);
    return result == OK && received == count ? OK : DAMAGED;
}

static bool all_zero(const unsigned char *bytes, size_t count)
{
    for (size_t i = 0; i < count; ++i)
        if (bytes[i])
            return false;
    return true;
}

static bool text_field(char output[PATH_MAX], const unsigned char *bytes, size_t count)
{
    if (count >= PATH_MAX)
        return false;
    memcpy(output, bytes, count);
    output[count] = '\0';
    return true;
}

static bool normalize_path(const char *path, char output[PATH_MAX])
{
    if (*path == '/')
        return false;
    size_t used = 0;
    while (*path) {
        const size_t length = strcspn(path, "/");
        if (length == 2 && memcmp(path, "..", 2) == 0)
            return false;
        if (length && !(length == 1 && *path == '.')) {
            if (used + 1 + length >= PATH_MAX)
                return false;
            if (used)
                output[used++] = '/';
            memcpy(output + used, path, length);
            used += length;
        }
        path += length + (path[length] == '/');
    }
    output[used] = '\0';
    return true;
}

/* Walk each parent relative to the private root without following symlinks. */
static int parent_dir(int root, char *path, bool create, char **leaf)
{
    int dir = dup(root);
    for (char *part = path; dir >= 0; ) {
        char *slash = strchr(part, '/');
        if (!slash) {
            *leaf = part;
            return dir;
        }
        *slash = '\0';
        int next = openat(dir, part, O_RDONLY | O_DIRECTORY | O_NOFOLLOW);
        if (next < 0 && errno == ENOENT && create &&
            mkdirat(dir, part, 0700) == 0)
            next = openat(dir, part, O_RDONLY | O_DIRECTORY | O_NOFOLLOW);
        const int error = errno;
        close(dir);
        *slash = '/';
        errno = error;
        dir = next;
        part = slash + 1;
    }
    return -1;
}

static int path_error(void)
{
    if (errno == ELOOP || errno == ENOTDIR || errno == EEXIST || errno == ENAMETOOLONG)
        return DAMAGED;
    return io_error();
}

static bool remember(struct entry **entries, const char *path, const char *target,
                     char type, mode_t mode)
{
    struct entry *entry = calloc(1, sizeof(*entry));
    if (!entry)
        return false;
    entry->path = strdup(path);
    entry->target = target ? strdup(target) : NULL;
    if (!entry->path || (target && !entry->target)) {
        free(entry->path);
        free(entry->target);
        free(entry);
        return false;
    }
    entry->type = type;
    entry->mode = mode;
    entry->next = *entries;
    *entries = entry;
    return true;
}

static void free_entries(struct entry *entry)
{
    while (entry) {
        struct entry *next = entry->next;
        free(entry->path);
        free(entry->target);
        free(entry);
        entry = next;
    }
}

static int write_file(struct payload *payload, int dir, const char *leaf,
                      uint64_t length, mode_t mode)
{
    const int fd = openat(dir, leaf, O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW, 0600);
    if (fd < 0)
        return path_error();

    unsigned char buffer[BUFFER_SIZE];
    int result = OK;
    while (length && result == OK) {
        const size_t count = length > sizeof(buffer) ? sizeof(buffer) : (size_t)length;
        result = read_exact(payload, buffer, count);
        for (size_t pos = 0; result == OK && pos < count; ) {
            const ssize_t written = write(fd, buffer + pos, count - pos);
            if (written < 0 && errno == EINTR)
                continue;
            if (written <= 0)
                result = io_error();
            else
                pos += (size_t)written;
        }
        length -= count;
    }
    if (result == OK && fchmod(fd, mode) < 0)
        result = io_error();
    if (close(fd) < 0 && result == OK)
        result = io_error();
    return result;
}

static bool pax_records(struct extensions *ext, const unsigned char *data, size_t size, bool global)
{
    size_t pos = 0;
    while (pos < size) {
        size_t sep = pos;
        while (sep < size && data[sep] >= '0' && data[sep] <= '9')
            ++sep;
        uint64_t length;
        if (sep == size || data[sep] != ' ' ||
            !number((const char *)data + pos, sep - pos, 10, &length) ||
            length > size - pos || length <= sep - pos + 3)
            return false;

        const size_t end = pos + (size_t)length - 1;
        const unsigned char *key = data + sep + 1;
        const unsigned char *equals = memchr(key, '=', end - (sep + 1));
        if (!equals || data[end] != '\n')
            return false;
        const size_t key_len = (size_t)(equals - key);
        const unsigned char *value = equals + 1;
        const size_t value_len = (size_t)(data + end - value);
        if (key_len >= 11 && memcmp(key, "GNU.sparse.", 11) == 0)
            return false;
        if (key_len == 4 && memcmp(key, "path", 4) == 0) {
            if (global || !value_len || memchr(value, '\0', value_len) ||
                !text_field(ext->path, value, value_len))
                return false;
        } else if (key_len == 8 && memcmp(key, "linkpath", 8) == 0) {
            if (global || !value_len || memchr(value, '\0', value_len) ||
                !text_field(ext->target, value, value_len))
                return false;
        } else if (key_len == 4 && memcmp(key, "size", 4) == 0) {
            if (global || !number((const char *)value, value_len, 10, &ext->size))
                return false;
            ext->has_size = true;
        }
        pos = end + 1;
    }
    return true;
}

static int read_extension(struct payload *payload, struct extensions *ext, char type, uint64_t size)
{
    unsigned char buffer[BUFFER_SIZE];
    if (size > sizeof(buffer) || read_exact(payload, buffer, (size_t)size) != OK)
        return DAMAGED;
    if (type != 'g')
        ext->pending = true;
    if (type == 'x' || type == 'g')
        return pax_records(ext, buffer, (size_t)size, type == 'g') ? OK : DAMAGED;

    const size_t length = strnlen((const char *)buffer, (size_t)size);
    char *field = type == 'L' ? ext->path : ext->target;
    return length && text_field(field, buffer, length) ? OK : DAMAGED;
}

static int extract_entry(struct tar *tar, struct payload *payload, char *path,
                         const char *target, char type, uint64_t size, mode_t mode)
{
    if (!*path)
        return type == '5' && size == 0 ? OK : DAMAGED;
    char *leaf;
    const int dir = parent_dir(tar->root, path, true, &leaf);
    if (dir < 0)
        return path_error();

    int result = DAMAGED;
    switch (type) {
    case '0':
    case '\0':
        result = write_file(payload, dir, leaf, size, mode);
        break;
    case '5':
        if (size)
            break;
        if (mkdirat(dir, leaf, 0700) < 0 && errno != EEXIST) {
            result = path_error();
            break;
        }
        {
            const int validation = openat(dir, leaf, O_RDONLY | O_DIRECTORY | O_NOFOLLOW);
            if (validation < 0) {
                result = path_error();
                break;
            }
            close(validation);
        }
        result = remember(&tar->directories, path, NULL, type, mode) ? OK : NOT_WRITABLE;
        break;
    case '2':
        if (size || !*target || *target == '/')
            break;
        if (symlinkat(target, dir, leaf) < 0) {
            result = path_error();
            break;
        }
        result = remember(&tar->links, path, target, type, mode) ? OK : NOT_WRITABLE;
        break;
    case '1':
        {
            char normalized[PATH_MAX];
            if (size || !normalize_path(target, normalized) || !*normalized)
                break;
            result = remember(&tar->links, path, normalized, type, mode) ? OK : NOT_WRITABLE;
        }
        break;
    }
    close(dir);
    return result;
}

static int read_tar(struct tar *tar, struct payload *payload)
{
    unsigned char block[TAR_BLOCK];
    struct extensions ext = {0};

    for (;;) {
        if (read_exact(payload, block, sizeof(block)) != OK)
            return DAMAGED;
        if (all_zero(block, sizeof(block))) {
            if (ext.pending || read_exact(payload, block, sizeof(block)) != OK ||
                !all_zero(block, sizeof(block)))
                return DAMAGED;
            return OK;
        }

        uint64_t checksum, size, mode;
        if (!tar_number(block + 148, 8, &checksum) || !tar_number(block + 124, 12, &size) ||
            !tar_number(block + 100, 8, &mode))
            return DAMAGED;
        uint64_t expected = 0;
        for (size_t i = 0; i < sizeof(block); ++i)
            expected += i >= 148 && i < 156 ? (unsigned char)' ' : block[i];
        if (checksum != expected)
            return DAMAGED;

        const char type = (char)block[156];
        int result;
        if (type == 'x' || type == 'g' || type == 'L' || type == 'K') {
            result = read_extension(payload, &ext, type, size);
        } else {
            char name[PATH_MAX], path[PATH_MAX];
            if (!*ext.path) {
                if (memcmp(block + 257, "ustar\0", 6) == 0 && block[345]) {
                    snprintf(name, sizeof(name), "%.155s/%.100s", block + 345, block);
                } else {
                    snprintf(name, sizeof(name), "%.100s", block);
                }
            }
            if (!normalize_path(*ext.path ? ext.path : name, path))
                return DAMAGED;
            char target[PATH_MAX];
            if (!*ext.target)
                snprintf(target, sizeof(target), "%.100s", block + 157);
            if (ext.has_size)
                size = ext.size;
            result = extract_entry(tar, payload, path, *ext.target ? ext.target : target,
                                   type, size, (mode_t)(mode & 0777));
            memset(&ext, 0, sizeof(ext));
        }
        if (result != OK)
            return result;
        const size_t padding = (TAR_BLOCK - (size % TAR_BLOCK)) % TAR_BLOCK;
        if (read_exact(payload, block, padding) != OK)
            return DAMAGED;
    }
}

/* Validate the final link graph, including links through other relative links. */
static bool contained_symlink(int root, const char *name, const char *target)
{
    char unresolved[PATH_MAX], resolved[PATH_MAX] = {0};
    const char *leaf = strrchr(name, '/');
    const size_t prefix = leaf ? (size_t)(leaf + 1 - name) : 0;
    if (prefix + strlen(target) >= sizeof(unresolved))
        return false;
    memcpy(unresolved, name, prefix);
    strcpy(unresolved + prefix, target);

    unsigned expansions = 0;
    while (*unresolved) {
        const size_t length = strcspn(unresolved, "/");
        const size_t consumed = length + (unresolved[length] == '/');
        const size_t used = strlen(resolved);
        if (length == 2 && memcmp(unresolved, "..", 2) == 0) {
            if (!used)
                return false;
            char *slash = strrchr(resolved, '/');
            *(slash ? slash : resolved) = '\0';
        } else if (length && !(length == 1 && unresolved[0] == '.')) {
            const size_t start = used ? used + 1 : 0;
            if (start + length >= sizeof(resolved))
                return false;
            if (used)
                resolved[used] = '/';
            memcpy(resolved + start, unresolved, length);
            resolved[start + length] = '\0';

            char redirect[PATH_MAX];
            const ssize_t count = readlinkat(root, resolved, redirect, sizeof(redirect) - 1);
            if (count >= 0) {
                const size_t rest = strlen(unresolved + consumed);
                if (!count || redirect[0] == '/' || ++expansions > 40 ||
                    (size_t)count + 1 + rest >= sizeof(unresolved))
                    return false;
                memmove(unresolved + count + 1, unresolved + consumed, rest + 1);
                memcpy(unresolved, redirect, (size_t)count);
                unresolved[count] = '/';
                resolved[used] = '\0';
                continue;
            }
            if (errno != EINVAL && errno != ENOENT && errno != ENOTDIR)
                return false;
        }
        memmove(unresolved, unresolved + consumed, strlen(unresolved + consumed) + 1);
    }
    return true;
}

/* A missing target can be a forward reference to another hardlink. */
static int create_hardlink(int root, struct entry *entry)
{
    char *target, *leaf;
    const int origin = parent_dir(root, entry->target, false, &target);
    if (origin < 0)
        return errno == ENOENT ? -1 : path_error();

    struct stat status;
    int result;
    if (fstatat(origin, target, &status, AT_SYMLINK_NOFOLLOW) < 0) {
        result = errno == ENOENT ? -1 : path_error();
    } else if (!S_ISREG(status.st_mode)) {
        result = DAMAGED;
    } else {
        const int dir = parent_dir(root, entry->path, false, &leaf);
        if (dir < 0) {
            result = path_error();
        } else {
            result = linkat(origin, target, dir, leaf, 0) == 0 ? OK : path_error();
            close(dir);
        }
    }
    close(origin);
    return result;
}

static int finish_links(struct tar *tar)
{
    bool pending, progressed;
    do {
        pending = false;
        progressed = false;
        for (struct entry *entry = tar->links; entry; entry = entry->next) {
            if (entry->type != '1')
                continue;
            const int result = create_hardlink(tar->root, entry);
            if (result == -1) {
                pending = true;
            } else if (result != OK) {
                return result;
            } else {
                progressed = true;
                entry->type = '\0';
            }
        }
    } while (pending && progressed);

    if (pending)
        return DAMAGED;
    for (const struct entry *entry = tar->links; entry; entry = entry->next)
        if (entry->type == '2' && !contained_symlink(tar->root, entry->path, entry->target))
            return DAMAGED;
    return OK;
}

static int finish_modes(struct tar *tar)
{
    /* Apply child modes before a parent can remove its traversal permission. */
    while (tar->directories) {
        struct entry **longest = &tar->directories;
        for (struct entry **entry = longest; *entry; entry = &(*entry)->next)
            if (strlen((*entry)->path) > strlen((*longest)->path))
                longest = entry;
        struct entry *entry = *longest;
        if (fchmodat(tar->root, entry->path, entry->mode, 0) < 0)
            return io_error();
        *longest = entry->next;
        entry->next = NULL;
        free_entries(entry);
    }
    return OK;
}

static void remove_contents(int root)
{
    const int copy = dup(root);
    if (copy < 0)
        return;
    DIR *directory = fdopendir(copy);
    if (!directory) {
        close(copy);
        return;
    }
    struct dirent *entry;
    while ((entry = readdir(directory))) {
        if (!strcmp(entry->d_name, ".") || !strcmp(entry->d_name, ".."))
            continue;
        struct stat status;
        if (fstatat(root, entry->d_name, &status, AT_SYMLINK_NOFOLLOW) == 0 && S_ISDIR(status.st_mode)) {
            if (fchmodat(root, entry->d_name, 0700, 0) < 0)
                continue;
            const int child = openat(root, entry->d_name, O_RDONLY | O_DIRECTORY | O_NOFOLLOW);
            if (child >= 0) {
                remove_contents(child);
                close(child);
            }
            unlinkat(root, entry->d_name, AT_REMOVEDIR);
        } else {
            unlinkat(root, entry->d_name, 0);
        }
    }
    closedir(directory);
}

static uint64_t free_bytes(int directory)
{
    struct statvfs stat;
    return fstatvfs(directory, &stat) == 0 && stat.f_frsize &&
        stat.f_bavail <= UINT64_MAX / stat.f_frsize
        ? (uint64_t)stat.f_bavail * stat.f_frsize : UINT64_MAX;
}

static bool write_marker(int root, const char *digest)
{
    const int fd = openat(root, ".payload.sha256", O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW, 0600);
    if (fd < 0)
        return false;
    char line[2 * SHA256_BLOCK_SIZE + 2];
    snprintf(line, sizeof(line), "%s\n", digest);
    const bool wrote = write(fd, line, sizeof(line) - 1) == (ssize_t)sizeof(line) - 1;
    return close(fd) == 0 && wrote;
}

static bool check_trailer(FILE *file, uint64_t file_size, const struct options *options)
{
    const uint64_t end = options->offset + options->length;
    char trailer[TRAILER_SIZE + 1], fields[256];
    if (file_size - end != TRAILER_SIZE || fseeko(file, (off_t)end, SEEK_SET) != 0 ||
        fread(trailer, 1, TRAILER_SIZE, file) != TRAILER_SIZE)
        return false;
    trailer[TRAILER_SIZE] = '\0';
    snprintf(fields, sizeof(fields),
             "\npayload_offset=%" PRIu64 "\npayload_length=%" PRIu64
             "\npayload_sha256=%s\nexpanded_bytes=%" PRIu64 "\n",
             options->offset, options->length, options->digest, options->expanded);
    return strncmp(trailer, "HICT_RUNFILE_V1\n", 16) == 0 && strstr(trailer, fields);
}

static int unpack(const struct options *options, int parent, const char *leaf, const char *partial)
{
    struct payload payload = {0};
    struct tar tar = {.root = -1};
    int result = DAMAGED;

    payload.file = fopen(options->self, "rb");
    struct stat source;
    if (!payload.file)
        goto done;
    if (fstat(fileno(payload.file), &source) < 0 || !S_ISREG(source.st_mode) ||
        options->offset > (uint64_t)source.st_size ||
        options->length > (uint64_t)source.st_size - options->offset ||
        (options->runfile && !check_trailer(payload.file, (uint64_t)source.st_size, options)) ||
        fseeko(payload.file, (off_t)options->offset, SEEK_SET) != 0)
        goto done;
    payload.remaining = options->length;
    payload.expanded_limit = options->expanded ? options->expanded : UINT64_MAX;
    payload.xz.in = payload.input;
    sha256_init(&payload.sha);
    xz_crc32_init();
    xz_crc64_init();
    payload.decoder = xz_dec_init(XZ_DYNALLOC, MAX_DICTIONARY);
    if (!payload.decoder) {
        result = NOT_WRITABLE;
        goto done;
    }

    if (options->expanded > free_bytes(parent)) {
        result = NO_SPACE;
        goto done;
    }
    if (mkdirat(parent, partial, 0700) < 0) {
        result = io_error();
        goto done;
    }
    tar.root = openat(parent, partial, O_DIRECTORY | O_RDONLY | O_NOFOLLOW);
    if (tar.root < 0) {
        result = io_error();
        unlinkat(parent, partial, AT_REMOVEDIR);
        goto done;
    }

    result = read_tar(&tar, &payload);
    while (result == OK && !payload.finished) {
        unsigned char block[TAR_BLOCK];
        size_t count = 0;
        result = pull(&payload, block, sizeof(block), &count);
        if (result == OK && !all_zero(block, count))
            result = DAMAGED;
    }
    if (result == OK) {
        unsigned char digest[SHA256_BLOCK_SIZE];
        sha256_final(&payload.sha, digest);
        if (!hex_digest(options->digest, digest) ||
            (options->runfile && payload.produced != options->expanded))
            result = DAMAGED;
    }
    if (result == OK)
        result = finish_links(&tar);
    if (result == OK)
        result = finish_modes(&tar);
    if (result == OK && options->cache_marker && !write_marker(tar.root, options->digest))
        result = io_error();
    if (result == OK && renameat(parent, partial, parent, leaf) < 0)
        result = io_error();

done:
    if (tar.root >= 0) {
        if (result != OK) {
            remove_contents(tar.root);
            unlinkat(parent, partial, AT_REMOVEDIR);
        }
        close(tar.root);
    }
    free_entries(tar.links);
    free_entries(tar.directories);
    if (payload.decoder)
        xz_dec_end(payload.decoder);
    if (payload.file)
        fclose(payload.file);
    return result;
}

static int extract(const struct options *options)
{
    char path[PATH_MAX], partial[PATH_MAX];
    const size_t length = strlen(options->directory);
    if (!length || length >= sizeof(path))
        return USAGE;
    strcpy(path, options->directory);
    for (size_t end = length; end > 1 && path[end - 1] == '/'; --end)
        path[end - 1] = '\0';
    char *leaf = strrchr(path, '/');
    const char *directory = ".";
    if (leaf) {
        *leaf++ = '\0';
        directory = *path ? path : "/";
    } else {
        leaf = path;
    }
    const int partial_length = options->cache_marker
        ? snprintf(partial, sizeof(partial), "%s.partial.%ld", leaf, (long)getpid())
        : snprintf(partial, sizeof(partial), "%s.partial", leaf);
    if (!*leaf || !strcmp(leaf, ".") || !strcmp(leaf, "..") ||
        partial_length < 0 || partial_length >= (int)sizeof(partial))
        return USAGE;
    const int parent = open(directory, O_RDONLY | O_DIRECTORY);
    if (parent < 0)
        return io_error();
    const int result = unpack(options, parent, leaf, partial);
    if (result == NO_SPACE) {
        const uint64_t needed = options->expanded ? options->expanded : options->length;
        fprintf(stderr, "Not enough space to extract HiCT (needs %" PRIu64
                " bytes, %" PRIu64 " bytes free).\n", needed, free_bytes(parent));
    }
    close(parent);
    return result;
}

static int self_test(void)
{
    SHA256_CTX state;
    unsigned char digest[SHA256_BLOCK_SIZE];
    sha256_init(&state);
    sha256_update(&state, (const unsigned char *)"abc", 3);
    sha256_final(&state, digest);
    if (!hex_digest("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad", digest))
        return DAMAGED;
    xz_crc32_init();
    xz_crc64_init();
    const unsigned char sample[] = "123456789";
    return xz_crc32(sample, sizeof(sample) - 1, 0) == UINT32_C(0xcbf43926) &&
        xz_crc64(sample, sizeof(sample) - 1, 0) == UINT64_C(0x995dc9bbdf1939fa) ? OK : DAMAGED;
}

static int source_directory(const char *source)
{
    char path[PATH_MAX];
    if (!realpath(source, path))
        return NOT_WRITABLE;
    char *slash = strrchr(path, '/');
    if (!slash)
        return NOT_WRITABLE;
    slash[slash == path] = '\0';
    puts(path);
    return OK;
}

static bool parse_options(int argc, char **argv, struct options *options)
{
    bool has_offset = false;
    for (int i = 1; i < argc; ++i) {
        const char *flag = argv[i];
        if (!strcmp(flag, "--cache-marker")) {
            options->cache_marker = true;
            continue;
        }
        if (!strcmp(flag, "--runfile")) {
            options->runfile = true;
            continue;
        }
        if (++i == argc)
            return false;
        const char *value = argv[i];
        if (!strcmp(flag, "--self") || !strcmp(flag, "--self-test-fixture")) {
            options->self = value;
            if (!strcmp(flag, "--self-test-fixture"))
                has_offset = true;
        } else if (!strcmp(flag, "--to")) {
            options->directory = value;
        } else if (!strcmp(flag, "--sha256")) {
            options->digest = value;
        } else if (!strcmp(flag, "--offset")) {
            has_offset = number(value, strlen(value), 10, &options->offset);
        } else if (!strcmp(flag, "--length")) {
            if (!number(value, strlen(value), 10, &options->length))
                return false;
        } else if (!strcmp(flag, "--expanded")) {
            if (!number(value, strlen(value), 10, &options->expanded))
                return false;
        } else {
            return false;
        }
    }
    return options->self && options->directory && options->digest && options->length &&
        has_offset && strlen(options->digest) == 2 * SHA256_BLOCK_SIZE &&
        strspn(options->digest, "0123456789abcdef") == 2 * SHA256_BLOCK_SIZE;
}

int main(int argc, char **argv)
{
    if (argc > 1 && !strcmp(argv[1], "--verify"))
        return hict_verify_release(argc, argv);
    if (argc == 2 && !strcmp(argv[1], "--self-test"))
        return self_test();
    if (argc == 3 && !strcmp(argv[1], "--source-dir"))
        return source_directory(argv[2]);

    struct options options = {0};
    const int result = parse_options(argc, argv, &options) ? extract(&options) : USAGE;
    if (result == DAMAGED)
        fputs("The download is damaged (checksum mismatch). Download HiCT again.\n", stderr);
    else if (result == NOT_WRITABLE)
        fprintf(stderr, "Cannot extract HiCT to %s. Check that the directory is writable and empty.\n",
                options.directory);
    else if (result == USAGE)
        fputs("Usage: hict-unpack --self FILE --offset N --length N --sha256 HEX --to DIR\n", stderr);
    return result;
}
