package ru.itmo.ctlab.hict.hict_server.handlers.fileop;

import io.vertx.core.json.JsonObject;
import io.vertx.ext.web.handler.HttpException;
import ru.itmo.ctlab.hict.hict_server.dto.response.fileop.SessionAutosaveDTO.Entry;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;

final class SessionAutosaveStore {
  static final int RETENTION_DAYS = 14;
  static final long CAP_BYTES = 200_000_000L;
  static final int MAX_DOCUMENT_BYTES = 32 * 1024 * 1024;
  private static final String SUFFIX = ".hict-session.json";
  private static final DateTimeFormatter TIMESTAMP = DateTimeFormatter.ofPattern("uuuuMMdd-HHmmss")
    .withZone(ZoneOffset.UTC);

  private final Path directory;
  private final Clock clock;
  private final int keep;
  private final long maxBytes;

  SessionAutosaveStore(Path directory, Clock clock, int keep, long maxBytes) {
    this.directory = directory;
    this.clock = clock;
    this.keep = keep;
    this.maxBytes = maxBytes;
  }

  Path directory() { return directory; }

  private static Path metadata(Path document) {
    return document.resolveSibling("." + document.getFileName() + ".meta");
  }

  private Path document(String name) {
    if (name == null || !name.endsWith(SUFFIX) || name.length() > 250 ||
        name.contains("/") || name.contains("\\") || name.contains(":") || name.startsWith("."))
      throw new HttpException(400, "Choose an autosave by file name");
    return directory.resolve(name);
  }

  List<Entry> list() throws IOException {
    if (!Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS)) return List.of();
    var entries = new ArrayList<Entry>();
    try (var paths = Files.newDirectoryStream(directory, "*" + SUFFIX)) {
      for (var path : paths) {
        if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)) continue;
        var meta = metadata(path);
        if (!Files.isRegularFile(meta, LinkOption.NOFOLLOW_LINKS) || Files.size(meta) > 8192) continue;
        try {
          var row = new JsonObject(Files.readString(meta));
          var time = Instant.parse(row.getString("savedAt"));
          var lastSaved = row.getString("lastSavedAt");
          if (lastSaved != null && !time.isAfter(Instant.parse(lastSaved))) continue;
          var map = row.getString("map");
          if (map == null || map.isBlank()) continue;
          entries.add(new Entry(path.getFileName().toString(), map, time.toString(), lastSaved,
            row.getInteger("edits", 0), row.getBoolean("fasta", false), row.getInteger("tracks", 0),
            row.getInteger("layers", 0), Files.size(path)));
        } catch (IllegalArgumentException | java.time.DateTimeException | io.vertx.core.json.DecodeException malformed) {
          // Ignore incomplete or user-supplied metadata.
        }
      }
    }
    entries.sort(Comparator.comparing((Entry value) -> Instant.parse(value.savedAt())).reversed()
      .thenComparing(Entry::file));
    return List.copyOf(entries);
  }

  Entry find(String file) throws IOException {
    document(file);
    return list().stream().filter(row -> row.file().equals(file)).findFirst()
      .orElseThrow(() -> new HttpException(404, "This autosave is no longer available"));
  }

  JsonObject read(String file) throws IOException {
    var entry = find(file);
    if (entry.sizeBytes() > MAX_DOCUMENT_BYTES) throw new HttpException(400, "This session exceeds the 32 MiB limit.");
    return new JsonObject(Files.readString(document(file)));
  }

  Entry write(String map, JsonObject session, String lastSavedAt, int edits, boolean fasta, int tracks, int layers)
      throws IOException {
    var bytes = session.toBuffer().getBytes();
    if (bytes.length > MAX_DOCUMENT_BYTES) throw new IOException("This session exceeds the 32 MiB limit.");
    Files.createDirectories(directory);
    if (!Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS))
      throw new IOException("The autosave folder is not a local directory.");
    var safeMap = map.replace('\\', '/');
    safeMap = safeMap.substring(safeMap.lastIndexOf('/') + 1).replaceAll("[^\\p{L}\\p{N}._-]", "_")
      .replaceFirst("^\\.+", "");
    if (safeMap.isBlank()) safeMap = "map";
    if (safeMap.length() > 140) safeMap = safeMap.substring(0, 140);
    var savedAt = Instant.parse(session.getString("savedAt"));
    var file = document(safeMap + "." + TIMESTAMP.format(savedAt) + SUFFIX);
    // Use a free timestamped name even if two different directories contain identically named maps.
    for (var time = savedAt; Files.exists(file, LinkOption.NOFOLLOW_LINKS); ) {
      time = time.plusSeconds(1);
      file = document(safeMap + "." + TIMESTAMP.format(time) + SUFFIX);
    }
    var row = new Entry(file.getFileName().toString(), map, savedAt.toString(), lastSavedAt, edits, fasta,
      tracks, layers, bytes.length);
    // An interrupted metadata write always leaves the previous published document intact.
    var meta = metadata(file);
    writeAtomically(meta, JsonObject.mapFrom(row).toBuffer().getBytes());
    try {
      writeAtomically(file, bytes);
    } catch (IOException failure) {
      Files.deleteIfExists(meta);
      throw failure;
    }
    prune();
    return row;
  }

  void delete(String map, String file, boolean all, Instant atOrBefore) throws IOException {
    if (file != null) document(file);
    for (var row : list()) {
      if ((all || row.file().equals(file) || row.map().equals(map))
          && (atOrBefore == null || !Instant.parse(row.savedAt()).isAfter(atOrBefore))) remove(row);
    }
  }

  void prune() throws IOException {
    var oldest = clock.instant().minus(Duration.ofDays(RETENTION_DAYS));
    var retained = new HashMap<String, Integer>();
    long total = 0;
    var eligible = new ArrayList<Entry>();
    for (var row : list()) {
      if (Instant.parse(row.savedAt()).isBefore(oldest) || retained.getOrDefault(row.map(), 0) >= keep) {
        remove(row);
      } else {
        retained.merge(row.map(), 1, Integer::sum);
        eligible.add(row);
        total += row.sizeBytes();
      }
    }
    while (total > maxBytes) {
      var row = eligible.removeLast();
      remove(row);
      total -= row.sizeBytes();
    }
  }

  void removeInterruptedWrites() throws IOException {
    if (!Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS)) return;
    try (var paths = Files.newDirectoryStream(directory, ".hict-autosave-*.tmp")) {
      for (var path : paths) Files.deleteIfExists(path);
    }
    try (var paths = Files.newDirectoryStream(directory, ".*" + SUFFIX + ".meta")) {
      for (var meta : paths) {
        var name = meta.getFileName().toString();
        var file = document(name.substring(1, name.length() - ".meta".length()));
        if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) Files.deleteIfExists(meta);
      }
    }
  }

  private void remove(Entry row) throws IOException {
    var file = document(row.file());
    Files.deleteIfExists(file);
    Files.deleteIfExists(metadata(file));
  }

  private void writeAtomically(Path destination, byte[] content) throws IOException {
    var pending = Files.createTempFile(directory, ".hict-autosave-", ".tmp");
    try {
      Files.write(pending, content);
      try (var channel = java.nio.channels.FileChannel.open(pending, java.nio.file.StandardOpenOption.WRITE)) {
        channel.force(true);
      }
      Files.move(pending, destination, StandardCopyOption.ATOMIC_MOVE);
    } finally {
      Files.deleteIfExists(pending);
    }
  }
}
