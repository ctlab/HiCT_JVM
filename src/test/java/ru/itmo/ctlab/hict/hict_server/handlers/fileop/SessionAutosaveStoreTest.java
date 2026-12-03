package ru.itmo.ctlab.hict.hict_server.handlers.fileop;

import io.vertx.core.json.JsonObject;
import io.vertx.ext.web.handler.HttpException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import ru.itmo.ctlab.hict.fixtures.ReinforcementHdf5Fixture;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.ChunkedFile;
import ru.itmo.ctlab.hict.hict_server.dto.response.fileop.SessionSnapshotDTO;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;

import static org.junit.jupiter.api.Assertions.*;

final class SessionAutosaveStoreTest {
  private static final Instant NOW = Instant.parse("2026-12-04T01:43:00Z");

  @TempDir Path directory;

  @Test void keepsThreePerMapAndPrunesOnlySavesOlderThanAcknowledgedTime() throws Exception {
    var store = store(100_000);
    for (int i = 5; i >= 1; i--) store.write("maps/a", session(NOW.minusSeconds(i), "a"), null, i, true, 1, 3);
    var other = store.write("maps/b", session(NOW, "b"), null, 4, false, 2, 1);
    assertEquals(4, store.list().size());
    store.delete("maps/a", null, false, NOW.minusSeconds(2));
    assertEquals(2, store.list().size());
    assertEquals(other.file(), store.list().getFirst().file());
    assertEquals("a", store.read(store.list().getLast().file()).getString("test"));
    assertThrows(HttpException.class, () -> store.read("../private.hict-session.json"));
  }

  @Test void retentionAndTotalCapRemoveOldCopiesBeforeNewerOnes() throws Exception {
    var store = store(220);
    store.write("expired", session(NOW.minus(Duration.ofDays(15)), "expired"), null, 1, false, 0, 1);
    for (int i = 3; i >= 1; i--)
      store.write("map" + i, session(NOW.minusSeconds(i), "x".repeat(85)), null, i, false, 0, 1);
    assertEquals(1, store.list().size());
    assertEquals("map1", store.list().getFirst().map());
  }

  @Test void interruptedTemporaryDatastoreLeavesThePreviousDocumentReadable() throws Exception {
    var store = store(100_000);
    var saved = session(NOW.minusSeconds(1), "previous");
    var entry = store.write("map", saved, null, 2, false, 0, 1);
    Files.writeString(directory.resolve(".hict-autosave-interrupted.tmp"), "{");
    Files.writeString(directory.resolve(".map.20261204-014300.hict-session.json.meta"), "{}");
    store.removeInterruptedWrites();
    assertEquals(saved, store.read(entry.file()));
    assertEquals(1, store.list().size());
    try (var paths = Files.list(directory)) { assertEquals(2, paths.count()); }
  }

  @Test void immutableRootsStillSerializeTheManualSourceAfterANameEdit() throws Exception {
    var map = ReinforcementHdf5Fixture.create(directory, "map.hict.hdf5", java.util.List.of(4L, 8L));
    try (var file = new ChunkedFile(new ChunkedFile.ChunkedFileOptions(map, 1, 2))) {
      var manual = SessionSnapshotDTO.source(file, map.getFileName().toString(), "");
      var root = file.snapshotAssembly();
      var id = file.getAssemblyInfo().contigs().getFirst().descriptor().getContigId();
      file.setContigNameOverride(id, "renamed");
      assertNotEquals(manual, SessionSnapshotDTO.source(file, map.getFileName().toString(), ""));
      assertEquals(manual, SessionSnapshotDTO.source(root, map.getFileName().toString(), "", null));
    }
  }

  private SessionAutosaveStore store(long bytes) {
    return new SessionAutosaveStore(directory, Clock.fixed(NOW, ZoneOffset.UTC), 3, bytes);
  }

  private static JsonObject session(Instant time, String value) {
    return new JsonObject().put("format", "hict-session").put("savedAt", time.toString()).put("test", value);
  }
}
