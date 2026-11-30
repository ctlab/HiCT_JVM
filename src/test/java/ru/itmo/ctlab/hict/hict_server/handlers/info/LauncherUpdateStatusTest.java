package ru.itmo.ctlab.hict.hict_server.handlers.info;

import io.vertx.core.json.JsonObject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import ru.itmo.ctlab.hict.hict_server.dto.response.info.UpdateStatusResponseDTO;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class LauncherUpdateStatusTest {
  @TempDir Path scratch;

  @Test
  void readsLiveLauncherStatusWithoutExposingInternalFields() throws Exception {
    Path state = scratch.resolve("update-state.json");
    var checked = new JsonObject().put("current", "3.1.0").put("available", "3.2.0")
      .put("channel", "stable").put("checkedAt", "2026-11-30T09:00:00Z").put("result", "AVAILABLE")
      .put("detail", "Local-only diagnostics");
    Files.writeString(state, checked.encode());
    var reply = UpdateStatusResponseDTO.fromLauncher(state, "3.1.0");
    assertEquals("3.2.0", reply.available());
    assertEquals("stable", reply.channel());
    assertEquals("2026-11-30T09:00:00Z", reply.checkedAt());
    assertEquals(Set.of("current", "available", "channel", "checkedAt"), reply.toJson().fieldNames());

    Files.writeString(state, checked.put("dismissedVersion", "3.2.0").encode());
    assertNull(UpdateStatusResponseDTO.fromLauncher(state, "3.1.0").available());
    checked.remove("dismissedVersion");
    Files.writeString(state, checked.put("result", "UNSIGNED_RELEASE").encode());
    assertNull(UpdateStatusResponseDTO.fromLauncher(state, "3.1.0").available());
    assertNull(UpdateStatusResponseDTO.fromLauncher(state, "3.2.0").available());
  }

  @Test
  void missingMalformedAndOversizedFilesProduceAnEmptyStatus() throws Exception {
    Path state = scratch.resolve("update-state.json");
    var empty = new UpdateStatusResponseDTO("3.1.0", null, null, null);
    assertEquals(empty, UpdateStatusResponseDTO.fromLauncher(state, "3.1.0"));
    Files.writeString(state, "<html>unexpected data</html>");
    assertEquals(empty, UpdateStatusResponseDTO.fromLauncher(state, "3.1.0"));
    Files.writeString(state, " ".repeat(20_000));
    assertEquals(empty, UpdateStatusResponseDTO.fromLauncher(state, "3.1.0"));
  }
}
