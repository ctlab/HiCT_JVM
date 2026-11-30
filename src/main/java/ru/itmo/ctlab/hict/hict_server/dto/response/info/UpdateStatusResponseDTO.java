package ru.itmo.ctlab.hict.hict_server.dto.response.info;

import io.vertx.core.json.JsonObject;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Set;
import java.util.regex.Pattern;

public record UpdateStatusResponseDTO(String current, String available, String channel, String checkedAt) {
  private static final int MAX_BYTES = 16_384;
  private static final Pattern VERSION = Pattern.compile("[0-9]+\\.[0-9]+\\.[0-9]+(?:[-.+][A-Za-z0-9._+-]+)?");

  public static UpdateStatusResponseDTO fromLauncher(Path file, String current) {
    var empty = new UpdateStatusResponseDTO(current, null, null, null);
    try {
      if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS) || Files.size(file) > MAX_BYTES) return empty;
      byte[] bytes;
      try (var input = Files.newInputStream(file, LinkOption.NOFOLLOW_LINKS)) {
        bytes = input.readNBytes(MAX_BYTES + 1);
      }
      if (bytes.length > MAX_BYTES) return empty;
      var status = new JsonObject(new String(bytes, java.nio.charset.StandardCharsets.UTF_8));
      if (!current.equals(status.getString("current"))) return empty;
      String channel = status.getString("channel", "");
      if (!Set.of("stable", "development").contains(channel)) return empty;
      String checked = Instant.parse(status.getString("checkedAt")).toString();
      String available = status.getString("available");
      if (!"AVAILABLE".equals(status.getString("result")) || available == null || available.length() > 120
        || !VERSION.matcher(available).matches() || available.equals(current)
        || available.equals(status.getString("dismissedVersion")) && status.getValue("remindAfter") == null) {
        available = null;
      }
      return new UpdateStatusResponseDTO(current, available, channel, checked);
    } catch (IOException | RuntimeException unavailable) {
      return empty;
    }
  }

  public JsonObject toJson() {
    return new JsonObject().put("current", current).put("available", available).put("channel", channel)
      .put("checkedAt", checkedAt);
  }
}
