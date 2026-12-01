package ru.itmo.ctlab.hict.hict_server.launcher.update;

import io.vertx.core.json.JsonObject;
import ru.itmo.ctlab.hict.hict_server.launcher.install.InstallPaths;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Instant;
import java.util.Locale;

/** The last check and notice preferences, stored outside the maps folder. */
public final class LauncherUpdateState {
  private final Path file;

  public LauncherUpdateState(InstallPaths paths) {
    file = paths.config().resolve("update-state.json");
  }

  public Path file() { return file; }

  JsonObject read() throws IOException {
    if (!Files.exists(file, LinkOption.NOFOLLOW_LINKS)) return new JsonObject();
    if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS) || Files.size(file) > 16_384) {
      throw new IOException("Invalid saved HiCT update status.");
    }
    try {
      return new JsonObject(Files.readString(file));
    } catch (RuntimeException invalid) {
      throw new IOException("Invalid saved HiCT update status.", invalid);
    }
  }

  synchronized void checked(String current, UpdateClient.Channel channel, UpdateClient.Check result, Instant time)
    throws IOException {
    JsonObject state;
    try {
      state = read();
    } catch (IOException invalid) {
      state = new JsonObject();
    }
    String detail = result.detail();
    state.put("current", current).put("channel", wireChannel(channel)).put("checkedAt", time.toString())
      .put("result", result.state().name()).put("version", result.version()).put("message", result.message())
      .put("detail", detail.length() <= 4096 ? detail : detail.substring(0, 4096));
    state.put("available", result.state() == UpdateClient.State.AVAILABLE ? result.version() : null);
    write(state);
  }

  synchronized void dismiss(String version, Instant remindAfter) throws IOException {
    JsonObject state = read();
    state.put("dismissedVersion", version).put("remindAfter", remindAfter == null ? null : remindAfter.toString());
    write(state);
  }

  static String wireChannel(UpdateClient.Channel channel) {
    return channel.name().toLowerCase(Locale.ROOT);
  }

  private void write(JsonObject state) throws IOException {
    Files.createDirectories(file.getParent());
    Path temporary = Files.createTempFile(file.getParent(), ".hict-update-", ".tmp");
    try {
      Files.writeString(temporary, state.encode() + "\n");
      Files.move(temporary, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    } finally {
      Files.deleteIfExists(temporary);
    }
  }
}
