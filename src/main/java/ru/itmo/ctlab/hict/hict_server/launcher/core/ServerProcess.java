package ru.itmo.ctlab.hict.hict_server.launcher.core;

import io.vertx.core.json.JsonObject;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

public final class ServerProcess {
  private ServerProcess() {}

  public record SessionStatus(String filename, boolean pendingEdits, long heapUsedBytes, int pendingEditCount,
                              String session, long revision, JsonObject clientState) {
    public static final SessionStatus EMPTY = new SessionStatus(null, false, 0);

    public SessionStatus(String filename, boolean pendingEdits, long heapUsedBytes) {
      this(filename, pendingEdits, heapUsedBytes, pendingEdits ? 1 : 0, null, 0, null);
    }
  }

  public static SessionStatus sessionStatus(HttpClient client, String address) {
    try {
      var request = HttpRequest.newBuilder(URI.create(address)).timeout(Duration.ofMillis(750)).GET().build();
      var response = client.send(request, HttpResponse.BodyHandlers.ofString());
      if (response.statusCode() == 200) {
        var session = new JsonObject(response.body());
        boolean pending = session.getBoolean("pendingEdits", false);
        return new SessionStatus(session.getString("filename"), pending, session.getLong("heapUsedBytes", 0L),
          session.getInteger("pendingEditCount", pending ? 1 : 0), session.getString("session"),
          session.getLong("revision", 0L), session.getJsonObject("clientState"));
      }
    } catch (IOException | IllegalArgumentException | io.vertx.core.json.DecodeException ignored) {
      // Startup and shutdown can interrupt a status poll.
    } catch (InterruptedException cancelled) {
      Thread.currentThread().interrupt();
    }
    return SessionStatus.EMPTY;
  }

  public static java.time.Instant lastAutosave(HttpClient client, String address) {
    try {
      var request = HttpRequest.newBuilder(URI.create(address)).timeout(Duration.ofMillis(750)).GET().build();
      var response = client.send(request, HttpResponse.BodyHandlers.ofString());
      if (response.statusCode() == 200) {
        var time = new JsonObject(response.body()).getString("lastAutosaveAt");
        if (time != null) return java.time.Instant.parse(time);
      }
    } catch (IOException | IllegalArgumentException | java.time.DateTimeException | io.vertx.core.json.DecodeException ignored) {
      // A crashed or inaccessible server has no newer status to report.
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
    }
    return null;
  }

  public static ProcessBuilder builder(List<String> command, Path directory) {
    return new ProcessBuilder(command).directory(directory.toFile()).redirectErrorStream(true);
  }

  public static void readOutput(Process process, Consumer<String> log) throws IOException {
    try (var reader = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
      for (String line; (line = reader.readLine()) != null;) {
        log.accept(line);
      }
    }
  }

  public static void stop(Process process, HttpClient client, URI uri, String token, Consumer<String> log) {
    final var serverChildren = process.descendants().toList();
    try {
      if (requestGracefulShutdown(client, uri, token, log) && process.waitFor(10, TimeUnit.SECONDS)) {
        log.accept("HiCT finished cleaning up and stopped.");
        return;
      }
      process.destroy();
      if (!process.waitFor(5, TimeUnit.SECONDS)) {
        log.accept("HiCT did not stop within the shutdown deadline. Terminating the process.");
        process.destroyForcibly();
        process.waitFor(5, TimeUnit.SECONDS);
      }
    } catch (final InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      log.accept("Interrupted while stopping HiCT.");
    } finally {
      for (var child : serverChildren.reversed()) child.destroyForcibly();
    }
  }

  public static void stopForUpdate(Process process, HttpClient client, URI uri, String token, Consumer<String> log)
    throws IOException, InterruptedException {
    if (!process.isAlive()) return;
    if (!requestGracefulShutdown(client, uri, token, log) || !process.waitFor(30, TimeUnit.SECONDS)) {
      throw new IOException("HiCT did not finish shutting down. Try again after stopping the server.");
    }
    log.accept("HiCT finished cleaning up and stopped.");
  }

  private static boolean requestGracefulShutdown(HttpClient client, URI uri, String token, Consumer<String> log) throws InterruptedException {
    if (uri == null || token == null) return false;
    final var request = HttpRequest.newBuilder(uri)
      .timeout(Duration.ofSeconds(2))
      .header("X-HiCT-Shutdown-Token", token)
      .POST(HttpRequest.BodyPublishers.noBody()).build();
    try {
      return client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode() == 202;
    } catch (IOException unavailable) {
      log.accept("The server did not answer the graceful shutdown request.");
      return false;
    }
  }
}
