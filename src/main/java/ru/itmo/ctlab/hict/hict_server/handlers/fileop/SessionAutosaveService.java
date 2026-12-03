package ru.itmo.ctlab.hict.hict_server.handlers.fileop;

import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import io.vertx.core.shareddata.LocalMap;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.RoutingContext;
import io.vertx.ext.web.handler.HttpException;
import lombok.extern.slf4j.Slf4j;
import ru.itmo.ctlab.hict.hict_server.concurrent.RequestTaskScheduler;
import ru.itmo.ctlab.hict.hict_server.dto.RequestJson;
import ru.itmo.ctlab.hict.hict_server.dto.response.fileop.SessionAutosaveDTO;
import ru.itmo.ctlab.hict.hict_server.dto.response.fileop.SessionAutosaveDTO.Entry;
import ru.itmo.ctlab.hict.hict_server.history.AssemblyHistoryHandlersHolder;
import ru.itmo.ctlab.hict.hict_server.launcher.core.LauncherSettingsStore;

import java.awt.Desktop;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Instant;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

@Slf4j
public final class SessionAutosaveService implements AutoCloseable {
  public static final String DIRECTORY_NAME = "autosave";
  private final Vertx vertx;
  private final LocalMap<String, Object> shared;
  private final RequestTaskScheduler scheduler;
  private final AssemblyHistoryHandlersHolder history;
  private final int intervalSeconds;
  private final Clock clock = Clock.systemUTC();
  private final ScheduledThreadPoolExecutor worker;
  private final AtomicBoolean capturePending = new AtomicBoolean();

  // Only the worker touches disk or changes these maps.
  private final Map<String, String> lastContent = new HashMap<>();
  private final Map<String, Instant> savedTimes = new HashMap<>();
  private SessionAutosaveStore store;
  private volatile List<Entry> entries = List.of();
  private volatile String warning;
  private volatile long warningId;

  private record Capture(SessionCapture snapshot, AssemblyHistoryHandlersHolder.AutosaveClient client,
                         Instant takenAt) {}

  public SessionAutosaveService(Vertx vertx, RequestTaskScheduler scheduler,
      AssemblyHistoryHandlersHolder history, Path dataDirectory, int minutes, int keep) {
    this.vertx = vertx;
    this.shared = vertx.sharedData().getLocalMap("hict_server");
    this.scheduler = scheduler;
    this.history = history;
    intervalSeconds = Math.clamp(minutes, 0, 10_080) * 60;
    worker = new ScheduledThreadPoolExecutor(1, task -> {
      var thread = new Thread(task, "hict-session-autosave");
      thread.setPriority(Thread.MIN_PRIORITY);
      thread.setDaemon(true);
      return thread;
    });
    worker.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
    worker.execute(() -> {
      var folder = dataDirectory.resolve(DIRECTORY_NAME);
      if (!Files.isWritable(dataDirectory) || Files.exists(folder, LinkOption.NOFOLLOW_LINKS)
          && (!Files.isDirectory(folder, LinkOption.NOFOLLOW_LINKS) || !Files.isWritable(folder))) {
        var dataId = digest(dataDirectory.toString().getBytes(StandardCharsets.UTF_8)).substring(0, 16);
        folder = LauncherSettingsStore.userConfigDirectory().resolve("HiCT").resolve(DIRECTORY_NAME).resolve(dataId);
      }
      store = new SessionAutosaveStore(folder, clock, Math.clamp(keep, 1, 99), SessionAutosaveStore.CAP_BYTES);
      try {
        store.removeInterruptedWrites();
        refresh();
      } catch (Exception failure) {
        warn(failure);
      }
    });
    if (intervalSeconds > 0) {
      worker.scheduleWithFixedDelay(this::tick, intervalSeconds, intervalSeconds, TimeUnit.SECONDS);
    }
  }

  private void tick() {
    if (!capturePending.compareAndSet(false, true)) return;
    scheduler.captureIdleAssembly(() -> {
      var deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(20);
      var snapshot = FileOpHandlersHolder.captureSession(shared, deadline);
      return snapshot == null ? null : new Capture(snapshot, history.autosaveClient(), clock.instant());
    }).whenComplete((capture, failure) -> {
      if (worker.isShutdown()) return;
      worker.execute(() -> {
        try {
          if (failure != null) warn(failure);
          else if (capture != null) saveChanged(capture);
          else log.debug("Autosave skipped: no open map or assembly capture unavailable");
        } catch (Exception cannotSave) {
          warn(cannotSave);
        } finally {
          capturePending.set(false);
        }
      });
    });
  }

  private void saveChanged(Capture capture) throws IOException {
    var map = capture.snapshot().primary().filename();
    var lastSave = savedTimes.get(map);
    if (lastSave != null && !capture.takenAt().isAfter(lastSave)) return;
    // Set the timestamp only after comparison so inactive sessions don't write repeatedly.
    var portable = portable(capture);
    var signature = digest(portable.toBuffer().getBytes());
    if (signature.equals(lastContent.get(map))) return;
    var snapshot = capture.snapshot();
    var timestamp = capture.takenAt().toString();
    var row = store.write(map, portable.put("savedAt", timestamp), lastSave == null ? null : lastSave.toString(),
      capture.client().edits(), !snapshot.primary().fastaFilename().isBlank()
        || snapshot.secondary() != null && !snapshot.secondary().fastaFilename().isBlank(),
      snapshot.tracks().size(), snapshot.layers().size());
    lastContent.put(map, signature);
    refresh();
    warning = null;
    log.debug("Autosaved {} at {} ({} bytes)", row.map(), row.savedAt(), row.sizeBytes());
  }

  private static JsonObject portable(Capture capture) throws IOException {
    var client = capture.client().state();
    var figures = client.getJsonArray("figureSnapshots");
    var snapshot = capture.snapshot().serialize(false, true, false, SessionFileFingerprint.QUICK);
    return new JsonObject().put("format", "hict-session").put("version", figures != null && !figures.isEmpty() ? 5 : 4)
      .put("snapshot", JsonObject.mapFrom(snapshot)).put("client", client);
  }

  /** Called on ASSEMBLY after the writer acknowledges that its destination is complete. */
  public CompletableFuture<Void> saved(String map, Instant time, JsonObject workspaceVersion) {
    var capture = intervalSeconds > 0
      ? FileOpHandlersHolder.captureSession(shared, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(20)) : null;
    if (capture != null && workspaceVersion != null
        && !workspaceVersion.equals(capture.workspace().getJsonObject("workspaceVersion"))) capture = null;
    var baseline = capture == null ? null : new Capture(capture, history.autosaveClient(), time);
    return CompletableFuture.runAsync(() -> {
      try {
        savedTimes.merge(map, time, (earlier, later) -> earlier.isAfter(later) ? earlier : later);
        store.delete(map, null, false, time);
        refresh();
        if (baseline != null) lastContent.put(map, digest(portable(baseline).toBuffer().getBytes()));
      } catch (Exception failure) {
        warn(failure);
      }
    }, worker);
  }

  CompletableFuture<Void> discard(String map) {
    // The same worker serializes pending publication and the confirmed discard.
    return CompletableFuture.runAsync(() -> {
      try {
        store.delete(map, null, false, null);
        savedTimes.merge(map, clock.instant(), (left, right) -> left.isAfter(right) ? left : right);
        lastContent.remove(map);
        refresh();
      } catch (Exception failure) {
        warn(failure);
      }
    }, worker);
  }

  private void refresh() throws IOException {
    store.prune();
    entries = store.list();
  }

  private SessionAutosaveDTO.Status status() {
    var map = shared.get("openedFilename") instanceof String file ? file : null;
    var entry = entries.stream().filter(row -> row.map().equals(map)).findFirst().orElse(null);
    var lastSave = history.lastSuccessfulSave();
    return new SessionAutosaveDTO.Status(intervalSeconds > 0, intervalSeconds,
      entry == null ? null : entry.savedAt(), history.currentUnsavedEdits(),
      lastSave != null ? lastSave.toString() : entry == null ? null : entry.lastSavedAt(), warning, warningId);
  }

  private void warn(Throwable failure) {
    var cause = failure instanceof java.util.concurrent.CompletionException && failure.getCause() != null
      ? failure.getCause() : failure;
    var reason = cause instanceof java.nio.file.FileSystemException fs ? fs.getReason() : cause.getMessage();
    if (reason == null || reason.isBlank()) reason = "could not write the session";
    var message = "Autosave failed: " + reason;
    if (!message.equals(warning)) {
      warning = message;
      warningId++;
      log.warn(message, cause);
    }
  }

  public void addHandlers(Router router) {
    router.get("/session/autosave/status").handler(ctx -> ctx.json(status()));
    router.get("/session/autosave/list").handler(ctx -> run(ctx, () ->
      new SessionAutosaveDTO.Entries(entries, store.directory().toString(),
        entries.stream().mapToLong(Entry::sizeBytes).sum(), SessionAutosaveStore.RETENTION_DAYS), ctx::json));
    router.get("/session/autosave/file").handler(ctx -> {
      var file = ctx.request().getParam("file");
      read(ctx, file, data -> ctx.json(data.document()));
    });
    router.post("/session/autosave/delete").handler(ctx -> {
      var body = RequestJson.requireObject(ctx);
      var map = body.getString("map");
      var file = body.getString("file");
      var all = Boolean.TRUE.equals(body.getValue("all"));
      if ((map == null ? 0 : 1) + (file == null ? 0 : 1) + (all ? 1 : 0) != 1)
        throw new HttpException(400, "Choose a map, a file or all autosaves");
      run(ctx, () -> {
        store.delete(map, file, all, null);
        refresh();
        return new JsonObject().put("deleted", true);
      }, ctx::json);
    });
    router.post("/session/autosave/show").handler(ctx -> {
      var remote = ctx.request().remoteAddress().hostAddress();
      var origin = ctx.request().getHeader("Origin");
      // Opening a local application is only available to the local HiCT window.
      if (!List.of("127.0.0.1", "::1", "0:0:0:0:0:0:0:1").contains(remote)
          || origin == null || !origin.equals(ctx.request().scheme() + "://" + ctx.request().authority())) {
        throw new HttpException(403, "Open the autosave folder from the local HiCT window");
      }
      var file = RequestJson.requireString(RequestJson.requireObject(ctx), "file");
      run(ctx, () -> {
        store.find(file);
        if (!Desktop.isDesktopSupported() || !Desktop.getDesktop().isSupported(Desktop.Action.OPEN))
          throw new HttpException(409, "Open the autosave folder on this computer: " + store.directory());
        Desktop.getDesktop().open(store.directory().toFile());
        return new JsonObject().put("opened", true);
      }, ctx::json);
    });
  }

  record Recovery(JsonObject document, Entry entry) {}

  void read(RoutingContext ctx, String file, Consumer<Recovery> use) {
    run(ctx, () -> new Recovery(store.read(file), store.find(file)), use);
  }

  private <T> void run(RoutingContext ctx, RequestTaskScheduler.ThrowingSupplier<T> action, Consumer<T> success) {
    worker.execute(() -> {
      try {
        var result = action.get();
        vertx.runOnContext(ignored -> {
          if (ctx.response().ended() || ctx.response().closed()) return;
          try { success.accept(result); }
          catch (HttpException failure) { ctx.fail(failure.getStatusCode(), failure); }
          catch (RuntimeException failure) { ctx.fail(failure); }
        });
      } catch (Exception failure) {
        vertx.runOnContext(ignored -> {
          if (failure instanceof HttpException request) ctx.fail(request.getStatusCode(), request);
          else ctx.fail(failure);
        });
      }
    });
  }

  private static String digest(byte[] bytes) {
    try { return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes)); }
    catch (NoSuchAlgorithmException impossible) { throw new IllegalStateException("SHA-256 is unavailable", impossible); }
  }

  @Override public void close() {
    worker.shutdown();
    try {
      if (!worker.awaitTermination(5, TimeUnit.SECONDS)) worker.shutdownNow();
    } catch (InterruptedException interrupted) {
      worker.shutdownNow();
      Thread.currentThread().interrupt();
    }
  }
}
