package ru.itmo.ctlab.hict.hict_server.workers;

import io.vertx.core.json.JsonObject;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/** Progress channel written by the child JVM and consumed by the server. */
public final class WorkerProgress implements AutoCloseable {
  static final String PREFIX = "HICT_WORKER ";
  public static final int OUT_OF_MEMORY = 70;
  private static volatile WorkerProgress active;

  private final AtomicLong completedBytes = new AtomicLong();
  private final ScheduledExecutorService timer;
  private volatile String step;
  private volatile Path output;
  private volatile Double fraction;

  WorkerProgress(String initialStep) {
    active = this;
    step = initialStep;
    send();
    timer = Executors.newSingleThreadScheduledExecutor(Thread.ofPlatform().daemon().name("hict-worker-heartbeat").factory());
    timer.scheduleWithFixedDelay(this::send, 1, 1, TimeUnit.SECONDS);
  }

  public static void step(String step) {
    var progress = active;
    if (progress == null || progress.step.equals(step)) return;
    progress.step = step;
    progress.send();
  }

  public static void logStage(String message) {
    if (!message.startsWith("HICT_STAGE ")) return;
    final int detail = message.indexOf(" detail=");
    if (detail >= 0 && detail + 8 < message.length()) step(message.substring(detail + 8));
  }

  public static void addBytes(long byteCount) {
    var progress = active;
    if (progress != null && byteCount > 0) progress.completedBytes.addAndGet(byteCount);
  }

  public static boolean inWorker() { return active != null; }

  public static void observeOutput(Path path) {
    var progress = active;
    if (progress != null) progress.output = path;
  }

  public static void fraction(double fraction) {
    var progress = active;
    if (progress != null) progress.fraction = Math.clamp(fraction, 0, 1);
  }

  private void send() {
    long bytes = completedBytes.get();
    final var file = output;
    if (file != null) {
      try { bytes = Math.max(bytes, Files.size(file)); }
      catch (IOException missing) { /* The output may not have been created yet. */ }
    }
    System.out.println(PREFIX + new JsonObject().put("step", step).put("completedBytes", bytes)
      .put("peakMemoryBytes", WorkerPlatform.peakMemoryBytes()).put("fraction", fraction).encode());
  }

  @Override public void close() {
    timer.shutdownNow();
    send();
    active = null;
  }
}
