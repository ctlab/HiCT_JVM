package ru.itmo.ctlab.hict.hict_server.workers;

import io.vertx.core.json.JsonObject;
import ru.itmo.ctlab.hict.hict_server.handlers.conversion.ConversionScratch;
import ru.itmo.ctlab.hict.hict_server.tools.HictCli;
import ru.itmo.ctlab.hict.hict_server.util.ProcessTree;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

public final class WorkerProcess {
  private static final long STALLED_NANOS = TimeUnit.SECONDS.toNanos(30);
  private static final int MAX_LOG_CHARACTERS = 512 * 1024;
  private static final Set<String> RUNTIME_PROPERTIES = Set.of("user.home", "java.library.path",
    "native.libpath.hdf5", "native.libpath.jhdf5");

  private WorkerProcess() { }

  public record Progress(String step, long completedBytes, long peakMemoryBytes, boolean stalled, Double fraction) {
    public Progress(String step, long completedBytes, long peakMemoryBytes, boolean stalled) {
      this(step, completedBytes, peakMemoryBytes, stalled, null);
    }
  }

  public static Path createLog(String operation) throws IOException {
    final var directory = Path.of(System.getProperty("hict.worker.logDirectory", System.getProperty("java.io.tmpdir")));
    return Files.createTempFile(Files.createDirectories(directory), "hict-worker-" + operation + "-", ".log");
  }

  public static void runTask(String operation, List<String> parameters, long requestedHeapBytes, boolean track,
                             Consumer<String> logger, Consumer<Progress> observer,
                             BooleanSupplier cancelled) throws Exception {
    runTask(operation, parameters, requestedHeapBytes, track, logger, observer, child -> { }, cancelled);
  }

  public static void runTask(String operation, List<String> parameters, long requestedHeapBytes, boolean track,
                             Consumer<String> logger, Consumer<Progress> observer, Consumer<Process> processSink,
                             BooleanSupplier cancelled) throws Exception {
    try (var reservation = WorkerMemoryBudget.system().acquire(requestedHeapBytes, cancelled,
      () -> observer.accept(new Progress("Waiting for worker memory", 0, 0, false)));
         var scratch = new ConversionScratch(logger)) {
      final long heap = reservation.heapBytes();
      final var process = new ProcessBuilder(command(heap, scratch.createRuntimeDirectory(), Map.of(), operation, parameters));
      run(process, heap, createLog(operation), track, logger, observer, processSink, cancelled);
    }
  }

  public static List<String> command(long heapBytes, Path scratch, Map<String, String> properties,
                                     String operation, List<String> parameters) throws Exception {
    final var command = new ArrayList<String>();
    command.add(javaExecutable().toString());
    command.add("-Xmx" + heapBytes);
    command.add("-Djava.io.tmpdir=" + scratch.toAbsolutePath());
    command.add("-Dvertx.cacheDirBase=" + scratch.resolve("vertx-cache").toAbsolutePath());
    ManagementFactory.getRuntimeMXBean().getInputArguments().stream()
      .filter(flag -> flag.startsWith("-XX:ActiveProcessorCount=")).forEach(command::add);
    System.getProperties().stringPropertyNames().stream()
      .filter(key -> RUNTIME_PROPERTIES.contains(key) || key.startsWith("HICT_") || key.startsWith("hict.import.")
        || key.startsWith("hict.export.") || key.startsWith("hict.native.") || key.startsWith("hict.jhdf5.")
        || key.equals("hict.conversion.threads"))
      .filter(key -> !properties.containsKey(key))
      .sorted().forEach(key -> command.add("-D" + key + "=" + System.getProperty(key)));
    properties.forEach((key, value) -> command.add("-D" + key + "=" + value));
    final var location = Path.of(HictCli.class.getProtectionDomain().getCodeSource().getLocation().toURI());
    final var classpath = Files.isRegularFile(location) ? location.toString() : System.getProperty("java.class.path");
    command.addAll(List.of("-cp", classpath, HictCli.class.getName(), "worker", operation));
    command.addAll(parameters);
    return command;
  }

  static Path javaExecutable() throws IOException {
    return javaExecutable(ProcessHandle.current().info().command(), Path.of(System.getProperty("java.home")));
  }

  static Path javaExecutable(Optional<String> runningCommand, Path javaHome) throws IOException {
    if (runningCommand.isPresent()) return Path.of(runningCommand.get());
    // macOS can omit process command metadata. Use the same runtime even when
    // that happens, including a Launcher-provided runtime with no Java on PATH.
    final boolean windows = System.getProperty("os.name", "").toLowerCase(Locale.ROOT).startsWith("win");
    final Path executable = javaHome.resolve("bin").resolve(windows ? "java.exe" : "java");
    if (Files.isRegularFile(executable) && Files.isExecutable(executable)) return executable;
    throw new IOException("Could not find the HiCT worker's Java executable in the running Java installation: " + executable);
  }

  public static void run(ProcessBuilder builder, long heapBytes, Path logPath, boolean track,
                         Consumer<String> logger, Consumer<Progress> observer,
                         Consumer<Process> processSink, BooleanSupplier cancelled) throws Exception {
    checkCancelled(cancelled);
    final var process = builder.redirectErrorStream(true).start();
    final var descendants = new HashSet<ProcessHandle>();
    final var heartbeat = new AtomicLong(System.nanoTime());
    final var state = new AtomicReference<>(new Progress("Starting worker", 0, 0, false));
    final var output = new FutureTask<>(() -> readOutput(process, logPath, logger, observer, heartbeat, state));
    try {
      processSink.accept(process);
      process.getOutputStream().close();
      Thread.startVirtualThread(output);
      while (!process.waitFor(100, TimeUnit.MILLISECONDS)) {
        descendants.removeIf(child -> !child.isAlive());
        process.descendants().forEach(descendants::add);
        checkCancelled(cancelled);
        final var previous = state.get();
        if (!previous.stalled() && System.nanoTime() - heartbeat.get() >= STALLED_NANOS) {
          final var stalled = new Progress(previous.step(), previous.completedBytes(), previous.peakMemoryBytes(), true, previous.fraction());
          if (state.compareAndSet(previous, stalled)) observer.accept(stalled);
        }
        if (output.isDone()) output.get();
      }
      checkCancelled(cancelled);
      final int exit = process.exitValue();
      if (exit != 0) stopTree(process, descendants);
      final var lastError = output.get(2, TimeUnit.SECONDS);
      if (exit != 0) throw failure(exit, heapBytes, state.get().peakMemoryBytes(), logPath, track, lastError);
    } finally {
      try {
        stopTree(process, descendants);
      } finally {
        processSink.accept(null);
      }
    }
  }

  private static String readOutput(Process process, Path logPath, Consumer<String> logger, Consumer<Progress> observer,
                                   AtomicLong heartbeat, AtomicReference<Progress> state) throws IOException {
    String lastError = null;
    int charactersLeft = MAX_LOG_CHARACTERS;
    try (var reader = process.inputReader(StandardCharsets.UTF_8);
         var log = Files.newBufferedWriter(logPath, StandardCharsets.UTF_8)) {
      for (String line; (line = reader.readLine()) != null;) {
        if (line.startsWith(WorkerProgress.PREFIX)) {
          final var json = new JsonObject(line.substring(WorkerProgress.PREFIX.length()));
          final var progress = new Progress(json.getString("step"), json.getLong("completedBytes"),
            json.getLong("peakMemoryBytes"), false, json.getDouble("fraction"));
          heartbeat.set(System.nanoTime());
          state.set(progress);
          observer.accept(progress);
        } else {
          if (line.startsWith("ERROR: ")) lastError = line.substring("ERROR: ".length());
          if (charactersLeft > 0) {
            final int length = Math.min(line.length(), charactersLeft);
            log.write(line, 0, length);
            log.newLine();
            charactersLeft -= length + 1;
            if (charactersLeft <= 0) log.write("Further output is available from the job panel.");
          }
          logger.accept(line);
        }
      }
    }
    return lastError;
  }

  private static IOException failure(int exit, long heap, long peak, Path logPath, boolean track, String message) {
    final boolean outOfMemory = exit == WorkerProgress.OUT_OF_MEMORY || exit == 128 + 9 || exit == 0xc0000017;
    final String memory = heap % (1L << 30) == 0 ? (heap >> 30) + " GB" : (heap >> 20) + " MB";
    final String plain = outOfMemory
      ? "This " + (track ? "track" : "job") + " needed more memory than HiCT allows for one job (" + memory + "). Try a smaller "
        + (track ? "file" : "input") + ", or raise the limit in Launcher Settings → Performance."
      : message != null && !message.isBlank() ? message : "The worker stopped before it finished. Try running the job again.";
    final String technical = "Technical detail: exit code " + exit + ", peak memory "
      + (peak > 0 ? String.format(Locale.ROOT, "%,d bytes", peak) : "unavailable") + ", log " + logPath;
    return new IOException(plain + System.lineSeparator() + technical);
  }

  private static void stopTree(Process process, Set<ProcessHandle> descendants) throws InterruptedException {
    // Signal the group only while it still has an observed member from this job.
    if (process.isAlive() || descendants.stream().anyMatch(ProcessHandle::isAlive)) {
      WorkerPlatform.stopProcessGroup(process.pid());
    }
    if (process.isAlive()) ProcessTree.stop(process);
    descendants.forEach(child -> {
      if (child.isAlive()) child.destroyForcibly();
    });
    process.waitFor(1, TimeUnit.SECONDS);
  }

  private static void checkCancelled(BooleanSupplier cancelled) throws InterruptedException {
    if (cancelled.getAsBoolean()) throw new CancellationException();
    if (Thread.currentThread().isInterrupted()) throw new InterruptedException("Worker cancelled");
  }
}
