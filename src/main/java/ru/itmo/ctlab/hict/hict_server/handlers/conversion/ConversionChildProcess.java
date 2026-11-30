package ru.itmo.ctlab.hict.hict_server.handlers.conversion;

import ru.itmo.ctlab.hict.hict_library.converters.ConversionOptions;
import ru.itmo.ctlab.hict.hict_library.converters.HictToMcoolConverter;
import ru.itmo.ctlab.hict.hict_library.converters.McoolToHictConverter;
import ru.itmo.ctlab.hict.hict_server.jobs.JobArtifacts;
import ru.itmo.ctlab.hict.hict_server.tools.ConversionCliLauncher;
import ru.itmo.ctlab.hict.hict_server.util.ProcessTree;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.AccessDeniedException;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/** Runs a server conversion with a private heap and HDF5 library. */
public final class ConversionChildProcess {
  private static final long HEAP_OVERHEAD = 768L << 20;
  private static final Set<String> RUNTIME_SETTINGS = Set.of(
    "HICT_HICTK_BIN", "HICT_COOLER_BIN", "HICT_PYTHON_BIN", "HICT_TOOLCHAIN_DIR",
    "HICT_HICTK_THREADS", "HICT_CONVERSION_THREADS", "hict.conversion.threads",
    "user.home", "java.library.path", "native.libpath.hdf5", "native.libpath.jhdf5");

  private ConversionChildProcess() { }

  public static void run(ConversionDirection direction, ConversionOptions options, HictkLoadOptions load,
                         Consumer<String> logger, Consumer<Process> processSink,
                         BooleanSupplier cancelled) throws Exception {
    checkCancelled(cancelled);
    final var requested = options.exportSettings().memoryLimitBytes();
    long budget = requested != null ? requested : direction == ConversionDirection.HICT_TO_MCOOL
      ? HictToMcoolConverter.resolveExportMemoryLimitBytes(logger) : McoolToHictConverter.resolveImportMaxMemoryBytes();
    // The CLI accepts "unlimited". Use the current JVM's heap limit as its finite job budget.
    if (budget == Long.MAX_VALUE) budget = Runtime.getRuntime().maxMemory();
    long heapBytes = Math.addExact(budget, HEAP_OVERHEAD);
    var scratch = Files.createTempDirectory("hict-conversion-");
    try {
      Path exportScratch = direction == ConversionDirection.HICT_TO_MCOOL ? createExportScratch() : null;
      try {
        var command = command(direction, options, load, heapBytes, scratch,
          exportScratch == null ? scratch : exportScratch);
        var builder = new ProcessBuilder(command).redirectErrorStream(true);
        builder.environment().put("HICT_CONVERSION_CHILD", "1");
        checkCancelled(cancelled);
        runProcess(builder, logger, processSink, cancelled);
      } finally {
        removeScratch(exportScratch);
      }
    } finally {
      removeScratch(scratch);
    }
  }

  private static void removeScratch(Path directory) throws IOException {
    // The Windows loader or disk scanner can briefly retain a DLL after process exit.
    // Clear and restore the cancellation interrupt so it cannot skip scratch cleanup.
    boolean restoreInterrupt = Thread.interrupted();
    try {
      for (int attempt = 0; ; attempt++) {
        try {
          JobArtifacts.remove(directory);
          return;
        } catch (AccessDeniedException | DirectoryNotEmptyException blocked) {
          if (attempt == 6) throw blocked;
          try {
            Thread.sleep(25L * (attempt + 1));
          } catch (InterruptedException interrupted) {
            restoreInterrupt = true;
          }
        }
      }
    } finally {
      if (restoreInterrupt) Thread.currentThread().interrupt();
    }
  }

  private static Path createExportScratch() throws IOException {
    // Respect the configured spool filesystem and reclaim partial runs even after a native crash.
    var root = Stream.of(System.getProperty("hict.export.tmpdir"), System.getProperty("hict.export.tmpDir"),
      System.getenv("HICT_EXPORT_TMPDIR"), System.getenv("TMPDIR"))
      .filter(value -> value != null && !value.isBlank()).findFirst();
    if (root.isEmpty()) return null;
    return Files.createTempDirectory(Files.createDirectories(Path.of(root.get())), "hict-export-");
  }

  private static List<String> command(ConversionDirection direction, ConversionOptions options,
                                      HictkLoadOptions load, long heapBytes, Path scratch,
                                      Path exportScratch) throws Exception {
    var java = ProcessHandle.current().info().command().orElseThrow(
      () -> new IOException("Could not identify the running HiCT Java executable"));
    var args = new ArrayList<String>();
    args.add(java);
    ManagementFactory.getRuntimeMXBean().getInputArguments().stream()
      .filter(flag -> flag.startsWith("-XX:ActiveProcessorCount=")).forEach(args::add);
    for (String key : System.getProperties().stringPropertyNames()) {
      if (RUNTIME_SETTINGS.contains(key) || key.startsWith("hict.import.") || key.startsWith("hict.export.")
          || key.startsWith("hict.jhdf5.") || key.startsWith("hict.native.")) {
        args.add("-D" + key + "=" + System.getProperty(key));
      }
    }
    final var memoryLimit = options.exportSettings().memoryLimitBytes();
    if (memoryLimit != null && direction != ConversionDirection.HICT_TO_MCOOL) {
      args.add("-Dhict.import.maxMemoryBytes=" + memoryLimit);
    }
    var location = Path.of(ConversionCliLauncher.class.getProtectionDomain().getCodeSource().getLocation().toURI());
    var classPath = Files.isRegularFile(location) ? location.toString() : System.getProperty("java.class.path");
    args.addAll(List.of("-Xmx" + heapBytes, "-Djava.io.tmpdir=" + scratch,
      "-Dhict.export.tmpdir=" + exportScratch, "-Dhict.export.tmpDir=" + exportScratch,
      "-cp", classPath, ConversionCliLauncher.class.getName(), "server-job",
      "--direction=" + direction.wireName(), "--input=" + options.inputPath().toAbsolutePath(),
      "--output=" + options.outputPath().toAbsolutePath(),
      "--resolutions=" + options.resolutions().stream().map(Object::toString).collect(Collectors.joining(",")),
      "--chunk-size=" + options.chunkSize(), "--compression=" + options.compressionLevel(),
      "--compression-algorithm=" + options.compressionAlgorithm(), "--agp=" + options.agpPath(),
      "--apply-agp=" + options.applyAgpBeforeExport(), "--parallelism=" + options.parallelism(),
      "--all-resolutions=" + options.exportAllResolutions(), "--build-resolution-pyramid=" + options.buildResolutionPyramid(),
      "--balance-input-coolers=" + options.balanceInputCoolers(), "--balance-exported-coolers=" + options.balanceExportedCoolers(),
      "--export-mode=" + options.exportMode(), "--approximate-rebin=" + options.approximateRebin(),
      "--converter-engine=" + options.engine(),
      "--one-based=" + load.oneBased(), "--count-as-float=" + load.countAsFloat()));
    final var export = options.exportSettings();
    if (export.baseResolution() != null) args.add("--base-resolution=" + export.baseResolution());
    if (!export.targetResolutions().isEmpty()) {
      args.add("--target-resolutions=" + export.targetResolutions().stream().map(Object::toString).collect(Collectors.joining(",")));
    }
    if (export.balancing() != null) args.add("--balance=" + export.balancing());
    if (export.rebalanceDirect()) args.add("--rebalance=true");
    if (export.memoryLimitBytes() != null) args.add("--memory-limit-bytes=" + export.memoryLimitBytes());
    if (load.binTablePath() != null) args.add("--bin-table=" + load.binTablePath().toAbsolutePath());
    if (load.chromSizesPath() != null) args.add("--chrom-sizes=" + load.chromSizesPath().toAbsolutePath());
    if (load.binSize() != null) args.add("--bin-size=" + load.binSize());
    return args;
  }

  private static void runProcess(ProcessBuilder builder, Consumer<String> logger,
                                 Consumer<Process> processSink, BooleanSupplier cancelled) throws Exception {
    var process = builder.start();
    var tools = new HashSet<ProcessHandle>();
    try {
      processSink.accept(process);
      process.getOutputStream().close();
      var output = new FutureTask<>(() -> {
        String lastLine = "";
        try (var reader = process.inputReader(StandardCharsets.UTF_8)) {
          for (String line; (line = reader.readLine()) != null;) {
            if (!line.isBlank()) lastLine = line;
            logger.accept(line);
          }
        }
        return lastLine;
      });
      Thread.startVirtualThread(output);
      while (!process.waitFor(100, TimeUnit.MILLISECONDS)) {
        // Keep handles to external tools so they can also be stopped if their JVM crashes first.
        tools.removeIf(tool -> !tool.isAlive());
        process.descendants().forEach(tools::add);
        checkCancelled(cancelled);
        if (output.isDone()) output.get(); // Surface a logger/pipe failure even when the child is still writing.
      }
      checkCancelled(cancelled);
      if (process.exitValue() != 0) tools.forEach(ProcessHandle::destroyForcibly);
      var lastLine = output.get();
      if (process.exitValue() != 0) {
        throw new IOException("Conversion process exited with code " + process.exitValue()
          + (lastLine.isBlank() ? "" : ". " + lastLine));
      }
    } finally {
      process.descendants().forEach(tools::add);
      if (process.isAlive()) ProcessTree.stop(process);
      tools.forEach(ProcessHandle::destroyForcibly);
      process.onExit().join();
      try {
        // Windows cannot remove a spool file until the last writer has closed it.
        var exits = tools.stream().filter(ProcessHandle::isAlive).map(ProcessHandle::onExit)
          .toArray(CompletableFuture<?>[]::new);
        CompletableFuture.allOf(exits).orTimeout(3, TimeUnit.SECONDS).join();
      } finally {
        processSink.accept(null);
      }
    }
  }

  private static void checkCancelled(BooleanSupplier cancelled) throws InterruptedException {
    if (cancelled.getAsBoolean() || Thread.currentThread().isInterrupted()) {
      throw new InterruptedException("Conversion was cancelled");
    }
  }
}
