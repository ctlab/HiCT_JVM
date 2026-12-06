package ru.itmo.ctlab.hict.hict_server.handlers.conversion;

import ru.itmo.ctlab.hict.hict_library.converters.ConversionOptions;
import ru.itmo.ctlab.hict.hict_library.converters.HictToMcoolConverter;
import ru.itmo.ctlab.hict.hict_library.converters.McoolToHictConverter;
import ru.itmo.ctlab.hict.hict_server.tools.ConversionCliLauncher;
import ru.itmo.ctlab.hict.hict_server.workers.WorkerMemoryBudget;
import ru.itmo.ctlab.hict.hict_server.workers.WorkerProcess;
import ru.itmo.ctlab.hict.hict_server.workers.WorkerProgress;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.stream.Collectors;

/** Runs a server conversion with a private heap and HDF5 library. */
public final class ConversionChildProcess {
  private static final long HEAP_OVERHEAD = 768L << 20;

  private ConversionChildProcess() { }

  public static void run(ConversionDirection direction, ConversionOptions options, HictkLoadOptions load,
                         Consumer<String> logger, Consumer<Process> processSink,
                         BooleanSupplier cancelled, ConversionScratch scratchFiles) throws Exception {
    run(direction, options, load, logger, processSink, cancelled, scratchFiles, progress -> { });
  }

  public static void run(ConversionDirection direction, ConversionOptions options, HictkLoadOptions load,
                         Consumer<String> logger, Consumer<Process> processSink, BooleanSupplier cancelled,
                         ConversionScratch scratchFiles, Consumer<WorkerProcess.Progress> observer) throws Exception {
    checkCancelled(cancelled);
    final var requested = options.exportSettings().memoryLimitBytes();
    final long budget = requested != null ? requested : direction == ConversionDirection.HICT_TO_MCOOL
      ? HictToMcoolConverter.resolveExportMemoryLimitBytes(logger) : McoolToHictConverter.resolveImportMaxMemoryBytes();
    if (WorkerProgress.inWorker()) {
      // A compound job already owns a worker and its memory reservation.
      final int exit = ConversionCliLauncher.run(arguments(direction, options, load, requested).toArray(String[]::new));
      if (exit == WorkerProgress.OUT_OF_MEMORY) throw new OutOfMemoryError("Conversion exceeded the worker heap");
      if (exit != 0) throw new IOException("Conversion failed. See the worker log for details.");
      return;
    }
    final long requestedHeap = Math.min(budget, Long.MAX_VALUE - HEAP_OVERHEAD) + HEAP_OVERHEAD;
    try (var reservation = WorkerMemoryBudget.system().acquire(requestedHeap, cancelled,
      () -> observer.accept(new WorkerProcess.Progress("Waiting for worker memory", 0, 0, false)))) {
      final long heapBytes = reservation.heapBytes();
      final long effectiveBudget = Math.min(budget, Math.max(heapBytes / 2, heapBytes - HEAP_OVERHEAD));
      if (effectiveBudget < budget) logger.accept("Worker memory budget: " + effectiveBudget + " bytes (" + heapBytes + " bytes reserved for the Java heap)");
      final Path scratch = scratchFiles.createRuntimeDirectory();
      final Path spoolRoot = direction == ConversionDirection.HICT_TO_MCOOL ? ConversionScratch.exportRoot() : null;
      final Path exportScratch = spoolRoot == null ? scratch : scratchFiles.create(spoolRoot, "hict-export-");
      final var properties = new LinkedHashMap<String, String>();
      properties.put("hict.export.tmpdir", exportScratch.toString());
      properties.put("hict.export.tmpDir", exportScratch.toString());
      if (direction != ConversionDirection.HICT_TO_MCOOL) properties.put("hict.import.maxMemoryBytes", Long.toString(effectiveBudget));
      final var parameters = arguments(direction, options, load, effectiveBudget);
      final var builder = new ProcessBuilder(WorkerProcess.command(heapBytes, scratch, properties, "conversion", parameters));
      builder.environment().put("HICT_CONVERSION_CHILD", "1");
      WorkerProcess.run(builder, heapBytes, WorkerProcess.createLog("conversion"), false, logger, observer, processSink, cancelled);
    }
  }

  private static List<String> arguments(ConversionDirection direction, ConversionOptions options,
                                        HictkLoadOptions load, Long memoryBudget) {
    var args = new ArrayList<>(List.of("server-job",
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
    if (memoryBudget != null) args.add("--memory-limit-bytes=" + memoryBudget);
    if (load.binTablePath() != null) args.add("--bin-table=" + load.binTablePath().toAbsolutePath());
    if (load.chromSizesPath() != null) args.add("--chrom-sizes=" + load.chromSizesPath().toAbsolutePath());
    if (load.binSize() != null) args.add("--bin-size=" + load.binSize());
    return args;
  }

  private static void checkCancelled(BooleanSupplier cancelled) throws InterruptedException {
    if (cancelled.getAsBoolean() || Thread.currentThread().isInterrupted()) {
      throw new InterruptedException("Conversion was cancelled");
    }
  }
}
