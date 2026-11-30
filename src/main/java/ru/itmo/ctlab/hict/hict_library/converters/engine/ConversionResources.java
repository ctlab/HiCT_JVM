package ru.itmo.ctlab.hict.hict_library.converters.engine;

import java.util.function.Consumer;

import ru.itmo.ctlab.hict.hict_library.converters.HictToMcoolConverter;
import ru.itmo.ctlab.hict.hict_library.converters.McoolToHictConverter;
import ru.itmo.ctlab.hict.hict_library.util.ProcessingThreads;

/** The worker and memory limits for one conversion job. */
public record ConversionResources(int threads, long budgetBytes) {
  static final long MIB = 1L << 20;
  private static final long HEAP_RESERVE = 256 * MIB;

  public ConversionResources {
    if (threads < 1 || budgetBytes < 1) {
      throw new IllegalArgumentException("Conversion worker count and memory budget must be positive");
    }
  }

  public static ConversionResources forImport(int parallelism, Consumer<String> log) {
    return resolve(parallelism, McoolToHictConverter.resolveImportMaxMemoryBytes(), log);
  }

  public static ConversionResources forExport(int parallelism, Consumer<String> log) {
    return resolve(parallelism, HictToMcoolConverter.resolveExportMemoryLimitBytes(log), log);
  }

  private static ConversionResources resolve(int parallelism, long requestedBytes, Consumer<String> log) {
    final int workers = ProcessingThreads.resolve(parallelism, "HICT_CONVERSION_THREADS");
    final long bytes = clampBudget(requestedBytes, Runtime.getRuntime().maxMemory());
    log.accept("HICT_ENGINE budget=" + bytes + " threads=" + workers);
    return new ConversionResources(workers, bytes);
  }

  static long clampBudget(long requestedBytes, long maxHeap) {
    final long ceiling = (maxHeap / 5) * 4 + (maxHeap % 5) * 4 / 5 - HEAP_RESERVE;
    if (ceiling < 1) {
      throw new IllegalArgumentException("JVM heap is too small for the parallel conversion engine");
    }
    return Math.min(requestedBytes, ceiling);
  }

  public long preferredTaskBytes() {
    return Math.clamp(budgetBytes / (3L * threads), 4 * MIB, 512 * MIB);
  }
}
