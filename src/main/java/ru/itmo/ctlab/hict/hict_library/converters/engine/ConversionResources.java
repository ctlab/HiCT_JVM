package ru.itmo.ctlab.hict.hict_library.converters.engine;

import java.util.function.Consumer;

import ru.itmo.ctlab.hict.hict_library.converters.ConversionOptions;
import ru.itmo.ctlab.hict.hict_library.converters.HictToMcoolConverter;
import ru.itmo.ctlab.hict.hict_library.converters.McoolToHictConverter;
import ru.itmo.ctlab.hict.hict_library.util.ProcessingThreads;

/** The worker and memory limits for one conversion job. */
public record ConversionResources(int threads, long budgetBytes, long heapBudgetBytes) {
  static final long MIB = 1L << 20;
  private static final long HEAP_RESERVE = 256 * MIB;

  public ConversionResources {
    if (threads < 1 || budgetBytes < 1 || heapBudgetBytes < budgetBytes) {
      throw new IllegalArgumentException("Invalid conversion worker count or memory budget");
    }
  }

  public ConversionResources(int threads, long budgetBytes) {
    this(threads, budgetBytes, budgetBytes);
  }

  public ConversionResources withTaskBudget(long bytes) {
    if (bytes > budgetBytes) {
      throw new IllegalArgumentException("A task budget cannot exceed the current conversion budget");
    }
    return new ConversionResources(threads, bytes, heapBudgetBytes);
  }

  public static ConversionResources forImport(int parallelism, Consumer<String> log) {
    return resolve(parallelism, McoolToHictConverter.resolveImportMaxMemoryBytes(), log);
  }

  public static ConversionResources forExport(int parallelism, Consumer<String> log) {
    return resolve(parallelism, HictToMcoolConverter.resolveExportMemoryLimitBytes(log), log);
  }

  public static ConversionResources forExport(ConversionOptions options, Consumer<String> log) {
    final var limit = options.exportSettings().memoryLimitBytes();
    return limit == null ? forExport(options.parallelism(), log) : resolve(options.parallelism(), limit, log);
  }

  private static ConversionResources resolve(int parallelism, long requestedBytes, Consumer<String> log) {
    final int workers = ProcessingThreads.resolve(parallelism, "HICT_CONVERSION_THREADS");
    final long bytes = clampBudget(requestedBytes, Runtime.getRuntime().maxMemory());
    log.accept("HICT_ENGINE budget=" + bytes + " threads=" + workers);
    return new ConversionResources(workers, bytes);
  }

  static long clampBudget(long requestedBytes, long maxHeap) {
    final long ceiling = usableHeap(maxHeap);
    if (ceiling < 1) {
      throw new IllegalArgumentException("JVM heap is too small for the parallel conversion engine");
    }
    return Math.min(requestedBytes, ceiling);
  }

  public static boolean parallelHeapAvailable() {
    return usableHeap(Runtime.getRuntime().maxMemory()) > 0;
  }

  private static long usableHeap(long maxHeap) {
    return (maxHeap / 5) * 4 + (maxHeap % 5) * 4 / 5 - HEAP_RESERVE;
  }

  public long preferredTaskBytes() {
    return Math.clamp(budgetBytes / (3L * threads), 4 * MIB, 512 * MIB);
  }
}
