package ru.itmo.ctlab.hict.hict_library.util;

/** Thread policy for sequence analysis. Unlike legacy conversion options, zero is adaptive auto. */
public final class SequenceProcessingThreads {
  private SequenceProcessingThreads() { }

  public record Selection(int requested, int effective, String mode) { }
  public record Work(int blockSize, long tasks) { }

  public static Selection resolve(final int requested, final String key, final long parallelTasks) {
    if (requested < -1) {
      throw new IllegalArgumentException("threads must be -1 (all allocated CPUs), 0 (auto), or a positive integer");
    }
    final int configured = requested == -1 ? ProcessingThreads.configured(key) : requested;
    final int available = ProcessingThreads.available();
    if (configured > 0) {
      return new Selection(requested, Math.min(available, configured), "explicit");
    }
    if (configured == -1) {
      return new Selection(requested, available, "all-allocated");
    }
    final int taskBound = (int) Math.max(1L, Math.min(Integer.MAX_VALUE, parallelTasks));
    return new Selection(requested, Math.min(available, taskBound), "auto");
  }

  /** Restrict a resolved ceiling to independent work units so diagnostics match usable concurrency. */
  public static Selection boundToTasks(final Selection selection, final long parallelTasks) {
    final int taskBound = (int) Math.max(1L, Math.min(Integer.MAX_VALUE, parallelTasks));
    return new Selection(selection.requested(), Math.min(selection.effective(), taskBound), selection.mode());
  }

  public static Work blockWork(int rows, int columns, int workers) {
    int size = 256;
    long blocks = blockCount(rows, columns, size);
    while (size > 32 && blocks < 2L * workers) {
      size /= 2;
      blocks = blockCount(rows, columns, size);
    }
    return new Work(size, blocks);
  }

  private static long blockCount(int rows, int columns, int size) {
    return Math.ceilDiv((long) rows, size) * Math.ceilDiv((long) columns, size);
  }

  public static String requestedDescription(Selection selection, int allocated) {
    return switch (selection.mode()) {
      case "all-allocated" -> "all " + allocated + " allocated CPUs requested";
      case "auto" -> "automatic worker count requested";
      default -> selection.requested() > 0 ? selection.requested()
        + (selection.requested() == 1 ? " worker requested" : " workers requested")
        : "configured worker count requested";
    };
  }
}
