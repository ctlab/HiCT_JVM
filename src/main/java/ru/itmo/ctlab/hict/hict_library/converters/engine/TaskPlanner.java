package ru.itmo.ctlab.hict.hict_library.converters.engine;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.function.LongUnaryOperator;

/** Plans contiguous blocks of source rows using only cumulative metadata estimates. */
public final class TaskPlanner {
  public static final int STRIPE_SIZE = 256;

  private TaskPlanner() {
  }

  /**
   * The prefix estimate is indexed from 0 through rowCount, inclusive. The
   * difference across a range estimates the memory needed while that range
   * is in flight, including its intermediate representations.
   */
  public record Source(long resolution, long rowCount, LongUnaryOperator prefixBytes) {
    public Source {
      if (resolution < 1 || rowCount < 0) {
        throw new IllegalArgumentException("Invalid conversion resolution or row count");
      }
      Objects.requireNonNull(prefixBytes);
    }

    long estimate(long firstRow, long endRow) {
      final long start = prefixBytes.applyAsLong(firstRow);
      final long end = prefixBytes.applyAsLong(endRow);
      if (start < 0 || end < start) {
        throw new IllegalArgumentException("Invalid row estimates for resolution " + resolution);
      }
      return end - start;
    }
  }

  public record Task(long resolution, long firstRow, long endRow, long estimatedBytes) {
  }

  public static List<Task> plan(Collection<Source> sources, ConversionResources resources) {
    final var ordered = new ArrayList<Work>(sources.size());
    final var resolutions = new HashSet<Long>();
    for (final var source : sources) {
      if (!resolutions.add(source.resolution())) {
        throw new IllegalArgumentException("Duplicate conversion resolution " + source.resolution());
      }
      if (source.rowCount() > 0) {
        ordered.add(new Work(source, source.estimate(0, source.rowCount())));
      }
    }
    ordered.sort(Comparator.comparingLong(Work::bytes).reversed()
      .thenComparingLong(work -> work.source().resolution()));

    final long targetBytes = Math.min(resources.preferredTaskBytes(), resources.budgetBytes());
    final var tasks = new ArrayList<Task>();
    for (final var work : ordered) {
      appendTasks(tasks, work.source(), targetBytes, resources.budgetBytes());
    }
    return List.copyOf(tasks);
  }

  private static void appendTasks(List<Task> tasks, Source source, long targetBytes, long budget) {
    long first = 0;
    long bytes = 0;
    for (long stripe = 0; stripe < source.rowCount();) {
      final long end = stripe + Math.min(STRIPE_SIZE, source.rowCount() - stripe);
      final long stripeBytes = source.estimate(stripe, end);
      if (stripeBytes > targetBytes) {
        add(tasks, source, first, stripe, bytes);
        appendRows(tasks, source, stripe, end, targetBytes, budget);
        first = end;
        bytes = 0;
      } else {
        if (stripeBytes > targetBytes - bytes) {
          add(tasks, source, first, stripe, bytes);
          first = stripe;
          bytes = 0;
        }
        bytes += stripeBytes;
      }
      stripe = end;
    }
    add(tasks, source, first, source.rowCount(), bytes);
  }

  private static void appendRows(List<Task> tasks, Source source, long stripe, long end,
                                 long targetBytes, long budget) {
    long first = stripe;
    long bytes = 0;
    for (long row = stripe; row < end; row++) {
      final long rowBytes = source.estimate(row, row + 1);
      if (rowBytes > budget) {
        throw new IllegalArgumentException("Row " + row + " at resolution " + source.resolution()
          + " needs " + rowBytes + " bytes, above the conversion budget of " + budget);
      }
      if (rowBytes > targetBytes - bytes) {
        add(tasks, source, first, row, bytes);
        first = row;
        bytes = 0;
      }
      bytes += rowBytes;
    }
    add(tasks, source, first, end, bytes);
  }

  private static void add(List<Task> tasks, Source source, long first, long end, long bytes) {
    if (first < end) {
      tasks.add(new Task(source.resolution(), first, end, Math.max(1, bytes)));
    }
  }

  private record Work(Source source, long bytes) {
  }
}
