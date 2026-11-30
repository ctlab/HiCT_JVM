package ru.itmo.ctlab.hict.hict_library.converters.engine;

import java.util.HashMap;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

/**
 * One I/O owner reads and commits task ranges. Bounded workers decode,
 * transform and encode concurrently, and completed writes take priority.
 */
public final class PipelineExecutor {
  private PipelineExecutor() {
  }

  public interface Stages<R, D, T, E> extends AutoCloseable {
    List<TaskPlanner.Task> plan(IoThread io, BooleanSupplier cancelled) throws Exception;

    R read(TaskPlanner.Task task, BooleanSupplier cancelled) throws Exception;

    D decode(TaskPlanner.Task task, R raw, BooleanSupplier cancelled) throws Exception;

    T transform(TaskPlanner.Task task, D decoded, BooleanSupplier cancelled) throws Exception;

    E encode(TaskPlanner.Task task, T transformed, BooleanSupplier cancelled) throws Exception;

    void write(TaskPlanner.Task task, E encoded, BooleanSupplier cancelled) throws Exception;

    @Override
    default void close() throws Exception {
    }
  }

  public static final class IoThread {
    private final Thread owner = Thread.currentThread();

    private IoThread() {
    }

    public void assertCurrent() {
      if (Thread.currentThread() != owner) {
        throw new IllegalStateException("HDF5 work must run on the conversion I/O thread");
      }
    }
  }

  /** The calling thread owns planning, native reads and writes, and cleanup. */
  public static <R, D, T, E> void run(ConversionResources resources, Stages<R, D, T, E> stages,
                                      BooleanSupplier cancelled, Consumer<String> log) throws Exception {
    final var io = new IoThread();
    final var failure = new AtomicReference<Throwable>();
    final BooleanSupplier stopped = () -> failure.get() != null || cancelled.getAsBoolean()
      || Thread.currentThread().isInterrupted();
    try (stages; var memory = new MemoryGovernor(resources, log)) {
      check(failure, stopped);
      io.assertCurrent();
      final var tasks = List.copyOf(stages.plan(io, stopped));
      if (!tasks.isEmpty()) {
        execute(tasks, resources.threads(), stages, io, memory, failure, stopped);
      }
      check(failure, stopped);
    }
  }

  private static <R, D, T, E> void execute(List<TaskPlanner.Task> tasks, int threads,
                                           Stages<R, D, T, E> stages, IoThread io,
                                           MemoryGovernor memory, AtomicReference<Throwable> failure,
                                           BooleanSupplier stopped) throws Exception {
    final var leases = new HashMap<Integer, MemoryGovernor.Lease>();
    final var queue = new ArrayBlockingQueue<Future<Completed<E>>>(threads);
    try (var workers = new ThreadPoolExecutor(threads, threads, 0, TimeUnit.SECONDS,
      new ArrayBlockingQueue<>(threads), runnable -> Thread.ofPlatform().name("hict-conversion-compute").unstarted(() -> {
        try {
          runnable.run();
        } finally {
          ChunkCodec.releaseThreadBuffers();
        }
      }))) {
      final var completions = new ExecutorCompletionService<Completed<E>>(workers, queue);
      final var ready = new HashMap<Integer, Completed<E>>();
      int nextRead = 0;
      int nextWrite = 0;
      try {
        while (nextWrite < tasks.size()) {
          check(failure, stopped);
          Future<Completed<E>> future;
          while ((future = completions.poll()) != null) {
            collect(future, ready);
          }
          check(failure, stopped);
          final var writable = ready.remove(nextWrite);
          if (writable != null) {
            io.assertCurrent();
            stages.write(tasks.get(nextWrite), writable.payload(), stopped);
            leases.remove(nextWrite).close();
            nextWrite++;
            continue;
          }

          if (nextRead < tasks.size() && leases.size() < threads) {
            final var task = tasks.get(nextRead);
            final var lease = memory.tryAcquireForPipeline(task.estimatedBytes());
            if (lease != null) {
              final int index = nextRead++;
              leases.put(index, lease);
              io.assertCurrent();
              final R raw = stages.read(task, stopped);
              completions.submit(() -> compute(stages, task, index, raw, failure, stopped));
              continue;
            }
          }

          future = completions.poll(100, TimeUnit.MILLISECONDS);
          if (future != null) {
            collect(future, ready);
          }
        }
      } catch (Exception | Error error) {
        failure.compareAndSet(null, error);
        rethrow(failure.get());
      } finally {
        workers.shutdownNow();
      }
    } finally {
      leases.values().forEach(MemoryGovernor.Lease::close);
    }
  }

  private static <R, D, T, E> Completed<E> compute(Stages<R, D, T, E> stages, TaskPlanner.Task task,
                                                  int index, R raw, AtomicReference<Throwable> failure,
                                                  BooleanSupplier stopped) throws Exception {
    try {
      check(failure, stopped);
      final D decoded = stages.decode(task, raw, stopped);
      check(failure, stopped);
      final T transformed = stages.transform(task, decoded, stopped);
      check(failure, stopped);
      final E encoded = stages.encode(task, transformed, stopped);
      check(failure, stopped);
      return new Completed<>(index, encoded);
    } catch (Exception | Error error) {
      failure.compareAndSet(null, error);
      throw error;
    }
  }

  private static <E> void collect(Future<Completed<E>> future, HashMap<Integer, Completed<E>> ready)
    throws Exception {
    try {
      final var result = future.get();
      ready.put(result.index(), result);
    } catch (ExecutionException error) {
      rethrow(error.getCause());
    }
  }

  private static void check(AtomicReference<Throwable> failure, BooleanSupplier stopped) throws Exception {
    final Throwable error = failure.get();
    if (error != null) {
      rethrow(error);
    }
    if (stopped.getAsBoolean()) {
      throw new CancellationException("Conversion pipeline cancelled");
    }
  }

  private static void rethrow(Throwable error) throws Exception {
    if (error instanceof Exception exception) {
      throw exception;
    }
    if (error instanceof Error fatal) {
      throw fatal;
    }
    throw new IllegalStateException("Conversion stage failed", error);
  }

  private record Completed<E>(int index, E payload) {
  }
}
