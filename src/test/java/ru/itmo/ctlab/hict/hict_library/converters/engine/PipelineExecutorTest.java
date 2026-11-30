package ru.itmo.ctlab.hict.hict_library.converters.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static ru.itmo.ctlab.hict.hict_library.converters.engine.ConversionResources.MIB;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(10)
class PipelineExecutorTest {
  private static final long BUDGET = 512 * MIB;
  private static final ConversionResources RESOURCES = new ConversionResources(2, BUDGET);

  @Test
  void computesInParallelAndCommitsInOrderOnTheIoThread() throws Exception {
    final var secondEncoding = new CountDownLatch(1);
    final var stages = new RecordingStages(BUDGET / 2) {
      @Override
      public Long decode(TaskPlanner.Task task, Long raw, BooleanSupplier cancelled) throws Exception {
        assertThrows(IllegalStateException.class, io::assertCurrent);
        if (raw == 0) {
          assertTrue(secondEncoding.await(2, TimeUnit.SECONDS), "The second task must compute in parallel");
        }
        return raw + 1;
      }

      @Override
      public Long encode(TaskPlanner.Task task, Long transformed, BooleanSupplier cancelled) {
        if (task.firstRow() == 256) {
          secondEncoding.countDown();
        }
        return transformed + 10;
      }
    };

    PipelineExecutor.run(RESOURCES, stages, () -> false, ignored -> {});
    assertEquals(List.of(12L, 524L, 1036L), stages.values);
    assertTrue(stages.events.indexOf("write-0") < stages.events.indexOf("read-512"));
    assertTrue(stages.closed);
  }

  @Test
  void writesBeforeReadingWhenAnotherTaskWouldExceedTheHardBudget() throws Exception {
    final var stages = new RecordingStages(BUDGET * 3 / 4);
    PipelineExecutor.run(RESOURCES, stages, () -> false, ignored -> {});
    assertEquals(List.of("read-0", "write-0", "read-256", "write-256", "read-512", "write-512"),
      stages.events);
    assertTrue(stages.closed);
  }

  @Test
  void firstWorkerFailureStopsOtherWorkersAndClosesTheIoStages() throws Exception {
    final var secondStarted = new CountDownLatch(1);
    final var secondStopped = new AtomicBoolean();
    final var failure = new IOException("decoder failure");
    final var stages = new RecordingStages(BUDGET / 2) {
      @Override
      public Long decode(TaskPlanner.Task task, Long raw, BooleanSupplier cancelled) throws Exception {
        if (raw == 0) {
          assertTrue(secondStarted.await(2, TimeUnit.SECONDS));
          throw failure;
        }
        secondStarted.countDown();
        while (!cancelled.getAsBoolean()) {
          LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
        }
        secondStopped.set(true);
        return raw;
      }
    };

    assertSame(failure, assertThrows(IOException.class,
      () -> PipelineExecutor.run(RESOURCES, stages, () -> false, ignored -> {})));
    assertTrue(stages.values.isEmpty());
    assertTrue(stages.closed && secondStopped.get());
  }

  @Test
  void externalCancellationPreventsWrites() {
    final var cancel = new AtomicBoolean();
    final var stages = new RecordingStages(BUDGET) {
      @Override
      public Long decode(TaskPlanner.Task task, Long raw, BooleanSupplier cancelled) {
        cancel.set(true);
        return raw;
      }
    };

    assertThrows(CancellationException.class,
      () -> PipelineExecutor.run(RESOURCES, stages, cancel::get, ignored -> {}));
    assertEquals(List.of("read-0"), stages.events);
    assertTrue(stages.closed);
  }

  private static class RecordingStages implements PipelineExecutor.Stages<Long, Long, Long, Long> {
    private final long bytes;
    final List<Long> values = new ArrayList<>();
    final List<String> events = new ArrayList<>();
    PipelineExecutor.IoThread io;
    boolean closed;

    RecordingStages(long bytes) {
      this.bytes = bytes;
    }

    @Override
    public List<TaskPlanner.Task> plan(PipelineExecutor.IoThread owner, BooleanSupplier cancelled) {
      io = owner;
      io.assertCurrent();
      return List.of(new TaskPlanner.Task(1000, 0, 256, bytes),
        new TaskPlanner.Task(1000, 256, 512, bytes),
        new TaskPlanner.Task(2000, 512, 768, bytes));
    }

    @Override
    public Long read(TaskPlanner.Task task, BooleanSupplier cancelled) {
      io.assertCurrent();
      events.add("read-" + task.firstRow());
      return task.firstRow();
    }

    @Override
    public Long decode(TaskPlanner.Task task, Long raw, BooleanSupplier cancelled) throws Exception {
      return raw + 1;
    }

    @Override
    public Long transform(TaskPlanner.Task task, Long decoded, BooleanSupplier cancelled) {
      return decoded * 2;
    }

    @Override
    public Long encode(TaskPlanner.Task task, Long transformed, BooleanSupplier cancelled) {
      return transformed + 10;
    }

    @Override
    public void write(TaskPlanner.Task task, Long encoded, BooleanSupplier cancelled) {
      io.assertCurrent();
      events.add("write-" + task.firstRow());
      values.add(encoded);
    }

    @Override
    public void close() {
      io.assertCurrent();
      closed = true;
    }
  }
}
