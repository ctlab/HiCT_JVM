package ru.itmo.ctlab.hict.hict_library.converters.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static ru.itmo.ctlab.hict.hict_library.converters.engine.ConversionResources.MIB;

import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.ArrayList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(10)
class MemoryGovernorTest {
  @Test
  void reportsThePeakBetweenPeriodicSamplesWhenTheGovernorCloses() throws Exception {
    final var reports = new ArrayList<String>();
    try (var governor = new MemoryGovernor(new ConversionResources(2, 1000), reports::add, false);
         var first = governor.acquire(300, () -> false);
         var second = governor.acquire(400, () -> false)) {
      assertEquals(700, governor.snapshot().inflightBytes());
    }
    assertTrue(reports.getLast().contains("inflight=0"));
    assertTrue(reports.getLast().endsWith("peakReserved=700"));
  }

  @Test
  void measuresHeapPressureAgainstTheTotalBudgetWhenTheCacheHasAReservation() {
    final var conversion = new ConversionResources(4, 1000);
    try (var governor = new MemoryGovernor(conversion.withTaskBudget(400), ignored -> {}, false)) {
      governor.afterGc(680);
      assertEquals(400, governor.snapshot().limitBytes());
      governor.afterGc(900);
      assertEquals(200, governor.snapshot().limitBytes());
    }
  }
  @Test
  void shrinksAndGrowsFairlyAndRunsAnOversizeTaskAlone() throws Exception {
    final var workers = Executors.newFixedThreadPool(2, Thread.ofPlatform().daemon().factory());
    try (var governor = new MemoryGovernor(new ConversionResources(4, 12 * MIB), ignored -> {}, false)) {
      final var initial = governor.acquire(4 * MIB, () -> false);
      governor.afterGc(11 * MIB);
      assertEquals(6 * MIB, governor.snapshot().limitBytes());

      final var oversized = workers.submit(() -> governor.acquire(7 * MIB, () -> false));
      awaitWaiters(governor, 1);
      final var smaller = workers.submit(() -> governor.acquire(MIB, () -> false));
      awaitWaiters(governor, 2);
      assertFalse(oversized.isDone());
      assertFalse(smaller.isDone());

      initial.close();
      try (var large = oversized.get(2, TimeUnit.SECONDS)) {
        assertEquals(7 * MIB, governor.snapshot().inflightBytes());
        assertFalse(smaller.isDone());
        governor.afterGc(3 * MIB);
        assertEquals(10 * MIB, governor.snapshot().limitBytes());
        try (var small = smaller.get(2, TimeUnit.SECONDS)) {
          assertEquals(8 * MIB, governor.snapshot().inflightBytes());
          assertTrue(governor.snapshot().inflightBytes() <= governor.snapshot().budgetBytes());
        }
      }
      assertEquals(0, governor.snapshot().inflightBytes());
    } finally {
      workers.shutdownNow();
    }
  }

  @Test
  void cancelsWaitingTaskAndPreservesHardBudget() throws Exception {
    final var worker = Executors.newSingleThreadExecutor(Thread.ofPlatform().daemon().factory());
    final var cancel = new AtomicBoolean();
    try (var governor = new MemoryGovernor(new ConversionResources(1, 8 * MIB), ignored -> {}, false)) {
      assertThrows(IllegalArgumentException.class, () -> governor.acquire(8 * MIB + 1, () -> false));
      try (var held = governor.acquire(8 * MIB, () -> false)) {
        final var waiting = worker.submit(() -> governor.acquire(MIB, cancel::get));
        awaitWaiters(governor, 1);
        cancel.set(true);
        final var failure = assertThrows(ExecutionException.class, () -> waiting.get(2, TimeUnit.SECONDS));
        assertInstanceOf(CancellationException.class, failure.getCause());
        assertEquals(0, governor.snapshot().waitingTasks());
        assertEquals(8 * MIB, governor.snapshot().inflightBytes());
      }
      assertEquals(0, governor.snapshot().inflightBytes());
    } finally {
      worker.shutdownNow();
    }
  }

  private static void awaitWaiters(MemoryGovernor governor, int expected) throws InterruptedException {
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
    while (governor.snapshot().waitingTasks() < expected && System.nanoTime() < deadline) {
      Thread.sleep(10);
    }
    assertEquals(expected, governor.snapshot().waitingTasks());
  }
}
