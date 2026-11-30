package ru.itmo.ctlab.hict.hict_library.converters.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static ru.itmo.ctlab.hict.hict_library.converters.engine.ConversionResources.MIB;

import java.util.List;
import org.junit.jupiter.api.Test;

class TaskPlannerTest {
  @Test
  void clampsHeapBudgetAndTaskSize() {
    assertEquals(563 * MIB + MIB / 5, ConversionResources.clampBudget(Long.MAX_VALUE, 1024 * MIB));
    assertEquals(16 * MIB, ConversionResources.clampBudget(16 * MIB, 1024 * MIB));
    assertThrows(IllegalArgumentException.class, () -> ConversionResources.clampBudget(16 * MIB, 256 * MIB));
    assertEquals(4 * MIB, new ConversionResources(4, 12 * MIB).preferredTaskBytes());
    assertEquals(512 * MIB, new ConversionResources(1, 2048 * MIB).preferredTaskBytes());
  }

  @Test
  void plansLargerResolutionBeforeSmallerAndKeepsStripeBoundaries() {
    final var resources = new ConversionResources(4, 12 * MIB);
    final var small = new TaskPlanner.Source(1000, 512, row -> row * 1024);
    final var large = new TaskPlanner.Source(100, 600, row -> row * 8192);
    final var tasks = TaskPlanner.plan(List.of(small, large), resources);
    assertEquals(List.of(
      new TaskPlanner.Task(100, 0, 512, 4 * MIB),
      new TaskPlanner.Task(100, 512, 600, 88 * 8192),
      new TaskPlanner.Task(1000, 0, 512, 512 * 1024)), tasks);
  }

  @Test
  void splitsHeavyStripeIntoContiguousRowRanges() {
    final var resources = new ConversionResources(4, 12 * MIB);
    final var source = new TaskPlanner.Source(100, 260, row -> row * 100_000);
    final var tasks = TaskPlanner.plan(List.of(source), resources);
    long next = 0;
    long bytes = 0;
    for (final var task : tasks) {
      assertEquals(next, task.firstRow());
      assertTrue(task.endRow() > task.firstRow());
      assertTrue(task.estimatedBytes() <= resources.preferredTaskBytes());
      assertTrue(task.firstRow() >= 256 || task.endRow() <= 256);
      next = task.endRow();
      bytes += task.estimatedBytes();
    }
    assertEquals(source.rowCount(), next);
    assertEquals(26_000_000, bytes);
    assertTrue(tasks.stream().anyMatch(task -> task.firstRow() == 256));
  }

  @Test
  void acceptsOneHeavyRowWithinBudgetAndRejectsAnOverBudgetRow() {
    final var resources = new ConversionResources(4, 8 * MIB);
    final var heavy = new TaskPlanner.Source(100, 1, row -> row * 6 * MIB);
    assertEquals(List.of(new TaskPlanner.Task(100, 0, 1, 6 * MIB)),
      TaskPlanner.plan(List.of(heavy), resources));
    final var tooLarge = new TaskPlanner.Source(100, 1, row -> row * 9 * MIB);
    assertThrows(IllegalArgumentException.class, () -> TaskPlanner.plan(List.of(tooLarge), resources));
  }
}
