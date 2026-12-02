package ru.itmo.ctlab.hict.hict_library.util;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class SequenceProcessingThreadsTest {
  @Test
  void distinguishesAllAutoAndExplicitModes() {
    final int available = ProcessingThreads.available();
    assertEquals(new SequenceProcessingThreads.Selection(-1, available, "all-allocated"),
      SequenceProcessingThreads.resolve(-1, "HICT_TEST_SEQUENCE_THREADS", 3));
    assertEquals(new SequenceProcessingThreads.Selection(0, Math.min(available, 3), "auto"),
      SequenceProcessingThreads.resolve(0, "HICT_TEST_SEQUENCE_THREADS", 3));
    assertEquals(new SequenceProcessingThreads.Selection(2, Math.min(available, 2), "explicit"),
      SequenceProcessingThreads.resolve(2, "HICT_TEST_SEQUENCE_THREADS", 100));
  }

  @Test
  void rejectsUnsupportedNegativeValues() {
    assertThrows(IllegalArgumentException.class,
      () -> SequenceProcessingThreads.resolve(-2, "HICT_TEST_SEQUENCE_THREADS", 1));
  }

  @Test
  void smallModDotPlotUsesMoreBlocksWithTheSameAllocationEachTime() {
    var work = SequenceProcessingThreads.blockWork(201, 201, 12);
    assertEquals(new SequenceProcessingThreads.Work(32, 49), work);
    for (int repeat = 0; repeat < 5; repeat++) {
      assertEquals(work, SequenceProcessingThreads.blockWork(201, 201, 12));
    }
    assertEquals(new SequenceProcessingThreads.Work(128, 64), SequenceProcessingThreads.blockWork(1004, 1004, 12));
    assertEquals(new SequenceProcessingThreads.Work(32, 4), SequenceProcessingThreads.blockWork(33, 33, 12));
    var selection = new SequenceProcessingThreads.Selection(-1, 12, "all-allocated");
    assertEquals("all 12 allocated CPUs requested", SequenceProcessingThreads.requestedDescription(selection, 12));
  }

  @Test
  void reportsOnlyConcurrencyThatIndependentTasksCanUse() {
    final var requested = new SequenceProcessingThreads.Selection(-1, 24, "all-allocated");
    assertEquals(new SequenceProcessingThreads.Selection(-1, 3, "all-allocated"),
      SequenceProcessingThreads.boundToTasks(requested, 3));
    assertEquals(new SequenceProcessingThreads.Selection(-1, 1, "all-allocated"),
      SequenceProcessingThreads.boundToTasks(requested, 0));
  }
}
