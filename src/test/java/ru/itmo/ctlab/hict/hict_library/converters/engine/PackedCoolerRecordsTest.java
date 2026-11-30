package ru.itmo.ctlab.hict.hict_library.converters.engine;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class PackedCoolerRecordsTest {
  @TempDir
  Path work;

  @Test
  void sortsUnsignedKeysAndSumsDuplicatesAfterAnExactSpillRoundTrip() throws Exception {
    final var input = new PackedCoolerRecords(1);
    final long later = PackedCoolerRecords.key(0x8000_0000L, 0x8000_0001L);
    final long early = PackedCoolerRecords.key(3, 8);
    input.add(later, Long.MIN_VALUE);
    input.add(early, 2);
    input.add(early, -9);
    input.add(later, Long.MAX_VALUE);
    final var decoded = new PackedCoolerRecords(input.size());
    decoded.addRun(input.encode(() -> false), () -> false);
    decoded.sortAndCompact(() -> false);
    assertEquals(2, decoded.size());
    assertEquals(early, decoded.keyAt(0));
    assertEquals(-7, decoded.countAt(0));
    assertEquals(later, decoded.keyAt(1));
    assertEquals(-1, decoded.countAt(1));
  }

  @Test
  void splitsAnOversizedSpilledBandWithoutSeparatingDuplicates() throws Exception {
    final var store = new CoolerSpillBands(work, 0);
    final var blocked = store.create();
    for (final long cursor : List.of(21L, 4L, 33L, 21L, 4L, 16L)) {
      final var one = new PackedCoolerRecords(1);
      one.add(PackedCoolerRecords.key(2, cursor), 3);
      store.append(blocked, one.encode(() -> false));
    }
    assertTrue(store.spillBytes() > 0);
    final var bands = new ArrayList<CoolerSpillBands.Band>();
    store.splitOversized(blocked, 2, bands, () -> false);
    final var positions = new ArrayList<Long>();
    final var counts = new ArrayList<Long>();
    for (final var band : bands) {
      assertTrue(band.records() <= 2);
      final var decoded = new PackedCoolerRecords((int) band.records());
      for (final var run : store.read(band)) {
        decoded.addRun(run, () -> false);
      }
      decoded.sortAndCompact(() -> false);
      for (int index = 0; index < decoded.size(); index++) {
        positions.add(PackedCoolerRecords.column(decoded.keyAt(index)));
        counts.add(decoded.countAt(index));
      }
      store.discard(band);
    }
    assertEquals(List.of(4L, 16L, 21L, 33L), positions);
    assertEquals(List.of(6L, 3L, 6L, 3L), counts);
    assertEquals(0, store.spillBytes());
  }
}
