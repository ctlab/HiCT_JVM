package ru.itmo.ctlab.hict.hict_library.assembly;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import ru.itmo.ctlab.hict.fixtures.ReinforcementHdf5Fixture;
import ru.itmo.ctlab.hict.hict_library.assembly.AssemblyAnalysisPlan.Region;
import ru.itmo.ctlab.hict.hict_library.assembly.AssemblyAnalysisPlan.RegionBounds;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.ChunkedFile;
import ru.itmo.ctlab.hict.hict_library.history.EditJournal;

import java.nio.file.Path;
import java.util.List;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertEquals;

class DotplotCoverageFragmentsTest {
  @TempDir Path directory;

  @Test void fortyKilobasesOfCoverageAcrossTheBoundarySplitAndRejoinOnUndo() throws Exception {
    long start = 17_000_000L;
    long border = 105_000_000L;
    long window = 20_000L;
    long level = 1_000L;
    var path = ReinforcementHdf5Fixture.create(directory, "border", List.of(1_000_000L), 115_000_000,
      new long[][] { {0, 0, 1} });
    try (var map = new ChunkedFile(new ChunkedFile.ChunkedFileOptions(path, 1, 2))) {
      map.scaffoldingOperations().splitContigAtBp(0, start);
      int right = map.getAssemblyInfo().contigs().getLast().descriptor().getContigId();
      map.scaffoldingOperations().splitContigAtBp(right, border - start);
      var history = new EditJournal<>(map.snapshotAssembly());
      // Source bins are laid out in 256-bin stripes at a synthetic level.
      var rowKeys = LongStream.range((border - window) / level, (border + window) / level)
        .map(bin -> (bin / 256) << 32 | bin % 256).toArray();
      var columnKeys = LongStream.range(border / level, (border + window) / level)
        .map(bin -> (bin / 256) << 32 | bin % 256).toArray();
      var axes = List.of(rowKeys, columnKeys);
      var column = new RegionBounds(border, border + window, false, List.of(new Region(border, border + window)));
      var before = new RegionBounds(border - window, border + window, false,
        List.of(new Region(border - window, border + window)));
      assertEquals(List.of(before, column), AssemblyAnalysisPlan.currentBounds(map, level, axes));

      map.scaffoldingOperations().reverseSelectionRangeBp(start, border);
      history.append("Reverse", map.snapshotAssembly());
      var after = new RegionBounds(start, border + window, true,
        List.of(new Region(start, start + window), new Region(border, border + window)));
      assertEquals(List.of(after, column), AssemblyAnalysisPlan.currentBounds(map, level, axes));

      var undone = history.target("undo", null);
      map.restoreAssembly(history.stateAt(undone));
      history.movedTo(undone);
      assertEquals(List.of(before, column), AssemblyAnalysisPlan.currentBounds(map, level, axes));

      var redone = history.target("redo", null);
      map.restoreAssembly(history.stateAt(redone));
      assertEquals(List.of(after, column), AssemblyAnalysisPlan.currentBounds(map, level, axes));
    }
  }
}
