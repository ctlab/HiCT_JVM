package ru.itmo.ctlab.hict.hict_library.assembly;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import ru.itmo.ctlab.hict.fixtures.ReinforcementHdf5Fixture;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.ChunkedFile;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.resolution.ResolutionDescriptor;
import ru.itmo.ctlab.hict.hict_library.domain.QueryLengthUnit;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class AssemblyBinGridTest {
  @TempDir Path directory;

  @Test
  void projectsPartialAndNonNestedBinsThroughReversalAndSplit() throws Exception {
    final var primaryPath = ReinforcementHdf5Fixture.create(directory, "primary", List.of(4L, 10L));
    final var secondaryPath = ReinforcementHdf5Fixture.create(directory, "secondary", List.of(3L, 7L));
    try (var primary = new ChunkedFile(new ChunkedFile.ChunkedFileOptions(primaryPath, 1, 2));
         var secondary = new ChunkedFile(new ChunkedFile.ChunkedFileOptions(secondaryPath, 1, 2))) {
      final var primaryLevel = ResolutionDescriptor.fromBpResolution(4, primary);
      final var secondaryLevel = ResolutionDescriptor.fromBpResolution(3, secondary);
      final var secondaryGrid = new AssemblyBinGrid(secondary, secondaryLevel);
      final var region = new AssemblyAnalysisPlan.Region(1, 16);
      final var estimate = AssemblyAnalysisPlan.estimate(secondary, List.of(3L, 7L), region, region);
      final var analysis = AssemblyAnalysisPlan.capture(secondary, List.of(3L, 7L), region, region);
      final long actualCells = analysis.levels().stream().mapToLong(l -> (long) l.rows().size() * l.columns().size()).sum();
      org.junit.jupiter.api.Assertions.assertTrue(estimate.cells() >= actualCells);
      org.junit.jupiter.api.Assertions.assertTrue(estimate.outputBytes() >= actualCells * 3 * Long.BYTES);
      final var initial = new AssemblyBinGrid(primary, primaryLevel);
      assertEquals(List.of(new AssemblyBinGrid.Overlap(0, 3, 3), new AssemblyBinGrid.Overlap(1, 1, 3)),
        overlaps(secondaryGrid, initial.binAt(0)));
      assertEquals(List.of(new AssemblyBinGrid.Overlap(5, 1, 2)), overlaps(secondaryGrid, initial.binAt(4)));
      assertNull(initial.binAt(-1));
      assertNull(initial.binAt(5));
      final var counts = ProjectedMatrix.query(initial, secondaryGrid, secondary, primaryLevel, secondaryLevel,
        0, 0, 5, 5, ProjectedMatrix.Reducer.COUNTS).matrix();
      double total = 0;
      for (int r = 0; r < counts.rows(); r++) {
        for (int c = 0; c < counts.cols(); c++) total += counts.getAsDouble(r, c);
      }
      assertEquals(32, total, 1e-9);
      assertEquals(2.75, counts.getAsDouble(4, 4), 1e-9);
      final var identity = ProjectedMatrix.query(initial, secondaryGrid, secondary, primaryLevel, secondaryLevel,
        4, 4, 5, 5, ProjectedMatrix.Reducer.IDENTITY).matrix();
      assertEquals(11, identity.getAsDouble(0, 0));
      final var presence = ProjectedMatrix.query(initial, secondaryGrid, secondary, primaryLevel, secondaryLevel,
        4, 4, 5, 5, ProjectedMatrix.Reducer.PRESENCE).matrix();
      assertEquals(1, presence.getAsDouble(0, 0));

      primary.getScaffoldingOperations().splitContigAtBin(8,
        ResolutionDescriptor.fromResolutionOrder(0), QueryLengthUnit.BASE_PAIRS);
      final var split = new AssemblyBinGrid(primary, primaryLevel);
      // Native Split removes the selected 4 bp bin from the assembly.
      assertEquals(overlaps(secondaryGrid, initial.binAt(3)), overlaps(secondaryGrid, split.binAt(2)));
      assertNull(split.binAt(4));
      final var right = primary.getAssemblyInfo().contigs().getLast().descriptor();
      // Legacy split retains both coarse ATU bins, including the one starting
      // at source bp zero. Report that ownership verbatim, not a guessed -2.
      assertEquals(java.util.Map.of(10L, -12L), primary.firstOwnedBinOffsets(right));
      final var legacy = ru.itmo.ctlab.hict.hict_server.dto.response.assembly.AssemblyInfoDTO.generateFromChunkedFile(primary);
      assertEquals(java.util.Map.of(10L, -12L), legacy.contigDescriptors().getLast().contigBinOffsets());
      final var compact = new io.vertx.core.json.JsonObject(io.vertx.core.json.Json.encode(
        ru.itmo.ctlab.hict.hict_server.dto.response.assembly.CompactAssemblyInfoDTO.response(primary, 1, "compact-v1")));
      assertEquals(-12L, compact.getJsonObject("assemblyInfo").getJsonObject("contigBinOffsets")
        .getJsonObject(Integer.toString(right.getContigId())).getLong("10"));

      primary.getScaffoldingOperations().reverseSelectionRangeBp(0, ReinforcementHdf5Fixture.LENGTH - 4);
      final var reversed = new AssemblyBinGrid(primary, primaryLevel);
      assertEquals(new AssemblyBinGrid.Bin("tiny", 16, 17, 0, true), reversed.binAt(0));
      assertEquals(overlaps(secondaryGrid, initial.binAt(4)), overlaps(secondaryGrid, reversed.binAt(0)));
      assertEquals(overlaps(secondaryGrid, initial.binAt(0)), overlaps(secondaryGrid, reversed.binAt(3)));
    }
  }

  @Test
  void identicalReversedGridsKeepTheSameSignalsAndWeightsAsIntervalProjection() throws Exception {
    final var path = ReinforcementHdf5Fixture.create(directory, "reversed", List.of(4L, 10L));
    try (var file = new ChunkedFile(new ChunkedFile.ChunkedFileOptions(path, 1, 2))) {
      file.getScaffoldingOperations().reverseSelectionRangeBp(0, ReinforcementHdf5Fixture.LENGTH);
      final var level = ResolutionDescriptor.fromBpResolution(4, file);
      final var grid = new AssemblyBinGrid(file, level);
      for (var reducer : ProjectedMatrix.Reducer.values()) {
        final var aligned = ProjectedMatrix.query(grid, grid, file, level, level, 0, 0, 5, 5, reducer);
        // Including a pixel outside the grid forces interval projection with padding.
        final var padded = ProjectedMatrix.query(grid, grid, file, level, level, -1, -1, 5, 5, reducer);
        for (int row = 0; row < 5; row++) {
          assertEquals(padded.rowWeights()[row + 1], aligned.rowWeights()[row], 1e-9);
          assertEquals(padded.colWeights()[row + 1], aligned.colWeights()[row], 1e-9);
          for (int column = 0; column < 5; column++) {
            assertEquals(padded.matrix().getAsDouble(row + 1, column + 1),
              aligned.matrix().getAsDouble(row, column), 1e-9);
          }
        }
      }
    }
  }

  private static List<AssemblyBinGrid.Overlap> overlaps(AssemblyBinGrid grid, AssemblyBinGrid.Bin bin) {
    final var result = new ArrayList<AssemblyBinGrid.Overlap>();
    grid.overlaps(bin, result::add);
    return result;
  }
}
