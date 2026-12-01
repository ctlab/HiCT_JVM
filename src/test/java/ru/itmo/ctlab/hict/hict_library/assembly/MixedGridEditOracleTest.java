package ru.itmo.ctlab.hict.hict_library.assembly;

import io.vertx.core.Vertx;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import ru.itmo.ctlab.hict.fixtures.ReinforcementHdf5Fixture;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.ChunkedFile;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.MatrixQueries.MatrixWithWeights;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.resolution.ResolutionDescriptor;
import ru.itmo.ctlab.hict.hict_library.domain.QueryLengthUnit;
import ru.itmo.ctlab.hict.hict_library.domain.ScaffoldDescriptor;
import ru.itmo.ctlab.hict.hict_library.history.EditJournal;
import ru.itmo.ctlab.hict.hict_server.handlers.fileop.FileOpHandlersHolder;
import ru.itmo.ctlab.hict.hict_server.sources.SourceRegistry;
import ru.itmo.ctlab.hict.hict_server.util.shareable.ShareableWrappers.ChunkedFileWrapper;

import java.io.ByteArrayOutputStream;
import java.io.StringReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

class MixedGridEditOracleTest {
  private static final int LENGTH = 120_000;
  private static final ResolutionDescriptor BP = ResolutionDescriptor.fromResolutionOrder(0);
  private static final long[] SEEDS = {34L, 431L, 99991L, 170751L, 665863L};
  @TempDir Path directory;

  @Test void incrementalMixedGridsMatchTheSameAgpInIndependentMapHandles() throws Exception {
    var random = new Random(1137);
    var contacts = new long[800][3];
    for (var contact : contacts) {
      int x = random.nextInt(LENGTH), y = random.nextInt(LENGTH);
      contact[0] = Math.min(x, y);
      contact[1] = Math.max(x, y);
      contact[2] = 1 + random.nextInt(100);
    }
    var primaryPath = fixture("hic", List.of(1_000L, 10_000L, 100_000L, 1_000_000L, 10_000_000L), contacts);
    var dotPath = fixture("dotplot", List.of(15L, 60L, 240L, 960L,
      1_000L, 10_000L, 100_000L, 1_000_000L, 10_000_000L), contacts);
    var modPath = fixture("moddotplot", List.of(120L, 720L, 6_000L, 60_000L), contacts);
    var fasta = directory.resolve("tiny.fa");
    var bases = new StringBuilder(">tiny\n");
    for (int i = 0; i < LENGTH; ++i) {
      bases.append("ACGT".charAt(random.nextInt(4)));
      if (i % 60 == 59) bases.append('\n');
    }
    Files.writeString(fasta, bases);
    var vertx = Vertx.vertx();
    try (var hic = open(primaryPath); var dot = open(dotPath); var mod = open(modPath);
         var freshHic = open(primaryPath); var freshDot = open(dotPath); var freshMod = open(modPath)) {
      var map = vertx.sharedData().<String, Object>getLocalMap("hict_server");
      map.put("chunkedFile", new ChunkedFileWrapper(hic));
      var registry = SourceRegistry.get(map);
      registry.add(handle("dot", SourceRegistry.Kind.DOTPLOT, dot));
      registry.add(handle("mod", SourceRegistry.Kind.MODDOTPLOT, mod));
      var pristine = hic.snapshotAssembly();
      var cleanHic = freshHic.snapshotAssembly();
      var cleanDot = freshDot.snapshotAssembly();
      var cleanMod = freshMod.snapshotAssembly();
      for (long seed : SEEDS) {
        var edits = new Random(seed);
        hic.restoreAssembly(pristine);
        for (int cut : new int[]{30_000, 60_000, 90_000}) {
          var last = hic.getAssemblyInfo().contigs().getLast().descriptor();
          hic.scaffoldingOperations().splitContigAtBp(last.getContigId(), cut - last.getOffsetInSourceFASTA());
        }
        var journal = new EditJournal<>(hic.snapshotAssembly());
        for (int step = 0; step < 200; ++step) {
          // Undo followed by redo exercises both directions without discarding the redo branch.
          int operation = step % 8 == 6 ? 6 : step % 8 == 7 ? 7 : (step + (int) (seed % 6)) % 6;
          long border = edit(hic, journal, edits, step, operation);
          try {
            FileOpHandlersHolder.synchronizeOverlayAssemblyForSharedState(map);
            var layout = hic.getAgpProcessor().getAssemblyAGPRecords().stream()
              .map(Object::toString).collect(Collectors.joining("\n", "", "\n"));
            refresh(freshHic, cleanHic, layout);
            refresh(freshDot, cleanDot, layout);
            refresh(freshMod, cleanMod, layout);
            compare(hic, freshHic, hic, freshHic, 1_000, 10_000, border, ProjectedMatrix.Reducer.COUNTS);
            compare(dot, freshDot, hic, freshHic, 15, 10_000, border, ProjectedMatrix.Reducer.PRESENCE);
            compare(mod, freshMod, hic, freshHic, 120, 6_000, border, ProjectedMatrix.Reducer.IDENTITY);
            compareSequence(hic, freshHic, fasta, border);
          } catch (AssertionError | Exception mismatch) {
            throw new AssertionError("Seed " + seed + ", step " + step + ", operation " + operation, mismatch);
          }
        }
      }
    } finally {
      vertx.close().toCompletionStage().toCompletableFuture().join();
    }
  }

  private Path fixture(String name, List<Long> levels, long[][] contacts) throws Exception {
    return ReinforcementHdf5Fixture.create(directory, name, levels, LENGTH, contacts);
  }

  private static ChunkedFile open(Path path) throws Exception {
    return new ChunkedFile(new ChunkedFile.ChunkedFileOptions(path, 1, 2));
  }

  private static SourceRegistry.SourceHandle handle(String name, SourceRegistry.Kind kind, ChunkedFile file) {
    return new SourceRegistry.SourceHandle(name, kind, file.getHdfFilePath().toString(), name,
      SourceRegistry.Half.FULL, new ChunkedFileWrapper(file), null, null);
  }

  private static void refresh(ChunkedFile fresh, ChunkedFile.AssemblySnapshot pristine, String agp) throws Exception {
    fresh.restoreAssembly(pristine);
    fresh.importAGPWithSharedBins(new StringReader(agp));
  }

  private static long edit(ChunkedFile map, EditJournal<ChunkedFile.AssemblySnapshot> journal, Random edits,
                           int step, int operation) {
    var contigs = map.getAssemblyInfo().contigs();
    var cuts = new ArrayList<Long>();
    long length = 0;
    cuts.add(0L);
    for (var contig : contigs) {
      length += contig.descriptor().getLengthBp();
      cuts.add(length);
    }
    int first = edits.nextInt(contigs.size());
    int second = Math.min(first + 1, contigs.size() - 1);
    long from = cuts.get(first), to = cuts.get(first + 1);
    long groupEnd = cuts.get(second + 1);
    var scaffolding = map.scaffoldingOperations();
    switch (operation) {
      case 0 -> scaffolding.reverseSelectionRangeBp(from, groupEnd);
      case 1 -> scaffolding.moveSelectionRangeBp(from, to, from == 0 ? length : 0, true);
      case 2 -> {
        var descriptor = contigs.get(first).descriptor();
        if (descriptor.getLengthBp() > 1)
          scaffolding.splitContigAtBp(descriptor.getContigId(), 1 + edits.nextLong(descriptor.getLengthBp() - 1));
      }
      case 3 -> scaffolding.scaffoldRegion(from, groupEnd, BP, QueryLengthUnit.BASE_PAIRS,
        id -> new ScaffoldDescriptor(id, "scaffold_" + step, 0));
      case 4 -> scaffolding.unscaffoldRegion(from, groupEnd, BP, QueryLengthUnit.BASE_PAIRS);
      case 5 -> {
        // Keep at least one source interval active when a scaffold spans this boundary.
        if (contigs.size() > 4) scaffolding.moveRegionToDebris(from, to, BP, QueryLengthUnit.BASE_PAIRS);
      }
      case 6, 7 -> {
        var target = journal.target(operation == 6 ? "undo" : "redo", null);
        map.restoreAssembly(journal.stateAt(target));
        journal.movedTo(target);
      }
      default -> throw new AssertionError(operation);
    }
    if (operation < 6) journal.append("Edit " + operation, map.snapshotAssembly());
    return from;
  }

  private static void compare(ChunkedFile live, ChunkedFile oracle, ChunkedFile primary, ChunkedFile freshPrimary,
                              long fine, long coarse, long border, ProjectedMatrix.Reducer reducer) {
    for (long resolution : new long[]{fine, coarse}) {
      var before = at(live, resolution);
      var after = at(oracle, resolution);
      var liveGrid = new AssemblyBinGrid(live, before);
      var freshGrid = new AssemblyBinGrid(oracle, after);
      var origin = Math.max(0, border / resolution - 2);
      for (long bin = origin; bin < origin + 8; ++bin)
        assertEquals(freshGrid.binAt(bin), liveGrid.binAt(bin), "Native bin at " + resolution);
      compareTiles(live.matrixQueries().getSubmatrix(before, origin, origin, origin + 8, origin + 8, true),
        oracle.matrixQueries().getSubmatrix(after, origin, origin, origin + 8, origin + 8, true));
    }
    var realGrid = at(primary, 1_000);
    var expectedGrid = at(freshPrimary, 1_000);
    var fineLive = at(live, fine);
    var fineFresh = at(oracle, fine);
    long origin = Math.max(0, border / 1_000 - 2);
    compareTiles(
      ProjectedMatrix.query(new AssemblyBinGrid(primary, realGrid), new AssemblyBinGrid(live, fineLive), live,
        realGrid, fineLive, origin, origin, origin + 4, origin + 4, reducer),
      ProjectedMatrix.query(new AssemblyBinGrid(freshPrimary, expectedGrid), new AssemblyBinGrid(oracle, fineFresh), oracle,
        expectedGrid, fineFresh, origin, origin, origin + 4, origin + 4, reducer));
  }

  private static ResolutionDescriptor at(ChunkedFile file, long bp) {
    return ResolutionDescriptor.fromResolutionOrder(file.getResolutionToIndex().get(bp));
  }

  private static void compareTiles(MatrixWithWeights actual, MatrixWithWeights expected) {
    assertEquals(expected.matrix().rows(), actual.matrix().rows());
    assertEquals(expected.matrix().cols(), actual.matrix().cols());
    assertArrayEquals(expected.rowWeights(), actual.rowWeights());
    assertArrayEquals(expected.colWeights(), actual.colWeights());
    for (int y = 0; y < expected.matrix().rows(); ++y) {
      for (int x = 0; x < expected.matrix().cols(); ++x) {
        assertEquals(expected.isComputed(y, x), actual.isComputed(y, x));
        assertEquals(expected.matrix().getAsDouble(y, x), actual.matrix().getAsDouble(y, x), 0.0);
      }
    }
  }

  private static void compareSequence(ChunkedFile live, ChunkedFile fresh, Path fasta, long border) throws Exception {
    var left = SequenceTrackProjection.capture(live, false);
    var right = SequenceTrackProjection.capture(fresh, false);
    assertEquals(right.length(), left.length());
    long from = Math.clamp(border - 15, 0, left.length() - 1);
    long to = Math.min(left.length(), from + 32);
    var expected = right.window(from, to).stream().map(MixedGridEditOracleTest::sourceInterval).toList();
    assertEquals(expected, left.window(from, to).stream().map(MixedGridEditOracleTest::sourceInterval).toList());
    var searchHit = new AssemblySequenceSnapshot(List.of(
      new AssemblySequenceSnapshot.Fragment("tiny", LENGTH / 4 - 32, LENGTH / 4 + 32, false)));
    assertEquals(AssemblySequenceSnapshot.capture(fresh).project(searchHit),
      AssemblySequenceSnapshot.capture(live).project(searchHit));
    var actualBases = new ByteArrayOutputStream();
    var expectedBases = new ByteArrayOutputStream();
    live.getFastaProcessor().writeInterval(fasta, actualBases, from, to, "window");
    fresh.getFastaProcessor().writeInterval(fasta, expectedBases, from, to, "window");
    assertArrayEquals(expectedBases.toByteArray(), actualBases.toByteArray());
  }

  private static List<Object> sourceInterval(SequenceTrackProjection.Piece piece) {
    return List.of(piece.start(), piece.end(), piece.source(), piece.sourceStart(), piece.sourceEnd(), piece.reversed());
  }
}
