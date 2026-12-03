package ru.itmo.ctlab.hict.hict_server.handlers.conversion;

import ch.systemsx.cisd.hdf5.HDF5Factory;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.ChunkedFile;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.hdf5.HDF5LibraryInitializer;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.resolution.ResolutionDescriptor;
import ru.itmo.ctlab.hict.hict_library.converters.ConversionOptions;
import ru.itmo.ctlab.hict.hict_library.visualization.SimpleVisualizationOptions;
import ru.itmo.ctlab.hict.hict_library.visualization.colormap.gradient.SimpleLinearGradient;
import ru.itmo.ctlab.hict.hict_server.util.ProcessTree;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class HictkConversionPipelineTest {
  @Test
  void automaticZoomifyReportsCompletedLevelsFromTheToolPlan() {
    var state = new HictkConversionPipeline.ZoomifyProgressState(0);
    assertTrue(state.onLogLine("[info]: coarsening cooler at /input map.mcool::/resolutions/50 3 times (50 -> 50 -> 100 -> 250)").isEmpty());
    assertEquals("Copying resolution 50", state.onLogLine("[info]: copying 50 resolution from /input.mcool").orElseThrow());
    assertEquals(0.0, state.progress());
    assertEquals("Generating resolution 100", state.onLogLine("[info]: generating 100 resolution from 50 (2x)").orElseThrow());
    assertEquals(1.0 / 3.0, state.progress());
    state.onLogLine("[info]: generating 100 resolution from 50 (2x)");
    assertEquals(1.0 / 3.0, state.progress());
    state.onLogLine("[info]: generating 250 resolution from 50 (5x)");
    assertEquals(2.0 / 3.0, state.progress());
  }

  @Test
  void zoomifyProgressDoesNotClaimCompletionOnAStartMarker() {
    var unknown = new HictkConversionPipeline.ZoomifyProgressState(0);
    var declared = new HictkConversionPipeline.ZoomifyProgressState(2);
    for (var state : List.of(unknown, declared)) {
      state.onLogLine("[info]: generating 100 resolution from 50");
      assertEquals(0.0, state.progress());
      state.onLogLine("[info]: generating 250 resolution from 50");
      state.onLogLine("[info]: generating 500 resolution from 50");
    }
    assertEquals(0.0, unknown.progress());
    assertEquals(0.5, declared.progress());
  }

  @Test
  void overallProgressIncludesTheBudgetForStagesThatHaveNotStarted() {
    var plan = List.of(
      new HictkConversionPipeline.StageDefinition("metadata", "Metadata", 2),
      new HictkConversionPipeline.StageDefinition("zoomify", "Zoomify", 3),
      new HictkConversionPipeline.StageDefinition("import_hict", "Import", 5));
    var lines = new ArrayList<String>();
    HictkConversionPipeline.emitStage(lines::add, plan, "metadata", 1, "Ready");
    HictkConversionPipeline.emitStage(lines::add, plan, "zoomify", 0, "Starting");
    HictkConversionPipeline.emitStage(lines::add, plan, "zoomify", 0.5, "Halfway");
    HictkConversionPipeline.emitStage(lines::add, plan, "zoomify", 1, "Ready");
    HictkConversionPipeline.emitStage(lines::add, plan, "import_hict", 0, "Starting");
    HictkConversionPipeline.emitStage(lines::add, plan, "import_hict", 1, "Ready");
    assertEquals(List.of("0.2000", "0.2000", "0.3500", "0.5000", "0.5000", "1.0000"),
      lines.stream().map(line -> line.split(" overall=")[1].split(" ")[0]).toList());
  }

  @TempDir
  Path tempDir;

  @Test
  void iceWeightsFollowTheSameBinsAfterPermutation() throws Exception {
    final var manager = new ExternalToolchainManager();
    org.junit.jupiter.api.Assumptions.assumeTrue(manager.inspect().hictkAvailable(), "hictk unavailable");
    final var hictk = manager.requireHictkToolchain().hictkCommand().toString();
    final int bins = 24;
    final var sizes = Files.writeString(tempDir.resolve("ice.chrom.sizes"), "test\t24000\n");
    final var original = new ArrayList<IcePixel>();
    final var reordered = new ArrayList<IcePixel>();
    for (int first = 0; first < bins; first++) {
      for (int second = first; second < bins; second++) {
        final int weight = (first + 2) * (second + 5) % 57 + 1;
        original.add(new IcePixel(first, second, weight));
        final int a = permuteIceBin(first, bins);
        final int b = permuteIceBin(second, bins);
        reordered.add(new IcePixel(Math.min(a, b), Math.max(a, b), weight));
      }
    }
    final double[] weights = runIceFixture(original, hictk, sizes, "original");
    final double[] reorderedWeights = runIceFixture(reordered, hictk, sizes, "reordered");
    assertEquals(bins, weights.length);
    for (int index = 0; index < bins; index++) {
      assertTrue(Double.isFinite(weights[index]));
      assertEquals(weights[index], reorderedWeights[permuteIceBin(index, bins)], 1e-9);
    }
  }

  private static int permuteIceBin(int index, int bins) {
    return (index * 7 + 5) % bins;
  }

  private double[] runIceFixture(List<IcePixel> rows, String hictk, Path sizes, String name) throws Exception {
    final var input = tempDir.resolve(name + ".coo");
    final var output = tempDir.resolve(name + ".cool");
    rows.sort(Comparator.comparingInt(IcePixel::row).thenComparingInt(IcePixel::column));
    Files.write(input, rows.stream().map(pixel -> pixel.row() + "\t" + pixel.column() + "\t" + pixel.count()).toList());
    // A diagonal-distance mask depends on the bin order, so disable it for this permutation test.
    for (final var command : List.of(
      List.of(hictk, "load", input.toString(), output.toString(), "--chrom-sizes", sizes.toString(), "--bin-size", "1000", "--format", "coo"),
      List.of(hictk, "balance", "ice", output.toString(), "--ignore-diags", "0", "--mad-max", "0",
        "--tolerance", "1e-15", "--create-weight-link", "--in-memory")
    )) {
      final var log = tempDir.resolve(name + ".log");
      final Process process = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log.toFile()).start();
      try {
        assertTrue(process.waitFor(30, TimeUnit.SECONDS), "hictk exceeded the fixture timeout");
        assertEquals(0, process.exitValue(), Files.readString(log));
      } finally {
        ProcessTree.stop(process);
      }
    }
    try (var reader = HDF5Factory.openForReading(output.toFile())) {
      return reader.float64().readArray("/bins/weight");
    }
  }

  private record IcePixel(int row, int column, int count) {}

  @Test
  void importsCompressed4dnPairsUsingDefaultAndExplicitBinSizes() throws Exception {
    final var manager = new ExternalToolchainManager();
    org.junit.jupiter.api.Assumptions.assumeTrue(manager.inspect().hictkAvailable(), "hictk unavailable");
    final var input = tempDir.resolve("input.pairs.gz");
    try (var compressed = new java.util.zip.GZIPOutputStream(Files.newOutputStream(input))) {
      compressed.write("""
        ## pairs format v1.0.0
        #chromsize: chr1 20000
        #columns: readID chr1 pos1 chr2 pos2 strand1 strand2
        r1\tchr1\t9500\tchr1\t1\t+\t-
        """.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }
    for (final long expected : List.of(1000L, 2000L)) {
      final var output = tempDir.resolve("pairs-" + expected + ".hict.hdf5");
      final var opts = new ConversionOptions(input, output, List.of(expected), 4, 6,
        ConversionOptions.CompressionAlgorithm.DEFLATE, "", false, 2, true, true, false, false, ConversionOptions.ExportMode.AUTO);
      final var load = expected == 1000L ? HictkLoadOptions.EMPTY : new HictkLoadOptions(null, null, expected, false, false);
      new HictkConversionPipeline(manager).convert(ConversionDirection.PAIRS_TO_HICT, opts,
        manager.requireHictkToolchain(), ignored -> {}, ignored -> {}, () -> false, load);
      try (var file = new ChunkedFile(new ChunkedFile.ChunkedFileOptions(output, 1, 2))) {
        assertTrue(file.getResolutionsList().contains(expected));
        assertEquals(20000L, file.getAssemblyInfo().contigs().getFirst().descriptor().getLengthBp());
      }
    }
  }

  @Test
  void preservesExistingWeightsAndReopensWeightedTilesAfterBuildingThePyramid() throws Exception {
    final var manager = new ExternalToolchainManager();
    org.junit.jupiter.api.Assumptions.assumeTrue(manager.inspect().hictkAvailable(), "hictk payload unavailable on this platform");
    final var toolchain = manager.requireHictkToolchain();
    final var hictk = toolchain.hictkCommand();
    org.junit.jupiter.api.Assumptions.assumeTrue(hictk != null, "hictk payload unavailable on this platform");
    final var chroms = Files.writeString(tempDir.resolve("chrom.sizes"), "test\t12000\n");
    final var pixels = Files.writeString(tempDir.resolve("pixels.tsv"), "0\t0\t10\n0\t1\t5\n1\t1\t10\n2\t2\t10\n");
    final var single = tempDir.resolve("input.cool");
    final var multiple = tempDir.resolve("input.mcool");
    final var log = tempDir.resolve("hictk.log");
    for (var command : List.of(
      List.of(hictk.toString(), "load", pixels.toString(), single.toString(), "--chrom-sizes", chroms.toString(), "--bin-size", "1000", "--format", "coo"),
      List.of(hictk.toString(), "zoomify", single.toString(), multiple.toString(), "--resolutions", "1000", "2000")
    )) {
      final var process = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log.toFile()).start();
      try {
        assertTrue(process.waitFor(30, java.util.concurrent.TimeUnit.SECONDS), "hictk fixture creation timed out");
        assertEquals(0, process.exitValue(), Files.readString(log));
      } finally { ProcessTree.stop(process); }
    }
    final var sourceWeights = java.util.Map.of(
      1000L, new double[]{0.5, 1.5, Double.NaN, Double.NaN, 1, 1, 1, 1, 1, 1, 1, 1},
      2000L, new double[]{0.75, Double.NaN, 1, 1, 1, 1});
    HDF5LibraryInitializer.initializeHDF5Library();
    try (var writer = HDF5Factory.open(multiple.toFile())) {
      sourceWeights.forEach((resolution, weights) ->
        writer.float64().writeArray("/resolutions/" + resolution + "/bins/weight", weights));
    }
    final var output = tempDir.resolve("output.hict.hdf5");
    final var logs = new ArrayList<String>();
    new HictkConversionPipeline(manager).convertCoolerToHictWithPyramid(
      new ConversionOptions(
        multiple, output, List.of(1000L, 2000L, 4000L), 4, 6,
        ConversionOptions.CompressionAlgorithm.DEFLATE,
        "", false, 2, true, true, true, false,
        ConversionOptions.ExportMode.AUTO),
      toolchain, logs::add, ignored -> {}, () -> false);
    try (var file = new ChunkedFile(
      new ChunkedFile.ChunkedFileOptions(output, 1, 2))) {
      assertTrue(file.getResolutionsList().containsAll(List.of(1000L, 2000L, 4000L)));
      assertEquals(12000L, file.getAssemblyInfo().contigs().getFirst().descriptor().getLengthBp());
      final var options = new SimpleVisualizationOptions(-1, -1, true, false, false,
        new SimpleLinearGradient(32, java.awt.Color.WHITE, java.awt.Color.RED, 0, 10));
      sourceWeights.forEach((bp, weights) -> {
        final var resolution = ResolutionDescriptor.fromBpResolution(bp, file);
        final var reopened = file.matrixQueries().getSubmatrix(resolution, 0, 0, weights.length, weights.length, true);
        assertArrayEquals(weights, reopened.rowWeights());
        assertArrayEquals(weights, reopened.colWeights());
        assertTrue(file.tileVisualizationProcessor().processDisplaySignal(reopened, options, null).values()[0][0] > 0);
      });
      assertEquals(3, file.getCoolerWeightsNaNCount().get());
      assertEquals(List.of(1000L, 2000L), file.getSourceMetadata().importedWeightResolutions().stream().sorted().toList());
      final var coarse = ResolutionDescriptor.fromBpResolution(4000L, file);
      final var reopenedCoarse = file.matrixQueries().getSubmatrix(coarse, 0, 0, 3, 3, true);
      assertArrayEquals(new double[]{1, 1, 1}, reopenedCoarse.rowWeights());
      assertTrue(file.tileVisualizationProcessor().processDisplaySignal(reopenedCoarse, options, null).values()[0][0] > 0);
      assertTrue(logs.stream().anyMatch(line -> line.contains("ICE produced no usable weights at resolution 4000")), logs.toString());
    }
  }

  @Test
  void resolveTargetResolutionsKeepsAvailableOrderWhenNoFilterRequested() {
    assertEquals(
      List.of(50_000L, 100_000L, 250_000L),
      HictkConversionPipeline.resolveTargetResolutions(
        List.of(),
        List.of(50_000L, 100_000L, 250_000L)
      )
    );
  }

  @Test
  void resolveTargetResolutionsFiltersAndSortsRequestedValues() {
    assertEquals(
      List.of(50_000L, 250_000L),
      HictkConversionPipeline.resolveTargetResolutions(
        List.of(250_000L, 50_000L, 50_000L, 10_000L),
        List.of(50_000L, 100_000L, 250_000L)
      )
    );
  }

  @Test
  void resolveTargetResolutionsRejectsUnavailableExplicitFilter() {
    assertThrows(
      IllegalArgumentException.class,
      () -> HictkConversionPipeline.resolveTargetResolutions(
        List.of(10_000L),
        List.of(50_000L, 100_000L, 250_000L)
      )
    );
  }

  @Test
  void automaticZoomifyPyramidIsUsedUnlessExplicitResolutionsWereRequested() {
    assertTrue(HictkConversionPipeline.shouldUseAutomaticZoomifyPyramid(List.of(), List.of(50_000L)));
    assertTrue(HictkConversionPipeline.shouldUseAutomaticZoomifyPyramid(List.of(), List.of(50_000L, 100_000L)));
    assertTrue(
      HictkConversionPipeline.shouldUseAutomaticZoomifyPyramid(
        List.of(),
        List.of(50_000L, 100_000L, 250_000L, 500_000L)
      )
    );
    assertFalse(
      HictkConversionPipeline.shouldUseAutomaticZoomifyPyramid(
        List.of(50_000L),
        List.of(50_000L)
      )
    );
  }

  @Test
  void pyramidTargetResolutionsUseFinestInputWhenNoExplicitFilterRequested() {
    assertEquals(
      List.of(1_000L),
      HictkConversionPipeline.resolvePyramidTargetResolutions(
        List.of(),
        List.of(1_000L, 100_000L, 10_000_000L)
      )
    );
  }

  @Test
  void pyramidTargetResolutionsKeepFinestInputAndRequestedValues() {
    assertEquals(
      List.of(1_000L, 5_000L, 25_000L),
      HictkConversionPipeline.resolvePyramidTargetResolutions(
        List.of(25_000L, 5_000L, 5_000L),
        List.of(1_000L, 100_000L)
      )
    );
  }

  @Test
  void pyramidTargetResolutionsDropRequestsFinerThanInputBaseResolution() {
    assertEquals(
      List.of(1_000L, 2_000L),
      HictkConversionPipeline.resolvePyramidTargetResolutions(
        List.of(500L, 2_000L),
        List.of(1_000L, 5_000L)
      )
    );
  }

  @Test
  void requestedPyramidGuardRejectsSingleResolutionOutputForSingleResolutionInput() {
    assertThrows(
      IllegalStateException.class,
      () -> HictkConversionPipeline.ensureRequestedPyramidWasGenerated(
        List.of(1_000L),
        List.of(1_000L),
        Path.of("single.mcool")
      )
    );
  }

  @Test
  void requestedPyramidGuardAcceptsGeneratedMultiResolutionOutput() {
    HictkConversionPipeline.ensureRequestedPyramidWasGenerated(
      List.of(1_000L),
      List.of(1_000L, 2_000L, 5_000L),
      Path.of("single.mcool")
    );
  }

  @Test
  void syntheticCooChromSizesUseObservedZeroBasedBinRange() throws Exception {
    final var coo = tempDir.resolve("sample.coo");
    Files.writeString(
      coo,
      """
      # row col count
      0\t0\t1
      0\t2\t3
      2\t2\t4
      """
    );

    final var geometry = HictkConversionPipeline.createSyntheticChromSizes(coo, tempDir, 1L);

    assertEquals(
      List.of("assembly\t3"),
      Files.readAllLines(geometry.chromSizesPath())
    );
    assertEquals(1L, geometry.binSize());
  }

  @Test
  void singletonScaffoldAgpKeepsSealedHicChromosomesAsScaffolds() throws Exception {
    final var agp = HictkConversionPipeline.writeSingletonScaffoldAgp(
      tempDir.resolve("sealed-singleton.agp"),
      new String[]{"CM029348", "CM029349"},
      new long[]{273_000_000L, 42_000_000L}
    );

    assertEquals(
      List.of(
        "CM029348\t1\t273000000\t1\tW\tCM029348\t1\t273000000\t+",
        "CM029349\t1\t42000000\t1\tW\tCM029349\t1\t42000000\t+"
      ),
      Files.readAllLines(agp)
    );
  }
}
