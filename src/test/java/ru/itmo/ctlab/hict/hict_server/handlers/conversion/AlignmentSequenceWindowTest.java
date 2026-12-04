package ru.itmo.ctlab.hict.hict_server.handlers.conversion;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import ru.itmo.ctlab.hict.hict_library.assembly.AlignmentDetail;
import ru.itmo.ctlab.hict.hict_library.assembly.SequenceTrackProjection;
import ru.itmo.ctlab.hict.hict_library.assembly.FASTAProcessor;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.ChunkedFile;
import ru.itmo.ctlab.hict.hict_library.converters.FastaOnlyAssembly;
import ru.itmo.ctlab.hict.hict_library.trees.ScaffoldTree;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

class AlignmentSequenceWindowTest {
  @TempDir Path directory;

  private record Sample(String left, String right, Path fasta, Path map) { }

  private Sample sample() throws Exception {
    var generator = new Random(904L);
    var left = randomBases(generator);
    var right = randomBases(generator);
    var fasta = Files.writeString(directory.resolve("joined.fa"),
      ">left\n" + left + "\n>right\n" + right + "\n>reference\n" + left + right + "\n");
    var map = directory.resolve("joined.hict.hdf5");
    FastaOnlyAssembly.write(FastaOnlyAssembly.scan(fasta, 100, () -> false, null), map, () -> false, null);
    return new Sample(left, right, fasta, map);
  }

  private static String randomBases(Random random) {
    var bases = new StringBuilder();
    for (int i = 0; i < 80; i++) bases.append("ACGT".charAt(random.nextInt(4)));
    return bases.toString();
  }

  private static AlignmentSequenceWindow visible(ChunkedFile file, Path fasta, long start, long end) throws Exception {
    var axis = file.sequenceDisplayAxis();
    return AlignmentSequenceWindow.visible(start, end,
      file.getFastaProcessor().readRegion(fasta, start, end, axis.sequence()), axis, file.getScaffoldTree());
  }

  @Test
  void scaffoldMembershipSplitsRecordsWithoutChangingTheVisibleRuler() throws Exception {
    var sample = sample();
    try (var file = new ChunkedFile(new ChunkedFile.ChunkedFileOptions(sample.map, 1, 2))) {
      var scaffolds = file.getScaffoldTree();
      scaffolds.rescaffold(0, 80, null);
      scaffolds.rescaffold(80, 160, null);
      var split = visible(file, sample.fasta, 60, 100);
      var left = sample.left.substring(60);
      var right = sample.right.substring(0, 20);
      assertEquals(List.of(new AlignmentSequenceWindow.Piece(60, left),
        new AlignmentSequenceWindow.Piece(80, right)), split.pieces());
      assertEquals(">row0\n" + left + "\n>row1\n" + right + "\n", split.fasta("row"));
      var columns = visible(file, sample.fasta, 220, 260);
      var paf = "column0\t40\t20\t40\t+\trow1\t20\t0\t20\t20\t20\t60\tcg:Z:20=";
      assertEquals(List.of(new AlignmentDetail.Segment(80, 100, 240, 260, AlignmentDetail.Operation.MATCH, false)),
        AlignmentSequenceWindow.parsePaf(paf, split, columns, 10));

      scaffolds.rescaffold(0, 160, null);
      var grouped = visible(file, sample.fasta, 60, 100);
      assertEquals(List.of(new AlignmentSequenceWindow.Piece(60, left + right)), grouped.pieces());
      assertEquals(split.sequence(), grouped.sequence());
      scaffolds.unscaffold(0, 160);
      assertEquals(split, visible(file, sample.fasta, 60, 100));
    }
  }

  @Test
  void paddedInterScaffoldGapOffsetsRemainVisibleAndOnlyInternalGapsStayInRecords() {
    var scaffolds = new ScaffoldTree(12);
    scaffolds.rescaffold(0, 4, null);
    scaffolds.rescaffold(4, 12, null);
    var pieces = List.of(
      new SequenceTrackProjection.Piece(100, 104, 0L, 4L, "a", null, "a", 0L, 4L, false, false),
      new SequenceTrackProjection.Piece(104, 107, null, null, null, null, null, null, null, false, true),
      new SequenceTrackProjection.Piece(107, 111, 4L, 8L, "b", null, "b", 0L, 4L, false, false),
      new SequenceTrackProjection.Piece(111, 113, null, null, null, null, null, null, null, false, true),
      new SequenceTrackProjection.Piece(113, 117, 8L, 12L, "c", null, "c", 0L, 4L, false, false));
    var window = new FASTAProcessor.SequenceWindow(100, 117, "PADDED_SEQUENCE", "ACGTNNNTGCANNGGCC", pieces);
    var records = AlignmentSequenceWindow.projected(window, scaffolds);
    assertEquals(List.of(new AlignmentSequenceWindow.Piece(100, "ACGT"),
      new AlignmentSequenceWindow.Piece(107, "TGCANNGGCC")), records.pieces());
  }

  @Test
  void minimapCannotAlignAcrossScaffoldsButCanAlignAcrossGroupedContigs() throws Exception {
    Path aligner;
    try { aligner = new ExternalToolchainManager().requireSequenceAligner(); }
    catch (IllegalStateException missing) {
      assumeTrue(false, "Run with the bundled minimap2 or HICT_MINIMAP2_BIN");
      return;
    }
    var sample = sample();
    try (var file = new ChunkedFile(new ChunkedFile.ChunkedFileOptions(sample.map, 1, 2))) {
      var scaffolds = file.getScaffoldTree();
      scaffolds.rescaffold(0, 80, null);
      scaffolds.rescaffold(80, 160, null);
      var columns = visible(file, sample.fasta, 160, 320);
      var split = align(aligner, visible(file, sample.fasta, 0, 160), columns);
      assertTrue(split.stream().anyMatch(segment -> segment.rowStart() == 0 && segment.rowEnd() == 80));
      assertTrue(split.stream().anyMatch(segment -> segment.rowStart() == 80 && segment.rowEnd() == 160));
      assertTrue(split.stream().noneMatch(AlignmentSequenceWindowTest::crossesJoin));
      scaffolds.rescaffold(0, 160, null);
      assertTrue(align(aligner, visible(file, sample.fasta, 0, 160), columns)
        .stream().anyMatch(AlignmentSequenceWindowTest::crossesJoin));
      scaffolds.unscaffold(0, 160);
      assertEquals(split, align(aligner, visible(file, sample.fasta, 0, 160), columns));
    }
  }

  private List<AlignmentDetail.Segment> align(Path aligner, AlignmentSequenceWindow rows,
                                                AlignmentSequenceWindow columns) throws Exception {
    var rowFile = Files.writeString(directory.resolve("row.fa"), rows.fasta("row"));
    var columnFile = Files.writeString(directory.resolve("column.fa"), columns.fasta("column"));
    var command = AlignmentDetailProfile.forWindows(rows.sequence().length(), columns.sequence().length())
      .command(aligner, rowFile, columnFile);
    var log = directory.resolve("aligner.log");
    var process = new ProcessBuilder(command).redirectError(log.toFile()).start();
    try (var output = process.inputReader()) {
      var result = output.lines().flatMap(line -> AlignmentSequenceWindow.parsePaf(line, rows, columns, 100).stream()).toList();
      assertEquals(0, process.waitFor(), () -> "The aligner failed, see " + log);
      return result;
    }
  }

  private static boolean crossesJoin(AlignmentDetail.Segment segment) {
    return segment.rowStart() < 80 && segment.rowEnd() > 80;
  }
}
