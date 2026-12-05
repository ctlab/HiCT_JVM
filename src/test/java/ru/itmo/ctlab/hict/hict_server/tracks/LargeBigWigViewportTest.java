package ru.itmo.ctlab.hict.hict_server.tracks;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.slf4j.LoggerFactory;
import ru.itmo.ctlab.hict.fixtures.ReinforcementHdf5Fixture;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.ChunkedFile;
import ru.itmo.ctlab.hict.hict_library.domain.QueryLengthUnit;

import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.Deflater;

import static org.junit.jupiter.api.Assertions.*;

class LargeBigWigViewportTest {
  private static final int BIGWIG_MAGIC = 0x888ffc26;
  private static final int RECORDS_PER_BLOCK = 28_000;
  private static final int RAW_BLOCKS = 1024;
  private static final int LENGTH = 2 * RECORDS_PER_BLOCK * RAW_BLOCKS;
  private static final int[] REDUCTIONS = {40, 1000, 256_000};

  @TempDir Path directory;

  @Test void indexedOverviewAndRawDetailFitIn256MiB() throws Exception {
    assertTrue(Runtime.getRuntime().maxMemory() <= 256L * 1024 * 1024, "Run with testLargeBigWig");
    var track = directory.resolve("large.bw");
    writeBigWig(track, false);
    assertTrue(Files.size(track) > 100L * 1024 * 1024);
    var map = ReinforcementHdf5Fixture.create(directory, "overview", List.of(1000L, 256_000L), LENGTH,
      new long[][]{{0, 0, 1}, {1000, LENGTH - 1, 2}});
    double[] raw = new double[1000];
    for (int b = 0; b < raw.length; b++) raw[b] = b % 2 == 0 ? score(b / 2) : Double.NaN;
    try (var file = new ChunkedFile(new ChunkedFile.ChunkedFileOptions(map, 1, 2));
         var tracks = new Track1DManager(directory, directory.resolve("processed"))) {
      var id = tracks.openTrack("large.bw", "Large signal", null).getTrackId();
      for (var mode : List.of("MAX", "MEAN", "SUM")) {
        tracks.updateTrack(id, null, null, null, null, mode, null);
        var whole = tracks.queryVisibleTracks(file, 0, LENGTH, 96, 256_000, QueryLengthUnit.BASE_PAIRS).getTracks().getFirst();
        assertNull(whole.getError());
        assertNull(whole.getStatusMessage());
        assertEquals(96, whole.getBins().size());
        var kilobase = tracks.queryVisibleTracks(file, 4000, 5000, 1, 1000, QueryLengthUnit.BASE_PAIRS).getTracks().getFirst();
        assertNull(kilobase.getError());
        assertEquals(1, kilobase.getBins().size());
        double expected = switch (mode) {
          case "MAX" -> -2;
          case "MEAN" -> -5;
          default -> -2.5;
        };
        for (var bin : whole.getBins()) assertEquals(expected, bin.getValue(), 1e-9, mode);
        assertEquals(expected, kilobase.getBins().getFirst().getValue(), 1e-9, mode);

        var detail = tracks.querySequenceTracks(file, null, 4000, 5000, 1000, 1000).getTracks().getFirst();
        assertNull(detail.getError());
        double[] values = new double[1000];
        java.util.Arrays.fill(values, Double.NaN);
        for (var bin : detail.getBins()) values[Math.toIntExact(bin.getStartBp() - 4000)] = bin.getValue();
        assertArrayEquals(raw, values, 0, mode);
      }
      tracks.startPrecompute(file, id, true);
      assertTrue(tracks.getPrecomputeStatus().getTracks().isEmpty());
    }
    // Legacy files can omit zooms. A dense raw overview must fail within the
    // query budget and leave the same track available at a narrower range.
    try (var noZoom = new RandomAccessFile(track.toFile(), "rw")) {
      noZoom.seek(6);
      noZoom.writeShort(0);
    }
    try (var file = new ChunkedFile(new ChunkedFile.ChunkedFileOptions(map, 1, 2));
         var tracks = new Track1DManager(directory, directory.resolve("raw-processed"))) {
      tracks.openTrack("large.bw", "Legacy signal", null);
      var tooLarge = tracks.queryVisibleTracks(file, 0, LENGTH, 96, 256_000, QueryLengthUnit.BASE_PAIRS).getTracks().getFirst();
      assertEquals("Zoom in to see individual features", tooLarge.getError());
      assertTrue(tooLarge.getBins().isEmpty());
      var narrowed = tracks.queryVisibleTracks(file, 4000, 5000, 1, 1000, QueryLengthUnit.BASE_PAIRS).getTracks().getFirst();
      assertNull(narrowed.getError());
      assertEquals(-2, narrowed.getBins().getFirst().getValue());
    }
  }

  @Test @Timeout(30) void damagedRawBlocksAreSkippedOnceAndRemainVisibleAsMissingRanges() throws Exception {
    var track = directory.resolve("damaged.bw");
    writeBigWig(track, true);
    var map = ReinforcementHdf5Fixture.create(directory, "damaged", List.of(1000L, 256_000L), LENGTH,
      new long[][]{{0, 0, 1}, {1000, LENGTH - 1, 2}});
    var logger = (Logger) LoggerFactory.getLogger(Track1DManager.class);
    var messages = new ListAppender<ILoggingEvent>();
    messages.start();
    logger.addAppender(messages);
    try (var file = new ChunkedFile(new ChunkedFile.ChunkedFileOptions(map, 1, 2));
         var tracks = new Track1DManager(directory, directory.resolve("processed"))) {
      tracks.openTrack("damaged.bw", "Damaged signal", null);
      var overview = tracks.queryVisibleTracks(file, 0, LENGTH, 96, 256_000, QueryLengthUnit.BASE_PAIRS).getTracks().getFirst();
      assertNull(overview.getError());
      assertNull(overview.getDamageWarning());
      assertTrue(overview.getDamagedRanges().isEmpty());
      assertEquals(96, overview.getBins().size());
      for (int number : new int[]{3, 6, 3, 6}) {
        int boundary = number * RECORDS_PER_BLOCK * 2;
        var raw = tracks.querySequenceTracks(file, null, boundary - 24, boundary + 24, 48, 1000).getTracks().getFirst();
        assertNull(raw.getError());
        assertEquals(List.of(new Track1DManager.TrackDamagedRange(boundary, boundary + 24)), raw.getDamagedRanges());
        assertEquals(12, raw.getBins().size());
        assertTrue(raw.getBins().stream().allMatch(bin -> bin.getEndBp() <= boundary));
      }
      var warning = tracks.listTracks().getFirst().getDamageWarning();
      assertTrue(warning.startsWith("2 blocks of this file are damaged"), warning);
      assertTrue(warning.contains("tiny 168000–224000"), warning);
      assertTrue(warning.contains("tiny 336000–392000"), warning);
      assertEquals(2, messages.list.stream().filter(line -> line.getFormattedMessage().startsWith("Skipped damaged BigWig block")).count());
      assertEquals(96, tracks.queryVisibleTracks(file, 0, LENGTH, 96, 256_000, QueryLengthUnit.BASE_PAIRS)
        .getTracks().getFirst().getBins().size());
    } finally {
      logger.detachAppender(messages);
      messages.stop();
    }
  }

  private static float score(int item) {
    return -8 + 2 * (item % 4);
  }

  private record Block(int start, int end, long offset, int size) { }
  private record Zoom(int reduction, long data, long index) { }

  // A minimal BigWig v4 fixture with actual 1 bp observations, gaps, signed
  // values, three zoom indexes and no external writer or downloaded data.
  private static void writeBigWig(Path path, boolean damaged) throws Exception {
    var deflater = new Deflater();
    try (var file = new RandomAccessFile(path.toFile(), "rw")) {
      final long summary = 64 + REDUCTIONS.length * 24L;
      file.seek(summary);
      final long covered = LENGTH / 2L;
      file.write(little(40).putLong(covered).putDouble(-8).putDouble(-2)
        .putDouble(-5 * covered).putDouble(30 * covered).array());

      final long chromosomes = file.getFilePointer();
      file.write(little(48).putInt(0x78ca8c91).putInt(1).putInt(4).putInt(8).putLong(1).putLong(0)
        .put((byte) 1).put((byte) 0).putShort((short) 1).put(new byte[]{'t', 'i', 'n', 'y'})
        .putInt(0).putInt(LENGTH).array());

      final long rawData = file.getFilePointer();
      file.write(little(8).putLong(RAW_BLOCKS).array());
      var blocks = new ArrayList<Block>();
      var rawBlock = little(24 + RECORDS_PER_BLOCK * Float.BYTES);
      for (int block = 0; block < RAW_BLOCKS; block++) {
        int start = block * RECORDS_PER_BLOCK * 2;
        int end = start + RECORDS_PER_BLOCK * 2;
        rawBlock.clear();
        rawBlock.putInt(0).putInt(start).putInt(end).putInt(2).putInt(1)
          .put((byte) 3).put((byte) 0).putShort((short) RECORDS_PER_BLOCK);
        for (int item = 0; item < RECORDS_PER_BLOCK; item++) rawBlock.putFloat(score(item));
        var bytes = damaged ? compress(deflater, rawBlock.array()) : rawBlock.array();
        if (damaged && (block == 3 || block == 6)) bytes[0] = 0;
        blocks.add(new Block(start, end, file.getFilePointer(), bytes.length));
        file.write(bytes);
      }
      final long rawIndex = writeIndex(file, blocks);

      var zooms = new ArrayList<Zoom>();
      for (int reduction : REDUCTIONS) {
        long data = file.getFilePointer();
        file.write(little(4).putInt(Math.ceilDiv(LENGTH, reduction)).array());
        blocks.clear();
        for (int start = 0; start < LENGTH; ) {
          int end = Math.min(LENGTH, start + 512 * reduction);
          var zoomBlock = little(32 * Math.ceilDiv(end - start, reduction));
          for (int left = start; left < end; left += reduction) {
            int right = Math.min(left + reduction, end);
            int count = (right - left) / 2;
            zoomBlock.putInt(0).putInt(left).putInt(right).putInt(count)
              .putFloat(-8).putFloat(-2).putFloat(-5 * count).putFloat(30 * count);
          }
          var bytes = damaged ? compress(deflater, zoomBlock.array()) : zoomBlock.array();
          blocks.add(new Block(start, end, file.getFilePointer(), bytes.length));
          file.write(bytes);
          start = end;
        }
        zooms.add(new Zoom(reduction, data, writeIndex(file, blocks)));
      }
      file.write(little(4).putInt(BIGWIG_MAGIC).array());
      file.seek(0);
      file.write(little(64).putInt(BIGWIG_MAGIC).putShort((short) 4).putShort((short) zooms.size())
        .putLong(chromosomes).putLong(rawData).putLong(rawIndex).putInt(0).putLong(0)
        .putLong(summary).putInt(damaged ? rawBlock.capacity() : 0).putLong(0).array());
      for (var zoom : zooms) {
        file.write(little(24).putInt(zoom.reduction).putInt(0).putLong(zoom.data).putLong(zoom.index).array());
      }
    } finally { deflater.end(); }
  }

  private static byte[] compress(Deflater deflater, byte[] input) {
    deflater.reset();
    deflater.setInput(input);
    deflater.finish();
    var bytes = new byte[input.length + 128];
    int length = deflater.deflate(bytes);
    assertTrue(deflater.finished());
    return java.util.Arrays.copyOf(bytes, length);
  }

  private static long writeIndex(RandomAccessFile file, List<Block> blocks) throws Exception {
    final long index = file.getFilePointer();
    file.write(little(52).putInt(0x2468ace0).putInt(blocks.size()).putLong(blocks.size())
      .putInt(0).putInt(0).putInt(0).putInt(LENGTH).putLong(index).putInt(1).putInt(0)
      .put((byte) 1).put((byte) 0).putShort((short) blocks.size()).array());
    var entries = little(32 * blocks.size());
    for (var block : blocks) {
      entries.putInt(0).putInt(block.start).putInt(0).putInt(block.end).putLong(block.offset).putLong(block.size);
    }
    file.write(entries.array());
    return index;
  }

  private static ByteBuffer little(int size) {
    return ByteBuffer.allocate(size).order(ByteOrder.LITTLE_ENDIAN);
  }
}
