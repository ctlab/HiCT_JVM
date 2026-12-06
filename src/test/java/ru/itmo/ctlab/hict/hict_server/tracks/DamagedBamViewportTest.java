package ru.itmo.ctlab.hict.hict_server.tracks;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import htsjdk.samtools.BAMFileSpan;
import htsjdk.samtools.Chunk;
import htsjdk.samtools.GenomicIndexUtil;
import htsjdk.samtools.SAMFileHeader;
import htsjdk.samtools.SAMFileWriterFactory;
import htsjdk.samtools.SAMRecord;
import htsjdk.samtools.SAMSequenceRecord;
import htsjdk.samtools.SamReaderFactory;
import htsjdk.samtools.SamFiles;
import htsjdk.samtools.util.BinaryCodec;
import htsjdk.samtools.util.BlockCompressedFilePointerUtil;
import htsjdk.samtools.util.BlockCompressedOutputStream;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.slf4j.LoggerFactory;
import ru.itmo.ctlab.hict.fixtures.ReinforcementHdf5Fixture;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.ChunkedFile;
import ru.itmo.ctlab.hict.hict_library.domain.QueryLengthUnit;

import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.*;

class DamagedBamViewportTest {
  @TempDir
  Path directory;

  @ParameterizedTest
  @CsvSource({"BAI, deflate", "CSI, deflate", "BAI, footer"})
  void keepsHealthyDepthOnBothSidesOfOneDamagedBlock(String indexFormat, String damage) throws Exception {
    final int length = 120_000;
    final var map = ReinforcementHdf5Fixture.create(directory, "bam-damage", List.of(100L, 1_000L), length,
      new long[][]{{0, 0, 1}, {length - 1, length - 1, 1}});
    final var bam = directory.resolve("reads.bam");
    final var header = new SAMFileHeader();
    header.setSortOrder(SAMFileHeader.SortOrder.coordinate);
    header.addSequence(new SAMSequenceRecord("tiny", length));
    try (var writer = new SAMFileWriterFactory().setCreateIndex(true).makeBAMWriter(header, true, bam.toFile())) {
      for (int start = 1; start < length - 10; start += 10) {
        // Keep these short reads in the smallest index bins so healthy loci
        // on both sides lie outside the damage's conservative bounds.
        if ((start - 1) / 16_384 != (start + 8) / 16_384) continue;
        var read = new SAMRecord(header);
        read.setReadName("read-" + start);
        read.setReferenceName("tiny");
        read.setAlignmentStart(start);
        read.setCigarString("10M");
        read.setReadString("ACGTCAGTAC");
        read.setBaseQualityString("I".repeat(10));
        read.setMappingQuality(60);
        writer.addAlignment(read);
      }
    }
    final var blocks = new TreeMap<Long, List<Integer>>();
    final var bins = new TreeMap<Integer, Chunk>();
    try (var reader = SamReaderFactory.makeDefault().enable(SamReaderFactory.Option.INCLUDE_SOURCE_IN_RECORDS).open(bam)) {
      for (var read : reader) {
        var chunk = ((BAMFileSpan) read.getFileSource().getFilePointer()).getChunks().getFirst();
        var offset = BlockCompressedFilePointerUtil.getBlockAddress(chunk.getChunkStart());
        blocks.computeIfAbsent(offset, ignored -> new ArrayList<>()).add(read.getAlignmentStart() - 1);
        int bin = GenomicIndexUtil.regionToBin(read.getAlignmentStart() - 1, read.getAlignmentEnd());
        bins.merge(bin, chunk, (first, last) -> new Chunk(first.getChunkStart(), last.getChunkEnd()));
      }
    }
    if ("CSI".equals(indexFormat)) {
      Files.delete(SamFiles.findIndex(bam));
      writeCsi(bam.resolveSibling("reads.bam.csi"), bins);
    }
    assertTrue(blocks.size() > 5);
    var removed = new ArrayList<>(blocks.entrySet()).get(blocks.size() / 2);
    try (var file = new RandomAccessFile(bam.toFile(), "rw")) {
      // Leave the index and BGZF framing intact. Only the middle block is damaged.
      if ("footer".equals(damage)) {
        file.seek(removed.getKey() + 16);
        int blockSize = 1 + file.readUnsignedByte() + (file.readUnsignedByte() << 8);
        file.seek(removed.getKey() + blockSize - 4);
        file.write(new byte[]{1, 0, 1, 0}); // One byte above the maximum BGZF payload size.
      } else {
        file.seek(removed.getKey() + 18);
        file.writeByte(0x06);
      }
    }
    var log = (Logger) LoggerFactory.getLogger(BamViewportReader.class);
    var events = new ListAppender<ILoggingEvent>();
    events.start();
    log.addAppender(events);
    try (var file = new ChunkedFile(new ChunkedFile.ChunkedFileOptions(map, 1, 2));
         var tracks = new Track1DManager(directory, directory.resolve("processed"))) {
      final var opened = tracks.openTrack("reads.bam", "Reads", null);
      var preparation = tracks.startPrecompute(file, opened.getTrackId(), false);
      final var deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
      while (preparation.getRunningJobs() > 0) {
        assertTrue(System.nanoTime() < deadline, "Damaged BAM preparation did not stop");
        Thread.sleep(25);
        preparation = tracks.getPrecomputeStatus();
      }
      final var failed = preparation.getTracks().getFirst();
      assertEquals("failed", failed.getStatus());
      assertTrue(failed.getError().contains("1 block of this file is damaged"), failed.getError());
      for (int pass = 0; pass < 2; pass++) {
        var rendered = tracks.querySequenceTracks(file, null, 0, length, length / 100, 100).getTracks().getFirst();
        assertNull(rendered.getError());
        var warning = rendered.getDamageWarning();
        assertNotNull(warning);
        assertTrue(warning.startsWith("1 block of this file is damaged"), warning);
        assertEquals(1, rendered.getDamagedRanges().size());
        var range = rendered.getDamagedRanges().getFirst();
        assertTrue(range.startPx() <= removed.getValue().getFirst() && range.endPx() >= removed.getValue().getLast());
        assertTrue(rendered.getBins().stream().anyMatch(bin -> bin.getEndBp() <= range.startPx()
          && Math.abs(bin.getValue() - 1) < 1e-12));
        assertTrue(rendered.getBins().stream().anyMatch(bin -> bin.getStartBp() >= range.endPx()
          && Math.abs(bin.getValue() - 1) < 1e-12));
      }
      final var nativeGrid = tracks.queryVisibleTracks(file, 0, length, length / 100, 100, QueryLengthUnit.BASE_PAIRS)
        .getTracks().getFirst();
      assertNull(nativeGrid.getError());
      assertEquals(1, nativeGrid.getDamagedRanges().size());
      assertEquals(failed.getUpdatedAtMs(), tracks.getPrecomputeStatus().getTracks().getFirst().getUpdatedAtMs());
      assertNotNull(tracks.listTracks().getFirst().getDamageWarning());
      assertEquals(1, events.list.stream().filter(event -> event.getFormattedMessage().startsWith("Skipped damaged BAM block")).count());
    } finally {
      log.detachAppender(events);
      events.stop();
    }
  }

  private static void writeCsi(Path path, Map<Integer, Chunk> bins) throws Exception {
    try (var compressed = new BlockCompressedOutputStream(path.toFile())) {
      final var index = new BinaryCodec(compressed);
      compressed.write(new byte[]{'C', 'S', 'I', 1});
      index.writeInt(14); // Width of the smallest bin, in bits.
      index.writeInt(5); // Five levels below the root bin.
      index.writeInt(0); // No auxiliary metadata.
      index.writeInt(1); // One reference sequence.
      index.writeInt(bins.size());
      for (var entry : bins.entrySet()) {
        final var chunk = entry.getValue();
        index.writeInt(entry.getKey());
        index.writeLong(chunk.getChunkStart());
        index.writeInt(1);
        index.writeLong(chunk.getChunkStart());
        index.writeLong(chunk.getChunkEnd());
      }
      index.writeLong(0); // No no-coordinate records.
    }
  }
}
