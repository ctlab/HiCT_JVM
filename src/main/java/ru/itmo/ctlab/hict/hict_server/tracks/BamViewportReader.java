package ru.itmo.ctlab.hict.hict_server.tracks;

import htsjdk.samtools.BAMIndex;
import htsjdk.samtools.BAMRecordCodec;
import htsjdk.samtools.Bin;
import htsjdk.samtools.BinningIndexContent;
import htsjdk.samtools.CSIIndex;
import htsjdk.samtools.DiskBasedBAMFileIndex;
import htsjdk.samtools.SAMFormatException;
import htsjdk.samtools.SAMRecord;
import htsjdk.samtools.SAMSequenceDictionary;
import htsjdk.samtools.SamFiles;
import htsjdk.samtools.SamReader;
import htsjdk.samtools.seekablestream.SeekableFileStream;
import htsjdk.samtools.util.BlockCompressedFilePointerUtil;
import htsjdk.samtools.util.BlockCompressedInputStream;
import htsjdk.samtools.util.BlockCompressedStreamConstants;
import htsjdk.samtools.util.RuntimeIOException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.itmo.ctlab.hict.hict_server.workers.WorkerProgress;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.function.Predicate;
import java.util.function.ToIntFunction;
import java.util.zip.DataFormatException;

/** Visits indexed BAM records and resumes after a bad BGZF block at a validated record offset. */
final class BamViewportReader implements AutoCloseable {
  private static final Logger log = LoggerFactory.getLogger(BamViewportReader.class);
  private static final int MAX_DAMAGED_BLOCKS_PER_QUERY = 32;
  private final Path path;
  private final BAMIndex index;
  private final SAMSequenceDictionary dictionary;
  private final BAMRecordCodec codec;
  private final Map<Long, String> damagedBlocks = new ConcurrentSkipListMap<>();
  private final BgzfInput input;
  private RecoveryIndex recoveryIndex;

  record DamagedRange(long startBp, long endBp) { }

  private record Recovery(long nextRecord, int lastAffectedLocus) { }

  BamViewportReader(Path path, SamReader headerReader) throws IOException {
    this.path = path;
    this.index = headerReader.indexing().getIndex();
    this.dictionary = headerReader.getFileHeader().getSequenceDictionary();
    this.codec = new BAMRecordCodec(headerReader.getFileHeader());
    this.input = new BgzfInput(new SeekableFileStream(path.toFile()), damagedBlocks.keySet());
    codec.setInputStream(input, path.getFileName().toString());
  }

  List<DamagedRange> visit(String contig, int start, int end, Predicate<SAMRecord> record) {
    final int reference = dictionary.getSequenceIndex(contig);
    final var span = index.getSpanOverlapping(reference, start, end);
    if (span == null) return List.of();
    final var bands = new ArrayList<DamagedRange>();
    final Set<Long> pending = new LinkedHashSet<>();
    int lastGoodStart = start;
    int lastAffectedLocus = start;
    int damageCount = 0;
    chunks:
    for (var chunk : span.getChunks()) {
      long resume = chunk.getChunkStart();
      final long limit = chunk.getChunkEnd();
      while (resume < limit) {
        try {
          input.seek(resume);
          while (input.getFilePointer() < limit) {
            if (Thread.currentThread().isInterrupted()) throw new CancellationException();
            var next = codec.decode();
            if (next == null || next.getReferenceIndex() < 0 || next.getReferenceIndex() > reference) break chunks;
            if (next.getReferenceIndex() < reference || next.getReadUnmappedFlag()) continue;
            int position = next.getAlignmentStart();
            finishBand(contig, lastGoodStart, Math.min(Math.max(position, lastAffectedLocus), end), pending, bands);
            lastAffectedLocus = position;
            if (position > end) break chunks;
            lastGoodStart = Math.max(start, position);
            if (next.getAlignmentEnd() >= start && !record.test(next)) break chunks;
          }
          break;
        } catch (IOException | RuntimeIOException | SAMFormatException failure) {
          if (!isCompressedBlockError(failure)) throw new RuntimeIOException(failure);
          pending.add(input.lastBlock);
          if (++damageCount >= MAX_DAMAGED_BLOCKS_PER_QUERY) break chunks;
          // Recorded offsets are BAM record boundaries. The first byte of a healthy BGZF block
          // can be the continuation of a record lost in the damaged block, so do not seek there.
          final var recovery = recoverAtIndex(reference, input.lastBlock, limit);
          lastAffectedLocus = Math.max(lastAffectedLocus, recovery.lastAffectedLocus());
          resume = recovery.nextRecord();
          if (resume < 0) break;
        }
      }
    }
    finishBand(contig, lastGoodStart, end, pending, bands);
    return List.copyOf(bands);
  }

  private void finishBand(String contig, int start, int end, Set<Long> pending, List<DamagedRange> bands) {
    if (pending.isEmpty()) return;
    int left = Math.max(0, start - 1);
    int right = Math.max(left + 1, end);
    final var region = contig + " " + (left + 1) + "–" + right;
    for (var offset : pending) {
      if (damagedBlocks.putIfAbsent(offset, region) == null && !WorkerProgress.inWorker()) {
        log.warn("Skipped damaged BAM block at byte {} in {} ({})", offset, path.getFileName(), region);
      }
    }
    bands.add(new DamagedRange(left, right));
    pending.clear();
  }

  private Recovery recoverAtIndex(int reference, long damagedOffset, long limit) {
    final BinningIndexContent content;
    final ToIntFunction<Bin> lastLocus;
    if (index instanceof CSIIndex csi) {
      content = csi.getQueryResults(reference);
      lastLocus = csi::getLastLocusInBin;
    } else {
      if (recoveryIndex == null) {
        final var indexPath = SamFiles.findIndex(path);
        if (indexPath == null || !indexPath.getFileName().toString().endsWith(".bai")) return new Recovery(-1, 0);
        recoveryIndex = new RecoveryIndex(indexPath, dictionary);
      }
      content = recoveryIndex.records(reference);
      lastLocus = recoveryIndex::getLastLocusInBin;
    }
    if (content == null) return new Recovery(-1, 0);
    long next = limit;
    int affectedEnd = 0;
    if (content.getLinearIndex() != null) {
      for (var offset : content.getLinearIndex().getIndexEntries()) {
        if (offset < next && BlockCompressedFilePointerUtil.getBlockAddress(offset) > damagedOffset) next = offset;
      }
    }
    for (var bin : content.getBins()) {
      for (var chunk : bin.getChunkList()) {
        long offset = chunk.getChunkStart();
        final long blockStart = BlockCompressedFilePointerUtil.getBlockAddress(offset);
        if (blockStart > damagedOffset && offset < next) next = offset;
        final long blockEnd = BlockCompressedFilePointerUtil.getBlockAddress(chunk.getChunkEnd());
        if (blockStart <= damagedOffset && blockEnd >= damagedOffset) {
          // A lost alignment can reach beyond its start position, especially with a spliced CIGAR.
          affectedEnd = Math.max(affectedEnd, lastLocus.applyAsInt(bin));
        }
      }
    }
    return new Recovery(next == limit ? -1 : next, affectedEnd);
  }

  private static boolean isCompressedBlockError(Throwable failure) {
    for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
      if (cause instanceof BadBlock || cause instanceof DataFormatException) return true;
      final var message = cause.getMessage();
      if (message != null && (message.startsWith("Invalid GZIP header")
          || message.startsWith("GZIP blocksize disagreement") || message.startsWith("Did not inflate expected amount")
          || message.startsWith("CRC mismatch") || message.startsWith(BlockCompressedInputStream.UNEXPECTED_BLOCK_LENGTH_MSG))) {
        return true;
      }
    }
    return false;
  }

  String damageWarning() {
    if (damagedBlocks.isEmpty()) return null;
    final var regions = damagedBlocks.values().stream().distinct().limit(6).toList();
    final var more = damagedBlocks.values().stream().distinct().count() > regions.size() ? ", …" : "";
    final var count = damagedBlocks.size();
    return count + (count == 1 ? " block of this file is damaged" : " blocks of this file are damaged")
      + " (regions " + String.join(", ", regions) + more + "). The rest is shown. Re-copy or re-download the file to fix it.";
  }

  @Override public void close() throws IOException {
    try {
      input.close();
    } finally {
      if (recoveryIndex != null) recoveryIndex.close();
    }
  }

  private static final class BadBlock extends RuntimeIOException {
    BadBlock() { super("Damaged BGZF block"); }
  }

  private static final class BgzfInput extends BlockCompressedInputStream {
    private static final int MAX_UNCOMPRESSED_BYTES = 1 << 16;
    private final SeekableFileStream file;
    private final Set<Long> damaged;
    private final byte[] header = new byte[BlockCompressedStreamConstants.BLOCK_HEADER_LENGTH];
    private final byte[] lengthField = new byte[Integer.BYTES];
    private long lastBlock;

    BgzfInput(SeekableFileStream file, Set<Long> damaged) {
      super(file);
      this.file = file;
      this.damaged = damaged;
      setCheckCrcs(true);
    }

    @Override protected DecompressedBlock nextBlock(byte[] reuse) {
      try {
        lastBlock = file.position();
        if (damaged.contains(lastBlock)) throw new BadBlock();
        if (lastBlock < file.length()) validateBlockLength();
      } catch (IOException failure) {
        throw new RuntimeIOException(failure);
      }
      return super.nextBlock(reuse);
    }

    private void validateBlockLength() throws IOException {
      try {
        if (file.readNBytes(header, 0, header.length) != header.length) throw new BadBlock();
        final int sizeOffset = BlockCompressedStreamConstants.BLOCK_LENGTH_OFFSET;
        final int compressed = 1 + Byte.toUnsignedInt(header[sizeOffset])
          + (Byte.toUnsignedInt(header[sizeOffset + 1]) << 8);
        if (compressed < header.length + 8 || compressed > file.length() - lastBlock) throw new BadBlock();
        file.seek(lastBlock + compressed - lengthField.length);
        if (file.readNBytes(lengthField, 0, lengthField.length) != lengthField.length) throw new BadBlock();
        final long uncompressed = Byte.toUnsignedLong(lengthField[0]) + (Byte.toUnsignedLong(lengthField[1]) << 8)
          + (Byte.toUnsignedLong(lengthField[2]) << 16) + (Byte.toUnsignedLong(lengthField[3]) << 24);
        // Validate the size before HTSJDK allocates the buffer named in the footer.
        if (uncompressed > MAX_UNCOMPRESSED_BYTES) throw new BadBlock();
      } finally {
        file.seek(lastBlock);
      }
    }
  }

  private static final class RecoveryIndex extends DiskBasedBAMFileIndex {
    RecoveryIndex(Path path, SAMSequenceDictionary dictionary) {
      super(path.toFile(), dictionary, false);
    }

    BinningIndexContent records(int reference) {
      return query(reference, 1, -1);
    }
  }
}
