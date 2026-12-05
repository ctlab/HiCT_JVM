package ru.itmo.ctlab.hict.hict_server.tracks;

import htsjdk.samtools.seekablestream.SeekableStream;
import org.broad.igv.bbfile.RPTreeLeafNodeItem;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.zip.DataFormatException;
import java.util.zip.Inflater;

/** Reads one indexed data block without the IGV inflater's unbounded error retry. */
final class BigWigBlockData {
  static final int MAX_BLOCK_BYTES = 8 * 1024 * 1024;
  private static final int SECTION_BYTES = 24;
  private static final int ZOOM_RECORD_BYTES = 32;

  private BigWigBlockData() { }

  static ByteBuffer read(SeekableStream stream, RPTreeLeafNodeItem entry, int capacity, boolean littleEndian)
    throws IOException, DataFormatException {
    long size = entry.geDataSize();
    long offset = entry.getDataOffset();
    if (size <= 0 || size > MAX_BLOCK_BYTES || offset < 0 || offset > stream.length() - size) {
      throw new DataFormatException("Invalid indexed block size or offset");
    }
    byte[] data = new byte[(int) size];
    stream.seek(offset);
    stream.readFully(data);
    var order = littleEndian ? ByteOrder.LITTLE_ENDIAN : ByteOrder.BIG_ENDIAN;
    if (capacity == 0) return ByteBuffer.wrap(data).order(order);

    // Leave one extra byte to distinguish a full legal buffer from inflation
    // beyond the header's maximum size. end() releases native inflater state.
    byte[] decoded = new byte[capacity + 1];
    var inflater = new Inflater();
    try {
      inflater.setInput(data);
      int written = 0;
      while (!inflater.finished()) {
        if (Thread.currentThread().isInterrupted()) throw new java.util.concurrent.CancellationException();
        int count = inflater.inflate(decoded, written, decoded.length - written);
        written += count;
        if (written > capacity) throw new DataFormatException("Block exceeds the declared uncompressed size");
        if (count == 0 && !inflater.finished()) throw new DataFormatException("Incomplete compressed block");
      }
      if (inflater.getRemaining() != 0 || written == 0) throw new DataFormatException("Invalid compressed block length");
      return ByteBuffer.wrap(decoded, 0, written).order(order);
    } finally {
      inflater.end();
    }
  }

  @FunctionalInterface interface RawItem {
    void accept(long start, long end, float value);
  }

  @FunctionalInterface interface ZoomItem {
    void accept(int start, int end, int validCount, float minimum, float maximum, float sum, float sumSquares);
  }

  static void raw(ByteBuffer block, int chromosome, int start, int end, RawItem consumer) throws DataFormatException {
    // Validate section lengths before any sample contributes to an output bin.
    var validation = block.duplicate().order(block.order());
    while (validation.hasRemaining()) {
      if (validation.remaining() < SECTION_BYTES) throw new DataFormatException("Incomplete BigWig section");
      validation.position(validation.position() + 20);
      int type = Byte.toUnsignedInt(validation.get());
      validation.get();
      int count = Short.toUnsignedInt(validation.getShort());
      int size = switch (type) {
        case 1 -> 12;
        case 2 -> 8;
        case 3 -> 4;
        default -> throw new DataFormatException("Unknown BigWig section type");
      };
      if (count * size > validation.remaining()) throw new DataFormatException("Incomplete BigWig records");
      validation.position(validation.position() + count * size);
    }
    while (block.hasRemaining()) {
      if (Thread.currentThread().isInterrupted()) throw new java.util.concurrent.CancellationException();
      int sectionChromosome = block.getInt();
      long first = block.getInt();
      block.getInt(); // exclusive section end
      int step = block.getInt();
      int span = block.getInt();
      int type = Byte.toUnsignedInt(block.get());
      block.get();
      int count = Short.toUnsignedInt(block.getShort());
      for (int i = 0; i < count; i++) {
        long left = type == 3 ? first + (long) step * i : block.getInt();
        long right = type == 1 ? block.getInt() : left + span;
        float value = block.getFloat();
        if (sectionChromosome == chromosome && right > start && left < end && left < right) {
          consumer.accept(left, right, value);
        }
      }
    }
  }

  static void zoom(ByteBuffer block, int chromosome, int start, int end, ZoomItem consumer) throws DataFormatException {
    if (block.remaining() % ZOOM_RECORD_BYTES != 0) throw new DataFormatException("Incomplete BigWig zoom records");
    while (block.hasRemaining()) {
      int recordChromosome = block.getInt();
      int left = block.getInt();
      int right = block.getInt();
      int covered = block.getInt();
      float minimum = block.getFloat();
      float maximum = block.getFloat();
      float sum = block.getFloat();
      float sumSquares = block.getFloat();
      if (recordChromosome == chromosome && right > start && left < end && left < right && covered > 0) {
        consumer.accept(left, right, covered, minimum, maximum, sum, sumSquares);
      }
    }
  }
}
