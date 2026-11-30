package ru.itmo.ctlab.hict.hict_library.converters.engine;

import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.function.BooleanSupplier;
import java.util.zip.DataFormatException;
import java.util.zip.Deflater;
import java.util.zip.Inflater;

/** HDF5 shuffle and zlib deflate on ordinary byte arrays, with no native HDF5 calls. */
public final class ChunkCodec {
  private static final int STEP = 64 << 10;
  private static final int MAX_RETAINED_BYTES = 1 << 20;
  private static final ThreadLocal<Workspace> WORK = new ThreadLocal<>();

  public enum Kind {
    SHUFFLE, DEFLATE
  }

  public record Filter(Kind kind, int argument) {
    public Filter {
      Objects.requireNonNull(kind);
      if (kind == Kind.SHUFFLE && argument < 1
        || kind == Kind.DEFLATE && (argument < 0 || argument > 9)) {
        throw new IllegalArgumentException("Invalid HDF5 " + kind + " filter parameter");
      }
    }
  }

  private final List<Filter> pipeline;

  public ChunkCodec(List<Filter> pipeline) {
    this.pipeline = List.copyOf(pipeline);
    if (this.pipeline.size() > Integer.SIZE) {
      throw new IllegalArgumentException("HDF5 filter mask has only 32 bits");
    }
  }

  public byte[] encode(byte[] bytes, int filterMask, BooleanSupplier cancelled) {
    checkCancellation(cancelled);
    var result = bytes;
    for (int index = 0; index < pipeline.size(); index++) {
      if (!skipped(filterMask, index)) {
        final var filter = pipeline.get(index);
        result = switch (filter.kind()) {
          case SHUFFLE -> shuffle(result, filter.argument(), false, cancelled);
          case DEFLATE -> deflate(result, filter.argument(), cancelled);
        };
      }
    }
    return result;
  }

  /**
   * Decodes the full physical chunk, including padding beyond the extent of
   * an edge chunk. The caller uses the dataset extent to select valid values.
   */
  public byte[] decode(byte[] stored, int filterMask, int expectedBytes, BooleanSupplier cancelled) {
    if (expectedBytes < 0) {
      throw new IllegalArgumentException("Invalid expected HDF5 chunk size");
    }
    checkCancellation(cancelled);
    // A filter can decode to the output of a preceding deflate filter rather
    // than directly to the uncompressed chunk. Bound each intermediate stage.
    final var bounds = new int[pipeline.size()];
    int bound = expectedBytes;
    for (int index = 0; index < pipeline.size(); index++) {
      bounds[index] = bound;
      if (!skipped(filterMask, index) && pipeline.get(index).kind() == Kind.DEFLATE) {
        bound = compressedBound(bound);
      }
    }
    if (stored.length > bound) {
      throw new IllegalArgumentException("Stored HDF5 chunk exceeds its filter pipeline bound");
    }
    var result = stored;
    for (int index = pipeline.size() - 1; index >= 0; index--) {
      if (!skipped(filterMask, index)) {
        final var filter = pipeline.get(index);
        result = switch (filter.kind()) {
          case SHUFFLE -> shuffle(result, filter.argument(), true, cancelled);
          case DEFLATE -> inflate(result, bounds[index], cancelled);
        };
      }
    }
    if (result.length != expectedBytes) {
      throw new IllegalArgumentException("Decoded HDF5 chunk has " + result.length
        + " bytes, expected " + expectedBytes);
    }
    return result;
  }

  private static boolean skipped(int filterMask, int index) {
    return (filterMask & (1 << index)) != 0;
  }

  private static int compressedBound(int bytes) {
    return Math.toIntExact((long) bytes + (bytes >>> 12) + (bytes >>> 14) + (bytes >>> 25) + 13);
  }

  private static byte[] shuffle(byte[] input, int elementBytes, boolean inverse, BooleanSupplier cancelled) {
    checkCancellation(cancelled);
    final int elements = input.length / elementBytes;
    if (elements == 0 || elementBytes == 1) {
      return input;
    }
    final var target = new byte[input.length];
    for (int column = 0; column < elementBytes; column++) {
      final int plane = column * elements;
      for (int element = 0; element < elements; element++) {
        if (element % STEP == 0) {
          checkCancellation(cancelled);
        }
        final int interleaved = element * elementBytes + column;
        if (inverse) {
          target[interleaved] = input[plane + element];
        } else {
          target[plane + element] = input[interleaved];
        }
      }
    }
    final int wholeBytes = elements * elementBytes;
    System.arraycopy(input, wholeBytes, target, wholeBytes, input.length - wholeBytes);
    return target;
  }

  private static byte[] deflate(byte[] input, int level, BooleanSupplier cancelled) {
    checkCancellation(cancelled);
    final var work = workspace();
    final int capacity = compressedBound(input.length);
    final var output = work.scratch(capacity);
    final var deflater = work.deflater;
    try {
      deflater.setLevel(level);
      deflater.setInput(input);
      deflater.finish();
      int written = 0;
      while (!deflater.finished()) {
        checkCancellation(cancelled);
        written += deflater.deflate(output, written, Math.min(STEP, capacity - written));
        if (written == capacity && !deflater.finished()) {
          throw new IllegalArgumentException("Compressed HDF5 chunk exceeds its zlib bound");
        }
      }
      return Arrays.copyOf(output, written);
    } finally {
      deflater.reset();
    }
  }

  private static byte[] inflate(byte[] input, int maxBytes, BooleanSupplier cancelled) {
    checkCancellation(cancelled);
    final var work = workspace();
    final int capacity = Math.addExact(maxBytes, 1);
    final var output = work.scratch(capacity);
    final var inflater = work.inflater;
    try {
      inflater.setInput(input);
      int written = 0;
      while (!inflater.finished()) {
        checkCancellation(cancelled);
        final int step = inflater.inflate(output, written, Math.min(STEP, capacity - written));
        written += step;
        if (written > maxBytes || step == 0 && !inflater.finished()) {
          throw new IllegalArgumentException("Truncated or oversized HDF5 deflate chunk");
        }
      }
      if (inflater.getRemaining() != 0) {
        throw new IllegalArgumentException("Trailing bytes after HDF5 deflate stream");
      }
      return Arrays.copyOf(output, written);
    } catch (DataFormatException failure) {
      throw new IllegalArgumentException("Invalid HDF5 deflate stream", failure);
    } finally {
      inflater.reset();
    }
  }

  private static Workspace workspace() {
    var work = WORK.get();
    if (work == null) {
      work = new Workspace();
      WORK.set(work);
    }
    return work;
  }

  /** Release codec state when a compute worker exits. */
  public static void releaseThreadBuffers() {
    final var work = WORK.get();
    if (work != null) {
      work.deflater.end();
      work.inflater.end();
      WORK.remove();
    }
  }

  private static void checkCancellation(BooleanSupplier cancelled) {
    if (cancelled.getAsBoolean()) {
      throw new CancellationException("Conversion cancelled during chunk codec");
    }
  }

  private static final class Workspace {
    private final Deflater deflater = new Deflater();
    private final Inflater inflater = new Inflater();
    private byte[] retained = new byte[0];

    private byte[] scratch(int size) {
      if (size > MAX_RETAINED_BYTES) {
        return new byte[size];
      }
      if (size > retained.length) {
        retained = new byte[size];
      }
      return retained;
    }
  }
}
