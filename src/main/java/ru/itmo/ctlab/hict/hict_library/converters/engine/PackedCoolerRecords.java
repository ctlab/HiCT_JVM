package ru.itmo.ctlab.hict.hict_library.converters.engine;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Arrays;
import java.util.concurrent.CancellationException;
import java.util.function.BooleanSupplier;
import java.util.zip.Deflater;
import java.util.zip.DeflaterOutputStream;
import java.util.zip.InflaterInputStream;

/** Integer Cooler records packed by output row and column for band partitioning. */
public final class PackedCoolerRecords {
  private long[] keys;
  private long[] counts;
  private int size;
  private long firstKey = -1;
  private long lastKey;

  public PackedCoolerRecords(int capacity) {
    keys = new long[capacity];
    counts = new long[capacity];
  }

  public void add(long key, long count) {
    if (size == keys.length) {
      final int capacity = Math.addExact(size, Math.max(8, size / 2));
      keys = Arrays.copyOf(keys, capacity);
      counts = Arrays.copyOf(counts, capacity);
    }
    keys[size] = key;
    counts[size] = count;
    if (Long.compareUnsigned(key, firstKey) < 0) {
      firstKey = key;
    }
    if (Long.compareUnsigned(key, lastKey) > 0) {
      lastKey = key;
    }
    size++;
  }

  public static long key(long row, long column) {
    return row << 32 | column;
  }

  public static long row(long key) {
    return key >>> 32;
  }

  public static long column(long key) {
    return key & 0xffff_ffffL;
  }

  public int size() {
    return size;
  }

  public long keyAt(int index) {
    return keys[index];
  }

  public long countAt(int index) {
    return counts[index];
  }

  /** Stable least-significant-digit radix sort of unsigned coordinate keys. */
  public void sortAndCompact(BooleanSupplier cancelled) {
    if (size < 2) {
      return;
    }
    boolean ordered = true;
    long varyingBits = 0;
    for (int i = 1; i < size; i++) {
      if ((i & 4095) == 0) {
        checkCancelled(cancelled);
      }
      varyingBits |= keys[0] ^ keys[i];
      ordered &= Long.compareUnsigned(keys[i - 1], keys[i]) <= 0;
    }
    if (!ordered) {
      radixSort(varyingBits, cancelled);
    }
    int write = 0;
    for (int first = 0; first < size;) {
      checkCancelled(cancelled);
      final long key = keys[first];
      int end = first + 1;
      while (end < size && keys[end] == key) {
        if ((end & 4095) == 0) {
          checkCancelled(cancelled);
        }
        end++;
      }
      // The original COO writer orders equal coordinates by signed count before Math.addExact.
      Arrays.sort(counts, first, end);
      long sum = counts[first];
      for (int i = first + 1; i < end; i++) {
        sum = Math.addExact(sum, counts[i]);
      }
      keys[write] = key;
      counts[write] = sum;
      write++;
      first = end;
    }
    size = write;
  }

  private void radixSort(long varyingBits, BooleanSupplier cancelled) {
    var sortedKeys = new long[size];
    var sortedCounts = new long[size];
    final var positions = new int[256];
    for (int shift = 0; shift < Long.SIZE; shift += Byte.SIZE) {
      if (((varyingBits >>> shift) & 255) == 0) {
        continue;
      }
      Arrays.fill(positions, 0);
      for (int i = 0; i < size; i++) {
        if ((i & 4095) == 0) {
          checkCancelled(cancelled);
        }
        positions[(int) ((keys[i] >>> shift) & 255)]++;
      }
      int offset = 0;
      for (int digit = 0; digit < positions.length; digit++) {
        final int length = positions[digit];
        positions[digit] = offset;
        offset += length;
      }
      for (int i = 0; i < size; i++) {
        if ((i & 4095) == 0) {
          checkCancelled(cancelled);
        }
        final int position = positions[(int) ((keys[i] >>> shift) & 255)]++;
        sortedKeys[position] = keys[i];
        sortedCounts[position] = counts[i];
      }
      final var previousKeys = keys;
      final var previousCounts = counts;
      keys = sortedKeys;
      counts = sortedCounts;
      sortedKeys = previousKeys;
      sortedCounts = previousCounts;
    }
  }

  /** A spill run with delta-coded coordinates and signed counts. */
  public Run encode(BooleanSupplier cancelled) throws IOException {
    final var bytes = new ByteArrayOutputStream();
    final var deflater = new Deflater(Deflater.BEST_SPEED);
    try (var stream = new BufferedOutputStream(new DeflaterOutputStream(bytes, deflater, 16 * 1024))) {
      long previousRow = 0;
      long previousColumn = 0;
      for (int index = 0; index < size; index++) {
        if ((index & 4095) == 0) {
          checkCancelled(cancelled);
        }
        final long row = row(keys[index]);
        final long col = column(keys[index]);
        writeLong(stream, row - previousRow);
        writeLong(stream, col - previousColumn);
        writeLong(stream, counts[index]);
        previousRow = row;
        previousColumn = col;
      }
    } finally {
      deflater.end();
    }
    return new Run(size, firstKey, lastKey, bytes.toByteArray());
  }

  public void addRun(Run run, BooleanSupplier cancelled) throws IOException {
    try (var stream = new BufferedInputStream(new InflaterInputStream(new ByteArrayInputStream(run.data())))) {
      long row = 0;
      long col = 0;
      for (int index = 0; index < run.records(); index++) {
        if ((index & 4095) == 0) {
          checkCancelled(cancelled);
        }
        row += readLong(stream);
        col += readLong(stream);
        add(key(row, col), readLong(stream));
      }
      if (stream.read() != -1) {
        throw new IOException("Cooler spill run contains more records than expected");
      }
    }
  }

  private static void writeLong(OutputStream stream, long number) throws IOException {
    long encoded = (number << 1) ^ (number >> 63);
    while ((encoded & ~127L) != 0) {
      stream.write((int) ((encoded & 127) | 128));
      encoded >>>= 7;
    }
    stream.write((int) encoded);
  }

  private static long readLong(InputStream stream) throws IOException {
    long encoded = 0;
    for (int shift = 0; shift < Long.SIZE; shift += 7) {
      final int digit = stream.read();
      if (digit < 0) {
        throw new IOException("Incomplete Cooler spill run");
      }
      encoded |= (long) (digit & 127) << shift;
      if ((digit & 128) == 0) {
        return (encoded >>> 1) ^ -(encoded & 1);
      }
    }
    throw new IOException("Invalid count or coordinate in Cooler spill run");
  }

  private static void checkCancelled(BooleanSupplier cancelled) {
    if (cancelled.getAsBoolean()) {
      throw new CancellationException("Cooler export cancelled");
    }
  }

  public record Run(int records, long firstKey, long lastKey, byte[] data) {
  }
}
