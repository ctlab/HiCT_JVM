package ru.itmo.ctlab.hict.hict_library.converters.engine;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BooleanSupplier;

/** Keeps compressed band runs within a shared limit, spilling during ordered commits. */
public final class CoolerSpillBands {
  private static final int HEADER_BYTES = 2 * Integer.BYTES + 2 * Long.BYTES;
  private final Path directory;
  private final long memoryLimit;
  private long retainedBytes;
  private long spillBytes;
  private long sequence;

  public CoolerSpillBands(Path directory, long memoryLimit) {
    this.directory = directory;
    this.memoryLimit = memoryLimit;
  }

  public Band create() {
    return new Band(directory.resolve("band-" + sequence++ + ".bin"));
  }

  public void append(Band band, PackedCoolerRecords.Run run) throws IOException {
    if (run.records() <= 0) {
      return;
    }
    final long bytes = encodedSize(run);
    if (band.spilled == 0 && bytes <= memoryLimit - retainedBytes) {
      band.retained.add(run);
      retainedBytes += bytes;
    } else {
      try (var out = new DataOutputStream(new BufferedOutputStream(Files.newOutputStream(band.path,
        StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND)))) {
        out.writeInt(run.records());
        out.writeLong(run.firstKey());
        out.writeLong(run.lastKey());
        out.writeInt(run.data().length);
        out.write(run.data());
      }
      band.spilled++;
      spillBytes += bytes;
    }
    band.records += run.records();
    band.firstKey = Long.compareUnsigned(run.firstKey(), band.firstKey) < 0 ? run.firstKey() : band.firstKey;
    band.lastKey = Long.compareUnsigned(run.lastKey(), band.lastKey) > 0 ? run.lastKey() : band.lastKey;
    band.encodedBytes += bytes;
  }

  /** Completes oversized bands in key order without materializing their full contents. */
  public void splitOversized(Band original, long maximum, List<Band> result,
                             BooleanSupplier cancelled) throws IOException {
    if (original.records() <= maximum) {
      result.add(original);
      return;
    }
    final long bit = Long.highestOneBit(original.firstKey ^ original.lastKey);
    if (bit == 0) {
      collapseIdenticalKeys(original, result, cancelled);
      return;
    }
    final var left = create();
    final var right = create();
    forEachRun(original, run -> {
      if (((run.firstKey() ^ run.lastKey()) & bit) == 0) {
        append((run.firstKey() & bit) == 0 ? left : right, run);
        return;
      }
      final var decoded = new PackedCoolerRecords(run.records());
      decoded.addRun(run, cancelled);
      final var before = new PackedCoolerRecords(0);
      final var after = new PackedCoolerRecords(0);
      for (int index = 0; index < decoded.size(); index++) {
        final long key = decoded.keyAt(index);
        ((key & bit) == 0 ? before : after).add(key, decoded.countAt(index));
      }
      if (before.size() > 0) {
        append(left, before.encode(cancelled));
      }
      if (after.size() > 0) {
        append(right, after.encode(cancelled));
      }
    });
    discard(original);
    splitOversized(left, maximum, result, cancelled);
    splitOversized(right, maximum, result, cancelled);
  }

  private void collapseIdenticalKeys(Band original, List<Band> result, BooleanSupplier cancelled) throws IOException {
    final var totals = new BigInteger[]{BigInteger.ZERO, BigInteger.ZERO};
    forEachRun(original, run -> {
      final var decoded = new PackedCoolerRecords(run.records());
      decoded.addRun(run, cancelled);
      long negative = 0, positive = 0;
      for (int index = 0; index < decoded.size(); index++) {
        final long count = decoded.countAt(index);
        if (count < 0) {
          negative = Math.addExact(negative, count);
        } else if (Long.MAX_VALUE - positive < count) {
          totals[1] = totals[1].add(BigInteger.valueOf(positive));
          positive = count;
        } else {
          positive += count;
        }
      }
      totals[0] = totals[0].add(BigInteger.valueOf(negative));
      totals[1] = totals[1].add(BigInteger.valueOf(positive));
    });
    // Legacy tie ordering adds every negative count before any positive count.
    final long negative = totals[0].longValueExact();
    final long total = BigInteger.valueOf(negative).add(totals[1]).longValueExact();
    final var compact = new PackedCoolerRecords(1);
    compact.add(original.firstKey, total);
    discard(original);
    append(original, compact.encode(cancelled));
    result.add(original);
  }

  public List<PackedCoolerRecords.Run> read(Band band) throws IOException {
    final var runs = new ArrayList<PackedCoolerRecords.Run>(band.retained.size() + band.spilled);
    forEachRun(band, runs::add);
    return runs;
  }

  private void forEachRun(Band band, RunConsumer consumer) throws IOException {
    for (final var run : band.retained) {
      consumer.accept(run);
    }
    if (band.spilled > 0) {
      try (var in = new DataInputStream(new BufferedInputStream(Files.newInputStream(band.path)))) {
        for (int index = 0; index < band.spilled; index++) {
          final int count = in.readInt();
          final long first = in.readLong();
          final long last = in.readLong();
          final var data = new byte[in.readInt()];
          in.readFully(data);
          consumer.accept(new PackedCoolerRecords.Run(count, first, last, data));
        }
      }
    }
  }

  public void discard(Band band) throws IOException {
    for (final var run : band.retained) {
      retainedBytes -= encodedSize(run);
    }
    if (band.spilled > 0) {
      spillBytes -= Files.size(band.path);
      Files.delete(band.path);
    }
    band.retained.clear();
    band.spilled = 0;
    band.records = 0;
    band.encodedBytes = 0;
    band.firstKey = -1;
    band.lastKey = 0;
  }

  public long spillBytes() {
    return spillBytes;
  }

  private static long encodedSize(PackedCoolerRecords.Run run) {
    return HEADER_BYTES + (long) run.data().length;
  }

  @FunctionalInterface
  private interface RunConsumer {
    void accept(PackedCoolerRecords.Run run) throws IOException;
  }

  public static final class Band {
    private final Path path;
    private final List<PackedCoolerRecords.Run> retained = new ArrayList<>();
    private int spilled;
    private long records;
    private long encodedBytes;
    private long firstKey = -1;
    private long lastKey;

    private Band(Path path) {
      this.path = path;
    }

    public long records() {
      return records;
    }

    public long encodedBytes() {
      return encodedBytes;
    }
  }
}
