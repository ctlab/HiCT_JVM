package ru.itmo.ctlab.hict.hict_library.converters.engine;

import ch.systemsx.cisd.hdf5.HDF5DataSet;
import ch.systemsx.cisd.hdf5.IHDF5Reader;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

/** Reads a Cooler pixel column on the I/O thread and decodes it on a worker. */
public final class CoolerPixelColumn implements AutoCloseable {
  private final IHDF5Reader reader;
  private final String path;
  private final boolean floatingPoint;
  private final DecodedCache cache;
  private final HDF5DataSet handle;
  private final H5ChunkIO.Dataset direct;
  private final H5ChunkIO.NumericFormat format;
  private final int chunkElements;

  public CoolerPixelColumn(IHDF5Reader reader, String path, boolean floatingPoint,
                           Optional<H5ChunkIO> io, DecodedCache cache, long maxChunkBytes,
                           Consumer<String> log) {
    this.reader = reader;
    this.path = path;
    this.floatingPoint = floatingPoint;
    this.cache = cache;
    if (io.isEmpty()) {
      handle = null;
      direct = null;
      format = null;
      chunkElements = 0;
      return;
    }
    final var opened = reader.object().openDataSet(path);
    try {
      final var dataset = io.orElseThrow().dataset(opened);
      final var info = reader.object().getDataSetInformation(path);
      final var chunks = info.tryGetChunkSizes();
      final var dimensions = info.getDimensions();
      final var numeric = dataset.codec().isPresent() ? dataset.numericFormat().orElse(null) : null;
      if (numeric != null && numeric.floatingPoint() == floatingPoint && dimensions.length == 1
        && chunks != null && chunks.length == 1 && (long) chunks[0] * numeric.width() <= maxChunkBytes
        && dataset.numChunks() == Math.ceilDiv(dimensions[0], chunks[0])) {
        handle = opened;
        direct = dataset;
        format = numeric;
        chunkElements = chunks[0];
        return;
      }
      if (dataset.codec().isPresent()) {
        log.accept("HICT_ENGINE using normal HDF5 I/O for " + path
          + " because its numeric type, chunk size or allocation requires HDF5");
      }
    } catch (RuntimeException | Error failure) {
      opened.close();
      throw failure;
    }
    opened.close();
    handle = null;
    direct = null;
    format = null;
    chunkElements = 0;
  }

  public Read read(long offset, int elements, BooleanSupplier cancelled) {
    if (elements == 0) {
      return new Read(0, List.of(), new long[0], null);
    }
    if (direct == null) {
      return floatingPoint
        ? new Read(elements, List.of(), null, reader.float64().readArrayBlockWithOffset(path, elements, offset))
        : new Read(elements, List.of(), reader.int64().readArrayBlockWithOffset(path, elements, offset), null);
    }

    final var pieces = new ArrayList<Piece>();
    final long end = Math.addExact(offset, elements);
    for (long current = offset; current < end;) {
      checkCancelled(cancelled);
      final long chunkOffset = current - current % chunkElements;
      final int first = (int) (current - chunkOffset);
      final int count = (int) Math.min(chunkElements - first, end - current);
      final var key = new CacheKey(this, chunkOffset);
      final byte[] cached = cache == null ? null : cache.get(key);
      final var stored = cached == null ? direct.readChunk(new long[]{chunkOffset}) : null;
      pieces.add(new Piece(key, first, count, cached, stored));
      current += count;
    }
    return new Read(elements, List.copyOf(pieces), null, null);
  }

  public long[] decodeIntegers(Read batch, BooleanSupplier cancelled) {
    if (batch.integers != null) {
      return batch.integers;
    }
    final long[] values = new long[batch.elements];
    int position = 0;
    for (final var piece : batch.pieces) {
      checkCancelled(cancelled);
      final var input = decodedBytes(piece, cancelled);
      final int end = position + piece.count();
      for (; position < end; position++) {
        values[position] = switch (format.width()) {
          case 1 -> input.get();
          case 2 -> input.getShort();
          case 4 -> input.getInt();
          case 8 -> input.getLong();
          default -> throw new IllegalStateException("Unsupported raw Cooler integer width");
        };
      }
    }
    return values;
  }

  public double[] decodeDoubles(Read batch, BooleanSupplier cancelled) {
    if (batch.doubles != null) {
      return batch.doubles;
    }
    final double[] values = new double[batch.elements];
    int position = 0;
    for (final var piece : batch.pieces) {
      checkCancelled(cancelled);
      final var input = decodedBytes(piece, cancelled);
      final int end = position + piece.count();
      for (; position < end; position++) {
        values[position] = input.getDouble();
      }
    }
    return values;
  }

  private ByteBuffer decodedBytes(Piece piece, BooleanSupplier cancelled) {
    byte[] decoded = piece.cached();
    if (decoded == null) {
      final var stored = piece.stored();
      decoded = direct.codec().orElseThrow().decode(stored.bytes(), stored.filterMask(),
        Math.multiplyExact(chunkElements, format.width()), cancelled);
      if (cache != null) {
        cache.put(piece.key(), decoded);
      }
    }
    return ByteBuffer.wrap(decoded).order(format.order()).position(piece.first() * format.width());
  }

  private static void checkCancelled(BooleanSupplier cancelled) {
    if (cancelled.getAsBoolean()) {
      throw new CancellationException("Cooler pixel read cancelled");
    }
  }

  @Override
  public void close() {
    if (handle != null) {
      handle.close();
    }
  }

  public static final class Read {
    private final int elements;
    private final List<Piece> pieces;
    private final long[] integers;
    private final double[] doubles;

    private Read(int elements, List<Piece> pieces, long[] integers, double[] doubles) {
      this.elements = elements;
      this.pieces = pieces;
      this.integers = integers;
      this.doubles = doubles;
    }
  }

  private record Piece(CacheKey key, int first, int count, byte[] cached, H5ChunkIO.StoredChunk stored) {
  }

  private record CacheKey(CoolerPixelColumn column, long offset) {
  }

  public static final class DecodedCache {
    private final long capacity;
    private final LinkedHashMap<CacheKey, byte[]> chunks = new LinkedHashMap<>(16, 0.75f, true);
    private long used;
    private long hits;
    private long misses;

    public DecodedCache(long capacity) {
      this.capacity = capacity;
    }

    private synchronized byte[] get(CacheKey key) {
      final var found = chunks.get(key);
      if (found == null) {
        misses++;
      } else {
        hits++;
      }
      return found;
    }

    private synchronized void put(CacheKey key, byte[] decoded) {
      if (decoded.length > capacity || chunks.get(key) != null) {
        return;
      }
      final var iterator = chunks.values().iterator();
      while (used > capacity - decoded.length) {
        used -= iterator.next().length;
        iterator.remove();
      }
      chunks.put(key, decoded);
      used += decoded.length;
    }

    public synchronized String summary() {
      return "decoded_column_cache_bytes=" + used + " capacity=" + capacity + " hits=" + hits + " misses=" + misses;
    }
  }
}
