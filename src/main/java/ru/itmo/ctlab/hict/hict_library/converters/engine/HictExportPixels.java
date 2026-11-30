package ru.itmo.ctlab.hict.hict_library.converters.engine;

import ch.systemsx.cisd.hdf5.HDF5DataSet;
import ch.systemsx.cisd.hdf5.HDF5DataClass;
import ch.systemsx.cisd.hdf5.IHDF5Reader;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import ru.itmo.ctlab.hict.hict_library.visualization.CoverageNormalizer.ContactVisitor;

import static ru.itmo.ctlab.hict.hict_library.chunkedfile.util.PathGenerators.*;

/** Reads source matrix block ranges on the HDF5 owner and decodes them in workers. */
public final class HictExportPixels implements AutoCloseable {
  private static final long BYTES_PER_PIXEL = 96;

  private final IHDF5Reader reader;
  private final long resolution;
  private final String lengthsPath;
  private final String offsetsPath;
  private final String densePath;
  private final int denseSide;
  private final int denseCells;
  private final int[] denseShape;
  private final boolean floatCounts;
  private final boolean floatDense;
  private final long[] stripeLengths;
  private final long[] stripeStarts;
  private final List<AutoCloseable> handles = new ArrayList<>();
  private final CoolerPixelColumn rows;
  private final CoolerPixelColumn columns;
  private final CoolerPixelColumn counts;
  private final H5ChunkIO.Dataset dense;
  private final H5ChunkIO.NumericFormat denseFormat;

  public HictExportPixels(IHDF5Reader reader, long resolution, Optional<H5ChunkIO> io, long maxChunkBytes,
                          Consumer<String> logger) {
    this(reader, resolution, io, maxChunkBytes, logger, TaskPlanner.STRIPE_SIZE, false);
  }

  HictExportPixels(IHDF5Reader reader, long resolution, Optional<H5ChunkIO> io, long maxChunkBytes,
                   Consumer<String> logger, int denseSide, boolean numericScan) {
    this.reader = reader;
    this.resolution = resolution;
    lengthsPath = getBlockLengthDatasetPath(resolution);
    offsetsPath = getBlockOffsetDatasetPath(resolution);
    densePath = getDenseBlockDatasetPath(resolution);
    this.denseSide = denseSide;
    denseCells = Math.multiplyExact(denseSide, denseSide);
    denseShape = new int[]{1, 1, denseSide, denseSide};
    floatCounts = numericScan && isFloat(reader, getBlockValuesDatasetPath(resolution));
    floatDense = numericScan && reader.object().isDataSet(densePath) && isFloat(reader, densePath);
    stripeLengths = reader.int64().readArray(getStripeLengthsBinsDatasetPath(resolution));
    stripeStarts = new long[stripeLengths.length];
    long offset = 0;
    for (int index = 0; index < stripeLengths.length; index++) {
      stripeStarts[index] = offset;
      offset += stripeLengths[index];
    }
    try {
      rows = opened(new CoolerPixelColumn(reader, getBlockRowsDatasetPath(resolution), false, io, null, maxChunkBytes, logger));
      columns = opened(new CoolerPixelColumn(reader, getBlockColsDatasetPath(resolution), false, io, null, maxChunkBytes, logger));
      counts = opened(new CoolerPixelColumn(reader, getBlockValuesDatasetPath(resolution), floatCounts, io, null, maxChunkBytes, logger));
      H5ChunkIO.Dataset denseData = null;
      H5ChunkIO.NumericFormat format = null;
      if (io.isPresent() && reader.object().isDataSet(densePath)) {
        final var info = reader.object().getDataSetInformation(densePath);
        final var chunks = info.tryGetChunkSizes();
        if (Arrays.equals(chunks, denseShape)) {
          final HDF5DataSet handle = opened(reader.object().openDataSet(densePath));
          final var candidate = io.get().dataset(handle);
          if (candidate.codec().isPresent() && candidate.numChunks() == info.getDimensions()[0]) {
            format = candidate.numericFormat().filter(f -> f.floatingPoint() == floatDense && f.width() == Long.BYTES).orElse(null);
            if (format != null) {
              denseData = candidate;
            }
          }
        }
      }
      dense = denseData;
      denseFormat = format;
    } catch (RuntimeException | Error failure) {
      try {
        close();
      } catch (Exception closeFailure) {
        failure.addSuppressed(closeFailure);
      }
      throw failure;
    }
  }

  private static boolean isFloat(IHDF5Reader reader, String path) {
    return reader.object().getDataSetInformation(path).getTypeInformation().getDataClass() == HDF5DataClass.FLOAT;
  }

  private <T extends AutoCloseable> T opened(T handle) {
    handles.add(handle);
    return handle;
  }

  /** Plans flat block-table ranges in row order and splits wide stripes between blocks. */
  public Plan plan(long preferredBytes, long budget, BooleanSupplier cancelled) {
    final var tasks = new ArrayList<TaskPlanner.Task>();
    final int stripes = stripeLengths.length;
    final int rowsPerRead = Math.max(1, 262_144 / Math.max(1, stripes));
    long first = -1, end = 0, estimate = 0, pixels = 0;
    for (int rowStart = 0; rowStart < stripes; rowStart += rowsPerRead) {
      check(cancelled);
      final int rows = Math.min(rowsPerRead, stripes - rowStart);
      final int length = Math.multiplyExact(rows, stripes);
      final long tableOffset = (long) rowStart * stripes;
      final var lengths = reader.int64().readArrayBlockWithOffset(lengthsPath, length, tableOffset);
      final var offsets = reader.int64().readArrayBlockWithOffset(offsetsPath, length, tableOffset);
      for (int localRow = 0; localRow < rows; localRow++) {
        for (int column = rowStart + localRow; column < stripes; column++) {
          final int index = localRow * stripes + column;
          final long count = lengths[index];
          if (count <= 0) {
            continue;
          }
          final long blockBytes = Math.multiplyExact(BYTES_PER_PIXEL, offsets[index] < 0 ? denseCells : count);
          if (blockBytes > budget) {
            throw new IllegalArgumentException("A block at resolution " + resolution + " exceeds the export memory budget");
          }
          if (first >= 0 && blockBytes > preferredBytes - estimate) {
            tasks.add(new TaskPlanner.Task(resolution, first, end, estimate));
            first = -1;
            estimate = 0;
          }
          if (first < 0) {
            first = tableOffset + index;
          }
          end = tableOffset + index + 1;
          estimate = Math.addExact(estimate, blockBytes);
          pixels = Math.addExact(pixels, count);
        }
      }
    }
    if (first >= 0) {
      tasks.add(new TaskPlanner.Task(resolution, first, end, estimate));
    }
    return new Plan(List.copyOf(tasks), pixels);
  }

  public Read read(TaskPlanner.Task task, BooleanSupplier cancelled) {
    final var blocks = new ArrayList<InputBlock>();
    final var spans = new ArrayList<SparseSpan>();
    long runOffset = 0;
    int runLength = 0;
    long entries = 0;
    final int stripes = stripeLengths.length;
    final int firstRow = (int) (task.firstRow() / stripes);
    final int lastRow = (int) ((task.endRow() - 1) / stripes);
    for (int row = firstRow; row <= lastRow; row++) {
      check(cancelled);
      final long rowStart = (long) row * stripes;
      final int firstColumn = (int) Math.max(row, task.firstRow() - rowStart);
      final int columnCount = (int) Math.min(stripes, task.endRow() - rowStart) - firstColumn;
      if (columnCount <= 0) {
        continue;
      }
      final var lengths = reader.int64().readArrayBlockWithOffset(lengthsPath, columnCount, rowStart + firstColumn);
      final var offsets = reader.int64().readArrayBlockWithOffset(offsetsPath, columnCount, rowStart + firstColumn);
      for (int index = 0; index < columnCount; index++) {
        final long reportedCount = lengths[index];
        if (reportedCount <= 0) {
          continue;
        }
        final int column = firstColumn + index;
        final long offset = offsets[index];
        entries += reportedCount;
        if (runLength > 0 && (offset < 0 || offset != runOffset + runLength)) {
          blocks.add(readSparse(runOffset, runLength, spans, cancelled));
          spans.clear();
          runLength = 0;
        }
        if (offset < 0) {
          final long denseIndex = -(offset + 1L);
          final long[] coordinate = {denseIndex, 0, 0, 0};
          blocks.add(readDense(row, column, coordinate));
        } else {
          if (runLength == 0) {
            runOffset = offset;
          }
          final int count = Math.toIntExact(reportedCount);
          spans.add(new SparseSpan(runLength, count, stripeStarts[row], stripeStarts[column]));
          runLength = Math.addExact(runLength, count);
        }
      }
    }
    if (runLength > 0) {
      blocks.add(readSparse(runOffset, runLength, spans, cancelled));
    }
    return new Read(List.copyOf(blocks), entries);
  }

  private DenseBlock readDense(int row, int column, long[] coordinate) {
    if (dense != null) {
      return new DenseBlock(row, column, dense.readChunk(coordinate), null, null);
    }
    if (floatDense) {
      final var values = reader.float64().readMDArrayBlockWithOffset(densePath, denseShape, coordinate);
      return new DenseBlock(row, column, null, null, values.getAsFlatArray());
    }
    final var values = reader.int64().readMDArrayBlockWithOffset(densePath, denseShape, coordinate);
    return new DenseBlock(row, column, null, values.getAsFlatArray(), null);
  }

  private SparseBlock readSparse(long offset, int length, List<SparseSpan> spans, BooleanSupplier cancelled) {
    return new SparseBlock(List.copyOf(spans), rows.read(offset, length, cancelled),
      columns.read(offset, length, cancelled), counts.read(offset, length, cancelled));
  }

  public void decode(Read read, PixelConsumer pixel, BooleanSupplier cancelled) {
    for (final var block : read.blocks()) {
      check(cancelled);
      if (block instanceof SparseBlock sparse) {
        final var rowCoordinates = rows.decodeIntegers(sparse.rows(), cancelled);
        final var colCoordinates = columns.decodeIntegers(sparse.columns(), cancelled);
        final var values = counts.decodeIntegers(sparse.counts(), cancelled);
        for (final var span : sparse.spans()) {
          final int end = span.from() + span.cells();
          for (int index = span.from(); index < end; index++) {
            if ((index & 4095) == 0) {
              check(cancelled);
            }
            pixel.accept(span.rowStart() + rowCoordinates[index], span.columnStart() + colCoordinates[index], values[index]);
          }
        }
      } else if (block instanceof DenseBlock full) {
        decodeDense(full, pixel, cancelled);
      }
    }
  }

  private void decodeDense(DenseBlock block, PixelConsumer pixel, BooleanSupplier cancelled) {
    final long[] values = decodeDenseIntegers(block, cancelled);
    final long firstRow = stripeStarts[block.row()];
    final long firstColumn = stripeStarts[block.column()];
    final int height = Math.toIntExact(stripeLengths[block.row()]);
    final int width = Math.toIntExact(stripeLengths[block.column()]);
    for (int row = 0; row < height; row++) {
      check(cancelled);
      for (int col = block.row() == block.column() ? row : 0; col < width; col++) {
        final long count = values[row * denseSide + col];
        if (count != 0) {
          pixel.accept(firstRow + row, firstColumn + col, count);
        }
      }
    }
  }

  private long[] decodeDenseIntegers(DenseBlock block, BooleanSupplier cancelled) {
    if (block.values() != null) {
      return block.values();
    }
    final var values = new long[denseCells];
    decodeDenseChunk(block.stored(), cancelled).asLongBuffer().get(values);
    return values;
  }

  private ByteBuffer decodeDenseChunk(H5ChunkIO.StoredChunk stored, BooleanSupplier cancelled) {
    final var plain = dense.codec().orElseThrow().decode(stored.bytes(), stored.filterMask(), denseCells * Long.BYTES, cancelled);
    return ByteBuffer.wrap(plain).order(denseFormat.order());
  }

  /** Decode in workers while replaying contacts in their original source order. */
  List<DecodedContacts> decodeForScan(Read read, BooleanSupplier cancelled) {
    final var decoded = new ArrayList<DecodedContacts>();
    for (final var block : read.blocks()) {
      check(cancelled);
      if (block instanceof SparseBlock sparse) {
        final var rowCoordinates = rows.decodeIntegers(sparse.rows(), cancelled);
        final var colCoordinates = columns.decodeIntegers(sparse.columns(), cancelled);
        final var floats = floatCounts ? counts.decodeDoubles(sparse.counts(), cancelled) : null;
        final var integers = floatCounts ? null : counts.decodeIntegers(sparse.counts(), cancelled);
        decoded.add((visitor, stopped) -> {
          for (final var span : sparse.spans()) {
            final int end = span.from() + span.cells();
            for (int index = span.from(); index < end; index++) {
              if ((index & 4095) == 0) {
                check(stopped);
              }
              visitor.accept(span.rowStart() + rowCoordinates[index], span.columnStart() + colCoordinates[index],
                floats == null ? integers[index] : floats[index]);
            }
          }
        });
      } else if (block instanceof DenseBlock full) {
        final var floats = floatDense ? decodeDenseFloats(full, cancelled) : null;
        final var integers = floatDense ? null : decodeDenseIntegers(full, cancelled);
        final long firstRow = stripeStarts[full.row()];
        final long firstCol = stripeStarts[full.column()];
        final boolean diagonal = full.row() == full.column();
        decoded.add((visitor, stopped) -> {
          for (int row = 0; row < denseSide; row++) {
            check(stopped);
            for (int col = diagonal ? row : 0; col < denseSide; col++) {
              final int index = row * denseSide + col;
              final double value = floats == null ? integers[index] : floats[index];
              if (value != 0.0) {
                visitor.accept(firstRow + row, firstCol + col, value);
              }
            }
          }
        });
      }
    }
    return decoded;
  }

  private double[] decodeDenseFloats(DenseBlock block, BooleanSupplier cancelled) {
    if (block.floatingValues() != null) {
      return block.floatingValues();
    }
    final var values = new double[denseCells];
    decodeDenseChunk(block.stored(), cancelled).asDoubleBuffer().get(values);
    return values;
  }

  @FunctionalInterface
  interface DecodedContacts {
    void visit(ContactVisitor visitor, BooleanSupplier cancelled);
  }

  private static void check(BooleanSupplier cancelled) {
    if (cancelled.getAsBoolean()) {
      throw new CancellationException("Cooler export cancelled");
    }
  }

  @Override
  public void close() throws Exception {
    Exception failure = null;
    for (final var handle : handles.reversed()) {
      try {
        handle.close();
      } catch (Exception error) {
        if (failure == null) {
          failure = error;
        } else {
          failure.addSuppressed(error);
        }
      }
    }
    handles.clear();
    if (failure != null) {
      throw failure;
    }
  }

  @FunctionalInterface
  public interface PixelConsumer {
    void accept(long row, long column, long count);
  }

  public record Plan(List<TaskPlanner.Task> tasks, long entries) {
  }

  public record Read(List<InputBlock> blocks, long entries) {
  }

  private sealed interface InputBlock permits SparseBlock, DenseBlock {
  }

  private record SparseBlock(List<SparseSpan> spans, CoolerPixelColumn.Read rows, CoolerPixelColumn.Read columns,
                            CoolerPixelColumn.Read counts) implements InputBlock {
  }

  private record SparseSpan(int from, int cells, long rowStart, long columnStart) {
  }

  private record DenseBlock(int row, int column, H5ChunkIO.StoredChunk stored, long[] values,
                            double[] floatingValues) implements InputBlock {
  }
}
