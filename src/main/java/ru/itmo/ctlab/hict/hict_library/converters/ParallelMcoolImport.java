package ru.itmo.ctlab.hict.hict_library.converters;

import ch.systemsx.cisd.base.mdarray.MDDoubleArray;
import ch.systemsx.cisd.base.mdarray.MDLongArray;
import ch.systemsx.cisd.hdf5.HDF5FloatStorageFeatures;
import ch.systemsx.cisd.hdf5.HDF5IntStorageFeatures;
import ch.systemsx.cisd.hdf5.IHDF5Reader;
import ch.systemsx.cisd.hdf5.IHDF5Writer;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.CancellationException;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import ru.itmo.ctlab.hict.hict_library.converters.engine.ChunkAssembler;
import ru.itmo.ctlab.hict.hict_library.converters.engine.ConversionResources;
import ru.itmo.ctlab.hict.hict_library.converters.engine.CoolerPixelColumn;
import ru.itmo.ctlab.hict.hict_library.converters.engine.H5ChunkIO;
import ru.itmo.ctlab.hict.hict_library.converters.engine.PipelineExecutor;
import ru.itmo.ctlab.hict.hict_library.converters.engine.TaskPlanner;

import static ru.itmo.ctlab.hict.hict_library.converters.McoolToHictConverter.*;
import static ru.itmo.ctlab.hict.hict_library.converters.engine.TaskPlanner.STRIPE_SIZE;

/** Runs the Cooler COUNT and BUILD passes on one HDF5 owner and a shared compute pool. */
final class ParallelMcoolImport implements AutoCloseable {
  private static final int DENSE_ELEMENTS = STRIPE_SIZE * STRIPE_SIZE;
  private static final int DENSE_THRESHOLD = DENSE_ELEMENTS / 2;
  private static final int[] DENSE_SHAPE = {1, 1, STRIPE_SIZE, STRIPE_SIZE};
  private static final long DENSE_BYTES = DENSE_ELEMENTS * Long.BYTES;
  private static final long BYTES_PER_PIXEL = 160;
  private static final BooleanSupplier INTERRUPTED = () -> Thread.currentThread().isInterrupted();

  private final IHDF5Writer target;
  private final Consumer<String> log;
  private final ConversionResources work;
  private final Optional<H5ChunkIO> io;
  private final CoolerPixelColumn.DecodedCache cache;
  private final Map<Long, Resolution> resolutions = new HashMap<>();
  private final List<AutoCloseable> handles = new ArrayList<>();
  private final List<TaskPlanner.Task> countTasks;

  private ParallelMcoolImport(IHDF5Reader source, IHDF5Writer target, List<Long> selected,
                              HDF5FloatStorageFeatures floats, ConversionResources resources,
                              Consumer<String> log) throws Exception {
    this.target = target;
    this.log = log;
    this.io = H5ChunkIO.forCurrentThread(log);
    final long cacheBytes = io.isPresent() ? reserveColumnCache(source, selected, resources.budgetBytes() / 2) : 0;
    this.work = resources.withTaskBudget(resources.budgetBytes() - cacheBytes);
    this.cache = new CoolerPixelColumn.DecodedCache(cacheBytes);
    final long maxChunkBytes = Math.max(1, work.preferredTaskBytes() / 16);
    final var estimates = new ArrayList<TaskPlanner.Source>(selected.size());
    try {
      for (final long resolution : selected) {
        checkCancelled(INTERRUPTED);
        final var info = prepareResolution(source, target, resolution, floats);
        final var root = "/resolutions/" + resolution + "/pixels/";
        final var columns = remember(new CoolerPixelColumn(source, root + "bin2_id", false, io, cache, maxChunkBytes, log));
        final var rows = remember(new CoolerPixelColumn(source, root + "bin1_id", false, io, null, maxChunkBytes, log));
        final var values = remember(new CoolerPixelColumn(source, root + "count", info.floatingPoint(), io, null, maxChunkBytes, log));
        final var input = new Resolution(info, rows, columns, values);
        resolutions.put(resolution, input);
        estimates.add(new TaskPlanner.Source(resolution, input.binCount(), input::prefixEstimate));
      }
      countTasks = TaskPlanner.plan(estimates, work);
    } catch (Exception | Error failure) {
      try {
        close();
      } catch (Exception closeFailure) {
        failure.addSuppressed(closeFailure);
      }
      throw failure;
    }
  }

  private static long reserveColumnCache(IHDF5Reader source, List<Long> resolutions, long limit) {
    long bytes = 0;
    for (final long resolution : resolutions) {
      final var column = source.object().getDataSetInformation("/resolutions/" + resolution + "/pixels/bin2_id");
      final var shape = column.getDimensions();
      final var chunks = column.tryGetChunkSizes();
      if (shape.length == 1 && chunks != null && chunks.length == 1) {
        final long width = (long) chunks[0] * column.getTypeInformation().getElementSize();
        final long chunkCount = Math.ceilDiv(shape[0], chunks[0]);
        if (width > 0 && chunkCount > (limit - bytes) / width) {
          return limit;
        }
        bytes += chunkCount * width;
      }
    }
    return bytes;
  }

  static void write(IHDF5Reader source, IHDF5Writer target, List<Long> selected, ConversionOptions options,
                    HDF5IntStorageFeatures integers, HDF5FloatStorageFeatures floats,
                    ConversionResources resources, Consumer<String> log, Consumer<String> overall) {
    try (var conversion = new ParallelMcoolImport(source, target, selected, floats, resources, log)) {
      conversion.count();
      final var buildResources = conversion.prepareOutputs(selected, options, integers, floats, overall);
      conversion.build(buildResources);
      log.accept("HICT_ENGINE " + conversion.cache.summary());
      for (final long resolution : selected) {
        overall.accept("Wrote resolution " + resolution);
      }
    } catch (RuntimeException error) {
      throw error;
    } catch (Exception error) {
      throw new IllegalStateException("Parallel Cooler import failed", error);
    }
  }

  private void count() throws Exception {
    PipelineExecutor.run(work, new PipelineExecutor.Stages<CoolerPixelColumn.Read, long[], Counted, Counted>() {
      @Override
      public List<TaskPlanner.Task> plan(PipelineExecutor.IoThread thread, BooleanSupplier cancelled) {
        return countTasks;
      }

      @Override
      public CoolerPixelColumn.Read read(TaskPlanner.Task task, BooleanSupplier cancelled) {
        final var r = resolutions.get(task.resolution());
        r.startPhase(task, "count");
        return r.columns.read(r.pixelOffset(task.firstRow()), r.pixelCount(task), cancelled);
      }

      @Override
      public long[] decode(TaskPlanner.Task task, CoolerPixelColumn.Read raw, BooleanSupplier cancelled) {
        return resolutions.get(task.resolution()).columns.decodeIntegers(raw, cancelled);
      }

      @Override
      public Counted transform(TaskPlanner.Task task, long[] columns, BooleanSupplier cancelled) {
        final var r = resolutions.get(task.resolution());
        if (r.isFragment(task)) {
          final var blocks = new TreeMap<Integer, Integer>();
          for (int index = 0; index < columns.length; index++) {
            if ((index & 4095) == 0) {
              checkCancelled(cancelled);
            }
            blocks.merge(Math.toIntExact(columns[index] / STRIPE_SIZE), 1, Math::addExact);
          }
          return new Counted(null, blocks);
        }
        final var counts = new StripeCounts[r.endStripe(task) - firstStripe(task)];
        for (int i = 0; i < counts.length; i++) {
          checkCancelled(cancelled);
          final int stripe = firstStripe(task) + i;
          final int start = r.localPixelOffset(task, r.stripeStart(stripe));
          final int end = r.localPixelOffset(task, r.stripeEnd(stripe));
          counts[i] = countStripeBlocks(new StripeColumns(columns, start, end - start), r.info.stripeCount());
        }
        return new Counted(counts, null);
      }

      @Override
      public Counted encode(TaskPlanner.Task task, Counted counts, BooleanSupplier cancelled) {
        return counts;
      }

      @Override
      public void write(TaskPlanner.Task task, Counted counts, BooleanSupplier cancelled) {
        final var r = resolutions.get(task.resolution());
        if (counts.stripes() != null) {
          System.arraycopy(counts.stripes(), 0, r.counts, firstStripe(task), counts.stripes().length);
        } else {
          r.addFragment(task, counts.fragment());
        }
        r.progress.report(r.completedStripes(task));
      }
    }, INTERRUPTED, log);
  }

  private ConversionResources prepareOutputs(List<Long> selected, ConversionOptions options,
                                             HDF5IntStorageFeatures integers, HDF5FloatStorageFeatures floats,
                                             Consumer<String> overall) {
    long assemblyBytes = 0;
    for (final long resolution : selected) {
      final var r = resolutions.get(resolution);
      long sparseCount = 0;
      long denseCount = 0;
      for (int stripe = 0; stripe < r.counts.length; stripe++) {
        r.sparseBase[stripe] = sparseCount;
        r.denseBase[stripe] = denseCount;
        final var split = r.splitStripes.get(stripe);
        if (split != null) {
          split.assign(sparseCount, denseCount);
        }
        sparseCount += r.counts[stripe].sparseElementCount();
        denseCount += r.counts[stripe].denseBlockCount();
      }
      final var paths = createResolutionDatasets(target, resolution, options.chunkSize(), integers, floats,
        r.info, sparseCount, denseCount, options.compressionLevel(), log);
      final long tableSize = (long) r.info.stripeCount() * r.info.stripeCount();
      r.output = new Outputs(
        output(paths.rows(), sparseCount, false, false),
        output(paths.columns(), sparseCount, false, false),
        output(paths.values(), sparseCount, r.info.floatingPoint(), false),
        output(paths.offsets(), tableSize, false, false),
        output(paths.lengths(), tableSize, false, false),
        output(paths.dense(), denseCount, r.info.floatingPoint(), true)
      );
      assemblyBytes = Math.addExact(assemblyBytes, r.pendingBytes());
      overall.accept("Counted resolution " + resolution);
    }
    final long buildBudget = work.budgetBytes() - assemblyBytes;
    final long biggestTask = countTasks.stream().mapToLong(TaskPlanner.Task::estimatedBytes).max().orElse(1);
    if (buildBudget < biggestTask) {
      throw new IllegalArgumentException("The finest conversion ranges and output chunk buffers exceed the memory budget. "
        + "Increase the conversion budget or select a smaller output chunk size.");
    }
    log.accept("HICT_ENGINE reserved=" + assemblyBytes + " for partial output chunks");
    return work.withTaskBudget(buildBudget);
  }

  private Output output(String path, long length, boolean floatingPoint, boolean dense) {
    final var handle = remember(target.object().openDataSet(path));
    final var dataset = io.map(api -> api.dataset(handle));
    final var direct = dataset.filter(value -> value.codec().isPresent());
    final var format = direct.flatMap(H5ChunkIO.Dataset::numericFormat);
    final var order = format.map(H5ChunkIO.NumericFormat::order).orElse(ByteOrder.LITTLE_ENDIAN);
    if (direct.isPresent() && format.isEmpty()) {
      log.accept("HICT_ENGINE using normal HDF5 I/O for " + path + " because its numeric type requires HDF5");
    }
    final int chunkElements = dense ? DENSE_ELEMENTS : target.object().getDataSetInformation(path).tryGetChunkSizes()[0];
    return new Output(path, floatingPoint, dense,
      format.isPresent() ? direct.orElseThrow() : null, order,
      dense ? null : new ChunkAssembler(length, chunkElements, order), (long) chunkElements * Long.BYTES);
  }

  private void build(ConversionResources resources) throws Exception {
    PipelineExecutor.run(resources, new PipelineExecutor.Stages<PixelRead, PixelBlock, StripeBlocks[], List<OutputChunk>>() {
      @Override
      public List<TaskPlanner.Task> plan(PipelineExecutor.IoThread thread, BooleanSupplier cancelled) {
        return countTasks;
      }

      @Override
      public PixelRead read(TaskPlanner.Task task, BooleanSupplier cancelled) {
        final var r = resolutions.get(task.resolution());
        r.startPhase(task, "write");
        final long offset = r.pixelOffset(task.firstRow());
        final int count = r.pixelCount(task);
        return new PixelRead(r.rows.read(offset, count, cancelled), r.columns.read(offset, count, cancelled),
          r.values.read(offset, count, cancelled));
      }

      @Override
      public PixelBlock decode(TaskPlanner.Task task, PixelRead raw, BooleanSupplier cancelled) {
        final var r = resolutions.get(task.resolution());
        final var rows = r.rows.decodeIntegers(raw.rows(), cancelled);
        final var columns = r.columns.decodeIntegers(raw.columns(), cancelled);
        return r.info.floatingPoint()
          ? new DoublePixelBlock(rows, columns, r.values.decodeDoubles(raw.values(), cancelled))
          : new LongPixelBlock(rows, columns, r.values.decodeIntegers(raw.values(), cancelled));
      }

      @Override
      public StripeBlocks[] transform(TaskPlanner.Task task, PixelBlock pixels, BooleanSupplier cancelled) {
        final var r = resolutions.get(task.resolution());
        if (r.isFragment(task)) {
          return new StripeBlocks[]{pixels.length() == 0 ? null : buildStripeBlocks(pixels, r.info.stripeCount(), true, cancelled)};
        }
        final var stripes = new StripeBlocks[r.endStripe(task) - firstStripe(task)];
        for (int i = 0; i < stripes.length; i++) {
          checkCancelled(cancelled);
          final int stripe = firstStripe(task) + i;
          final int start = r.localPixelOffset(task, r.stripeStart(stripe));
          final int end = r.localPixelOffset(task, r.stripeEnd(stripe));
          final PixelBlock slice;
          if (pixels instanceof DoublePixelBlock block) {
            slice = new DoublePixelBlock(block.rows(), block.cols(), block.values(), start, end - start);
          } else {
            final var block = (LongPixelBlock) pixels;
            slice = new LongPixelBlock(block.rows(), block.cols(), block.values(), start, end - start);
          }
          if (end > start) {
            stripes[i] = buildStripeBlocks(slice, r.info.stripeCount(), false, cancelled);
          }
        }
        return stripes;
      }

      @Override
      public List<OutputChunk> encode(TaskPlanner.Task task, StripeBlocks[] stripes, BooleanSupplier cancelled)
        throws InterruptedException {
        final var r = resolutions.get(task.resolution());
        final var chunks = new ArrayList<OutputChunk>();
        r.assemble(task, stripes, chunks, cancelled);
        for (int index = 0; index < chunks.size(); index++) {
          final var chunk = chunks.get(index);
          final var direct = chunk.output().direct();
          if (direct != null) {
            final byte[] encoded = direct.codec().orElseThrow().encode(chunk.bytes(), 0, cancelled);
            chunks.set(index, new OutputChunk(chunk.output(), chunk.offset(), chunk.elements(), encoded));
          }
        }
        return chunks;
      }

      @Override
      public void write(TaskPlanner.Task task, List<OutputChunk> chunks, BooleanSupplier cancelled) {
        try {
          for (final var chunk : chunks) {
            checkCancelled(cancelled);
            save(chunk);
          }
          final var r = resolutions.get(task.resolution());
          r.progress.report(r.completedStripes(task));
        } catch (CancellationException cancelledWrite) {
          throw cancelledWrite;
        } catch (RuntimeException error) {
          throw new IllegalStateException("Failed to write HiCT resolution " + task.resolution(), error);
        }
      }
    }, INTERRUPTED, log);
  }

  private void save(OutputChunk chunk) {
    final var output = chunk.output();
    final long offset = chunk.offset();
    final var coordinates = output.dense() ? new long[]{offset, 0, 0, 0} : new long[]{offset};
    if (output.direct() != null) {
      output.direct().writeChunk(coordinates, 0, chunk.bytes());
      return;
    }
    final var bytes = ByteBuffer.wrap(chunk.bytes()).order(output.order());
    if (output.floatingPoint()) {
      final var values = new double[chunk.elements()];
      bytes.asDoubleBuffer().get(values);
      if (output.dense()) {
        target.float64().writeMDArrayBlockWithOffset(output.path(), new MDDoubleArray(values, DENSE_SHAPE), coordinates);
      } else {
        target.float64().writeArrayBlockWithOffset(output.path(), values, values.length, offset);
      }
    } else {
      final var values = new long[chunk.elements()];
      bytes.asLongBuffer().get(values);
      if (output.dense()) {
        target.int64().writeMDArrayBlockWithOffset(output.path(), new MDLongArray(values, DENSE_SHAPE), coordinates);
      } else {
        target.int64().writeArrayBlockWithOffset(output.path(), values, values.length, offset);
      }
    }
  }

  private static int firstStripe(TaskPlanner.Task task) {
    return Math.toIntExact(task.firstRow() / STRIPE_SIZE);
  }

  private static void checkCancelled(BooleanSupplier cancelled) {
    if (cancelled.getAsBoolean()) {
      throw new CancellationException("Cooler import cancelled");
    }
  }

  private <T extends AutoCloseable> T remember(T handle) {
    handles.add(handle);
    return handle;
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
    if (failure != null) {
      throw failure;
    }
  }

  private final class Resolution {
    private final ResolutionInput info;
    private final CoolerPixelColumn rows;
    private final CoolerPixelColumn columns;
    private final CoolerPixelColumn values;
    private final StripeCounts[] counts;
    private final long[] sparseBase;
    private final long[] denseBase;
    private final Map<Integer, SplitStripe> splitStripes = new HashMap<>();
    private PhaseProgressTracker progress;
    private Outputs output;
    private long nextRow;

    private Resolution(ResolutionInput info, CoolerPixelColumn rows, CoolerPixelColumn columns, CoolerPixelColumn values) {
      this.info = info;
      this.rows = rows;
      this.columns = columns;
      this.values = values;
      this.counts = new StripeCounts[info.stripeCount()];
      this.sparseBase = new long[info.stripeCount()];
      this.denseBase = new long[info.stripeCount()];
    }

    private long binCount() {
      return info.rowOffsets().length - 1L;
    }

    private long prefixEstimate(long row) {
      final long bytesPerRow = Math.max(16, Math.ceilDiv(info.stripeCount(), 8));
      return Math.addExact(Math.multiplyExact(pixelOffset(row), BYTES_PER_PIXEL), Math.multiplyExact(row, bytesPerRow));
    }

    private long pixelOffset(long row) {
      return info.rowOffsets()[Math.toIntExact(row)];
    }

    private int pixelCount(TaskPlanner.Task task) {
      return localPixelOffset(task, task.endRow());
    }

    private int localPixelOffset(TaskPlanner.Task task, long row) {
      return Math.toIntExact(pixelOffset(row) - pixelOffset(task.firstRow()));
    }

    private int endStripe(TaskPlanner.Task task) {
      return Math.toIntExact(Math.ceilDiv(task.endRow(), STRIPE_SIZE));
    }

    private int completedStripes(TaskPlanner.Task task) {
      return task.endRow() == binCount() ? info.stripeCount() : Math.toIntExact(task.endRow() / STRIPE_SIZE);
    }

    private boolean isFragment(TaskPlanner.Task task) {
      return task.firstRow() % STRIPE_SIZE != 0 || task.endRow() < binCount() && task.endRow() % STRIPE_SIZE != 0;
    }

    private void addFragment(TaskPlanner.Task task, Map<Integer, Integer> blocks) {
      final int stripe = firstStripe(task);
      final var split = splitStripes.computeIfAbsent(stripe, ignored -> new SplitStripe());
      blocks.forEach((column, length) -> split.total.merge(column, length, Math::addExact));
      if (task.endRow() == stripeEnd(stripe)) {
        long sparse = 0;
        long dense = 0;
        for (final int count : split.total.values()) {
          if (count >= DENSE_THRESHOLD) {
            dense++;
          } else {
            sparse += count;
          }
        }
        counts[stripe] = new StripeCounts(sparse, dense);
      }
    }

    private long stripeStart(int stripe) {
      return (long) stripe * STRIPE_SIZE;
    }

    private long stripeEnd(int stripe) {
      return Math.min(stripeStart(stripe + 1), binCount());
    }

    private void startPhase(TaskPlanner.Task task, String phase) {
      if (task.firstRow() == 0) {
        progress = new PhaseProgressTracker("Resolution " + task.resolution() + " " + phase, info.stripeCount(), log);
      }
    }

    private long pendingBytes() {
      final long sparseChunkBytes = output.rows().chunkBytes() + output.columns().chunkBytes() + output.values().chunkBytes();
      final long sparseChunkElements = Math.min(output.rows().chunkBytes(),
        Math.min(output.columns().chunkBytes(), output.values().chunkBytes())) / Long.BYTES;
      long largestWindow = 0;
      for (final var split : splitStripes.values()) {
        long denseCount = 0;
        long sparseBlocks = 0;
        long sparseValues = 0;
        for (final var block : split.blocks.values()) {
          if (block.dense) {
            denseCount++;
          } else {
            sparseBlocks++;
            sparseValues += block.expected;
          }
        }
        // Adjacent sparse blocks often share a chunk. The partial buffers
        // cannot outnumber the chunks intersecting the entire stripe's extent.
        final long sparseChunks = Math.min(2 * sparseBlocks, Math.ceilDiv(sparseValues, sparseChunkElements) + 1);
        final long window = sparseChunks * sparseChunkBytes + denseCount * DENSE_BYTES;
        largestWindow = Math.max(largestWindow, window);
      }
      final long bytes = largestWindow + sparseChunkBytes + output.offsets().chunkBytes() + output.lengths().chunkBytes();
      return bytes + bytes / 16;
    }

    private synchronized void assemble(TaskPlanner.Task task, StripeBlocks[] stripes, List<OutputChunk> chunks,
                                       BooleanSupplier cancelled) throws InterruptedException {
      while (task.firstRow() != nextRow) {
        checkCancelled(cancelled);
        wait(50);
      }
      if (isFragment(task)) {
        appendFragment(task, stripes[0], chunks, cancelled);
      } else {
        for (int index = 0; index < stripes.length; index++) {
          checkCancelled(cancelled);
          appendStripe(firstStripe(task) + index, stripes[index], chunks, cancelled);
        }
      }
      nextRow = task.endRow();
      if (nextRow == binCount()) {
        output.verifyComplete();
      }
      notifyAll();
    }

    private void appendFragment(TaskPlanner.Task task, StripeBlocks fragment, List<OutputChunk> chunks,
                                BooleanSupplier cancelled) {
      final int stripe = firstStripe(task);
      final var split = splitStripes.get(stripe);
      if (fragment != null) {
        for (int index = 0; index < fragment.colStripes().length; index++) {
          checkCancelled(cancelled);
          final var block = split.blocks.get(fragment.colStripes()[index]);
          final int count = fragment.blockLengths()[index];
          if (count > block.expected - block.written) {
            throw new IllegalStateException("Input block changed between conversion passes");
          }
          if (block.dense) {
            if (block.data == null) {
              block.data = ByteBuffer.allocate(DENSE_ELEMENTS * Long.BYTES).order(output.dense().order());
            }
            accumulateDense(block.data, fragment, index, cancelled);
            if (block.written + count == block.expected) {
              chunks.add(new OutputChunk(output.dense(), block.offset, DENSE_ELEMENTS, block.data.array()));
              block.data = null;
            }
          } else {
            appendSparse(fragment, index, block.offset + block.written, chunks, cancelled);
          }
          block.written += count;
        }
      }
      if (task.endRow() == stripeEnd(stripe)) {
        final long[] offsets = new long[info.stripeCount()];
        final long[] lengths = new long[info.stripeCount()];
        split.blocks.forEach((column, block) -> {
          if (block.written != block.expected) {
            throw new IllegalStateException("Input block changed between conversion passes");
          }
          offsets[column] = block.dense ? -block.offset - 1L : block.offset;
          lengths[column] = block.expected;
        });
        appendTables(stripe, offsets, lengths, chunks, cancelled);
      }
    }

    private static void accumulateDense(ByteBuffer data, StripeBlocks fragment, int block, BooleanSupplier cancelled) {
      final var rows = fragment.sparseRows()[block];
      final var cols = fragment.sparseCols()[block];
      if (fragment instanceof DoubleStripeBlocks doubles) {
        final var values = doubles.sparseVals()[block];
        for (int i = 0; i < rows.length; i++) {
          if ((i & 4095) == 0) checkCancelled(cancelled);
          final int position = (int) (rows[i] * STRIPE_SIZE + cols[i]) * Long.BYTES;
          data.putDouble(position, data.getDouble(position) + values[i]);
        }
      } else {
        final var values = ((LongStripeBlocks) fragment).sparseVals()[block];
        for (int i = 0; i < rows.length; i++) {
          if ((i & 4095) == 0) checkCancelled(cancelled);
          final int position = (int) (rows[i] * STRIPE_SIZE + cols[i]) * Long.BYTES;
          data.putLong(position, data.getLong(position) + values[i]);
        }
      }
    }

    private void appendStripe(int stripe, StripeBlocks blocks, List<OutputChunk> chunks, BooleanSupplier cancelled) {
      final long[] offsets = new long[info.stripeCount()];
      final long[] lengths = new long[info.stripeCount()];
      long sparseOffset = sparseBase[stripe];
      long denseOffset = denseBase[stripe];
      if (blocks != null) {
        for (int block = 0; block < blocks.colStripes().length; block++) {
          checkCancelled(cancelled);
          final int column = blocks.colStripes()[block];
          final int length = blocks.blockLengths()[block];
          lengths[column] = length;
          if (blocks.denseFlags()[block]) {
            offsets[column] = -denseOffset - 1L;
            final var data = ByteBuffer.allocate(DENSE_ELEMENTS * Long.BYTES).order(output.dense().order());
            if (blocks instanceof DoubleStripeBlocks doubles) {
              data.asDoubleBuffer().put(doubles.denseFlats()[block]);
            } else {
              data.asLongBuffer().put(((LongStripeBlocks) blocks).denseFlats()[block]);
            }
            chunks.add(new OutputChunk(output.dense(), denseOffset++, DENSE_ELEMENTS, data.array()));
          } else {
            offsets[column] = sparseOffset;
            appendSparse(blocks, block, sparseOffset, chunks, cancelled);
            sparseOffset += length;
          }
        }
      }
      appendTables(stripe, offsets, lengths, chunks, cancelled);
    }

    private void appendSparse(StripeBlocks blocks, int block, long offset, List<OutputChunk> chunks,
                              BooleanSupplier cancelled) {
      output.rows().append(offset, blocks.sparseRows()[block], chunks, cancelled);
      output.columns().append(offset, blocks.sparseCols()[block], chunks, cancelled);
      if (blocks instanceof DoubleStripeBlocks doubles) {
        output.values().append(offset, doubles.sparseVals()[block], chunks, cancelled);
      } else {
        output.values().append(offset, ((LongStripeBlocks) blocks).sparseVals()[block], chunks, cancelled);
      }
    }

    private void appendTables(int stripe, long[] offsets, long[] lengths, List<OutputChunk> chunks,
                              BooleanSupplier cancelled) {
      final long tableOffset = (long) stripe * info.stripeCount();
      output.offsets().append(tableOffset, offsets, chunks, cancelled);
      output.lengths().append(tableOffset, lengths, chunks, cancelled);
    }
  }

  private record PixelRead(CoolerPixelColumn.Read rows, CoolerPixelColumn.Read columns, CoolerPixelColumn.Read values) {
  }

  private record Counted(StripeCounts[] stripes, Map<Integer, Integer> fragment) {
  }

  private static final class SplitStripe {
    private final Map<Integer, Integer> total = new TreeMap<>();
    private final Map<Integer, SplitBlock> blocks = new HashMap<>();

    private void assign(long sparseOffset, long denseOffset) {
      for (final var item : total.entrySet()) {
        final int size = item.getValue();
        final boolean dense = size >= DENSE_THRESHOLD;
        final long offset = dense ? denseOffset++ : sparseOffset;
        blocks.put(item.getKey(), new SplitBlock(offset, size, dense));
        if (!dense) {
          sparseOffset += size;
        }
      }
      total.clear();
    }
  }

  private static final class SplitBlock {
    private final long offset;
    private final int expected;
    private final boolean dense;
    private int written;
    private ByteBuffer data;

    private SplitBlock(long offset, int expected, boolean dense) {
      this.offset = offset;
      this.expected = expected;
      this.dense = dense;
    }
  }

  private record Outputs(Output rows, Output columns, Output values, Output offsets, Output lengths, Output dense) {
    private void verifyComplete() {
      for (final var column : List.of(rows, columns, values, offsets, lengths)) {
        column.assembler().verifyComplete();
      }
    }
  }

  private record Output(String path, boolean floatingPoint, boolean dense, H5ChunkIO.Dataset direct,
                        ByteOrder order, ChunkAssembler assembler, long chunkBytes) {
    private void append(long offset, long[] values, List<OutputChunk> target, BooleanSupplier cancelled) {
      assembler.append(offset, values, chunk -> target.add(new OutputChunk(this, chunk.offset(), chunk.elements(),
        chunk.bytes())), cancelled);
    }

    private void append(long offset, double[] values, List<OutputChunk> target, BooleanSupplier cancelled) {
      assembler.append(offset, values, chunk -> target.add(new OutputChunk(this, chunk.offset(), chunk.elements(),
        chunk.bytes())), cancelled);
    }
  }

  private record OutputChunk(Output output, long offset, int elements, byte[] bytes) {
  }
}
