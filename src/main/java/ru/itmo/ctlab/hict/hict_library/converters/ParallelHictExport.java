package ru.itmo.ctlab.hict.hict_library.converters;

import ch.systemsx.cisd.hdf5.HDF5DataSet;
import ch.systemsx.cisd.hdf5.HDF5Factory;
import ch.systemsx.cisd.hdf5.HDF5FloatStorageFeatures;
import ch.systemsx.cisd.hdf5.HDF5IntStorageFeatures;
import ch.systemsx.cisd.hdf5.IHDF5Writer;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import ru.itmo.ctlab.hict.hict_library.converters.engine.ChunkAssembler;
import ru.itmo.ctlab.hict.hict_library.converters.engine.ConversionResources;
import ru.itmo.ctlab.hict.hict_library.converters.engine.CoolerSpillBands;
import ru.itmo.ctlab.hict.hict_library.converters.engine.H5ChunkIO;
import ru.itmo.ctlab.hict.hict_library.converters.engine.HictExportPixels;
import ru.itmo.ctlab.hict.hict_library.converters.engine.PackedCoolerRecords;
import ru.itmo.ctlab.hict.hict_library.converters.engine.PipelineExecutor;
import ru.itmo.ctlab.hict.hict_library.converters.engine.TaskPlanner;

import static ru.itmo.ctlab.hict.hict_library.converters.HictToMcoolConverter.*;

/** Converts all selected integer levels on the shared HDF5 owner and compute pool. */
final class ParallelHictExport implements AutoCloseable {
  private static final long MIB = 1L << 20;
  private static final String[] PIXEL_COLUMNS = {"bin1_id", "bin2_id", "count"};
  private final Map<Long, Level> levels = new LinkedHashMap<>();
  private final List<AutoCloseable> handles = new ArrayList<>();
  private final CoolerSpillBands store;
  private final ConversionResources tasks;
  private final Consumer<String> log;
  private final ExportProgressTracker overall;
  private final Optional<H5ChunkIO> rawIO;

  private ParallelHictExport(Path work, Map<Long, Source> selected, ConversionResources resources,
                            ExportProgressTracker overall, Consumer<String> log) {
    this.log = log;
    this.overall = overall;
    long indexes = 0;
    for (final var input : selected.values()) {
      indexes = Math.addExact(indexes, Math.multiplyExact(input.layout().binsCount() + 1, Long.BYTES));
    }
    final long retainedRuns = resources.budgetBytes() / 5;
    final long available = resources.budgetBytes() - retainedRuns - indexes;
    if (available < 8 * MIB) {
      throw new IllegalArgumentException("The selected Cooler indexes exceed the export memory budget");
    }
    store = new CoolerSpillBands(work, retainedRuns);
    tasks = resources.withTaskBudget(available);
    rawIO = H5ChunkIO.forCurrentThread(log);
  }

  static void write(ConversionOptions options, Path work, Map<Long, Source> selected, boolean single,
                    IHDF5Writer output, HDF5IntStorageFeatures compression, HDF5FloatStorageFeatures floats,
                    ExportProgressTracker overall, Consumer<String> log, BooleanSupplier cancelled) throws IOException {
    if (selected.isEmpty()) {
      return;
    }
    final var resources = ConversionResources.forExport(options, log);
    try (var reader = HDF5Factory.openForReading(options.inputPath().toFile());
         var pipeline = new ParallelHictExport(work, selected, resources, overall, log)) {
      final long chunkLimit = Math.max(1, Math.min(pipeline.tasks.budgetBytes() / 16, 16 * MIB));
      for (final var source : selected.values()) {
        final long resolution = source.layout().resolution();
        final var input = pipeline.owned(new HictExportPixels(reader, resolution, pipeline.rawIO, chunkLimit, log));
        final var plan = input.plan(Math.min(pipeline.tasks.preferredTaskBytes(), pipeline.tasks.budgetBytes()),
          pipeline.tasks.budgetBytes(), cancelled);
        final var root = single ? "/" : "/resolutions/" + resolution;
        pipeline.levels.put(resolution, new Level(source, root, input, plan, pipeline.tasks.preferredTaskBytes()));
      }
      pipeline.partition(cancelled);
      pipeline.sortAndCompact(cancelled);
      pipeline.createOutput(options.chunkSize(), output, compression, floats);
      pipeline.writePixels(output, cancelled);
      pipeline.finish(output, compression);
    } catch (IOException | RuntimeException error) {
      throw error;
    } catch (Exception error) {
      throw new IOException("Parallel Cooler export failed", error);
    }
  }

  private <T extends AutoCloseable> T owned(T resource) {
    handles.add(resource);
    return resource;
  }

  private List<Level> largestFirst() {
    return levels.values().stream().sorted(Comparator.comparingLong(Level::inputEntries).reversed()
      .thenComparingLong(level -> level.source.layout().resolution())).toList();
  }

  private void partition(BooleanSupplier cancelled) throws Exception {
    final var plan = largestFirst().stream().flatMap(level -> level.plan.tasks().stream()).toList();
    PipelineExecutor.run(tasks, new PipelineExecutor.Stages<HictExportPixels.Read, HictExportPixels.Read, Partition, EncodedPartition>() {
      @Override
      public List<TaskPlanner.Task> plan(PipelineExecutor.IoThread thread, BooleanSupplier stopped) {
        return plan;
      }

      @Override
      public HictExportPixels.Read read(TaskPlanner.Task task, BooleanSupplier stopped) {
        return levels.get(task.resolution()).input.read(task, stopped);
      }

      @Override
      public HictExportPixels.Read decode(TaskPlanner.Task task, HictExportPixels.Read read, BooleanSupplier stopped) {
        return read;
      }

      @Override
      public Partition transform(TaskPlanner.Task task, HictExportPixels.Read read, BooleanSupplier stopped) {
        final var level = levels.get(task.resolution());
        final var groups = new TreeMap<Long, PackedCoolerRecords>();
        final var rowLookup = level.source.mapper().cursor();
        final var colLookup = level.source.mapper().cursor();
        level.input.decode(read, (sourceRow, sourceCol, count) -> {
          final long row = rowLookup.mapOrMissing(sourceRow);
          final long col = colLookup.mapOrMissing(sourceCol);
          if (row < 0 || col < 0) {
            return;
          }
          final long first = Math.min(row, col);
          final long second = Math.max(row, col);
          final long band = first / level.rowsPerBand;
          groups.computeIfAbsent(band, ignored -> new PackedCoolerRecords(4))
            .add(PackedCoolerRecords.key(first, second), count);
        }, stopped);
        return new Partition(groups, read.entries());
      }

      @Override
      public EncodedPartition encode(TaskPlanner.Task task, Partition partition, BooleanSupplier stopped) throws IOException {
        final var runs = new LinkedHashMap<Long, PackedCoolerRecords.Run>();
        for (final var entry : partition.groups().entrySet()) {
          runs.put(entry.getKey(), entry.getValue().encode(stopped));
        }
        return new EncodedPartition(runs, partition.entries());
      }

      @Override
      public void write(TaskPlanner.Task task, EncodedPartition data, BooleanSupplier stopped) throws IOException {
        final var level = levels.get(task.resolution());
        for (final var entry : data.runs().entrySet()) {
          store.append(level.bands.computeIfAbsent(entry.getKey(), ignored -> store.create()), entry.getValue());
        }
        level.partitioned += data.entries();
        overall.add(data.entries(), "Partition resolution " + task.resolution());
        level.report("partition", level.partitioned, level.inputEntries(), store.spillBytes(), log);
      }
    }, cancelled, log);
  }

  private List<TaskPlanner.Task> bandTasks() {
    final var plan = new ArrayList<TaskPlanner.Task>();
    for (final var level : largestFirst()) {
      for (int index = 0; index < level.orderedBands.size(); index++) {
        final var band = level.orderedBands.get(index);
        final long bytes = Math.max(1, Math.addExact(band.encodedBytes() * 2, band.records() * 80));
        plan.add(new TaskPlanner.Task(level.resolution(), index, index + 1L, bytes));
      }
    }
    return plan;
  }

  private void sortAndCompact(BooleanSupplier cancelled) throws Exception {
    for (final var level : levels.values()) {
      for (final var band : level.bands.values()) {
        store.splitOversized(band, Math.min(Integer.MAX_VALUE - 8L, tasks.budgetBytes() / 160),
          level.orderedBands, cancelled);
      }
      level.bands.clear();
      level.bandOffsets = new long[level.orderedBands.size()];
    }
    final var plan = bandTasks();
    PipelineExecutor.run(tasks, new PipelineExecutor.Stages<List<PackedCoolerRecords.Run>, PackedCoolerRecords,
        PackedCoolerRecords, SortedBand>() {
      @Override
      public List<TaskPlanner.Task> plan(PipelineExecutor.IoThread thread, BooleanSupplier stopped) {
        return plan;
      }

      @Override
      public List<PackedCoolerRecords.Run> read(TaskPlanner.Task task, BooleanSupplier stopped) throws IOException {
        return store.read(band(task));
      }

      @Override
      public PackedCoolerRecords decode(TaskPlanner.Task task, List<PackedCoolerRecords.Run> runs, BooleanSupplier stopped) throws IOException {
        return decodeBand(runs, stopped);
      }

      @Override
      public PackedCoolerRecords transform(TaskPlanner.Task task, PackedCoolerRecords records, BooleanSupplier stopped) {
        records.sortAndCompact(stopped);
        return records;
      }

      @Override
      public SortedBand encode(TaskPlanner.Task task, PackedCoolerRecords records, BooleanSupplier stopped) throws IOException {
        return new SortedBand(records, records.encode(stopped));
      }

      @Override
      public void write(TaskPlanner.Task task, SortedBand sorted, BooleanSupplier stopped) throws IOException {
        final var band = band(task);
        final var level = levels.get(task.resolution());
        level.bandOffsets[Math.toIntExact(task.firstRow())] = level.outputCount;
        level.record(sorted.records());
        store.discard(band);
        store.append(band, sorted.run());
      }
    }, cancelled, log);
  }

  private CoolerSpillBands.Band band(TaskPlanner.Task task) {
    return levels.get(task.resolution()).orderedBands.get(Math.toIntExact(task.firstRow()));
  }

  private static PackedCoolerRecords decodeBand(List<PackedCoolerRecords.Run> runs, BooleanSupplier stopped) throws IOException {
    final int size = runs.stream().mapToInt(PackedCoolerRecords.Run::records).reduce(0, Math::addExact);
    final var records = new PackedCoolerRecords(size);
    for (final var run : runs) {
      records.addRun(run, stopped);
    }
    return records;
  }

  private void createOutput(int chunkSize, IHDF5Writer output, HDF5IntStorageFeatures compression,
                            HDF5FloatStorageFeatures floats) {
    log.accept("HICT_ENGINE extending Cooler pixels by band with legacy chunk dimensions");
    for (final var level : levels.values()) {
      writeIntegerResolutionGroups(output, level.root, level.source.layout(), compression, floats, overall, log);
      final int chunk = safeChunkLen(level.outputCount, chunkSize);
      level.extent = rawIO.isPresent() ? Math.min(level.outputCount, chunk) : level.outputCount;
      for (final var name : PIXEL_COLUMNS) {
        final var path = coolerChildPath(level.root, "pixels/" + name);
        output.int64().createArray(path, level.extent, chunk, compression);
        final var handle = owned(output.object().openDataSet(path));
        final var dataset = rawIO.map(io -> io.dataset(handle)).filter(raw -> raw.codec().isPresent());
        final var format = dataset.flatMap(H5ChunkIO.Dataset::numericFormat).filter(numeric -> numeric.width() == Long.BYTES);
        level.columns.add(new OutputColumn(handle, format.isPresent() ? dataset.orElseThrow() : null,
          format.map(H5ChunkIO.NumericFormat::order).orElse(ByteOrder.LITTLE_ENDIAN),
          new ChunkAssembler(level.outputCount, chunk, format.map(H5ChunkIO.NumericFormat::order).orElse(ByteOrder.LITTLE_ENDIAN))));
      }
    }
  }

  private void writePixels(IHDF5Writer output, BooleanSupplier cancelled) throws Exception {
    final var plan = bandTasks();
    PipelineExecutor.run(tasks, new PipelineExecutor.Stages<List<PackedCoolerRecords.Run>, PackedCoolerRecords,
        BandPixels, WrittenBand>() {
      @Override
      public List<TaskPlanner.Task> plan(PipelineExecutor.IoThread thread, BooleanSupplier stopped) {
        return plan;
      }

      @Override
      public List<PackedCoolerRecords.Run> read(TaskPlanner.Task task, BooleanSupplier stopped) throws IOException {
        return store.read(band(task));
      }

      @Override
      public PackedCoolerRecords decode(TaskPlanner.Task task, List<PackedCoolerRecords.Run> runs, BooleanSupplier stopped) throws IOException {
        return decodeBand(runs, stopped);
      }

      @Override
      public BandPixels transform(TaskPlanner.Task task, PackedCoolerRecords records, BooleanSupplier stopped) {
        final var level = levels.get(task.resolution());
        final var columns = new long[3][records.size()];
        for (int index = 0; index < records.size(); index++) {
          if ((index & 4095) == 0) {
            checkCancelled(stopped);
          }
          columns[0][index] = PackedCoolerRecords.row(records.keyAt(index));
          columns[1][index] = PackedCoolerRecords.column(records.keyAt(index));
          columns[2][index] = records.countAt(index);
        }
        return new BandPixels(level.bandOffsets[Math.toIntExact(task.firstRow())], columns);
      }

      @Override
      public WrittenBand encode(TaskPlanner.Task task, BandPixels pixels, BooleanSupplier stopped) {
        final var level = levels.get(task.resolution());
        final var chunks = new ArrayList<PendingChunk>();
        synchronized (level) {
          for (int index = 0; index < level.columns.size(); index++) {
            final var column = level.columns.get(index);
            column.assembler().append(pixels.offset(), pixels.columns()[index],
              chunk -> chunks.add(new PendingChunk(column, chunk)), stopped);
          }
        }
        final var encoded = new ArrayList<EncodedChunk>(chunks.size());
        for (final var item : chunks) {
          final var chunk = item.chunk();
          final var column = item.column();
          final byte[] bytes = column.direct() == null ? chunk.bytes()
            : column.direct().codec().orElseThrow().encode(chunk.bytes(), 0, stopped);
          encoded.add(new EncodedChunk(column, chunk.offset(), chunk.elements(), bytes));
        }
        return new WrittenBand(pixels.columns()[0].length, encoded);
      }

      @Override
      public void write(TaskPlanner.Task task, WrittenBand bandResult, BooleanSupplier stopped) throws IOException {
        final var level = levels.get(task.resolution());
        final long extent = bandResult.chunks().stream().mapToLong(chunk -> chunk.offset() + chunk.elements())
          .max().orElse(level.extent);
        if (extent > level.extent) {
          for (final var column : level.columns) {
            if (column.direct() != null) {
              column.direct().extendVector(extent);
            }
          }
          level.extent = extent;
        }
        for (final var chunk : bandResult.chunks()) {
          checkCancelled(stopped);
          final var column = chunk.column();
          if (column.direct() == null) {
            final var values = new long[chunk.elements()];
            ByteBuffer.wrap(chunk.bytes()).order(column.order()).asLongBuffer().get(values);
            output.int64().writeArrayBlockWithOffset(column.handle(), values, values.length, chunk.offset());
          } else {
            column.direct().writeChunk(new long[]{chunk.offset()}, 0, chunk.bytes());
          }
        }
        store.discard(band(task));
        level.written += bandResult.elements();
        overall.add(3L * bandResult.elements(), "Write resolution " + task.resolution());
        level.report("write", level.written, level.outputCount, store.spillBytes(), log);
      }
    }, cancelled, log);
  }

  private void finish(IHDF5Writer output, HDF5IntStorageFeatures compression) {
    for (final var level : levels.values()) {
      for (final var column : level.columns) {
        column.assembler().verifyComplete();
      }
      for (int i = 1; i < level.binOffsets.length; i++) {
        level.binOffsets[i] += level.binOffsets[i - 1];
      }
      writeIntegerResolutionSummary(output, level.root, level.source.layout(), level.binOffsets,
        level.outputCount, level.total, level.cis, compression);
      level.report("done", level.outputCount, level.outputCount, store.spillBytes(), log);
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
    if (failure != null) {
      throw failure;
    }
  }

  record Source(ResolutionLayout layout, SourceToAssemblyMapper mapper) {
  }

  private record Partition(Map<Long, PackedCoolerRecords> groups, long entries) {
  }

  private record EncodedPartition(Map<Long, PackedCoolerRecords.Run> runs, long entries) {
  }

  private record SortedBand(PackedCoolerRecords records, PackedCoolerRecords.Run run) {
  }

  private record BandPixels(long offset, long[][] columns) {
  }

  private record OutputColumn(HDF5DataSet handle, H5ChunkIO.Dataset direct, ByteOrder order, ChunkAssembler assembler) {
  }

  private record PendingChunk(OutputColumn column, ChunkAssembler.Chunk chunk) {
  }

  private record EncodedChunk(OutputColumn column, long offset, int elements, byte[] bytes) {
  }

  private record WrittenBand(int elements, List<EncodedChunk> chunks) {
  }

  private static final class Level {
    private final Source source;
    private final HictExportPixels input;
    private final HictExportPixels.Plan plan;
    private final String root;
    private final long rowsPerBand;
    private final long[] binOffsets;
    private final List<OutputColumn> columns = new ArrayList<>();
    private final Map<Long, CoolerSpillBands.Band> bands = new TreeMap<>();
    private final List<CoolerSpillBands.Band> orderedBands = new ArrayList<>();
    private long[] bandOffsets;
    private long outputCount;
    private long extent;
    private long partitioned;
    private long written;
    private long total;
    private long cis;
    private String lastPhase = "";
    private int lastPercent = -1;
    private long phaseStarted;

    private Level(Source source, String root, HictExportPixels input, HictExportPixels.Plan plan, long taskBytes) {
      this.source = source;
      this.root = root;
      this.input = input;
      this.plan = plan;
      final long bins = source.layout().binsCount();
      binOffsets = new long[Math.toIntExact(bins + 1)];
      final long targetRecords = Math.max(1, taskBytes / 80);
      rowsPerBand = Math.max(1, Math.ceilDiv(bins, Math.max(1, Math.ceilDiv(plan.entries(), targetRecords))));
    }

    private long resolution() {
      return source.layout().resolution();
    }

    private long inputEntries() {
      return plan.entries();
    }

    private void record(PackedCoolerRecords records) {
      final long[] chromOffsets = source.layout().chromOffsets();
      for (int index = 0; index < records.size(); index++) {
        final long key = records.keyAt(index);
        final long row = PackedCoolerRecords.row(key);
        final long col = PackedCoolerRecords.column(key);
        final long count = records.countAt(index);
        binOffsets[Math.toIntExact(row + 1)]++;
        total = Math.addExact(total, count);
        if (chromosomeAt(chromOffsets, row) == chromosomeAt(chromOffsets, col)) {
          cis = Math.addExact(cis, count);
        }
      }
      outputCount += records.size();
    }

    private void report(String phase, long processed, long expected, long spillBytes, Consumer<String> log) {
      final int percent = expected == 0 ? 100 : (int) Math.min(100, processed * 100.0 / expected);
      final String description = "Resolution " + resolution() + ("partition".equals(phase) ? " COO export" : " pixels write");
      if (!phase.equals(lastPhase) && !"done".equals(phase)) {
        phaseStarted = System.nanoTime();
        log.accept(ConversionProgress.startPhase(description, expected));
      }
      if (!phase.equals(lastPhase) || percent > lastPercent) {
        lastPhase = phase;
        lastPercent = percent;
        if (!"done".equals(phase)) {
          final long elapsed = (System.nanoTime() - phaseStarted) / 1_000_000;
          final String eta = processed > 0 ? formatDuration((long) (elapsed * (expected - processed) / (double) processed)) : "warming-up";
          log.accept(description + ": " + percent + "% (" + processed + "/" + expected + "), elapsed="
            + formatDuration(elapsed) + ", eta=" + eta + ConversionProgress.timestamp());
        }
        log.accept("HICT_EXPORT_RESOLUTION resolution=" + resolution() + " phase=" + phase
          + " done=" + processed + " total=" + expected + " temporaryBytes=" + spillBytes + ConversionProgress.timestamp());
      }
    }
  }
}
