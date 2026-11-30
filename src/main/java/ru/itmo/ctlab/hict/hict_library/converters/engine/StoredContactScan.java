package ru.itmo.ctlab.hict.hict_library.converters.engine;

import ch.systemsx.cisd.hdf5.HDF5Factory;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.ChunkedFile;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.resolution.ResolutionDescriptor;
import ru.itmo.ctlab.hict.hict_library.converters.ConversionOptions;
import ru.itmo.ctlab.hict.hict_library.visualization.CoverageNormalizer.ContactVisitor;

import java.io.IOException;
import java.util.List;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.DoubleConsumer;

/** Parallel decode with ordered replay for the existing floating-point export algorithms. */
public final class StoredContactScan {
  private StoredContactScan() {}

  public static void run(ChunkedFile file, ConversionOptions options, long resolution, long budget,
                         ContactVisitor visitor, BooleanSupplier cancelled, DoubleConsumer progress,
                         Consumer<String> log) throws IOException {
    final var descriptor = ResolutionDescriptor.fromBpResolution(resolution, file);
    final int denseSide = file.getDenseBlockSize();
    final long denseTaskBytes = (long) denseSide * denseSide * 96;
    if (options.engine() == ConversionOptions.Engine.LEGACY || !ConversionResources.parallelHeapAvailable()
      || budget < Math.max(16 * ConversionResources.MIB, denseTaskBytes)) {
      file.matrixQueries().scanStoredContacts(descriptor, visitor, cancelled, progress);
      return;
    }
    final var resources = ConversionResources.forExport(options, log);
    final var scanResources = resources.withTaskBudget(Math.min(budget, resources.budgetBytes()));
    final long stripes = file.getStripeCount()[descriptor.getResolutionOrderInArray()];
    final long cells = stripes * stripes;
    try (var reader = HDF5Factory.openForReading(options.inputPath().toFile());
         var source = new HictExportPixels(reader, resolution, H5ChunkIO.forCurrentThread(log),
           1L << 20, log, denseSide, true)) {
      PipelineExecutor.run(scanResources, new ScanStages(source, scanResources, visitor, progress, cells), cancelled, log);
      if (progress != null) {
        progress.accept(1);
      }
    } catch (IOException | RuntimeException failure) {
      throw failure;
    } catch (Exception failure) {
      throw new IOException("Could not scan stored contacts at resolution " + resolution, failure);
    }
  }

  private record ScanStages(HictExportPixels source, ConversionResources resources, ContactVisitor visitor,
                            DoubleConsumer progress, long cells) implements PipelineExecutor.Stages<HictExportPixels.Read,
    List<HictExportPixels.DecodedContacts>, List<HictExportPixels.DecodedContacts>, List<HictExportPixels.DecodedContacts>> {
    @Override
    public List<TaskPlanner.Task> plan(PipelineExecutor.IoThread io, BooleanSupplier cancelled) {
      return source.plan(Math.min(resources.preferredTaskBytes(), resources.budgetBytes()),
        resources.budgetBytes(), cancelled).tasks();
    }

    @Override
    public HictExportPixels.Read read(TaskPlanner.Task task, BooleanSupplier cancelled) {
      return source.read(task, cancelled);
    }

    @Override
    public List<HictExportPixels.DecodedContacts> decode(TaskPlanner.Task task, HictExportPixels.Read batch,
                                                        BooleanSupplier cancelled) {
      return source.decodeForScan(batch, cancelled);
    }

    @Override
    public List<HictExportPixels.DecodedContacts> transform(TaskPlanner.Task task,
      List<HictExportPixels.DecodedContacts> decoded, BooleanSupplier cancelled) {
      return decoded;
    }

    @Override
    public List<HictExportPixels.DecodedContacts> encode(TaskPlanner.Task task,
      List<HictExportPixels.DecodedContacts> decoded, BooleanSupplier cancelled) {
      return decoded;
    }

    @Override
    public void write(TaskPlanner.Task task, List<HictExportPixels.DecodedContacts> decoded, BooleanSupplier cancelled) {
      decoded.forEach(block -> block.visit(visitor, cancelled));
      if (progress != null) {
        progress.accept(task.endRow() / (double) cells);
      }
    }
  }
}
