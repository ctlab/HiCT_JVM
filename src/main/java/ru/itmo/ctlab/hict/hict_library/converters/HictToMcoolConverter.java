package ru.itmo.ctlab.hict.hict_library.converters;

import ch.systemsx.cisd.hdf5.HDF5Factory;
import ch.systemsx.cisd.hdf5.HDF5DataClass;
import ch.systemsx.cisd.hdf5.HDF5FloatStorageFeatures;
import ch.systemsx.cisd.hdf5.HDF5IntStorageFeatures;
import io.vertx.core.json.JsonArray;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import ru.itmo.ctlab.hict.hict_library.assembly.AGPProcessor;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.ChunkedFile;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.Initializers;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.hdf5.HDF5LibraryInitializer;
import ru.itmo.ctlab.hict.hict_library.converters.engine.ConversionResources;
import ru.itmo.ctlab.hict.hict_library.converters.engine.StoredContactScan;
import ru.itmo.ctlab.hict.hict_library.domain.ATUDescriptor;
import ru.itmo.ctlab.hict.hict_library.domain.ATUDirection;
import ru.itmo.ctlab.hict.hict_library.domain.ContigDescriptor;
import ru.itmo.ctlab.hict.hict_library.domain.ContigDirection;
import ru.itmo.ctlab.hict.hict_library.domain.ScaffoldDescriptor;
import ru.itmo.ctlab.hict.hict_library.nativeprocessing.NativeProcessingService;
import ru.itmo.ctlab.hict.hict_library.trees.ContigTree;
import ru.itmo.ctlab.hict.hict_library.trees.ScaffoldTree;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

import static ru.itmo.ctlab.hict.hict_library.chunkedfile.util.PathGenerators.*;

public class HictToMcoolConverter {

  private static final String DEFAULT_ASSEMBLY_NAME = "HiCT current assembly";
  private static final String ROOT_CHROMS_GROUP = "/chroms";
  public static final String HICT_METADATA_GROUP = "/hict_metadata";
  public static final String HICT_ASSEMBLY_METADATA_GROUP = HICT_METADATA_GROUP + "/assembly";
  public static final String HICT_METADATA_CONTIG_NAME_PATH = HICT_ASSEMBLY_METADATA_GROUP + "/contig_name";
  public static final String HICT_METADATA_CONTIG_LENGTH_BP_PATH = HICT_ASSEMBLY_METADATA_GROUP + "/contig_length_bp";
  public static final String HICT_METADATA_CONTIG_DIRECTION_PATH = HICT_ASSEMBLY_METADATA_GROUP + "/contig_direction";
  public static final String HICT_METADATA_CONTIG_ORDER_PATH = HICT_ASSEMBLY_METADATA_GROUP + "/ordered_contig_ids";
  public static final String HICT_METADATA_CONTIG_SCAFFOLD_ID_PATH = HICT_ASSEMBLY_METADATA_GROUP + "/contig_scaffold_id";
  public static final String HICT_METADATA_AGP_COMPONENT_NAME_PATH = HICT_ASSEMBLY_METADATA_GROUP + "/agp_component_name";
  public static final String HICT_METADATA_AGP_COMPONENT_LENGTH_BP_PATH = HICT_ASSEMBLY_METADATA_GROUP + "/agp_component_length_bp";
  public static final String HICT_METADATA_AGP_COMPONENT_DIRECTION_PATH = HICT_ASSEMBLY_METADATA_GROUP + "/agp_component_direction";
  public static final String HICT_METADATA_AGP_COMPONENT_ORDER_PATH = HICT_ASSEMBLY_METADATA_GROUP + "/agp_component_order";
  public static final String HICT_METADATA_AGP_COMPONENT_SCAFFOLD_ID_PATH = HICT_ASSEMBLY_METADATA_GROUP + "/agp_component_scaffold_id";
  public static final String HICT_METADATA_AGP_COMPONENT_SCAFFOLD_START_BP_PATH = HICT_ASSEMBLY_METADATA_GROUP + "/agp_component_scaffold_start_bp";
  public static final String HICT_METADATA_AGP_COMPONENT_SCAFFOLD_END_BP_PATH = HICT_ASSEMBLY_METADATA_GROUP + "/agp_component_scaffold_end_bp";
  public static final String HICT_METADATA_AGP_SCAFFOLD_NAME_PATH = HICT_ASSEMBLY_METADATA_GROUP + "/agp_scaffold_name";
  public static final String HICT_METADATA_AGP_SCAFFOLD_LENGTH_BP_PATH = HICT_ASSEMBLY_METADATA_GROUP + "/agp_scaffold_length_bp";
  public static final String HICT_METADATA_AGP_SCAFFOLD_SPACER_BP_PATH = HICT_ASSEMBLY_METADATA_GROUP + "/agp_scaffold_spacer_bp";
  private static final long DEFAULT_EXPORT_MEMORY_LIMIT_BYTES = 16L * 1024L * 1024L * 1024L;
  private static final int DEFAULT_COO_MERGE_FAN_IN = 64;
  private static final int MIN_COO_MERGE_FAN_IN = 2;
  private static final int MAX_COO_MERGE_FAN_IN = 512;
  private static final int MIN_SORT_BATCH_SIZE = 50_000;
  private static final int MAX_SORT_BATCH_SIZE = 8_000_000;
  private static final int MIN_COO_SOURCE_READ_BATCH_SIZE = 16_384;
  private static final int MAX_COO_SOURCE_READ_BATCH_SIZE = 4_000_000;
  private static final int DEFAULT_COO_SOURCE_READ_BATCH_SIZE = 1_048_576;
  private static final int ESTIMATED_SORT_BYTES_PER_RECORD = 112;
  private static final long PROGRESS_LOG_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(30L);
  private static final long ETA_WARMUP_MIN_ITEMS = 1_000_000L;
  private static final List<DatasetCopySpec> MCOOL_PIXEL_DATASETS = List.of(
    new DatasetCopySpec("pixels/bin1_id", HictToMcoolConverter::blockRowsPath, "pixels/bin1_id"),
    new DatasetCopySpec("pixels/bin2_id", HictToMcoolConverter::blockColsPath, "pixels/bin2_id"),
    new DatasetCopySpec("pixels/counts", HictToMcoolConverter::blockValuesPath, "pixels/counts")
  );

  public void convert(final @NotNull ConversionOptions options, final @NotNull Consumer<String> logConsumer) throws IOException, NoSuchFieldException {
    convert(options,logConsumer,()->Thread.currentThread().isInterrupted());
  }

  public void convert(ConversionOptions options, Consumer<String> logConsumer, java.util.function.BooleanSupplier cancelled) throws IOException, NoSuchFieldException {
    checkCancelled(cancelled);
    if (options.approximateRebin()) {
      new ApproximateCoolerExporter().export(options, logConsumer, cancelled);
      return;
    }
    try(var staged=new StagedConversionOutput(options)) {
      convertUnstaged(staged.options(),logConsumer,cancelled);
      checkCancelled(cancelled);staged.publish();
    }
  }

  private void convertUnstaged(ConversionOptions options, Consumer<String> logConsumer, java.util.function.BooleanSupplier cancelled) throws IOException, NoSuchFieldException {
    HDF5LibraryInitializer.initializeHDF5Library();
    final var synchronizedLogConsumer = synchronizedLogger(logConsumer);
    final var selectedResolutions = resolveDirectResolutions(options, synchronizedLogConsumer);
    final var chunkedFile = new ChunkedFile(new ChunkedFile.ChunkedFileOptions(options.inputPath(), 2, 8, selectedResolutions));
    try {
      List<AGPProcessor.AGPFileRecord> appliedAgpRecords = List.of();
      if (options.applyAgpBeforeExport() && !options.agpPath().isBlank()) {
        final var requestedAgpPath = Path.of(options.agpPath());
        final var resolvedAgpPath = requestedAgpPath.isAbsolute()
          ? requestedAgpPath
          : options.inputPath().resolveSibling(requestedAgpPath).normalize();
        try (final var reader = Files.newBufferedReader(resolvedAgpPath, StandardCharsets.UTF_8)) {
          appliedAgpRecords = AGPProcessor.parseRecordsFromReader(reader);
        } catch (NoSuchFieldException e) {
          throw new IOException("Failed to parse AGP layout " + resolvedAgpPath.getFileName(), e);
        }
        try (final var reader = Files.newBufferedReader(resolvedAgpPath, StandardCharsets.UTF_8)) {
          chunkedFile.importAGP(reader);
        }
        synchronizedLogConsumer.accept("Applied AGP before export: " + resolvedAgpPath);
      }

      if (!appliedAgpRecords.isEmpty()) {
        final var layout = AgpCoolerLayout.buildAgpCoolerAssemblyLayout(
          chunkedFile, appliedAgpRecords, selectedResolutions, synchronizedLogConsumer);
        final var mappings = AgpCoolerLayout.buildAgpMappingSegmentsByResolution(
          chunkedFile, options.inputPath(), appliedAgpRecords, selectedResolutions);
        convertExplicitUnstaged(options, layout, mappings, synchronizedLogConsumer,cancelled);
        try (final var dst = HDF5Factory.open(options.outputPath().toFile())) {
          writeHictAgpComponentMetadata(dst, appliedAgpRecords, resolveIntStorageFeatures(options, synchronizedLogConsumer));
        }
        return;
      }

      final var assemblyLayout = buildCoolerAssemblyLayout(chunkedFile, selectedResolutions);
      final var compression = resolveIntStorageFeatures(options, synchronizedLogConsumer);
      final var floatCompression = resolveFloatStorageFeatures(options, synchronizedLogConsumer);
      final var totalSourcePixels = countSourcePixels(options.inputPath(), selectedResolutions);
      final var progressTracker = new ExportProgressTracker(
        Math.max(1L, (totalSourcePixels * 4L) + countBins(assemblyLayout)),
        System.nanoTime(),
        synchronizedLogConsumer
      );
      final int sortBatchSize = resolveSortBatchSize(options.chunkSize(), options.parallelism(), synchronizedLogConsumer);
      final boolean singleCoolerOutput = isSingleCoolerOutput(options.outputPath());

      synchronizedLogConsumer.accept("HiCT native processing: " + NativeProcessingService.getInstance().status().summary());
      synchronizedLogConsumer.accept(
        "Converting internally with chunkSize=" + options.chunkSize() +
          ", sortBatchSize=" + sortBatchSize +
          ", parallelism=" + options.parallelism()
      );

      Files.deleteIfExists(options.outputPath());
      try (final var dst = HDF5Factory.open(options.outputPath().toFile())) {
        if (!singleCoolerOutput) {
          dst.object().createGroup("/resolutions");
          dst.string().setAttrVL("/", "format", "HDF5::MCOOL");
          dst.int64().setAttr("/", "format-version", 2L);
          dst.object().createGroup(ROOT_CHROMS_GROUP);
          writeChromsGroup(dst, ROOT_CHROMS_GROUP, assemblyLayout.chroms(), compression);
        }
        writeHictAssemblyMetadata(dst, assemblyLayout, compression);
        dst.string().write("/source_format", "hict");
        dst.string().write("/selected_resolutions", new JsonArray(selectedResolutions).encode());

        final var parallelLevels = writeParallelIntegerLevels(options, selectedResolutions, assemblyLayout,
          resolution -> buildMapper(chunkedFile, options.inputPath(), chunkedFile.getResolutionToIndex().get(resolution)),
          singleCoolerOutput, dst, compression, floatCompression, progressTracker, synchronizedLogConsumer, cancelled);
        for (final var resolution : selectedResolutions.stream().sorted().toList()) {
          checkCancelled(cancelled);
          if (parallelLevels.contains(resolution)) {
            continue;
          }
          final Integer resolutionOrder = chunkedFile.getResolutionToIndex().get(resolution);
          if (resolutionOrder == null) {
            throw new IllegalStateException("Resolution " + resolution + " is not present in " + options.inputPath().getFileName());
          }
          final var resolutionTmpDir = createResolutionTempDirectory(resolution, synchronizedLogConsumer);
          try {
            final var cooPath = resolutionTmpDir.resolve("pixels.coo.bin");
            final var mapper = buildMapper(chunkedFile, options.inputPath(), resolutionOrder);
            final var resolutionLayout = assemblyLayout.resolutionLayout(resolution);
            if (floatingResolution(options.inputPath(), resolution)) {
              writeFloatingResolution(chunkedFile, options, dst, resolutionLayout, mapper,
                singleCoolerOutput ? "/" : "/resolutions/" + resolution, progressTracker, synchronizedLogConsumer,cancelled);
              continue;
            }
            final var summary = exportTransformedCoo(
              options.inputPath(),
              resolution,
              cooPath,
              mapper,
              resolutionLayout.binsCount(),
              options.chunkSize(),
              sortBatchSize,
              resolveRequestedWorkers(options.parallelism()),
              progressTracker,
              synchronizedLogConsumer
            );
            if (singleCoolerOutput) {
              mergeSingleResolutionFromSortedCoo(
                cooPath,
                dst,
                resolutionLayout,
                summary,
                options.chunkSize(),
                compression,
                floatCompression,
                progressTracker,
                synchronizedLogConsumer
              );
              synchronizedLogConsumer.accept("Merged resolution " + resolution + " to root Cooler output");
            } else {
              mergeResolutionFromSortedCoo(
                cooPath,
                dst,
                resolutionLayout,
                summary,
                options.chunkSize(),
                compression,
                floatCompression,
                progressTracker,
                synchronizedLogConsumer
              );
              synchronizedLogConsumer.accept("Merged resolution " + resolution + " to final output");
            }
          } finally {
            deleteRecursively(resolutionTmpDir, synchronizedLogConsumer);
          }
        }
        try (final var source = HDF5Factory.openForReading(options.inputPath().toFile())) {
          ru.itmo.ctlab.hict.hict_library.chunkedfile.SourceMetadata.writeExported(source, dst, selectedResolutions);
        }
      }
      progressTracker.finish();
    } finally {
      chunkedFile.close();
    }
  }

  public void convertWithExplicitLayout(
    final @NotNull ConversionOptions options,
    final @NotNull CoolerAssemblyLayout assemblyLayout,
    final @NotNull java.util.Map<Long, List<MappingSegment>> mappingSegmentsByResolution,
    final @NotNull Consumer<String> logConsumer
  ) throws IOException {
    try(var staged=new StagedConversionOutput(options)) {
      convertExplicitUnstaged(staged.options(),assemblyLayout,mappingSegmentsByResolution,logConsumer,()->Thread.currentThread().isInterrupted());
      checkCancelled(()->Thread.currentThread().isInterrupted());staged.publish();
    }
  }

  private void convertExplicitUnstaged(ConversionOptions options, CoolerAssemblyLayout assemblyLayout,
      java.util.Map<Long,List<MappingSegment>> mappingSegmentsByResolution, Consumer<String> logConsumer,
      java.util.function.BooleanSupplier cancelled) throws IOException {
    HDF5LibraryInitializer.initializeHDF5Library();
    final var synchronizedLogConsumer = synchronizedLogger(logConsumer);
    final var selectedResolutions = normalizeSelectedResolutionsForOutput(
      options.outputPath(),
      assemblyLayout.resolutionLayouts().stream()
        .map(ResolutionLayout::resolution)
        .sorted()
        .toList(),
      synchronizedLogConsumer
    );
    final var normalizedLayouts = selectedResolutions.stream()
      .map(assemblyLayout::resolutionLayout)
      .toList();
    final var normalizedAssemblyLayout = new CoolerAssemblyLayout(assemblyLayout.chroms(), normalizedLayouts);
    final var compression = resolveIntStorageFeatures(options, synchronizedLogConsumer);
    final var floatCompression = resolveFloatStorageFeatures(options, synchronizedLogConsumer);
    final var totalSourcePixels = countSourcePixels(options.inputPath(), selectedResolutions);
    final var progressTracker = new ExportProgressTracker(
      Math.max(1L, (totalSourcePixels * 4L) + countBins(normalizedAssemblyLayout)),
      System.nanoTime(),
      synchronizedLogConsumer
    );
    final int sortBatchSize = resolveSortBatchSize(options.chunkSize(), options.parallelism(), synchronizedLogConsumer);
    final boolean singleCoolerOutput = isSingleCoolerOutput(options.outputPath());

    if (options.balanceExportedCoolers()) {
      synchronizedLogConsumer.accept("WARNING: Direct internal Cooler exporter cannot run Cooler balancing; output will be unbalanced.");
    }
    synchronizedLogConsumer.accept("HiCT native processing: " + NativeProcessingService.getInstance().status().summary());
    synchronizedLogConsumer.accept(
      "Converting internally with explicit Cooler layout, chunkSize=" + options.chunkSize() +
        ", sortBatchSize=" + sortBatchSize +
        ", parallelism=" + options.parallelism()
    );

    Files.deleteIfExists(options.outputPath());
    try (final var dst = HDF5Factory.open(options.outputPath().toFile())) {
      if (!singleCoolerOutput) {
        dst.object().createGroup("/resolutions");
        dst.string().setAttrVL("/", "format", "HDF5::MCOOL");
        dst.int64().setAttr("/", "format-version", 2L);
        dst.object().createGroup(ROOT_CHROMS_GROUP);
        writeChromsGroup(dst, ROOT_CHROMS_GROUP, normalizedAssemblyLayout.chroms(), compression);
      }
      writeHictAssemblyMetadata(dst, normalizedAssemblyLayout, compression);
      dst.string().write("/source_format", "hict");
      dst.string().write("/selected_resolutions", new JsonArray(selectedResolutions).encode());

      final var parallelLevels = writeParallelIntegerLevels(options, selectedResolutions, normalizedAssemblyLayout,
        resolution -> explicitMapper(mappingSegmentsByResolution.get(resolution), resolution),
        singleCoolerOutput, dst, compression, floatCompression, progressTracker, synchronizedLogConsumer, cancelled);
      for (final var resolution : selectedResolutions) {
        checkCancelled(cancelled);
        if (parallelLevels.contains(resolution)) {
          continue;
        }
        final var mapper = explicitMapper(mappingSegmentsByResolution.get(resolution), resolution);
        final var resolutionTmpDir = createResolutionTempDirectory(resolution, synchronizedLogConsumer);
        try {
          final var cooPath = resolutionTmpDir.resolve("pixels.coo.bin");
          if (floatingResolution(options.inputPath(), resolution)) {
            try (var sourceFile = new ChunkedFile(new ChunkedFile.ChunkedFileOptions(options.inputPath(), 1, 2, List.of(resolution)))) {
              writeFloatingResolution(sourceFile, options, dst, normalizedAssemblyLayout.resolutionLayout(resolution), mapper,
                singleCoolerOutput ? "/" : "/resolutions/" + resolution, progressTracker, synchronizedLogConsumer,cancelled);
            }
            continue;
          }
          final var resolutionLayout = normalizedAssemblyLayout.resolutionLayout(resolution);
          final var summary = exportTransformedCoo(
            options.inputPath(),
            resolution,
            cooPath,
            mapper,
            resolutionLayout.binsCount(),
            options.chunkSize(),
            sortBatchSize,
            resolveRequestedWorkers(options.parallelism()),
            progressTracker,
            synchronizedLogConsumer
          );
          if (singleCoolerOutput) {
            mergeSingleResolutionFromSortedCoo(
              cooPath,
              dst,
              resolutionLayout,
              summary,
              options.chunkSize(),
              compression,
              floatCompression,
              progressTracker,
              synchronizedLogConsumer
            );
            synchronizedLogConsumer.accept("Merged resolution " + resolution + " to root Cooler output");
          } else {
            mergeResolutionFromSortedCoo(
              cooPath,
              dst,
              resolutionLayout,
              summary,
              options.chunkSize(),
              compression,
              floatCompression,
              progressTracker,
              synchronizedLogConsumer
            );
            synchronizedLogConsumer.accept("Merged resolution " + resolution + " to final output");
          }
        } finally {
          deleteRecursively(resolutionTmpDir, synchronizedLogConsumer);
        }
      }
      try (final var source = HDF5Factory.openForReading(options.inputPath().toFile())) {
        ru.itmo.ctlab.hict.hict_library.chunkedfile.SourceMetadata.writeExported(source, dst, selectedResolutions);
      }
    }
    progressTracker.finish();
  }

  private static SourceToAssemblyMapper explicitMapper(List<MappingSegment> segments, long resolution) {
    if (segments == null || segments.isEmpty()) {
      throw new IllegalStateException("No explicit export mapper was provided for resolution " + resolution);
    }
    return new SourceToAssemblyMapper(segments.stream()
      .map(segment -> new SourceSegment(segment.sourceStart(), segment.sourceEnd(),
        segment.targetStart(), segment.targetEnd(), segment.direction()))
      .sorted(Comparator.comparingLong(SourceSegment::sourceStart))
      .toList());
  }

  private static Set<Long> writeParallelIntegerLevels(ConversionOptions options, List<Long> resolutions,
      CoolerAssemblyLayout assembly, ExportMapper mapper,
      boolean single, ch.systemsx.cisd.hdf5.IHDF5Writer output, HDF5IntStorageFeatures compression,
      HDF5FloatStorageFeatures floatCompression, ExportProgressTracker progress, Consumer<String> logger,
      java.util.function.BooleanSupplier cancelled) throws IOException {
    if (options.engine() == ConversionOptions.Engine.LEGACY || !ConversionResources.parallelHeapAvailable()) {
      return Set.of();
    }
    final var sources = new LinkedHashMap<Long, ParallelHictExport.Source>();
    for (final long resolution : resolutions) {
      checkCancelled(cancelled);
      final var layout = assembly.resolutionLayout(resolution);
      if (layout.binsCount() < Integer.MAX_VALUE && !floatingResolution(options.inputPath(), resolution)) {
        sources.put(resolution, new ParallelHictExport.Source(layout, mapper.create(resolution)));
      }
    }
    if (sources.isEmpty()) {
      return Set.of();
    }
    final var work = createResolutionTempDirectory(sources.firstEntry().getKey(), logger);
    try {
      ParallelHictExport.write(options, work, sources, single, output, compression, floatCompression, progress, logger, cancelled);
      return Set.copyOf(sources.keySet());
    } finally {
      deleteRecursively(work, logger);
    }
  }

  @FunctionalInterface
  private interface ExportMapper {
    SourceToAssemblyMapper create(long resolution) throws IOException;
  }

  public static @NotNull List<Long> normalizeSelectedResolutionsForOutput(
    final @NotNull Path outputPath,
    final @NotNull List<Long> selectedResolutions,
    final @NotNull Consumer<String> logConsumer
  ) {
    if (!isSingleCoolerOutput(outputPath) || selectedResolutions.size() <= 1) {
      return selectedResolutions;
    }

    final var finestResolution = selectedResolutions.stream().min(Long::compareTo).orElseThrow();
    logConsumer.accept(
      "Requested .cool output with " + selectedResolutions.size() + " selected resolutions. " +
        "Cooler .cool files contain exactly one resolution, so HiCT will export only the finest selected resolution " +
        finestResolution + ". Use an .mcool output path to export multiple resolutions."
    );
    return List.of(finestResolution);
  }

  static List<Long> resolveDirectResolutions(ConversionOptions options, Consumer<String> log) {
    final var available = readAvailableResolutions(options.inputPath());
    final boolean single = isSingleCoolerOutput(options.outputPath());
    final boolean direct = options.engine() != ConversionOptions.Engine.LEGACY;
    final boolean all = direct ? !single : options.exportAllResolutions();
    List<Long> requested = options.resolutions();
    if (direct && single && options.exportSettings().baseResolution() != null) {
      requested = List.of(options.exportSettings().baseResolution());
    }
    if (direct && !single && options.exportAllResolutions()) {
      log.accept("Direct .mcool export does not need exportAllResolutions. Every stored resolution is included unless --resolutions selects a subset.");
    }
    return normalizeSelectedResolutionsForOutput(options.outputPath(), requireUsableSelectedResolutions(
      options.inputPath(), resolveSelectedResolutions(available, requested, all), available, requested, all), log);
  }

  public static long @NotNull [] readAvailableResolutions(final @NotNull Path inputPath) {
    HDF5LibraryInitializer.initializeHDF5Library();
    try (final var reader = HDF5Factory.openForReading(inputPath.toFile())) {
      final var validResolutions = reader.object().getAllGroupMembers("/resolutions").stream()
        .flatMap(name -> {
          try {
            return java.util.stream.Stream.of(Long.parseLong(name));
          } catch (NumberFormatException ignored) {
            return java.util.stream.Stream.<Long>empty();
          }
        })
        .filter(resolution -> ChunkedFile.isResolutionComplete(reader, resolution))
        .sorted()
        .toList();
      if (validResolutions.isEmpty()) {
        throw new IllegalStateException("No complete resolutions found in " + inputPath);
      }
      final var resolutions = new long[validResolutions.size() + 1];
      resolutions[0] = 0L;
      for (int i = 0; i < validResolutions.size(); i++) {
        resolutions[i + 1] = validResolutions.get(i);
      }
      return resolutions;
    }
  }

  public static @NotNull List<Long> resolveSelectedResolutions(final long @NotNull [] availableResolutions,
                                                               final @NotNull List<Long> requested,
                                                               final boolean exportAllResolutions) {
    final var available = new ArrayList<Long>();
    for (int i = 1; i < availableResolutions.length; i++) {
      available.add(availableResolutions[i]);
    }
    if (requested == null || requested.isEmpty()) {
      if (exportAllResolutions) {
        return available;
      }
      return available.stream().min(Long::compareTo).map(List::of).orElse(List.of());
    }
    return available.stream().filter(requested::contains).toList();
  }

  public static @NotNull List<Long> requireUsableSelectedResolutions(
    final @NotNull Path inputPath,
    final @NotNull List<Long> selectedResolutions,
    final long @NotNull [] availableResolutions,
    final @NotNull List<Long> requestedResolutions,
    final boolean exportAllResolutions
  ) {
    if (!selectedResolutions.isEmpty()) {
      return selectedResolutions;
    }

    final var available = new ArrayList<Long>();
    for (int i = 1; i < availableResolutions.length; i++) {
      available.add(availableResolutions[i]);
    }
    final var inputName = inputPath.getFileName() == null ? inputPath.toString() : inputPath.getFileName().toString();
    final String requested = requestedResolutions.isEmpty()
      ? (exportAllResolutions ? "all available resolutions" : "finest available resolution")
      : requestedResolutions.toString();
    throw new IllegalArgumentException(
      "No matching resolutions were selected for " + inputName + ". " +
        "Available resolutions are " + available + "; requested " + requested + ". " +
        "Use --resolutions with one of the available values, omit --resolutions for the finest resolution, " +
        "or use --all-resolutions for multi-resolution .mcool export."
    );
  }

  private static @NotNull List<StagedResolutionFile> convertResolutionsInParallel(
    final @NotNull Path inputPath,
    final @NotNull List<Long> selectedResolutions,
    final int chunkSize,
    final @NotNull HDF5IntStorageFeatures compression,
    final int workers,
    final @NotNull ExportProgressTracker progressTracker,
    final @NotNull Consumer<String> logConsumer
  ) {
    final ExecutorService executor = Executors.newFixedThreadPool(workers);
    final List<Future<StagedResolutionFile>> futures = new ArrayList<>();

    for (final var resolution : selectedResolutions) {
      futures.add(executor.submit(() -> {
        HDF5LibraryInitializer.initializeHDF5Library();
        final var stagedFile = Files.createTempFile("hict-to-mcool-r" + resolution + "-", ".h5");
        try (final var src = HDF5Factory.openForReading(inputPath.toFile());
             final var dst = HDF5Factory.open(stagedFile.toFile())) {
          stageResolution(src, dst, resolution, chunkSize, compression, progressTracker, logConsumer);
          return new StagedResolutionFile(resolution, stagedFile);
        } catch (Exception e) {
          Files.deleteIfExists(stagedFile);
          throw e;
        }
      }));
    }

    final var out = new ArrayList<StagedResolutionFile>();
    try {
      for (final var f : futures) {
        out.add(f.get());
      }
      return out;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new RuntimeException(e);
    } catch (ExecutionException e) {
      throw new RuntimeException(e.getCause());
    } finally {
      executor.shutdownNow();
    }
  }

  private static void stageResolution(
    final @NotNull ch.systemsx.cisd.hdf5.IHDF5Reader src,
    final @NotNull ch.systemsx.cisd.hdf5.IHDF5Writer dst,
    final long resolution,
    final int chunkSize,
    final @NotNull HDF5IntStorageFeatures compression,
    final @NotNull ExportProgressTracker progressTracker,
    final @NotNull Consumer<String> logConsumer
  ) {
    final var root = "/resolutions/" + resolution;
    dst.object().createGroup("/resolutions");
    dst.object().createGroup(root);
    dst.object().createGroup(root + "/pixels");

    final var prefix = "Resolution " + resolution;
    for (final var spec : MCOOL_PIXEL_DATASETS) {
      copyLongArrayChunked(
        src,
        dst,
        spec.sourcePath(resolution),
        root + "/" + spec.destinationRelativePath(),
        chunkSize,
        compression,
        progressTracker,
        logConsumer,
        prefix + " " + spec.progressName()
      );
    }
    logConsumer.accept("Staged resolution " + resolution + " in worker=" + Thread.currentThread().getName());
  }

  private static void mergeResolution(
    final @NotNull ch.systemsx.cisd.hdf5.IHDF5Reader stagedReader,
    final @NotNull ch.systemsx.cisd.hdf5.IHDF5Writer dst,
    final @NotNull ChunkedFile chunkedFile,
    final long resolution,
    final int chunkSize,
    final @NotNull HDF5IntStorageFeatures compression,
    final @NotNull ExportProgressTracker progressTracker,
    final @NotNull Consumer<String> logConsumer
  ) {
    final var root = "/resolutions/" + resolution;
    dst.object().createGroup(root);
    dst.object().createGroup(root + "/chroms");
    dst.object().createGroup(root + "/bins");
    dst.object().createGroup(root + "/pixels");
    dst.object().createGroup(root + "/indexes");

    final var prefix = "Merge resolution " + resolution;
    copyLongArrayChunked(stagedReader, dst, root + "/pixels/bin1_id", root + "/pixels/bin1_id", chunkSize, compression, progressTracker, logConsumer, prefix + " pixels/bin1_id");
    copyLongArrayChunked(stagedReader, dst, root + "/pixels/bin2_id", root + "/pixels/bin2_id", chunkSize, compression, progressTracker, logConsumer, prefix + " pixels/bin2_id");
    copyLongArrayToIntChunked(stagedReader, dst, root + "/pixels/counts", root + "/pixels/count", chunkSize, compression, progressTracker, logConsumer, prefix + " pixels/count");

    final int resolutionOrder = chunkedFile.getResolutionToIndex().get(resolution);
    final long assemblyLengthBp = chunkedFile.getMatrixSizeBins()[0];
    final long binsCount = chunkedFile.getMatrixSizeBins()[resolutionOrder];
    final long nonzeroPixelCount = datasetLength(stagedReader, root + "/pixels/bin1_id");
    final long totalCounts = sumLongArrayChunked(stagedReader, root + "/pixels/counts", chunkSize);

    final var layout = buildSingleChromLayout(DEFAULT_ASSEMBLY_NAME, assemblyLengthBp, resolution, binsCount);
    writeChromsGroup(dst, root + "/chroms", layout.chroms(), compression);
    writeBinsGroup(dst, root + "/bins", layout, compression, HDF5FloatStorageFeatures.FLOAT_CHUNKED, progressTracker, logConsumer, prefix + " bins");
    writeIndexesGroup(stagedReader, dst, root, binsCount, layout.chromOffsets(), nonzeroPixelCount, chunkSize, compression);
    writeResolutionMetadata(dst, root, resolution, binsCount, layout.chroms().size(), nonzeroPixelCount, totalCounts);
  }

  static void copyLongArrayChunked(
    final @NotNull ch.systemsx.cisd.hdf5.IHDF5Reader src,
    final @NotNull ch.systemsx.cisd.hdf5.IHDF5Writer dst,
    final @NotNull String srcPath,
    final @NotNull String dstPath,
    final int chunkSize,
    final @NotNull HDF5IntStorageFeatures compression,
    final @NotNull ExportProgressTracker progressTracker,
    final @NotNull Consumer<String> logConsumer,
    final @NotNull String progressLabel
  ) {
    if (!src.object().isDataSet(srcPath)) {
      logConsumer.accept("Skipped missing dataset " + srcPath);
      return;
    }

    final var dims = src.object().getDataSetInformation(srcPath).getDimensions();
    if (dims.length != 1) {
      logConsumer.accept("Skipped non-vector dataset " + srcPath + " (rank=" + dims.length + ")");
      return;
    }
    final long length = dims.length == 0 ? 0 : dims[0];
    dst.int64().createArray(dstPath, length, chunkSize, compression);

    long offset = 0L;
    final long startedNanos = System.nanoTime();
    int lastLoggedPercent = -1;
    while (offset < length) {
      final int blockLen = (int) Math.min(chunkSize, length - offset);
      final var block = src.int64().readArrayBlockWithOffset(srcPath, blockLen, offset);
      dst.int64().writeArrayBlockWithOffset(dstPath, block, blockLen, offset);
      offset += blockLen;
      progressTracker.add(blockLen, progressLabel);
      if (length > 0) {
        final int percent = (int) ((offset * 100L) / length);
        if (percent >= 100 || percent - lastLoggedPercent >= 10) {
          lastLoggedPercent = percent;
          final long elapsedMillis = (System.nanoTime() - startedNanos) / 1_000_000L;
          final long etaMillis = estimateEtaMillis(offset, length, elapsedMillis);
          logConsumer.accept(
            String.format(
              "%s: %d%% (%d/%d), elapsed=%s, eta=%s",
              progressLabel,
              percent,
              offset,
              length,
              formatDuration(elapsedMillis),
              formatDuration(etaMillis)
            ) + ConversionProgress.timestamp()
          );
        }
      }
    }
    logConsumer.accept("Copied " + srcPath + " -> " + dstPath + " (" + length + " items)");
  }

  private static void writeResolutionMetadata(
    final @NotNull ch.systemsx.cisd.hdf5.IHDF5Writer dst,
    final @NotNull String root,
    final long resolution,
    final long binsCount,
    final long chromCount,
    final long nonzeroPixelCount,
    final long totalCounts
  ) {
    writeResolutionHeader(dst, root, resolution, binsCount, chromCount, nonzeroPixelCount);
    dst.int64().setAttr(root, "cis", totalCounts);
    dst.int64().setAttr(root, "sum", totalCounts);
  }

  /** Select the lossless float writer per level; integer levels keep their int64 path. */
  public static boolean hasFloatingPointValues(ConversionOptions options) {
    HDF5LibraryInitializer.initializeHDF5Library();
    final var available = readAvailableResolutions(options.inputPath());
    final var selected = normalizeSelectedResolutionsForOutput(options.outputPath(),
      requireUsableSelectedResolutions(options.inputPath(), resolveSelectedResolutions(available, options.resolutions(), options.exportAllResolutions()),
        available, options.resolutions(), options.exportAllResolutions()), ignored -> {});
    return hasFloatingPointValues(options.inputPath(), selected);
  }

  public static boolean hasFloatingPointValues(Path input, List<Long> resolutions) {
    try (var reader = HDF5Factory.openForReading(input.toFile())) {
      return resolutions.stream().anyMatch(r -> isFloatingPointDataset(reader, getBlockValuesDatasetPath(r)));
    }
  }

  public static boolean floatingResolution(Path input, long resolution) {
    try (var reader = HDF5Factory.openForReading(input.toFile())) {
      return isFloatingPointDataset(reader, getBlockValuesDatasetPath(resolution));
    }
  }

  /** Bin remapping only: no fractional redistribution, interpolation or new approximation. */
  private static void writeFloatingResolution(ChunkedFile file, ConversionOptions options,
      ch.systemsx.cisd.hdf5.IHDF5Writer dst, ResolutionLayout layout, SourceToAssemblyMapper mapper,
      String root, ExportProgressTracker tracker, Consumer<String> logger, java.util.function.BooleanSupplier cancelled) throws IOException {
    checkCancelled(cancelled);
    final long bins = layout.binsCount();
    final long budget = fractionalExportBudget(options, logger);
    final long indexBytes = Math.multiplyExact(Math.addExact(bins, 1), Long.BYTES);
    if (bins >= Integer.MAX_VALUE || indexBytes > budget / 2 || budget < 16384)
      throw new IllegalArgumentException("Floating-point export index exceeds the memory budget; select a coarser level or increase the export memory/Java heap limit");
    final var ints = resolveIntStorageFeatures(options, logger);
    final var floats = resolveFloatStorageFeatures(options, logger);
    final int chunk = Math.max(1, Math.min(65536, options.chunkSize()));
    final int capacity = (int) Math.min(100000, Math.max(16, (budget-indexBytes)/256));
    if (!root.equals("/")) dst.object().createGroup(root);
    for (var group : List.of("chroms", "bins", "pixels", "indexes")) dst.object().createGroup(coolerChildPath(root,group));
    writeChromsGroup(dst, coolerChildPath(root,"chroms"), layout.chroms(), ints);
    writeBinsGroup(dst,coolerChildPath(root,"bins"),layout,ints,floats,tracker,logger,"Merge resolution "+layout.resolution()+" bins");
    if (file.getSourceMetadata().weightMetadataComplete()
      && !file.getSourceMetadata().importedWeightResolutions().contains(layout.resolution()))
      dst.object().delete(coolerChildPath(root,"bins/weight"));
    final long[] seen = {0}, delivered = {0};
    final String detail = "Writing stored floating-point values at "+layout.resolution()+" bp";
    logger.accept("HICT_STAGE stage=export_float progress=0 overall="
      + (tracker.copiedItems.get() / (double) tracker.totalItems) + ConversionProgress.timestamp() + " detail=" + detail);
    try (var sorter = new FractionalContactSorter(options.outputPath().toAbsolutePath().getParent(),capacity,32,
        () -> cancelled.getAsBoolean() || Thread.currentThread().isInterrupted())) {
      StoredContactScan.run(file, options, layout.resolution(), budget - indexBytes - capacity * 128L,
        (row,col,value)->{
          if ((++seen[0]&8191)==0) tracker.add(8192,detail);
          final long a=mapper.mapOrAbsent(row),b=mapper.mapOrAbsent(col);
          if(a<0 || b<0 || value==0)return;
          if(!Double.isFinite(value))throw new IllegalArgumentException("Export cannot write a non-finite matrix value at source bins "+row+", "+col);
          try {sorter.add(Math.min(a,b),Math.max(a,b),value);}
          catch(IOException error){throw new java.io.UncheckedIOException(error);}
        },()->cancelled.getAsBoolean() || Thread.currentThread().isInterrupted(),null,logger);
      tracker.add(seen[0]&8191,detail);
      final var pixels = new FloatingPointCoolerPixels(dst,root,bins,layout.chromOffsets(),chunk,ints,floats);
      sorter.finish((row,col,value)->{
        pixels.accept(row,col,value);
        if((++delivered[0]&8191)==0)tracker.add(3*8192,detail);
      });
      pixels.finish(); tracker.add(3*(delivered[0]&8191),detail);
      dst.int64().writeArray(coolerChildPath(root,"indexes/chrom_offset"),layout.chromOffsets(),ints);
      writeResolutionHeader(dst,root,layout.resolution(),bins,layout.chroms().size(),pixels.count());
      dst.float64().setAttr(root,"sum",pixels.total()); dst.float64().setAttr(root,"cis",pixels.cis());
      dst.string().setAttrVL(root,"metadata",new io.vertx.core.json.JsonObject().put("export_method","source_bin_remapping").encode());
      logger.accept("HICT_STAGE stage=export_float progress=1 overall="
        + (tracker.copiedItems.get() / (double) tracker.totalItems) + ConversionProgress.timestamp() + " detail=" + detail);
    } catch (java.io.UncheckedIOException error) {throw error.getCause();}
    catch (ru.itmo.ctlab.hict.hict_library.visualization.CoverageNormalizer.CancelledException ignored) {
      throw new java.util.concurrent.CancellationException("Floating-point export was cancelled");
    }
  }

  static void checkCancelled(java.util.function.BooleanSupplier cancelled) {
    if(cancelled.getAsBoolean() || Thread.currentThread().isInterrupted())throw new java.util.concurrent.CancellationException("Matrix export was cancelled");
  }

  private static void writeResolutionHeader(ch.systemsx.cisd.hdf5.IHDF5Writer dst, String root,
      long resolution, long binsCount, long chromCount, long nonzeroPixelCount) {
    dst.string().setAttrVL(root, "assembly", DEFAULT_ASSEMBLY_NAME);
    dst.int64().setAttr(root, "bin-size", resolution);
    dst.string().setAttrVL(root, "bin-type", "fixed");
    dst.string().setAttrVL(root, "creation-date", OffsetDateTime.now(ZoneOffset.UTC).toString());
    dst.string().setAttrVL(root, "format", "HDF5::Cooler");
    dst.string().setAttrVL(root, "format-url", "https://github.com/open2c/cooler");
    dst.int64().setAttr(root, "format-version", 3L);
    dst.string().setAttrVL(root, "generated-by", "HiCT hict-to-mcool exporter");
    dst.string().setAttrVL(root, "metadata", "{}");
    dst.int64().setAttr(root, "nbins", binsCount);
    dst.int64().setAttr(root, "nchroms", chromCount);
    dst.int64().setAttr(root, "nnz", nonzeroPixelCount);
    dst.string().setAttrVL(root, "storage-mode", "symmetric-upper");
  }

  private static void writeChromsGroup(
    final @NotNull ch.systemsx.cisd.hdf5.IHDF5Writer dst,
    final @NotNull String groupPath,
    final @NotNull List<CoolerChrom> chroms,
    final @NotNull HDF5IntStorageFeatures compression
  ) {
    final var names = new String[chroms.size()];
    final var lengths = new long[chroms.size()];
    for (int i = 0; i < chroms.size(); i++) {
      names[i] = chroms.get(i).name();
      lengths[i] = chroms.get(i).lengthBp();
    }
    dst.string().writeArray(groupPath + "/name", names);
    dst.int64().writeArray(groupPath + "/length", lengths, compression);
  }

  public static void writeHictAssemblyMetadata(
    final @NotNull ch.systemsx.cisd.hdf5.IHDF5Writer dst,
    final @NotNull CoolerAssemblyLayout layout,
    final @NotNull HDF5IntStorageFeatures compression
  ) {
    if (!dst.object().isGroup(HICT_METADATA_GROUP)) {
      dst.object().createGroup(HICT_METADATA_GROUP);
    }
    if (!dst.object().isGroup(HICT_ASSEMBLY_METADATA_GROUP)) {
      dst.object().createGroup(HICT_ASSEMBLY_METADATA_GROUP);
    }
    dst.string().setAttrVL(HICT_METADATA_GROUP, "format", "hict-mcool-metadata");
    dst.int64().setAttr(HICT_METADATA_GROUP, "format-version", 1L);
    dst.string().setAttrVL(HICT_ASSEMBLY_METADATA_GROUP, "description", "HiCT assembly state used to export this .mcool file");

    final var chroms = layout.chroms();
    final var names = new String[chroms.size()];
    final var lengths = new long[chroms.size()];
    final var directions = new long[chroms.size()];
    final var orderedIds = new long[chroms.size()];
    final var scaffoldIds = new long[chroms.size()];
    for (int i = 0; i < chroms.size(); i++) {
      final var chrom = chroms.get(i);
      names[i] = chrom.name();
      lengths[i] = chrom.lengthBp();
      directions[i] = chrom.direction();
      orderedIds[i] = i;
      scaffoldIds[i] = chrom.scaffoldId();
    }

    dst.string().writeArray(HICT_METADATA_CONTIG_NAME_PATH, names);
    dst.int64().writeArray(HICT_METADATA_CONTIG_LENGTH_BP_PATH, lengths, compression);
    dst.int64().writeArray(HICT_METADATA_CONTIG_DIRECTION_PATH, directions, compression);
    dst.int64().writeArray(HICT_METADATA_CONTIG_ORDER_PATH, orderedIds, compression);
    dst.int64().writeArray(HICT_METADATA_CONTIG_SCAFFOLD_ID_PATH, scaffoldIds, compression);
  }

  public static void writeHictAgpComponentMetadata(
    final @NotNull ch.systemsx.cisd.hdf5.IHDF5Writer dst,
    final @NotNull List<AGPProcessor.AGPFileRecord> agpRecords,
    final @NotNull HDF5IntStorageFeatures compression
  ) {
    if (!dst.object().isGroup(HICT_METADATA_GROUP)) {
      dst.object().createGroup(HICT_METADATA_GROUP);
    }
    if (!dst.object().isGroup(HICT_ASSEMBLY_METADATA_GROUP)) {
      dst.object().createGroup(HICT_ASSEMBLY_METADATA_GROUP);
    }

    final var scaffoldIds = new LinkedHashMap<String, Integer>();
    final var scaffoldLengths = new ArrayList<Long>();
    final var scaffoldSpacers = new ArrayList<Long>();
    for (final var record : agpRecords) {
      final int scaffoldId = scaffoldIds.computeIfAbsent(record.getScaffoldName(), ignored -> {
        scaffoldLengths.add(0L);
        scaffoldSpacers.add(0L);
        return scaffoldIds.size();
      });
      scaffoldLengths.set(scaffoldId, Math.max(scaffoldLengths.get(scaffoldId), record.getInterScaffoldEndIncl()));
      if (record instanceof AGPProcessor.GapAGPRecord gapRecord) {
        scaffoldSpacers.set(scaffoldId, Math.max(scaffoldSpacers.get(scaffoldId), gapRecord.getGapLength()));
      }
    }

    final var contigRecords = agpRecords.stream()
      .filter(AGPProcessor.ContigAGPRecord.class::isInstance)
      .map(AGPProcessor.ContigAGPRecord.class::cast)
      .toList();
    final int contigCount = contigRecords.size();
    if (contigCount == 0 || scaffoldIds.isEmpty()) {
      return;
    }

    final var componentNames = new String[contigCount];
    final var componentLengths = new long[contigCount];
    final var componentDirections = new long[contigCount];
    final var componentOrder = new long[contigCount];
    final var componentScaffoldIds = new long[contigCount];
    final var componentScaffoldStarts = new long[contigCount];
    final var componentScaffoldEnds = new long[contigCount];
    for (int i = 0; i < contigCount; i++) {
      final var record = contigRecords.get(i);
      componentNames[i] = record.getContigName();
      componentLengths[i] = record.getIntraContigEndBpIncl() - record.getIntraContigStartBpIncl() + 1L;
      componentDirections[i] = switch (record.getContigOrientation()) {
        case PLUS, UNKNOWN, IRRELEVANT -> ContigDirection.FORWARD.ordinal();
        case MINUS -> ContigDirection.REVERSED.ordinal();
      };
      componentOrder[i] = i;
      componentScaffoldIds[i] = scaffoldIds.get(record.getScaffoldName());
      componentScaffoldStarts[i] = record.getInterScaffoldStartIncl() - 1L;
      componentScaffoldEnds[i] = record.getInterScaffoldEndIncl();
    }

    final var scaffoldNames = scaffoldIds.keySet().toArray(String[]::new);
    final var scaffoldLengthsArray = new long[scaffoldNames.length];
    final var scaffoldSpacersArray = new long[scaffoldNames.length];
    for (int i = 0; i < scaffoldNames.length; i++) {
      scaffoldLengthsArray[i] = scaffoldLengths.get(i);
      scaffoldSpacersArray[i] = scaffoldSpacers.get(i);
    }

    dst.string().writeArray(HICT_METADATA_AGP_COMPONENT_NAME_PATH, componentNames);
    dst.int64().writeArray(HICT_METADATA_AGP_COMPONENT_LENGTH_BP_PATH, componentLengths, compression);
    dst.int64().writeArray(HICT_METADATA_AGP_COMPONENT_DIRECTION_PATH, componentDirections, compression);
    dst.int64().writeArray(HICT_METADATA_AGP_COMPONENT_ORDER_PATH, componentOrder, compression);
    dst.int64().writeArray(HICT_METADATA_AGP_COMPONENT_SCAFFOLD_ID_PATH, componentScaffoldIds, compression);
    dst.int64().writeArray(HICT_METADATA_AGP_COMPONENT_SCAFFOLD_START_BP_PATH, componentScaffoldStarts, compression);
    dst.int64().writeArray(HICT_METADATA_AGP_COMPONENT_SCAFFOLD_END_BP_PATH, componentScaffoldEnds, compression);
    dst.string().writeArray(HICT_METADATA_AGP_SCAFFOLD_NAME_PATH, scaffoldNames);
    dst.int64().writeArray(HICT_METADATA_AGP_SCAFFOLD_LENGTH_BP_PATH, scaffoldLengthsArray, compression);
    dst.int64().writeArray(HICT_METADATA_AGP_SCAFFOLD_SPACER_BP_PATH, scaffoldSpacersArray, compression);
  }

  private static void writeBinsGroup(
    final @NotNull ch.systemsx.cisd.hdf5.IHDF5Writer dst,
    final @NotNull String groupPath,
    final @NotNull ResolutionLayout layout,
    final @NotNull HDF5IntStorageFeatures compression,
    final @NotNull HDF5FloatStorageFeatures floatCompression,
    final @NotNull ExportProgressTracker progressTracker,
    final @NotNull Consumer<String> logConsumer,
    final @NotNull String progressLabel
  ) {
    final long resolution = layout.resolution();
    final long binsCount = layout.binsCount();
    final int chunkLength = safeChunkLen(binsCount, 8192);
    final int compressionChunkLength = Math.max(1, chunkLength);
    dst.int32().createArray(groupPath + "/chrom", binsCount, compressionChunkLength, compression);
    dst.int64().createArray(groupPath + "/start", binsCount, compressionChunkLength, compression);
    dst.int64().createArray(groupPath + "/end", binsCount, compressionChunkLength, compression);
    dst.float64().createArray(groupPath + "/weight", binsCount, compressionChunkLength, floatCompression);

    long written = 0L;
    int chromIndex = 0;
    final var weightCursor = new BinWeightCursor(layout);
    int lastLoggedPercent = -1;
    while (written < binsCount) {
      final int blockLen = (int) Math.min(chunkLength, binsCount - written);
      final var chrom = new int[blockLen];
      final var starts = new long[blockLen];
      final var ends = new long[blockLen];
      final var weights = new double[blockLen];
      for (int i = 0; i < blockLen; i++) {
        final long binIndex = written + i;
        while (chromIndex + 1 < layout.chromOffsets().length - 1 && binIndex >= layout.chromOffsets()[chromIndex + 1]) {
          chromIndex++;
        }
        final var coolerChrom = layout.chroms().get(chromIndex);
        final long localBin = binIndex - layout.chromOffsets()[chromIndex];
        final long startBp = localBin * resolution;
        chrom[i] = chromIndex;
        starts[i] = startBp;
        ends[i] = Math.min(coolerChrom.lengthBp(), startBp + resolution);
        weights[i] = weightCursor.weightAt(binIndex);
      }
      dst.int32().writeArrayBlockWithOffset(groupPath + "/chrom", chrom, blockLen, written);
      dst.int64().writeArrayBlockWithOffset(groupPath + "/start", starts, blockLen, written);
      dst.int64().writeArrayBlockWithOffset(groupPath + "/end", ends, blockLen, written);
      dst.float64().writeArrayBlockWithOffset(groupPath + "/weight", weights, blockLen, written);
      written += blockLen;
      progressTracker.add(blockLen * 4L, progressLabel);
      if (binsCount > 0) {
        final int percent = (int) ((written * 100L) / binsCount);
        if (percent >= 100 || percent - lastLoggedPercent >= 10) {
          lastLoggedPercent = percent;
          logConsumer.accept(String.format("%s: %d%% (%d/%d)", progressLabel, percent, written, binsCount) + ConversionProgress.timestamp());
        }
      }
    }
  }

  public static void writeBinWeights(
    final @NotNull ch.systemsx.cisd.hdf5.IHDF5Writer dst,
    final @NotNull String binsGroupPath,
    final @NotNull ResolutionLayout layout,
    final int chunkSize,
    final @NotNull HDF5FloatStorageFeatures floatCompression
  ) {
    final long binsCount = layout.binsCount();
    final int chunkLength = safeChunkLen(binsCount, Math.max(1, chunkSize));
    dst.float64().createArray(binsGroupPath + "/weight", binsCount, chunkLength, floatCompression);

    final var cursor = new BinWeightCursor(layout);
    long written = 0L;
    while (written < binsCount) {
      final int blockLen = (int) Math.min(chunkLength, binsCount - written);
      final var weights = new double[blockLen];
      for (int i = 0; i < blockLen; i++) {
        weights[i] = cursor.weightAt(written + i);
      }
      dst.float64().writeArrayBlockWithOffset(binsGroupPath + "/weight", weights, blockLen, written);
      written += blockLen;
    }
  }

  static void copyLongArrayToIntChunked(
    final @NotNull ch.systemsx.cisd.hdf5.IHDF5Reader src,
    final @NotNull ch.systemsx.cisd.hdf5.IHDF5Writer dst,
    final @NotNull String srcPath,
    final @NotNull String dstPath,
    final int chunkSize,
    final @NotNull HDF5IntStorageFeatures compression,
    final @NotNull ExportProgressTracker progressTracker,
    final @NotNull Consumer<String> logConsumer,
    final @NotNull String progressLabel
  ) {
    if (!src.object().isDataSet(srcPath)) {
      logConsumer.accept("Skipped missing dataset " + srcPath);
      return;
    }

    final var dims = src.object().getDataSetInformation(srcPath).getDimensions();
    if (dims.length != 1) {
      logConsumer.accept("Skipped non-vector dataset " + srcPath + " (rank=" + dims.length + ")");
      return;
    }
    final long length = dims.length == 0 ? 0 : dims[0];
    dst.int32().createArray(dstPath, length, chunkSize, compression);

    long offset = 0L;
    final long startedNanos = System.nanoTime();
    int lastLoggedPercent = -1;
    while (offset < length) {
      final int blockLen = (int) Math.min(chunkSize, length - offset);
      final var block = src.int64().readArrayBlockWithOffset(srcPath, blockLen, offset);
      final var intBlock = new int[blockLen];
      for (int i = 0; i < blockLen; i++) {
        intBlock[i] = Math.toIntExact(block[i]);
      }
      dst.int32().writeArrayBlockWithOffset(dstPath, intBlock, blockLen, offset);
      offset += blockLen;
      progressTracker.add(blockLen, progressLabel);
      if (length > 0) {
        final int percent = (int) ((offset * 100L) / length);
        if (percent >= 100 || percent - lastLoggedPercent >= 10) {
          lastLoggedPercent = percent;
          final long elapsedMillis = (System.nanoTime() - startedNanos) / 1_000_000L;
          final long etaMillis = estimateEtaMillis(offset, length, elapsedMillis);
          logConsumer.accept(
            String.format(
              "%s: %d%% (%d/%d), elapsed=%s, eta=%s",
              progressLabel,
              percent,
              offset,
              length,
              formatDuration(elapsedMillis),
              formatDuration(etaMillis)
            ) + ConversionProgress.timestamp()
          );
        }
      }
    }
    logConsumer.accept("Copied " + srcPath + " -> " + dstPath + " (" + length + " items)");
  }

  private static void writeIndexesGroup(
    final @NotNull ch.systemsx.cisd.hdf5.IHDF5Reader stagedReader,
    final @NotNull ch.systemsx.cisd.hdf5.IHDF5Writer dst,
    final @NotNull String root,
    final long binsCount,
    final long @NotNull [] chromOffsets,
    final long nonzeroPixelCount,
    final int chunkSize,
    final @NotNull HDF5IntStorageFeatures compression
  ) {
    final long[] bin1Offset = buildBin1Offset(stagedReader, root + "/pixels/bin1_id", binsCount, nonzeroPixelCount, chunkSize);
    dst.int64().writeArray(root + "/indexes/bin1_offset", bin1Offset, compression);
    dst.int64().writeArray(root + "/indexes/chrom_offset", chromOffsets, compression);
  }

  private static long @NotNull [] buildBin1Offset(
    final @NotNull ch.systemsx.cisd.hdf5.IHDF5Reader src,
    final @NotNull String bin1Path,
    final long binsCount,
    final long nonzeroPixelCount,
    final int chunkSize
  ) {
    final long[] offsets = new long[Math.toIntExact(binsCount + 1L)];
    if (nonzeroPixelCount == 0L) {
      return offsets;
    }

    long globalIndex = 0L;
    long lastBin1 = -1L;
    boolean seenAnyPixel = false;

    while (globalIndex < nonzeroPixelCount) {
      final int blockLen = (int) Math.min(chunkSize, nonzeroPixelCount - globalIndex);
      final var block = src.int64().readArrayBlockWithOffset(bin1Path, blockLen, globalIndex);
      for (int i = 0; i < block.length; i++) {
        final long bin1 = block[i];
        final long pixelIndex = globalIndex + i;
        if (!seenAnyPixel) {
          for (long emptyBin = 1L; emptyBin <= Math.min(bin1, binsCount); emptyBin++) {
            offsets[(int) emptyBin] = 0L;
          }
          lastBin1 = bin1;
          seenAnyPixel = true;
          continue;
        }
        if (bin1 != lastBin1) {
          for (long nextBin = lastBin1 + 1L; nextBin <= Math.min(bin1, binsCount); nextBin++) {
            offsets[(int) nextBin] = pixelIndex;
          }
          lastBin1 = bin1;
        }
      }
      globalIndex += blockLen;
    }

    for (long nextBin = Math.max(0L, lastBin1 + 1L); nextBin <= binsCount; nextBin++) {
      offsets[(int) nextBin] = nonzeroPixelCount;
    }
    return offsets;
  }

  private static long sumLongArrayChunked(
    final @NotNull ch.systemsx.cisd.hdf5.IHDF5Reader src,
    final @NotNull String path,
    final int chunkSize
  ) {
    if (!src.object().isDataSet(path)) {
      return 0L;
    }
    final var dims = src.object().getDataSetInformation(path).getDimensions();
    if (dims.length != 1) {
      return 0L;
    }
    final long length = dims[0];
    long offset = 0L;
    long sum = 0L;
    while (offset < length) {
      final int blockLen = (int) Math.min(chunkSize, length - offset);
      final var block = src.int64().readArrayBlockWithOffset(path, blockLen, offset);
      for (final long value : block) {
        sum = Math.addExact(sum,value);
      }
      offset += blockLen;
    }
    return sum;
  }

  private static long countVectorItems(
    final @NotNull Path inputPath,
    final @NotNull List<Long> selectedResolutions,
    final @NotNull Consumer<String> logConsumer
  ) {
    try (final var src = HDF5Factory.openForReading(inputPath.toFile())) {
      long total = 0L;
      for (final var resolution : selectedResolutions) {
        for (final var spec : MCOOL_PIXEL_DATASETS) {
          final var path = spec.sourcePath(resolution);
          if (!src.object().isDataSet(path)) {
            continue;
          }
          final var dims = src.object().getDataSetInformation(path).getDimensions();
          if (dims.length == 1) {
            total += dims[0];
          } else {
            logConsumer.accept("Will not export non-vector dataset " + path + " to .mcool (rank=" + dims.length + ")");
          }
        }
      }
      return total;
    }
  }

  private static long countSourcePixels(
    final @NotNull Path inputPath,
    final @NotNull List<Long> resolutions
  ) {
    try (final var src = HDF5Factory.openForReading(inputPath.toFile())) {
      long total = 0L;
      for (final var resolution : resolutions) {
        final var blockLengthsPath = getBlockLengthDatasetPath(resolution);
        final long[] stripeLengths = src.int64().readArray(getStripeLengthsBinsDatasetPath(resolution));
        final int stripeCount = stripeLengths.length;
        for (int rowStripe = 0; rowStripe < stripeCount; rowStripe++) {
          final long rowBase = (long) rowStripe * stripeCount;
          final long[] rowBlockLengths = src.int64().readArrayBlockWithOffset(blockLengthsPath, stripeCount, rowBase);
          for (int colStripe = rowStripe; colStripe < stripeCount; colStripe++) {
            total += rowBlockLengths[colStripe];
          }
        }
      }
      return total;
    }
  }

  private static long countBins(final @NotNull CoolerAssemblyLayout layout) {
    long total = 0L;
    for (final var resolutionLayout : layout.resolutionLayouts()) {
      total += resolutionLayout.binsCount() * 4L;
    }
    return total;
  }

  public static @NotNull CoolerAssemblyLayout buildCoolerAssemblyLayout(
    final @NotNull ChunkedFile chunkedFile,
    final @NotNull List<Long> selectedResolutions
  ) {
    final var currentContigs = chunkedFile.getAssemblyInfo().contigs();
    final var currentScaffolds = chunkedFile.getAssemblyInfo().scaffolds();
    final var exportContigs = filterExportableContigs(chunkedFile, currentContigs, selectedResolutions);
    final var scaffoldIds = buildExportScaffoldIds(chunkedFile, exportContigs, currentScaffolds);
    final var chroms = new ArrayList<CoolerChrom>(exportContigs.size());
    final var seenNames = new java.util.HashMap<String, Integer>();
    for (int i = 0; i < exportContigs.size(); i++) {
      final var descriptor = exportContigs.get(i).descriptor();
      final var rawName = descriptor.getContigName();
      final var baseName = rawName == null || rawName.isBlank() ? "contig_" + descriptor.getContigId() : rawName;
      final int occurrence = seenNames.merge(baseName, 1, Integer::sum);
      final var uniqueName = occurrence == 1 ? baseName : baseName + "__" + occurrence;
      chroms.add(new CoolerChrom(
        uniqueName,
        descriptor.getLengthBp(),
        exportContigs.get(i).direction().ordinal(),
        scaffoldIds[i]
      ));
    }

    final var resolutionLayouts = new ArrayList<ResolutionLayout>(selectedResolutions.size());
    for (final var resolution : selectedResolutions) {
      final Integer resolutionOrder = chunkedFile.getResolutionToIndex().get(resolution);
      if (resolutionOrder == null) {
        throw new IllegalStateException("Resolution " + resolution + " is not present in the input HiCT file");
      }
      resolutionLayouts.add(buildResolutionLayout(exportContigs, chroms, resolution, resolutionOrder));
    }
    return new CoolerAssemblyLayout(List.copyOf(chroms), List.copyOf(resolutionLayouts));
  }

  private static @NotNull List<ContigTree.ContigTuple> filterExportableContigs(
    final @NotNull ChunkedFile chunkedFile,
    final @NotNull List<ContigTree.ContigTuple> currentContigs,
    final @NotNull List<Long> selectedResolutions
  ) {
    final var resolutionOrders = new ArrayList<Integer>(selectedResolutions.size());
    for (final var resolution : selectedResolutions) {
      final Integer resolutionOrder = chunkedFile.getResolutionToIndex().get(resolution);
      if (resolutionOrder == null) {
        throw new IllegalStateException("Resolution " + resolution + " is not present in the input HiCT file");
      }
      resolutionOrders.add(resolutionOrder);
    }

    final var exportContigs = currentContigs.stream()
      .filter(tuple -> hasExportedBins(tuple.descriptor(), resolutionOrders))
      .toList();
    if (exportContigs.isEmpty() && !currentContigs.isEmpty()) {
      throw new IllegalStateException("Cannot export Cooler layout because all contigs are hidden or have no bins at selected resolutions");
    }
    return exportContigs;
  }

  private static boolean hasExportedBins(
    final @NotNull ContigDescriptor descriptor,
    final @NotNull List<Integer> resolutionOrders
  ) {
    for (final int resolutionOrder : resolutionOrders) {
      if (resolutionOrder < 0 || resolutionOrder >= descriptor.getAtus().size()) {
        continue;
      }
      for (final var atu : descriptor.getAtus().get(resolutionOrder)) {
        if (atu.getLength() > 0L) {
          return true;
        }
      }
    }
    return false;
  }

  private static long @NotNull [] buildExportScaffoldIds(
    final @NotNull ChunkedFile chunkedFile,
    final @NotNull List<ContigTree.ContigTuple> currentContigs,
    final @NotNull List<ScaffoldTree.ScaffoldTuple> currentScaffolds
  ) {
    final var storedScaffoldIds = readStoredScaffoldIds(chunkedFile, currentContigs);
    if (storedScaffoldIds != null) {
      return storedScaffoldIds;
    }
    return buildScaffoldIds(currentContigs, currentScaffolds);
  }

  private static long @Nullable [] readStoredScaffoldIds(
    final @NotNull ChunkedFile chunkedFile,
    final @NotNull List<ContigTree.ContigTuple> currentContigs
  ) {
    final var scaffoldIdPath = "/contig_info/contig_scaffold_id";
    try (final var reader = HDF5Factory.openForReading(chunkedFile.getHdfFilePath().toFile())) {
      if (!reader.object().isDataSet(scaffoldIdPath)) {
        return null;
      }
      final var originalScaffoldIds = reader.int64().readArray(scaffoldIdPath);
      final var scaffoldIds = new long[currentContigs.size()];
      for (int i = 0; i < currentContigs.size(); i++) {
        final int originalContigId = currentContigs.get(i).descriptor().getContigId();
        scaffoldIds[i] = originalContigId >= 0 && originalContigId < originalScaffoldIds.length
          ? originalScaffoldIds[originalContigId]
          : -1L;
      }
      return scaffoldIds;
    } catch (Exception ignored) {
      return null;
    }
  }

  private static long @NotNull [] buildScaffoldIds(
    final @NotNull List<ContigTree.ContigTuple> currentContigs,
    final @NotNull List<ScaffoldTree.ScaffoldTuple> currentScaffolds
  ) {
    final var scaffoldIds = new long[currentContigs.size()];
    Arrays.fill(scaffoldIds, -1L);
    if (currentScaffolds.isEmpty() || currentContigs.isEmpty()) {
      return scaffoldIds;
    }

    int scaffoldIndex = 0;
    long assemblyPosition = 0L;
    for (int contigIndex = 0; contigIndex < currentContigs.size(); contigIndex++) {
      while (scaffoldIndex < currentScaffolds.size()
        && currentScaffolds.get(scaffoldIndex).scaffoldBordersBP().endBP() <= assemblyPosition) {
        scaffoldIndex++;
      }
      if (scaffoldIndex < currentScaffolds.size()) {
        final var scaffold = currentScaffolds.get(scaffoldIndex);
        final ScaffoldDescriptor descriptor = scaffold.scaffoldDescriptor();
        if (descriptor != null
          && scaffold.scaffoldBordersBP().startBP() <= assemblyPosition
          && assemblyPosition < scaffold.scaffoldBordersBP().endBP()) {
          scaffoldIds[contigIndex] = descriptor.scaffoldId();
        }
      }
      assemblyPosition += currentContigs.get(contigIndex).descriptor().getLengthBp();
    }
    return scaffoldIds;
  }

  private static @NotNull ResolutionLayout buildResolutionLayout(
    final @NotNull List<ContigTree.ContigTuple> currentContigs,
    final @NotNull List<CoolerChrom> chroms,
    final long resolution,
    final int resolutionOrder
  ) {
    final var spans = new ArrayList<ContigBinSpan>(currentContigs.size());
    final var chromOffsets = new long[currentContigs.size() + 1];
    long cursor = 0L;
    for (int chromIndex = 0; chromIndex < currentContigs.size(); chromIndex++) {
      chromOffsets[chromIndex] = cursor;
      long binCount = 0L;
      for (final var atu : currentContigs.get(chromIndex).descriptor().getAtus().get(resolutionOrder)) {
        binCount += atu.getLength();
      }
      spans.add(new ContigBinSpan(
        chromIndex,
        chroms.get(chromIndex),
        cursor,
        cursor + binCount,
        List.copyOf(orientedAtus(currentContigs.get(chromIndex).descriptor().getAtus().get(resolutionOrder),currentContigs.get(chromIndex).direction()))
      ));
      cursor += binCount;
    }
    chromOffsets[currentContigs.size()] = cursor;
    return new ResolutionLayout(resolution, List.copyOf(chroms), List.copyOf(spans), chromOffsets, cursor);
  }

  private static @NotNull ResolutionLayout buildSingleChromLayout(
    final @NotNull String chromName,
    final long chromLengthBp,
    final long resolution,
    final long binsCount
  ) {
    final var chrom = new CoolerChrom(chromName, chromLengthBp);
    return new ResolutionLayout(
      resolution,
      List.of(chrom),
      List.of(new ContigBinSpan(0, chrom, 0L, binsCount, List.of())),
      new long[]{0L, binsCount},
      binsCount
    );
  }

  private static @NotNull SortedCooSummary exportTransformedCoo(
    final @NotNull Path inputPath,
    final long resolution,
    final @NotNull Path outputPath,
    final @NotNull SourceToAssemblyMapper mapper,
    final long binsCount,
    final int chunkSize,
    final int sortBatchSize,
    final int sortParallelism,
    final @NotNull ExportProgressTracker overallTracker,
    final @NotNull Consumer<String> logger
  ) throws IOException {
    final var workDir = Files.createDirectories(outputPath.getParent());
    final var chunkPaths = new ArrayList<Path>();
    final var chunkFutures = new ArrayList<Future<Path>>();
    final var batch = new CooRecordBatch(sortBatchSize);
    final int sourceReadBatchSize = Math.min(sortBatchSize, resolveCooSourceReadBatchSize(logger));
    final int sortWorkers = Math.max(1, sortParallelism);
    final int maxPendingSortChunks = Math.max(1, sortWorkers * 2);
    final ExecutorService sortExecutor = Executors.newFixedThreadPool(sortWorkers, runnable -> {
      final var thread = new Thread(runnable, "hict-to-cool-sort-r" + resolution);
      thread.setDaemon(true);
      return thread;
    });
    try {
      try (final var src = HDF5Factory.openForReading(inputPath.toFile())) {
        final var blockLengthsPath = getBlockLengthDatasetPath(resolution);
        final var blockOffsetsPath = getBlockOffsetDatasetPath(resolution);
        final var rowsPath = getBlockRowsDatasetPath(resolution);
        final var colsPath = getBlockColsDatasetPath(resolution);
        final var valuesPath = getBlockValuesDatasetPath(resolution);
        final var denseBlocksPath = getDenseBlockDatasetPath(resolution);
        final long[] stripeLengths = src.int64().readArray(getStripeLengthsBinsDatasetPath(resolution));
        final long[] stripeOffsets = new long[stripeLengths.length];
        long stripeCursor = 0L;
        for (int i = 0; i < stripeLengths.length; i++) {
          stripeOffsets[i] = stripeCursor;
          stripeCursor += stripeLengths[i];
        }
        final int stripeCount = stripeLengths.length;
        if (isFloatingPointDataset(src, valuesPath)) {
          throw new IllegalStateException("Internal .mcool export currently supports integer HiCT matrices only");
        }
        long total = 0L;
        for (int rowStripe = 0; rowStripe < stripeCount; rowStripe++) {
          final long rowBase = (long) rowStripe * stripeCount;
          final long[] rowBlockLengths = src.int64().readArrayBlockWithOffset(blockLengthsPath, stripeCount, rowBase);
          for (int colStripe = rowStripe; colStripe < stripeCount; colStripe++) {
            total += rowBlockLengths[colStripe];
          }
        }
        final long startedNanos = System.nanoTime();
        logger.accept(
          "Resolution " + resolution + " COO export started: source entries=" + total +
            ", sortBatchSize=" + sortBatchSize +
            ", sourceReadBatchSize=" + sourceReadBatchSize +
            ", chunkSize=" + chunkSize +
            ", sortWorkers=" + sortWorkers +
            ". This stage streams, remaps and sorts the selected HiCT pixels before writing Cooler."
        );
        final var progress = new CooExportProgressTracker(resolution, total, startedNanos, overallTracker, logger);
        int chunkIndex = 0;
        final var rowMapperCursor = mapper.cursor();
        final var colMapperCursor = mapper.cursor();
        final var nativeProcessingService = NativeProcessingService.getInstance();
        final var sparseRun = new ArrayList<SparseBlockRef>();
        long sparseRunStartOffset = -1L;
        long sparseRunLength = 0L;
        for (int rowStripe = 0; rowStripe < stripeCount; rowStripe++) {
          final long rowBase = (long) rowStripe * stripeCount;
          final long[] rowBlockLengths = src.int64().readArrayBlockWithOffset(blockLengthsPath, stripeCount, rowBase);
          final long[] rowBlockOffsets = src.int64().readArrayBlockWithOffset(blockOffsetsPath, stripeCount, rowBase);
          final long rowStripeOffset = stripeOffsets[rowStripe];
          final int rowStripeLength = Math.toIntExact(stripeLengths[rowStripe]);
          for (int colStripe = rowStripe; colStripe < stripeCount; colStripe++) {
            final long blockLen = rowBlockLengths[colStripe];
            if (blockLen <= 0L) {
              continue;
            }
            final long blockOffset = rowBlockOffsets[colStripe];
            final long colStripeOffset = stripeOffsets[colStripe];
            final int colStripeLength = Math.toIntExact(stripeLengths[colStripe]);
            if (blockOffset >= 0L) {
              long localOffset = 0L;
              while (localOffset < blockLen) {
                final long remainingInBlock = blockLen - localOffset;
                final long sourceOffset = blockOffset + localOffset;
                final boolean startsNewRun = sparseRun.isEmpty();
                final boolean contiguous = startsNewRun || sourceOffset == sparseRunStartOffset + sparseRunLength;
                final long availableRunCapacity = sourceReadBatchSize - sparseRunLength;
                if (!startsNewRun && (!contiguous || availableRunCapacity <= 0L)) {
                  chunkIndex = flushSparseRun(
                    src,
                    rowsPath,
                    colsPath,
                    valuesPath,
                    sparseRun,
                    sparseRunStartOffset,
                    sparseRunLength,
                    batch,
                    mapper,
                    rowMapperCursor,
                    colMapperCursor,
                    nativeProcessingService,
                    sortExecutor,
                    workDir,
                    resolution,
                    sortBatchSize,
                    chunkIndex,
                    chunkFutures,
                    chunkPaths,
                    maxPendingSortChunks
                  );
                  progress.add(sparseRunLength);
                  sparseRun.clear();
                  sparseRunStartOffset = -1L;
                  sparseRunLength = 0L;
                }

                final long runAppendLength = Math.min(remainingInBlock, Math.max(1L, sourceReadBatchSize - sparseRunLength));
                if (sparseRun.isEmpty()) {
                  sparseRunStartOffset = sourceOffset;
                }
                sparseRun.add(new SparseBlockRef(sourceOffset, runAppendLength, rowStripeOffset, colStripeOffset));
                sparseRunLength += runAppendLength;
                localOffset += runAppendLength;
              }
            } else {
              if (!sparseRun.isEmpty()) {
                chunkIndex = flushSparseRun(
                  src,
                  rowsPath,
                  colsPath,
                  valuesPath,
                  sparseRun,
                  sparseRunStartOffset,
                  sparseRunLength,
                  batch,
                  mapper,
                  rowMapperCursor,
                  colMapperCursor,
                  nativeProcessingService,
                  sortExecutor,
                  workDir,
                  resolution,
                  sortBatchSize,
                  chunkIndex,
                  chunkFutures,
                  chunkPaths,
                  maxPendingSortChunks
                );
                progress.add(sparseRunLength);
                sparseRun.clear();
                sparseRunStartOffset = -1L;
                sparseRunLength = 0L;
              }
              final long denseIndex = -(blockOffset + 1L);
              final var denseValues = readDenseLongBlock(src, denseBlocksPath, denseIndex);
              for (int row = 0; row < rowStripeLength; row++) {
                final int colStart = (rowStripe == colStripe) ? row : 0;
                for (int col = colStart; col < colStripeLength; col++) {
                  final long value = denseValues[(row * 256) + col];
                  if (value == 0L) {
                    continue;
                  }
                  appendMappedRecord(batch, rowMapperCursor, colMapperCursor, rowStripeOffset + row, colStripeOffset + col, value);
                  if (batch.size() >= sortBatchSize) {
                    chunkFutures.add(submitSortedChunk(sortExecutor, workDir, resolution, chunkIndex++, batch));
                    batch.clear();
                    collectReadySortedChunks(chunkFutures, chunkPaths, maxPendingSortChunks);
                  }
                }
              }
              progress.add(blockLen);
            }
          }
          if (!sparseRun.isEmpty()) {
            chunkIndex = flushSparseRun(
              src,
              rowsPath,
              colsPath,
              valuesPath,
              sparseRun,
              sparseRunStartOffset,
              sparseRunLength,
              batch,
              mapper,
              rowMapperCursor,
              colMapperCursor,
              nativeProcessingService,
              sortExecutor,
              workDir,
              resolution,
              sortBatchSize,
              chunkIndex,
              chunkFutures,
              chunkPaths,
              maxPendingSortChunks
            );
            progress.add(sparseRunLength);
            sparseRun.clear();
            sparseRunStartOffset = -1L;
            sparseRunLength = 0L;
          }
        }
      }
      if (!batch.isEmpty()) {
        chunkFutures.add(submitSortedChunk(sortExecutor, workDir, resolution, chunkPaths.size() + chunkFutures.size(), batch));
        batch.clear();
      }
      collectAllSortedChunks(sortExecutor, chunkFutures, chunkPaths);
      return mergeSortedChunks(chunkPaths, outputPath, binsCount, logger);
    } finally {
      sortExecutor.shutdownNow();
    }
  }

  private static void mergeResolutionFromSortedCoo(
    final @NotNull Path cooPath,
    final @NotNull ch.systemsx.cisd.hdf5.IHDF5Writer dst,
    final @NotNull ResolutionLayout layout,
    final @NotNull SortedCooSummary summary,
    final int chunkSize,
    final @NotNull HDF5IntStorageFeatures compression,
    final @NotNull HDF5FloatStorageFeatures floatCompression,
    final @NotNull ExportProgressTracker progressTracker,
    final @NotNull Consumer<String> logger
  ) throws IOException {
    mergeResolutionFromSortedCoo(
      cooPath,
      dst,
      layout,
      summary,
      "/resolutions/" + layout.resolution(),
      chunkSize,
      compression,
      floatCompression,
      progressTracker,
      logger
    );
  }

  private static void mergeSingleResolutionFromSortedCoo(
    final @NotNull Path cooPath,
    final @NotNull ch.systemsx.cisd.hdf5.IHDF5Writer dst,
    final @NotNull ResolutionLayout layout,
    final @NotNull SortedCooSummary summary,
    final int chunkSize,
    final @NotNull HDF5IntStorageFeatures compression,
    final @NotNull HDF5FloatStorageFeatures floatCompression,
    final @NotNull ExportProgressTracker progressTracker,
    final @NotNull Consumer<String> logger
  ) throws IOException {
    mergeResolutionFromSortedCoo(
      cooPath,
      dst,
      layout,
      summary,
      "/",
      chunkSize,
      compression,
      floatCompression,
      progressTracker,
      logger
    );
  }

  private static void mergeResolutionFromSortedCoo(
    final @NotNull Path cooPath,
    final @NotNull ch.systemsx.cisd.hdf5.IHDF5Writer dst,
    final @NotNull ResolutionLayout layout,
    final @NotNull SortedCooSummary summary,
    final @NotNull String root,
    final int chunkSize,
    final @NotNull HDF5IntStorageFeatures compression,
    final @NotNull HDF5FloatStorageFeatures floatCompression,
    final @NotNull ExportProgressTracker progressTracker,
    final @NotNull Consumer<String> logger
  ) throws IOException {
    writeIntegerResolutionGroups(dst, root, layout, compression, floatCompression, progressTracker, logger);
    final long resolution = layout.resolution();
    final long cis = writePixelsFromSortedCoo(cooPath, dst, root, summary.nonzeroPixelCount(), chunkSize, compression, progressTracker, logger, resolution, layout.chromOffsets());
    writeIntegerResolutionSummary(dst, root, layout, summary.bin1Offset(), summary.nonzeroPixelCount(),
      summary.totalCounts(), cis, compression);
  }

  static void writeIntegerResolutionGroups(ch.systemsx.cisd.hdf5.IHDF5Writer dst, String root, ResolutionLayout layout,
                                            HDF5IntStorageFeatures compression, HDF5FloatStorageFeatures floatCompression,
                                            ExportProgressTracker progressTracker, Consumer<String> logger) {
    if (!"/".equals(root)) {
      dst.object().createGroup(root);
    }
    dst.object().createGroup(coolerChildPath(root, "chroms"));
    dst.object().createGroup(coolerChildPath(root, "bins"));
    dst.object().createGroup(coolerChildPath(root, "pixels"));
    dst.object().createGroup(coolerChildPath(root, "indexes"));

    writeChromsGroup(dst, coolerChildPath(root, "chroms"), layout.chroms(), compression);
    writeBinsGroup(dst, coolerChildPath(root, "bins"), layout, compression, floatCompression, progressTracker, logger,
      "Merge resolution " + layout.resolution() + " bins");
  }

  static void writeIntegerResolutionSummary(ch.systemsx.cisd.hdf5.IHDF5Writer dst, String root, ResolutionLayout layout,
                                             long[] bin1Offset, long size, long sum, long cis,
                                             HDF5IntStorageFeatures compression) {
    dst.int64().writeArray(coolerChildPath(root, "indexes/bin1_offset"), bin1Offset, compression);
    dst.int64().writeArray(coolerChildPath(root, "indexes/chrom_offset"), layout.chromOffsets(), compression);
    writeResolutionMetadata(dst, root, layout.resolution(), layout.binsCount(), layout.chroms().size(), size, sum);
    dst.int64().setAttr(root, "cis", cis);
  }

  static @NotNull String coolerChildPath(final @NotNull String root, final @NotNull String relativePath) {
    return "/".equals(root) ? "/" + relativePath : root + "/" + relativePath;
  }

  private static @NotNull SortedCooSummary emptySortedCooSummary(final long binsCount) {
    return new SortedCooSummary(0L, 0L, new long[Math.toIntExact(binsCount + 1L)]);
  }

  private static @NotNull SortedCooSummary summarizeSortedCoo(
    final @NotNull Path cooPath,
    final long binsCount
  ) throws IOException {
    final var bin1Offset = new long[Math.toIntExact(binsCount + 1L)];
    long nonzeroPixelCount = 0L;
    long totalCounts = 0L;
    long lastRow = -1L;
    long lastCol = -1L;
    boolean seenAnyPixel = false;
    try (final var reader = new DataInputStream(new BufferedInputStream(Files.newInputStream(cooPath)))) {
      while (true) {
        final long row;
        final long col;
        final long count;
        try {
          row = reader.readLong();
          col = reader.readLong();
          count = reader.readLong();
        } catch (java.io.EOFException eof) {
          break;
        }
        if (row < 0L || row >= binsCount || col < row || col >= binsCount) {
          throw new IllegalStateException("Sorted COO record is out of Cooler bounds: " + row + "\t" + col + "\t" + count);
        }
        if (!seenAnyPixel) {
          for (long emptyBin = 1L; emptyBin <= row; emptyBin++) {
            bin1Offset[(int) emptyBin] = 0L;
          }
          lastRow = row;
          lastCol = col;
          seenAnyPixel = true;
        } else {
          if (row < lastRow || (row == lastRow && col < lastCol)) {
            throw new IllegalStateException("Sorted COO stream is not row-major sorted at record: " + row + "\t" + col + "\t" + count);
          }
          if (row != lastRow) {
            for (long nextBin = lastRow + 1L; nextBin <= row; nextBin++) {
              bin1Offset[(int) nextBin] = nonzeroPixelCount;
            }
            lastRow = row;
          }
          lastCol = col;
        }
        nonzeroPixelCount++;
        totalCounts = Math.addExact(totalCounts, count);
      }
    }
    if (!seenAnyPixel) {
      return new SortedCooSummary(0L, 0L, bin1Offset);
    }
    for (long nextBin = Math.max(0L, lastRow + 1L); nextBin <= binsCount; nextBin++) {
      bin1Offset[(int) nextBin] = nonzeroPixelCount;
    }
    return new SortedCooSummary(nonzeroPixelCount, totalCounts, bin1Offset);
  }

  private static long writePixelsFromSortedCoo(
    final @NotNull Path cooPath,
    final @NotNull ch.systemsx.cisd.hdf5.IHDF5Writer dst,
    final @NotNull String root,
    final long nonzeroPixelCount,
    final int chunkSize,
    final @NotNull HDF5IntStorageFeatures compression,
    final @NotNull ExportProgressTracker progressTracker,
    final @NotNull Consumer<String> logger,
    final long resolution,
    final long[] chromOffsets
  ) throws IOException {
    logger.accept(ConversionProgress.startPhase("Resolution " + resolution + " pixels write", nonzeroPixelCount));
    final int datasetChunk = safeChunkLen(nonzeroPixelCount, chunkSize);
    final var bin1IdPath = coolerChildPath(root, "pixels/bin1_id");
    final var bin2IdPath = coolerChildPath(root, "pixels/bin2_id");
    final var countPath = coolerChildPath(root, "pixels/count");
    dst.int64().createArray(bin1IdPath, nonzeroPixelCount, datasetChunk, compression);
    dst.int64().createArray(bin2IdPath, nonzeroPixelCount, datasetChunk, compression);
    dst.int64().createArray(countPath, nonzeroPixelCount, datasetChunk, compression);

    final long startedNanos = System.nanoTime();
    long offset = 0L;
    long cis = 0L;
    long lastLoggedNanos = startedNanos;
    int lastLoggedPercent = -1;
    final var rows = new long[datasetChunk];
    final var cols = new long[datasetChunk];
    final var counts = new long[datasetChunk];
    int buffered = 0;
    try (final var reader = new DataInputStream(new BufferedInputStream(Files.newInputStream(cooPath), 1024 * 1024));
         final var bin1DataSet = dst.object().openDataSet(bin1IdPath);
         final var bin2DataSet = dst.object().openDataSet(bin2IdPath);
         final var countDataSet = dst.object().openDataSet(countPath)) {
      while (true) {
        final long row;
        final long col;
        final long count;
        try {
          row = reader.readLong();
          col = reader.readLong();
          count = reader.readLong();
        } catch (java.io.EOFException eof) {
          break;
        }
        rows[buffered] = row;
        cols[buffered] = col;
        counts[buffered] = count;
        if (chromosomeAt(chromOffsets,row)==chromosomeAt(chromOffsets,col)) cis=Math.addExact(cis,count);
        buffered++;
        if (buffered >= datasetChunk) {
          dst.int64().writeArrayBlockWithOffset(bin1IdPath, rows, buffered, offset);
          dst.int64().writeArrayBlockWithOffset(bin2IdPath, cols, buffered, offset);
          dst.int64().writeArrayBlockWithOffset(countPath, counts, buffered, offset);
          offset += buffered;
          progressTracker.add((long) buffered * 3L, "Merge resolution " + resolution + " pixels");
          if (nonzeroPixelCount > 0L) {
            final int percent = (int) ((offset * 100L) / nonzeroPixelCount);
            final long nowNanos = System.nanoTime();
            if (percent >= 100 || percent > lastLoggedPercent || nowNanos - lastLoggedNanos >= PROGRESS_LOG_INTERVAL_NANOS) {
              lastLoggedPercent = percent;
              lastLoggedNanos = nowNanos;
              final long elapsedMillis = (nowNanos - startedNanos) / 1_000_000L;
              final long etaMillis = estimateEtaMillis(offset, nonzeroPixelCount, elapsedMillis);
              logger.accept(
                String.format(
                  "Resolution %d pixels write: %d%% (%d/%d), elapsed=%s, eta=%s, rate=%s",
                  resolution,
                  percent,
                  offset,
                  nonzeroPixelCount,
                  formatDuration(elapsedMillis),
                  formatEta(offset, nonzeroPixelCount, elapsedMillis, etaMillis),
                  formatItemsPerSecond(offset, elapsedMillis)
                ) + ConversionProgress.timestamp()
              );
            }
          }
          buffered = 0;
        }
      }
    if (buffered > 0) {
      final var rowsTail = java.util.Arrays.copyOf(rows, buffered);
      final var colsTail = java.util.Arrays.copyOf(cols, buffered);
      final var countsTail = java.util.Arrays.copyOf(counts, buffered);
      dst.int64().writeArrayBlockWithOffset(bin1IdPath, rowsTail, buffered, offset);
      dst.int64().writeArrayBlockWithOffset(bin2IdPath, colsTail, buffered, offset);
      dst.int64().writeArrayBlockWithOffset(countPath, countsTail, buffered, offset);
      offset += buffered;
      progressTracker.add((long) buffered * 3L, "Merge resolution " + resolution + " pixels");
    }
    }
    logger.accept("Resolution " + resolution + " pixels write: 100% (" + offset + "/" + nonzeroPixelCount + "), elapsed=" +
      formatDuration((System.nanoTime() - startedNanos) / 1_000_000L) + ", eta=00:00" + ConversionProgress.timestamp());
    return cis;
  }

  static int chromosomeAt(long[] offsets, long bin) {
    int lo=0,hi=offsets.length-1;
    while(lo<hi){int mid=(lo+hi)>>>1;if(offsets[mid]<=bin)lo=mid+1;else hi=mid;}
    return lo-1;
  }

  private static boolean isSingleCoolerOutput(final @NotNull Path outputPath) {
    final var fileName = outputPath.getFileName();
    final var lowered = (fileName == null ? outputPath.toString() : fileName.toString()).toLowerCase(Locale.ROOT);
    return lowered.endsWith(".cool") && !lowered.endsWith(".mcool");
  }

  private static boolean appendMappedRecord(
    final @NotNull CooRecordBatch batch,
    final @NotNull SourceToAssemblyMapper.Cursor rowMapper,
    final @NotNull SourceToAssemblyMapper.Cursor colMapper,
    final long sourceRow,
    final long sourceCol,
    final long count
  ) {
    long mappedRow = rowMapper.mapOrMissing(sourceRow);
    long mappedCol = colMapper.mapOrMissing(sourceCol);
    if (mappedRow < 0L || mappedCol < 0L) {
      return false;
    }
    if (mappedRow > mappedCol) {
      final long tmp = mappedRow;
      mappedRow = mappedCol;
      mappedCol = tmp;
    }
    batch.add(mappedRow, mappedCol, count);
    return true;
  }

  private static int appendMappedRecords(
    final @NotNull CooRecordBatch batch,
    final @NotNull SourceToAssemblyMapper mapper,
    final @NotNull SourceToAssemblyMapper.Cursor rowMapper,
    final @NotNull SourceToAssemblyMapper.Cursor colMapper,
    final long rowStripeOffset,
    final long colStripeOffset,
    final long @NotNull [] sourceRows,
    final long @NotNull [] sourceColumns,
    final long @NotNull [] sourceValues,
    final int sourceOffset,
    final int length,
    final @NotNull NativeProcessingService nativeProcessingService
  ) {
    final int toAppend = Math.min(length, batch.remainingCapacity());
    if (toAppend <= 0) {
      return 0;
    }

    if (!mapper.hasSourceGaps) {
      final int nativeMapped = nativeProcessingService.tryMapCoolerRecordsToBatch(
        sourceRows,
        sourceColumns,
        sourceValues,
        sourceOffset,
        toAppend,
        rowStripeOffset,
        colStripeOffset,
        batch.rows,
        batch.cols,
        batch.counts,
        batch.size(),
        mapper.sourceStarts,
        mapper.sourceEnds,
        mapper.targetStarts,
        mapper.targetEnds,
        mapper.reversedBytes
      );
      if (nativeMapped == toAppend) {
        batch.advanceSize(nativeMapped);
        return nativeMapped;
      }
    }

    for (int i = 0; i < toAppend; i++) {
      final int sourceIndex = sourceOffset + i;
      appendMappedRecord(
        batch,
        rowMapper,
        colMapper,
        rowStripeOffset + sourceRows[sourceIndex],
        colStripeOffset + sourceColumns[sourceIndex],
        sourceValues[sourceIndex]
      );
    }
    return toAppend;
  }

  private static int flushSparseRun(
    final @NotNull ch.systemsx.cisd.hdf5.IHDF5Reader src,
    final @NotNull String rowsPath,
    final @NotNull String colsPath,
    final @NotNull String valuesPath,
    final @NotNull List<SparseBlockRef> sparseRun,
    final long sparseRunStartOffset,
    final long sparseRunLength,
    final @NotNull CooRecordBatch batch,
    final @NotNull SourceToAssemblyMapper mapper,
    final @NotNull SourceToAssemblyMapper.Cursor rowMapperCursor,
    final @NotNull SourceToAssemblyMapper.Cursor colMapperCursor,
    final @NotNull NativeProcessingService nativeProcessingService,
    final @NotNull ExecutorService sortExecutor,
    final @NotNull Path workDir,
    final long resolution,
    final int sortBatchSize,
    final int chunkIndex,
    final @NotNull List<Future<Path>> chunkFutures,
    final @NotNull List<Path> chunkPaths,
    final int maxPendingSortChunks
  ) throws IOException {
    if (sparseRun.isEmpty() || sparseRunLength <= 0L) {
      return chunkIndex;
    }
    if (sparseRunStartOffset < 0L) {
      throw new IllegalStateException("Sparse COO run has no source offset");
    }

    final int runLength = Math.toIntExact(sparseRunLength);
    final var sourceRows = src.int64().readArrayBlockWithOffset(rowsPath, runLength, sparseRunStartOffset);
    final var sourceColumns = src.int64().readArrayBlockWithOffset(colsPath, runLength, sparseRunStartOffset);
    final var sourceValues = src.int64().readArrayBlockWithOffset(valuesPath, runLength, sparseRunStartOffset);

    int nextChunkIndex = chunkIndex;
    for (final var block : sparseRun) {
      int consumed = 0;
      final int blockLength = Math.toIntExact(block.length());
      final int blockSourceOffset = Math.toIntExact(block.blockOffset() - sparseRunStartOffset);
      while (consumed < blockLength) {
        if (batch.size() >= sortBatchSize) {
          chunkFutures.add(submitSortedChunk(sortExecutor, workDir, resolution, nextChunkIndex++, batch));
          batch.clear();
          collectReadySortedChunks(chunkFutures, chunkPaths, maxPendingSortChunks);
        }

        final int appended = appendMappedRecords(
          batch,
          mapper,
          rowMapperCursor,
          colMapperCursor,
          block.rowStripeOffset(),
          block.colStripeOffset(),
          sourceRows,
          sourceColumns,
          sourceValues,
          blockSourceOffset + consumed,
          blockLength - consumed,
          nativeProcessingService
        );
        if (appended <= 0) {
          throw new IllegalStateException("Failed to append mapped COO records from sparse block");
        }
        consumed += appended;
      }
    }
    return nextChunkIndex;
  }

  private static @NotNull Future<Path> submitSortedChunk(final @NotNull ExecutorService sortExecutor,
                                                         final @NotNull Path workDir,
                                                         final long resolution,
                                                         final int chunkIndex,
                                                         final @NotNull CooRecordBatch batch) {
    final var rows = batch.copyRows();
    final var cols = batch.copyCols();
    final var counts = batch.copyCounts();
    return sortExecutor.submit(() -> flushSortedChunk(workDir, resolution, chunkIndex, rows, cols, counts));
  }

  private static void collectReadySortedChunks(final @NotNull List<Future<Path>> futures,
                                               final @NotNull List<Path> chunkPaths,
                                               final int maxPendingSortChunks) throws IOException {
    while (futures.size() >= maxPendingSortChunks) {
      chunkPaths.add(awaitSortedChunk(futures.remove(0)));
    }
  }

  private static void collectAllSortedChunks(final @NotNull ExecutorService sortExecutor,
                                             final @NotNull List<Future<Path>> futures,
                                             final @NotNull List<Path> chunkPaths) throws IOException {
    sortExecutor.shutdown();
    try {
      for (final var future : futures) {
        chunkPaths.add(awaitSortedChunk(future));
      }
    } finally {
      if (!sortExecutor.isTerminated()) {
        sortExecutor.shutdownNow();
      }
    }
  }

  private static @NotNull Path awaitSortedChunk(final @NotNull Future<Path> future) throws IOException {
    try {
      return future.get();
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IOException("Interrupted while waiting for a sorted COO chunk", e);
    } catch (final ExecutionException e) {
      final var cause = e.getCause();
      if (cause instanceof IOException ioException) {
        throw ioException;
      }
      throw new IOException("Failed to sort a transformed COO chunk", cause);
    }
  }

  private static @NotNull Path flushSortedChunk(
    final @NotNull Path workDir,
    final long resolution,
    final int chunkIndex,
    final @NotNull CooRecordBatch batch
  ) throws IOException {
    final var rows = batch.copyRows();
    final var cols = batch.copyCols();
    final var counts = batch.copyCounts();
    return flushSortedChunk(workDir, resolution, chunkIndex, rows, cols, counts);
  }

  private static @NotNull Path flushSortedChunk(
    final @NotNull Path workDir,
    final long resolution,
    final int chunkIndex,
    final long @NotNull [] rows,
    final long @NotNull [] cols,
    final long @NotNull [] counts
  ) throws IOException {
    final int compactedLength = sortAndCompactCoolerRecordsRowMajor(rows, cols, counts);
    final var chunkPath = workDir.resolve(String.format("pixels-r%d-%05d.bin", resolution, chunkIndex));
    try (final var out = new DataOutputStream(new BufferedOutputStream(Files.newOutputStream(chunkPath)))) {
      for (int i = 0; i < compactedLength; i++) {
        out.writeLong(rows[i]);
        out.writeLong(cols[i]);
        out.writeLong(counts[i]);
      }
    }
    return chunkPath;
  }

  public static int sortAndCompactCoolerRecordsRowMajor(final long @NotNull [] rows,
                                                        final long @NotNull [] cols,
                                                        final long @NotNull [] counts) {
    if (rows.length != cols.length || rows.length != counts.length) {
      throw new IllegalArgumentException("COO arrays must have identical lengths");
    }
    if (rows.length <= 1) {
      return rows.length;
    }
    // The native accumulator uses int64 addition. Only use it when any
    // duplicate run is guaranteed to fit; the Java path checks larger sums.
    final long safeMagnitude = Long.MAX_VALUE / counts.length;
    boolean nativeSafe = true;
    for (long count : counts) if (count > safeMagnitude || count < -safeMagnitude) { nativeSafe = false; break; }
    final int nativeCompactedLength = nativeSafe ? NativeProcessingService.getInstance()
      .trySortAndCompactCoolerRecordsRowMajor(rows, cols, counts) : -1;
    if (nativeCompactedLength >= 0) {
      return nativeCompactedLength;
    }
    sortCoolerRecordsJava(rows, cols, counts);
    return compactSortedCoolerRecords(rows, cols, counts);
  }

  public static void sortCoolerRecordsJava(final long @NotNull [] rows,
                                           final long @NotNull [] cols,
                                           final long @NotNull [] counts) {
    if (rows.length != cols.length || rows.length != counts.length) {
      throw new IllegalArgumentException("COO arrays must have identical lengths");
    }
    if (rows.length <= 1) {
      return;
    }
    quickSortCoolerRecords(rows, cols, counts, 0, rows.length - 1);
  }

  private static int compactSortedCoolerRecords(final long @NotNull [] rows,
                                                final long @NotNull [] cols,
                                                final long @NotNull [] counts) {
    if (rows.length <= 1) {
      return rows.length;
    }
    int write = 0;
    long pendingRow = rows[0];
    long pendingCol = cols[0];
    long pendingCount = counts[0];
    for (int read = 1; read < rows.length; read++) {
      final long row = rows[read];
      final long col = cols[read];
      final long count = counts[read];
      if (row == pendingRow && col == pendingCol) {
        pendingCount = Math.addExact(pendingCount,count);
      } else {
        rows[write] = pendingRow;
        cols[write] = pendingCol;
        counts[write] = pendingCount;
        write++;
        pendingRow = row;
        pendingCol = col;
        pendingCount = count;
      }
    }
    rows[write] = pendingRow;
    cols[write] = pendingCol;
    counts[write] = pendingCount;
    return write + 1;
  }

  private static void quickSortCoolerRecords(final long @NotNull [] rows,
                                             final long @NotNull [] cols,
                                             final long @NotNull [] counts,
                                             final int left,
                                             final int right) {
    if (right - left <= 32) {
      insertionSortCoolerRecords(rows, cols, counts, left, right);
      return;
    }
    int i = left;
    int j = right;
    final int pivotIndex = left + ((right - left) >>> 1);
    final long pivotRow = rows[pivotIndex];
    final long pivotCol = cols[pivotIndex];
    final long pivotCount = counts[pivotIndex];
    while (i <= j) {
      while (compareRecordToPivot(rows, cols, counts, i, pivotRow, pivotCol, pivotCount) < 0) {
        i++;
      }
      while (compareRecordToPivot(rows, cols, counts, j, pivotRow, pivotCol, pivotCount) > 0) {
        j--;
      }
      if (i <= j) {
        swapCoolerRecords(rows, cols, counts, i, j);
        i++;
        j--;
      }
    }
    if (left < j) {
      quickSortCoolerRecords(rows, cols, counts, left, j);
    }
    if (i < right) {
      quickSortCoolerRecords(rows, cols, counts, i, right);
    }
  }

  private static void insertionSortCoolerRecords(final long @NotNull [] rows,
                                                 final long @NotNull [] cols,
                                                 final long @NotNull [] counts,
                                                 final int left,
                                                 final int right) {
    for (int i = left + 1; i <= right; i++) {
      final long row = rows[i];
      final long col = cols[i];
      final long count = counts[i];
      int j = i - 1;
      while (j >= left && compareRecord(rows[j], cols[j], counts[j], row, col, count) > 0) {
        rows[j + 1] = rows[j];
        cols[j + 1] = cols[j];
        counts[j + 1] = counts[j];
        j--;
      }
      rows[j + 1] = row;
      cols[j + 1] = col;
      counts[j + 1] = count;
    }
  }

  private static int compareRecordToPivot(final long @NotNull [] rows,
                                          final long @NotNull [] cols,
                                          final long @NotNull [] counts,
                                          final int index,
                                          final long pivotRow,
                                          final long pivotCol,
                                          final long pivotCount) {
    return compareRecord(rows[index], cols[index], counts[index], pivotRow, pivotCol, pivotCount);
  }

  private static int compareRecord(final long row,
                                   final long col,
                                   final long count,
                                   final long otherRow,
                                   final long otherCol,
                                   final long otherCount) {
    int cmp = Long.compare(row, otherRow);
    if (cmp != 0) {
      return cmp;
    }
    cmp = Long.compare(col, otherCol);
    if (cmp != 0) {
      return cmp;
    }
    return Long.compare(count, otherCount);
  }

  private static void swapCoolerRecords(final long @NotNull [] rows,
                                        final long @NotNull [] cols,
                                        final long @NotNull [] counts,
                                        final int first,
                                        final int second) {
    if (first == second) {
      return;
    }
    long tmp = rows[first];
    rows[first] = rows[second];
    rows[second] = tmp;
    tmp = cols[first];
    cols[first] = cols[second];
    cols[second] = tmp;
    tmp = counts[first];
    counts[first] = counts[second];
    counts[second] = tmp;
  }

  private static @NotNull SortedCooSummary mergeSortedChunks(
    final @NotNull List<Path> chunkPaths,
    final @NotNull Path outputPath,
    final long binsCount,
    final @NotNull Consumer<String> logger
  ) throws IOException {
    if (chunkPaths.isEmpty()) {
      Files.write(outputPath, new byte[0]);
      return emptySortedCooSummary(binsCount);
    }

    final int mergeFanIn = resolveCooMergeFanIn(logger);
    logger.accept("Merging " + chunkPaths.size() + " sorted COO chunks with fan-in " + mergeFanIn);
    final var liveChunks = new ArrayList<Path>(chunkPaths);
    var current = new ArrayList<Path>(chunkPaths);
    var pass = 0;
    try {
      while (current.size() > mergeFanIn) {
        pass++;
        final int mergedChunkCount = (current.size() + mergeFanIn - 1) / mergeFanIn;
        logger.accept("COO merge pass " + pass + ": " + current.size() + " chunks -> " + mergedChunkCount + " chunks");
        final var next = new ArrayList<Path>(mergedChunkCount);
        for (int start = 0; start < current.size(); start += mergeFanIn) {
          final int end = Math.min(current.size(), start + mergeFanIn);
          final var group = new ArrayList<>(current.subList(start, end));
          final var mergedPath = outputPath.getParent().resolve(String.format("pixels-merge-p%02d-%05d.bin", pass, next.size()));
          final var stats = mergeChunkGroupToBinary(group, mergedPath, null, logger);
          liveChunks.add(mergedPath);
          deleteChunkFiles(group);
          liveChunks.removeAll(group);
          next.add(mergedPath);
          logger.accept(
            "COO merge pass " + pass + ": wrote " + mergedPath.getFileName() + " from " + group.size()
              + " chunks, raw=" + stats.rawRecords() + ", unique=" + stats.uniqueRecords()
          );
        }
        current = next;
      }
      final var summaryBuilder = new SortedCooSummaryBuilder(binsCount);
      final var stats = mergeChunkGroupToBinary(current, outputPath, summaryBuilder, logger);
      deleteChunkFiles(current);
      liveChunks.removeAll(current);
      logger.accept("Merged sorted COO records complete: raw=" + stats.rawRecords() + ", unique=" + stats.uniqueRecords());
      return summaryBuilder.finish();
    } finally {
      deleteChunkFiles(liveChunks);
    }
  }

  private static @NotNull MergeStats mergeChunkGroupToBinary(final @NotNull List<Path> chunkPaths,
                                                             final @NotNull Path outputPath,
                                                             final @Nullable SortedCooSummaryBuilder summaryBuilder,
                                                             final @NotNull Consumer<String> logger) throws IOException {
    Files.deleteIfExists(outputPath);
    try (final var out = new DataOutputStream(new BufferedOutputStream(Files.newOutputStream(outputPath)))) {
      return mergeChunkGroup(
        chunkPaths,
        logger,
        (row, col, count) -> {
          if (summaryBuilder != null) {
            summaryBuilder.accept(row, col, count);
          }
          out.writeLong(row);
          out.writeLong(col);
          out.writeLong(count);
        }
      );
    } catch (IOException | RuntimeException e) {
      try {
        Files.deleteIfExists(outputPath);
      } catch (IOException deleteFailure) {
        e.addSuppressed(deleteFailure);
      }
      throw e;
    }
  }

  private static @NotNull MergeStats mergeChunkGroup(final @NotNull List<Path> chunkPaths,
                                                     final @NotNull Consumer<String> logger,
                                                     final @NotNull MergedRecordSink sink) throws IOException {
    final var cursors = new ArrayList<ChunkCursor>(chunkPaths.size());
    final var queue = new PriorityQueue<ChunkCursor>(Comparator
      .comparingLong((ChunkCursor cursor) -> cursor.row)
      .thenComparingLong(cursor -> cursor.col)
      .thenComparingLong(cursor -> cursor.count));
    try {
      for (final var chunkPath : chunkPaths) {
        final var cursor = new ChunkCursor(chunkPath);
        if (cursor.advance()) {
          cursors.add(cursor);
          queue.add(cursor);
        } else {
          cursor.close();
        }
      }
      long rawRecords = 0L;
      long written = 0L;
      boolean hasPending = false;
      long pendingRow = 0L;
      long pendingCol = 0L;
      long pendingCount = 0L;
      while (!queue.isEmpty()) {
        final var cursor = queue.poll();
        final var record = cursor;
        if (!hasPending) {
          pendingRow = record.row;
          pendingCol = record.col;
          pendingCount = record.count;
          hasPending = true;
        } else if (pendingRow == record.row && pendingCol == record.col) {
          pendingCount = Math.addExact(pendingCount,record.count);
        } else {
          sink.write(pendingRow, pendingCol, pendingCount);
          written++;
          pendingRow = record.row;
          pendingCol = record.col;
          pendingCount = record.count;
        }
        rawRecords++;
        if (cursor.advance()) {
          queue.add(cursor);
        }
        if (rawRecords % 1_000_000L == 0L) {
          logger.accept("Merged sorted COO records: raw=" + rawRecords + ", unique=" + written);
        }
      }
      if (hasPending) {
        sink.write(pendingRow, pendingCol, pendingCount);
        written++;
      }
      return new MergeStats(rawRecords, written);
    } finally {
      IOException closeFailure = null;
      for (final var cursor : cursors) {
        try {
          cursor.close();
        } catch (IOException e) {
          if (closeFailure == null) {
            closeFailure = e;
          } else {
            closeFailure.addSuppressed(e);
          }
        }
      }
      if (closeFailure != null) {
        throw closeFailure;
      }
    }
  }

  private static void deleteChunkFiles(final @NotNull List<Path> chunkPaths) throws IOException {
    IOException deleteFailure = null;
    for (final var chunkPath : chunkPaths) {
      try {
        Files.deleteIfExists(chunkPath);
      } catch (IOException e) {
        if (deleteFailure == null) {
          deleteFailure = e;
        } else {
          deleteFailure.addSuppressed(e);
        }
      }
    }
    if (deleteFailure != null) {
      throw deleteFailure;
    }
  }

  private static @NotNull SourceToAssemblyMapper buildMapper(
    final @NotNull ChunkedFile chunkedFile,
    final @NotNull Path inputPath,
    final int resolutionOrder
  ) throws IOException {
    final var currentContigs = chunkedFile.getAssemblyInfo().contigs();
    try (final var reader = HDF5Factory.openForReading(inputPath.toFile())) {
      final var resolution = chunkedFile.getResolutions()[resolutionOrder];
      final var stripes = Initializers.readStripeDescriptors(resolution, reader);
      final long[] stripeOffsets = new long[stripes.size()];
      long stripeCursor = 0L;
      for (int i = 0; i < stripes.size(); i++) {
        stripeOffsets[i] = stripeCursor;
        stripeCursor += stripes.get(i).stripeLengthBins();
      }

      final var segments = new ArrayList<SourceSegment>();
      long targetCursor = 0L;
      for (final ContigTree.ContigTuple tuple : currentContigs) {
        final var descriptor = tuple.descriptor();
        final var contigAtus = orientedAtus(descriptor.getAtus().get(resolutionOrder), tuple.direction());
        for (final ATUDescriptor atu : contigAtus) {
          final var stripe = atu.getStripeDescriptor();
          final long sourceStart = stripeOffsets[stripe.stripeId()] + atu.getStartIndexInStripeIncl();
          final long sourceEnd = stripeOffsets[stripe.stripeId()] + atu.getEndIndexInStripeExcl();
          final long targetStart = targetCursor;
          final long targetEnd = targetStart + atu.getLength();
          segments.add(new SourceSegment(sourceStart, sourceEnd, targetStart, targetEnd, atu.getDirection()));
          targetCursor = targetEnd;
        }
      }

      segments.sort(Comparator.comparingLong(SourceSegment::sourceStart));
      return new SourceToAssemblyMapper(segments);
    }
  }

  private static @NotNull List<ATUDescriptor> orientedAtus(final @NotNull List<ATUDescriptor> sourceAtus,
                                                           final @NotNull ContigDirection direction) {
    if (direction == ContigDirection.FORWARD) {
      return List.copyOf(sourceAtus);
    }
    final var atus = new ArrayList<ATUDescriptor>(sourceAtus.size());
    for (int i = sourceAtus.size() - 1; i >= 0; i--) {
      atus.add(sourceAtus.get(i).reversed());
    }
    return List.copyOf(atus);
  }

  private static boolean isFloatingPointDataset(
    final @NotNull ch.systemsx.cisd.hdf5.IHDF5Reader reader,
    final @NotNull String path
  ) {
    return reader.object().getDataSetInformation(path).getTypeInformation().getDataClass() == HDF5DataClass.FLOAT;
  }

  private static long @NotNull [] readDenseLongBlock(
    final @NotNull ch.systemsx.cisd.hdf5.IHDF5Reader reader,
    final @NotNull String path,
    final long denseIndex
  ) {
    final var block = reader.int64().readMDArrayBlockWithOffset(
      path,
      new int[]{1, 1, 256, 256},
      new long[]{denseIndex, 0L, 0L, 0L}
    );
    return block.getAsFlatArray();
  }

  private static long datasetLength(
    final @NotNull ch.systemsx.cisd.hdf5.IHDF5Reader src,
    final @NotNull String path
  ) {
    final var dims = src.object().getDataSetInformation(path).getDimensions();
    return dims.length == 0 ? 0L : dims[0];
  }

  static int safeChunkLen(final long length, final int preferred) {
    final long base = Math.max(1L, Math.min(Math.max(1L, (long) preferred), Math.max(1L, length)));
    return (int) Math.min(base, Integer.MAX_VALUE);
  }

  private record StagedResolutionFile(long resolution, @NotNull Path path) {
  }

  private record DatasetCopySpec(
    @NotNull String progressName,
    @NotNull ResolutionPathFactory sourcePathFactory,
    @NotNull String destinationRelativePath
  ) {
    private @NotNull String sourcePath(final long resolution) {
      return sourcePathFactory.path(resolution);
    }
  }

  @FunctionalInterface
  private interface ResolutionPathFactory {
    @NotNull String path(long resolution);
  }

  private static @NotNull String blockCountPath(final long resolution) {
    return getBlockLengthDatasetPath(resolution);
  }

  private static @NotNull String blockRowsPath(final long resolution) {
    return getBlockRowsDatasetPath(resolution);
  }

  private static @NotNull String blockColsPath(final long resolution) {
    return getBlockColsDatasetPath(resolution);
  }

  private static @NotNull String blockValuesPath(final long resolution) {
    return getBlockValuesDatasetPath(resolution);
  }

  private static final class CooExportProgressTracker {
    private final long resolution;
    private final long totalItems;
    private final long startedNanos;
    private final ExportProgressTracker overallTracker;
    private final Consumer<String> logConsumer;
    private long copiedItems;
    private long lastLoggedNanos;
    private int lastLoggedPercent = -1;

    private CooExportProgressTracker(final long resolution,
                                     final long totalItems,
                                     final long startedNanos,
                                     final @NotNull ExportProgressTracker overallTracker,
                                     final @NotNull Consumer<String> logConsumer) {
      this.resolution = resolution;
      this.totalItems = totalItems;
      this.startedNanos = startedNanos;
      this.overallTracker = overallTracker;
      this.logConsumer = logConsumer;
      this.lastLoggedNanos = startedNanos;
      logConsumer.accept(ConversionProgress.startPhase("Resolution " + resolution + " COO export", totalItems));
    }

    private void add(final long copied) {
      if (copied <= 0L || totalItems <= 0L) {
        return;
      }
      final long remaining = Math.max(0L, totalItems - copiedItems);
      final long actualCopied = Math.min(copied, remaining);
      if (actualCopied <= 0L) {
        return;
      }
      copiedItems += actualCopied;
      overallTracker.add(actualCopied, "Resolution " + resolution + " COO export");
      final int percent = (int) ((copiedItems * 100L) / totalItems);
      final long nowNanos = System.nanoTime();
      if (percent >= 100 || percent > lastLoggedPercent || nowNanos - lastLoggedNanos >= PROGRESS_LOG_INTERVAL_NANOS) {
        lastLoggedPercent = percent;
        lastLoggedNanos = nowNanos;
        final long elapsedMillis = (nowNanos - startedNanos) / 1_000_000L;
        final long etaMillis = estimateEtaMillis(copiedItems, totalItems, elapsedMillis);
        logConsumer.accept(
          String.format(
            "Resolution %d COO export: %d%% (%d/%d), elapsed=%s, eta=%s, rate=%s",
            resolution,
            percent,
            copiedItems,
            totalItems,
            formatDuration(elapsedMillis),
            formatEta(copiedItems, totalItems, elapsedMillis, etaMillis),
            formatItemsPerSecond(copiedItems, elapsedMillis)
          ) + ConversionProgress.timestamp()
        );
      }
    }
  }

  static final class ExportProgressTracker {
    private final long totalItems;
    private final long startedNanos;
    private final Consumer<String> logConsumer;
    private final AtomicLong copiedItems = new AtomicLong(0L);
    private final AtomicInteger lastLoggedPercent = new AtomicInteger(-1);
    private final AtomicLong lastLoggedNanos;

    private ExportProgressTracker(
      final long totalItems,
      final long startedNanos,
      final @NotNull Consumer<String> logConsumer
    ) {
      this.totalItems = totalItems;
      this.startedNanos = startedNanos;
      this.logConsumer = logConsumer;
      this.lastLoggedNanos = new AtomicLong(startedNanos);
    }

    void add(final long copied, final @NotNull String detail) {
      if (copied <= 0 || totalItems <= 0) {
        return;
      }
      final long done = Math.min(totalItems, copiedItems.addAndGet(copied));
      final int percent = (int) ((done * 100L) / totalItems);
      final long nowNanos = System.nanoTime();
      int previous;
      do {
        previous = lastLoggedPercent.get();
        if (percent < 100 && percent - previous < 1 && nowNanos - lastLoggedNanos.get() < PROGRESS_LOG_INTERVAL_NANOS) {
          return;
        }
      } while (!lastLoggedPercent.compareAndSet(previous, percent));
      lastLoggedNanos.set(nowNanos);
      logOverall(done, detail);
    }

    private void finish() {
      if (totalItems <= 0) {
        logConsumer.accept("Overall progress: 100% (0/0), elapsed=00:00, eta=00:00" + ConversionProgress.timestamp());
        return;
      }
      copiedItems.set(totalItems);
      lastLoggedPercent.set(100);
      logOverall(totalItems, "Finished .mcool export");
    }

    private void logOverall(final long done, final @NotNull String detail) {
      final long elapsedMillis = (System.nanoTime() - startedNanos) / 1_000_000L;
      final long etaMillis = estimateEtaMillis(done, totalItems, elapsedMillis);
      logConsumer.accept(
        String.format(
          "Overall progress: %d%% (%d/%d), elapsed=%s, eta=%s, rate=%s - %s",
          (int) ((done * 100L) / totalItems),
          done,
          totalItems,
          formatDuration(elapsedMillis),
          formatEta(done, totalItems, elapsedMillis, etaMillis),
          formatItemsPerSecond(done, elapsedMillis),
          detail
        ) + ConversionProgress.timestamp()
      );
    }
  }

  static @NotNull HDF5IntStorageFeatures resolveIntStorageFeatures(final @NotNull ConversionOptions options, final @NotNull Consumer<String> logConsumer) {
    if (options.compressionLevel() <= 0) {
      return HDF5IntStorageFeatures.INT_CHUNKED;
    }
    return switch (options.compressionAlgorithm()) {
      case DEFLATE -> HDF5IntStorageFeatures.createDeflation(options.compressionLevel());
      case ZSTD, LZF -> {
        logConsumer.accept(
          "Compression algorithm " + options.compressionAlgorithm() +
            " requested, but current JHDF5 high-level writer path supports deflate features only. Falling back to Deflate."
        );
        yield HDF5IntStorageFeatures.createDeflation(options.compressionLevel());
      }
    };
  }

  static @NotNull HDF5FloatStorageFeatures resolveFloatStorageFeatures(final @NotNull ConversionOptions options, final @NotNull Consumer<String> logConsumer) {
    if (options.compressionLevel() <= 0) {
      return HDF5FloatStorageFeatures.FLOAT_CHUNKED;
    }
    return switch (options.compressionAlgorithm()) {
      case DEFLATE -> HDF5FloatStorageFeatures.createDeflation(options.compressionLevel());
      case ZSTD, LZF -> {
        logConsumer.accept(
          "Compression algorithm " + options.compressionAlgorithm() +
            " requested, but current JHDF5 high-level writer path supports deflate features only. Falling back to uncompressed chunked float datasets."
        );
        yield HDF5FloatStorageFeatures.FLOAT_CHUNKED;
      }
    };
  }

  private static long estimateEtaMillis(final long done, final long total, final long elapsedMillis) {
    if (done <= 0 || total <= 0 || done >= total || elapsedMillis <= 0) {
      return 0L;
    }
    return (elapsedMillis * (total - done)) / done;
  }

  private static @NotNull String formatEta(final long done,
                                           final long total,
                                           final long elapsedMillis,
                                           final long etaMillis) {
    if (done <= 0L || total <= 0L || done >= total) {
      return "00:00";
    }
    final long warmupThreshold = Math.min(ETA_WARMUP_MIN_ITEMS, Math.max(1L, total / 1_000L));
    if (done < warmupThreshold || elapsedMillis < 5_000L) {
      return "warming-up";
    }
    return formatDuration(etaMillis);
  }

  private static @NotNull String formatItemsPerSecond(final long done, final long elapsedMillis) {
    if (done <= 0L || elapsedMillis <= 0L) {
      return "0/s";
    }
    final double rate = (done * 1000.0d) / elapsedMillis;
    if (rate >= 1_000_000_000.0d) {
      return String.format(Locale.ROOT, "%.2fG/s", rate / 1_000_000_000.0d);
    }
    if (rate >= 1_000_000.0d) {
      return String.format(Locale.ROOT, "%.2fM/s", rate / 1_000_000.0d);
    }
    if (rate >= 1_000.0d) {
      return String.format(Locale.ROOT, "%.2fk/s", rate / 1_000.0d);
    }
    return String.format(Locale.ROOT, "%.0f/s", rate);
  }

  static @NotNull String formatDuration(final long millis) {
    if (millis <= 0) {
      return "00:00";
    }
    final long totalSeconds = millis / 1000L;
    final long hours = totalSeconds / 3600L;
    final long minutes = (totalSeconds % 3600L) / 60L;
    final long seconds = totalSeconds % 60L;
    if (hours > 0) {
      return String.format("%02d:%02d:%02d", hours, minutes, seconds);
    }
    return String.format("%02d:%02d", minutes, seconds);
  }

  private static @NotNull Consumer<String> synchronizedLogger(final @NotNull Consumer<String> delegate) {
    final Object lock = new Object();
    return message -> {
      synchronized (lock) {
        delegate.accept(message);
      }
    };
  }

  private static int resolveRequestedWorkers(final int parallelismOption) {
    if (parallelismOption == -1 || parallelismOption <= 0) {
      return Math.max(1, Runtime.getRuntime().availableProcessors());
    }
    return parallelismOption;
  }

  private static int resolveSortBatchSize(final int chunkSize,
                                          final int parallelism,
                                          final @NotNull Consumer<String> logger) {
    final var configured = firstNonBlank(
      System.getProperty("hict.export.cooSortBatchSize"),
      System.getenv("HICT_EXPORT_COO_SORT_BATCH_SIZE")
    );
    if (configured != null) {
      try {
        final int parsed = Integer.parseInt(configured.trim());
        final int clamped = Math.max(MIN_SORT_BATCH_SIZE, Math.min(MAX_SORT_BATCH_SIZE, parsed));
        if (clamped != parsed) {
          logger.accept(
            "Clamped HiCT export COO sort batch size from " + parsed + " to " + clamped +
              " (supported range " + MIN_SORT_BATCH_SIZE + ".." + MAX_SORT_BATCH_SIZE + ")"
          );
        } else {
          logger.accept("HiCT export COO sort batch size=" + clamped + " records (configured)");
        }
        return clamped;
      } catch (final RuntimeException err) {
        logger.accept("Ignoring invalid HiCT export COO sort batch size '" + configured + "': " + err.getMessage());
      }
    }

    final long memoryLimitBytes = resolveExportMemoryLimitBytes(logger);
    final long perWorkerBudget = Math.max(64L * 1024L * 1024L, memoryLimitBytes / Math.max(1, parallelism));
    final long memoryLimitedRecords = perWorkerBudget / ESTIMATED_SORT_BYTES_PER_RECORD;
    final long requestedRecords = Math.max((long) Math.max(MIN_SORT_BATCH_SIZE, chunkSize), memoryLimitedRecords);
    logger.accept(
      "HiCT -> Cooler export memory budget=" + formatByteSize(memoryLimitBytes) +
        ", per-worker sort budget=" + formatByteSize(perWorkerBudget) +
        ", estimated bytes/record=" + ESTIMATED_SORT_BYTES_PER_RECORD
    );
    return (int) Math.max(
      MIN_SORT_BATCH_SIZE,
      Math.min((long) MAX_SORT_BATCH_SIZE, Math.min(requestedRecords, Integer.MAX_VALUE - 8L))
    );
  }

  private static int resolveCooSourceReadBatchSize(final @NotNull Consumer<String> logger) {
    final var configured = firstNonBlank(
      System.getProperty("hict.export.cooReadBatchSize"),
      System.getenv("HICT_EXPORT_COO_READ_BATCH_SIZE")
    );
    if (configured != null) {
      try {
        final int parsed = Integer.parseInt(configured.trim());
        final int clamped = Math.max(MIN_COO_SOURCE_READ_BATCH_SIZE, Math.min(MAX_COO_SOURCE_READ_BATCH_SIZE, parsed));
        if (clamped != parsed) {
          logger.accept(
            "Clamped HiCT export COO source read batch size from " + parsed + " to " + clamped +
              " (supported range " + MIN_COO_SOURCE_READ_BATCH_SIZE + ".." + MAX_COO_SOURCE_READ_BATCH_SIZE + ")"
          );
        } else {
          logger.accept("HiCT export COO source read batch size=" + clamped + " records (configured)");
        }
        return clamped;
      } catch (final RuntimeException err) {
        logger.accept("Ignoring invalid HiCT export COO source read batch size '" + configured + "': " + err.getMessage());
      }
    }
    logger.accept("HiCT export COO source read batch size=" + DEFAULT_COO_SOURCE_READ_BATCH_SIZE + " records");
    return DEFAULT_COO_SOURCE_READ_BATCH_SIZE;
  }

  private static @NotNull Path createResolutionTempDirectory(final long resolution,
                                                             final @NotNull Consumer<String> logger) throws IOException {
    final var configured = firstNonBlank(
      System.getProperty("hict.export.tmpdir"),
      System.getenv("HICT_EXPORT_TMPDIR"),
      System.getenv("TMPDIR")
    );
    if (configured != null) {
      final var parent = Files.createDirectories(Path.of(configured));
      final var path = Files.createTempDirectory(parent, "hict-to-mcool-r" + resolution + "-");
      logger.accept("Using HiCT -> Cooler temporary directory: " + path);
      return path;
    }
    final var path = Files.createTempDirectory("hict-to-mcool-r" + resolution + "-");
    logger.accept("Using HiCT -> Cooler temporary directory: " + path);
    return path;
  }

  public static long resolveExportMemoryLimitBytes(final @NotNull Consumer<String> logger) {
    final var configured = firstNonBlank(
      System.getProperty("hict.export.maxMemoryBytes"),
      System.getenv("HICT_EXPORT_MAX_MEMORY_BYTES"),
      System.getenv("HICT_CONVERSION_MAX_MEMORY_BYTES")
    );
    if (configured == null) {
      return DEFAULT_EXPORT_MEMORY_LIMIT_BYTES;
    }
    try {
      if (isUnlimitedMemoryValue(configured)) {
        return Long.MAX_VALUE;
      }
      final long parsed = parseByteSize(configured);
      if (parsed <= 0L) {
        throw new IllegalArgumentException("must be positive");
      }
      return parsed;
    } catch (final RuntimeException err) {
      logger.accept("Ignoring invalid HiCT export memory limit '" + configured + "': " + err.getMessage());
      return DEFAULT_EXPORT_MEMORY_LIMIT_BYTES;
    }
  }

  static long fractionalExportBudget(ConversionOptions options, Consumer<String> logger) {
    final var configured = options.exportSettings().memoryLimitBytes();
    return Math.min(configured == null ? resolveExportMemoryLimitBytes(logger) : configured,
      Runtime.getRuntime().maxMemory() / 2);
  }

  private static int resolveCooMergeFanIn(final @NotNull Consumer<String> logger) {
    final var configured = firstNonBlank(
      System.getProperty("hict.export.mergeFanIn"),
      System.getenv("HICT_EXPORT_MERGE_FAN_IN")
    );
    if (configured == null) {
      return DEFAULT_COO_MERGE_FAN_IN;
    }
    try {
      final int parsed = Integer.parseInt(configured.trim());
      if (parsed < MIN_COO_MERGE_FAN_IN || parsed > MAX_COO_MERGE_FAN_IN) {
        final int clamped = Math.max(MIN_COO_MERGE_FAN_IN, Math.min(MAX_COO_MERGE_FAN_IN, parsed));
        logger.accept(
          "Clamped HiCT export COO merge fan-in from " + parsed + " to " + clamped +
            " (supported range " + MIN_COO_MERGE_FAN_IN + ".." + MAX_COO_MERGE_FAN_IN + ")"
        );
        return clamped;
      }
      return parsed;
    } catch (final RuntimeException err) {
      logger.accept("Ignoring invalid HiCT export COO merge fan-in '" + configured + "': " + err.getMessage());
      return DEFAULT_COO_MERGE_FAN_IN;
    }
  }

  private static boolean isUnlimitedMemoryValue(final @NotNull String rawValue) {
    final var value = rawValue.trim().toLowerCase(Locale.ROOT);
    return value.equals("0")
      || value.equals("-1")
      || value.equals("false")
      || value.equals("no")
      || value.equals("none")
      || value.equals("off")
      || value.equals("unlimited");
  }

  private static long parseByteSize(final @NotNull String rawValue) {
    final var value = rawValue.trim().toLowerCase(java.util.Locale.ROOT);
    if (value.isBlank()) {
      throw new IllegalArgumentException("blank byte size");
    }
    int suffixStart = value.length();
    while (suffixStart > 0 && Character.isLetter(value.charAt(suffixStart - 1))) {
      suffixStart--;
    }
    final var numberPart = value.substring(0, suffixStart).trim();
    final var suffix = value.substring(suffixStart).trim();
    final long multiplier = switch (suffix) {
      case "", "b", "bytes" -> 1L;
      case "k", "kb", "kib" -> 1024L;
      case "m", "mb", "mib" -> 1024L * 1024L;
      case "g", "gb", "gib" -> 1024L * 1024L * 1024L;
      case "t", "tb", "tib" -> 1024L * 1024L * 1024L * 1024L;
      default -> throw new IllegalArgumentException("unsupported size suffix: " + suffix);
    };
    final double number = Double.parseDouble(numberPart);
    if (!Double.isFinite(number) || number <= 0.0d) {
      throw new IllegalArgumentException("byte size must be positive");
    }
    final double bytes = number * multiplier;
    if (bytes > Long.MAX_VALUE) {
      throw new IllegalArgumentException("byte size is too large");
    }
    return Math.max(1L, (long) bytes);
  }

  private static @NotNull String formatByteSize(final long bytes) {
    if (bytes == Long.MAX_VALUE) {
      return "unlimited";
    }
    final double gib = bytes / (1024.0d * 1024.0d * 1024.0d);
    if (gib >= 1.0d) {
      return String.format(java.util.Locale.ROOT, "%.1f GiB", gib);
    }
    final double mib = bytes / (1024.0d * 1024.0d);
    if (mib >= 1.0d) {
      return String.format(java.util.Locale.ROOT, "%.1f MiB", mib);
    }
    final double kib = bytes / 1024.0d;
    if (kib >= 1.0d) {
      return String.format(java.util.Locale.ROOT, "%.1f KiB", kib);
    }
    return bytes + " B";
  }

  private static @Nullable String firstNonBlank(final @Nullable String... values) {
    for (final var value : values) {
      if (value != null && !value.isBlank()) {
        return value;
      }
    }
    return null;
  }

  private record SortedCooSummary(long nonzeroPixelCount, long totalCounts, long @NotNull [] bin1Offset) {
  }

  private record MergeStats(long rawRecords, long uniqueRecords) {
  }

  private static final class SortedCooSummaryBuilder {
    private final long binsCount;
    private final long @NotNull [] bin1Offset;
    private long nonzeroPixelCount = 0L;
    private long totalCounts = 0L;
    private long lastRow = -1L;
    private long lastCol = -1L;
    private boolean seenAnyPixel = false;

    private SortedCooSummaryBuilder(final long binsCount) {
      this.binsCount = binsCount;
      this.bin1Offset = new long[Math.toIntExact(binsCount + 1L)];
    }

    private void accept(final long row, final long col, final long count) {
      if (row < 0L || row >= binsCount || col < row || col >= binsCount) {
        throw new IllegalStateException("Sorted COO record is out of Cooler bounds: " + row + "\t" + col + "\t" + count);
      }
      if (!seenAnyPixel) {
        for (long emptyBin = 1L; emptyBin <= row; emptyBin++) {
          bin1Offset[(int) emptyBin] = 0L;
        }
        lastRow = row;
        lastCol = col;
        seenAnyPixel = true;
      } else {
        if (row < lastRow || (row == lastRow && col < lastCol)) {
          throw new IllegalStateException("Sorted COO stream is not row-major sorted at record: " + row + "\t" + col + "\t" + count);
        }
        if (row != lastRow) {
          for (long nextBin = lastRow + 1L; nextBin <= row; nextBin++) {
            bin1Offset[(int) nextBin] = nonzeroPixelCount;
          }
          lastRow = row;
        }
        lastCol = col;
      }
      nonzeroPixelCount++;
      totalCounts = Math.addExact(totalCounts, count);
    }

    private @NotNull SortedCooSummary finish() {
      if (!seenAnyPixel) {
        return new SortedCooSummary(0L, 0L, bin1Offset);
      }
      for (long nextBin = Math.max(0L, lastRow + 1L); nextBin <= binsCount; nextBin++) {
        bin1Offset[(int) nextBin] = nonzeroPixelCount;
      }
      return new SortedCooSummary(nonzeroPixelCount, totalCounts, bin1Offset);
    }
  }

  @FunctionalInterface
  private interface MergedRecordSink {
    void write(long row, long col, long count) throws IOException;
  }

  public record CoolerAssemblyLayout(
    @NotNull List<CoolerChrom> chroms,
    @NotNull List<ResolutionLayout> resolutionLayouts
  ) {
    public @NotNull ResolutionLayout resolutionLayout(final long resolution) {
      for (final var layout : resolutionLayouts) {
        if (layout.resolution() == resolution) {
          return layout;
        }
      }
      throw new IllegalArgumentException("Resolution " + resolution + " is not present in the Cooler assembly layout");
    }
  }

  public record CoolerChrom(@NotNull String name, long lengthBp, long direction, long scaffoldId) {
    public CoolerChrom(final @NotNull String name, final long lengthBp) {
      this(name, lengthBp, ContigDirection.FORWARD.ordinal(), -1L);
    }
  }

  public record ResolutionLayout(
    long resolution,
    @NotNull List<CoolerChrom> chroms,
    @NotNull List<ContigBinSpan> spans,
    long @NotNull [] chromOffsets,
    long binsCount
  ) {
  }

  public record ContigBinSpan(
    int chromIndex,
    @NotNull CoolerChrom chrom,
    long globalBinStart,
    long globalBinEnd,
    @NotNull List<ATUDescriptor> atus
  ) {
  }

  private static final class BinWeightCursor {
    private final @NotNull ResolutionLayout layout;
    private int spanIndex = 0;
    private int atuIndex = 0;
    private long atuLocalStart = 0L;

    private BinWeightCursor(final @NotNull ResolutionLayout layout) {
      this.layout = layout;
    }

    private double weightAt(final long binIndex) {
      if (layout.spans().isEmpty()) {
        return 1.0d;
      }
      while (spanIndex + 1 < layout.spans().size() && binIndex >= layout.spans().get(spanIndex).globalBinEnd()) {
        spanIndex++;
        atuIndex = 0;
        atuLocalStart = 0L;
      }

      final var span = layout.spans().get(spanIndex);
      if (binIndex < span.globalBinStart() || binIndex >= span.globalBinEnd() || span.atus().isEmpty()) {
        return 1.0d;
      }

      final long localBin = binIndex - span.globalBinStart();
      while (atuIndex < span.atus().size()) {
        final var atu = span.atus().get(atuIndex);
        final long atuEnd = atuLocalStart + atu.getLength();
        if (localBin < atuEnd) {
          return weightFromAtu(atu, (int) (localBin - atuLocalStart));
        }
        atuLocalStart = atuEnd;
        atuIndex++;
      }
      return 1.0d;
    }

    private static double weightFromAtu(final @NotNull ATUDescriptor atu, final int offsetInAtu) {
      final int sourceIndex = switch (atu.getDirection()) {
        case FORWARD -> atu.getStartIndexInStripeIncl() + offsetInAtu;
        case REVERSED -> atu.getEndIndexInStripeExcl() - 1 - offsetInAtu;
      };
      final var weights = atu.getStripeDescriptor().bin_weights();
      return sourceIndex >= 0 && sourceIndex < weights.length ? weights[sourceIndex] : 1.0d;
    }
  }

  public record MappingSegment(long sourceStart, long sourceEnd, long targetStart, long targetEnd,
                               @NotNull ATUDirection direction) {
  }

  private record SourceSegment(long sourceStart, long sourceEnd, long targetStart, long targetEnd,
                               @NotNull ATUDirection direction) {
    private long map(final long sourceBin) {
      final long local = sourceBin - sourceStart;
      return switch (direction) {
        case FORWARD -> targetStart + local;
        case REVERSED -> targetEnd - 1L - local;
      };
    }
  }

  private record SparseBlockRef(long blockOffset, long length, long rowStripeOffset, long colStripeOffset) {
  }

  static final class SourceToAssemblyMapper {
    private final long[] sourceStarts;
    private final long[] sourceEnds;
    private final long[] targetStarts;
    private final long[] targetEnds;
    private final boolean[] reversed;
    private final byte[] reversedBytes;
    private final boolean hasSourceGaps;

    private SourceToAssemblyMapper(final @NotNull List<SourceSegment> segments) {
      this.sourceStarts = new long[segments.size()];
      this.sourceEnds = new long[segments.size()];
      this.targetStarts = new long[segments.size()];
      this.targetEnds = new long[segments.size()];
      this.reversed = new boolean[segments.size()];
      this.reversedBytes = new byte[segments.size()];
      boolean sourceGaps = false;
      long expectedSourceStart = 0L;
      for (int i = 0; i < segments.size(); i++) {
        final var segment = segments.get(i);
        if (segment.sourceStart()<expectedSourceStart || segment.targetStart()<0 || segment.sourceEnd()<=segment.sourceStart()
          || segment.targetEnd()-segment.targetStart()!=segment.sourceEnd()-segment.sourceStart())
          throw new IllegalArgumentException("Export mapping repeats or changes source bin widths; use explicit approximate rebinning for sequence-cut layouts");
        if (segment.sourceStart() > expectedSourceStart) {
          sourceGaps = true;
        }
        expectedSourceStart = Math.max(expectedSourceStart, segment.sourceEnd());
        sourceStarts[i] = segment.sourceStart();
        sourceEnds[i] = segment.sourceEnd();
        targetStarts[i] = segment.targetStart();
        targetEnds[i] = segment.targetEnd();
        reversed[i] = segment.direction() == ATUDirection.REVERSED;
        reversedBytes[i] = (byte) (reversed[i] ? 1 : 0);
      }
      this.hasSourceGaps = sourceGaps;
    }

    @NotNull Cursor cursor() {
      return new Cursor();
    }

    private long map(final long sourceBin) {
      final int segment = findSegment(sourceBin);
      if (segment < 0) {
        throw new IllegalStateException("Source bin " + sourceBin + " is not covered by current assembly mapping");
      }
      return mapAt(segment, sourceBin);
    }

    private long mapOrAbsent(long sourceBin) {
      int segment=findSegment(sourceBin);
      return segment<0?-1:mapAt(segment,sourceBin);
    }

    private int findSegment(final long sourceBin) {
      int left = 0;
      int right = sourceStarts.length - 1;
      while (left <= right) {
        final int mid = (left + right) >>> 1;
        if (sourceBin < sourceStarts[mid]) {
          right = mid - 1;
        } else if (sourceBin >= sourceEnds[mid]) {
          left = mid + 1;
        } else {
          return mid;
        }
      }
      return -1;
    }

    private long mapAt(final int index, final long sourceBin) {
      final long local = sourceBin - sourceStarts[index];
      if (reversed[index]) {
        return targetEnds[index] - 1L - local;
      }
      return targetStarts[index] + local;
    }

    final class Cursor {
      private int segmentIndex = -1;

      long mapOrMissing(final long sourceBin) {
        final int current = segmentIndex;
        if (current >= 0 && current < sourceStarts.length && sourceBin >= sourceStarts[current] && sourceBin < sourceEnds[current]) {
          return mapAt(current, sourceBin);
        }
        final int found = findSegment(sourceBin);
        if (found < 0) {
          return -1L;
        }
        segmentIndex = found;
        return mapAt(found, sourceBin);
      }
    }
  }

  private static final class CooRecordBatch {
    private final long[] rows;
    private final long[] cols;
    private final long[] counts;
    private int size;

    private CooRecordBatch(final int capacity) {
      if (capacity <= 0) {
        throw new IllegalArgumentException("COO batch capacity must be positive");
      }
      this.rows = new long[capacity];
      this.cols = new long[capacity];
      this.counts = new long[capacity];
    }

    private void add(final long row, final long col, final long count) {
      if (size >= rows.length) {
        throw new IllegalStateException("COO batch is full");
      }
      rows[size] = row;
      cols[size] = col;
      counts[size] = count;
      size++;
    }

    private int remainingCapacity() {
      return rows.length - size;
    }

    private void advanceSize(final int count) {
      if (count < 0 || count > remainingCapacity()) {
        throw new IllegalArgumentException("Invalid COO batch size increment: " + count);
      }
      size += count;
    }

    private int size() {
      return size;
    }

    private boolean isEmpty() {
      return size == 0;
    }

    private void clear() {
      size = 0;
    }

    private long @NotNull [] copyRows() {
      return Arrays.copyOf(rows, size);
    }

    private long @NotNull [] copyCols() {
      return Arrays.copyOf(cols, size);
    }

    private long @NotNull [] copyCounts() {
      return Arrays.copyOf(counts, size);
    }
  }

  private static final class ChunkCursor implements AutoCloseable {
    private final java.io.InputStream input;
    private final java.nio.ByteBuffer buffer = java.nio.ByteBuffer.allocate(24 * 4096);
    private long row, col, count;

    private ChunkCursor(final @NotNull Path path) throws IOException {
      this.input = new BufferedInputStream(Files.newInputStream(path), 256 * 1024);
      buffer.limit(0);
    }

    private boolean advance() throws IOException {
      // EOF is valid only between complete records; a truncated triple is corruption.
      if (!buffer.hasRemaining()) {
        final int length = input.readNBytes(buffer.array(), 0, buffer.capacity());
        if (length == 0) return false;
        if (length % 24 != 0) throw new java.io.EOFException("Truncated COO triple");
        buffer.position(0).limit(length);
      }
      row = buffer.getLong();
      col = buffer.getLong();
      count = buffer.getLong();
      return true;
    }

    @Override
    public void close() throws IOException { input.close(); }
  }

  private static void deleteRecursively(final @NotNull Path path, final @NotNull Consumer<String> logger) {
    if (!Files.exists(path)) {
      return;
    }
    try (final var stream = Files.walk(path)) {
      stream.sorted(Comparator.reverseOrder()).forEach(candidate -> {
        try {
          Files.deleteIfExists(candidate);
        } catch (IOException e) {
          logger.accept("Failed to delete temp path " + candidate + ": " + e.getMessage());
        }
      });
    } catch (IOException e) {
      logger.accept("Failed to cleanup temp directory " + path + ": " + e.getMessage());
    }
  }
}
