package ru.itmo.ctlab.hict.hict_server.handlers.conversion;

import ch.systemsx.cisd.hdf5.HDF5Factory;
import ch.systemsx.cisd.hdf5.IHDF5Reader;
import hdf.hdf5lib.H5;
import hdf.hdf5lib.HDF5Constants;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import org.jetbrains.annotations.NotNull;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.hdf5.HDF5LibraryInitializer;
import ru.itmo.ctlab.hict.hict_library.converters.ConversionOptions;
import ru.itmo.ctlab.hict.hict_library.converters.ConversionProgress;
import ru.itmo.ctlab.hict.hict_library.converters.McoolToHictConverter;
import ru.itmo.ctlab.hict.hict_library.converters.engine.ConversionResources;
import ru.itmo.ctlab.hict.hict_library.converters.engine.MemoryGovernor;

import ru.itmo.ctlab.hict.hict_server.util.WindowsPaths;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import java.util.zip.GZIPInputStream;

public final class HictkConversionPipeline {
  private static final @NotNull Pattern INTERNAL_OVERALL_PROGRESS_PATTERN = Pattern.compile("Overall progress:\\s*(\\d+)%");
  private static final @NotNull Pattern ZOOMIFY_PLAN_PATTERN = Pattern.compile(
    "\\bcoarsening\\s+cooler\\s+at\\s+.*?\\s+(\\d{1,8})\\s+times?\\s*\\(", Pattern.CASE_INSENSITIVE);
  private static final @NotNull Pattern ZOOMIFY_RESOLUTION_PATTERN = Pattern.compile(
    "\\b(copying|generating)\\s+(\\d+)\\s+resolution\\b", Pattern.CASE_INSENSITIVE);
  private static final long BALANCE_BYTES_PER_PIXEL = 48;
  private static final long BALANCE_PROCESS_RESERVE = 32L << 20;

  private final @NotNull ExternalToolchainManager toolchainManager;
  private final WindowsPaths windowsPaths = new WindowsPaths(System::getenv);

  private WindowsPaths.StagedInput stageHictkInput(Path input) throws IOException {
    final var data = System.getProperty("DATA_DIR", System.getenv().getOrDefault("DATA_DIR", "."));
    final var processed = System.getProperty("PROCESSED_DIR", System.getenv().getOrDefault(
      "PROCESSED_DIR", Path.of(data).resolve("processed").toString()));
    return windowsPaths.hictkInput(input, Path.of(processed).toAbsolutePath().normalize());
  }

  public HictkConversionPipeline(final @NotNull ExternalToolchainManager toolchainManager) {
    this.toolchainManager = toolchainManager;
  }

  public @NotNull ExternalToolchainManager.ResolvedToolchain requireToolchain() {
    return this.toolchainManager.requireHictkToolchain();
  }

  public void convert(final @NotNull ConversionDirection direction,
                      final @NotNull ConversionOptions options,
                      final @NotNull ExternalToolchainManager.ResolvedToolchain toolchain,
                      final @NotNull Consumer<String> logger,
                      final @NotNull Consumer<Process> processSink,
                      final @NotNull BooleanSupplier cancellationRequested) throws Exception {
    convert(direction, options, toolchain, logger, processSink, cancellationRequested, HictkLoadOptions.EMPTY);
  }

  public void convert(final @NotNull ConversionDirection direction,
                      final @NotNull ConversionOptions options,
                      final @NotNull ExternalToolchainManager.ResolvedToolchain toolchain,
                      final @NotNull Consumer<String> logger,
                      final @NotNull Consumer<Process> processSink,
                      final @NotNull BooleanSupplier cancellationRequested,
                      final @NotNull HictkLoadOptions loadOptions) throws Exception {
    if (!direction.requiresExternalHicToolchain()) {
      throw new IllegalArgumentException("Unsupported direction for hictk pipeline: " + direction.wireName());
    }
    if (toolchain.hictkCommand() == null) {
      throw new IllegalStateException("hictk command is not available");
    }
    if (direction.requiresHictkLoadToolchain()) {
      convertHictkLoad(direction, options, toolchain, logger, processSink, cancellationRequested, loadOptions);
      return;
    }

    final var stagePlan = direction == ConversionDirection.HIC_TO_HICT
      ? List.of(
      new StageDefinition("metadata", "Inspect .hic metadata", 0.05d),
      new StageDefinition("convert_base", "Convert finest .hic resolution to .cool", 0.20d),
      new StageDefinition("zoomify", "Build .mcool pyramid", 0.25d),
      new StageDefinition("balance", "Balance generated .mcool resolutions", 0.20d),
      new StageDefinition("import_hict", "Import .mcool into HiCT", 0.30d)
    )
      : List.of(
      new StageDefinition("metadata", "Inspect .hic metadata", 0.10d),
      new StageDefinition("convert_base", "Convert finest .hic resolution to .cool", 0.30d),
      new StageDefinition("zoomify", "Build .mcool pyramid", 0.35d),
      new StageDefinition("balance", "Balance generated .mcool resolutions", 0.25d)
    );

    logger.accept("HICT_TOOLCHAIN source=" + toolchain.source() + " platform=" + toolchain.platform());
    if (!ConversionOptions.NO_AGP.equals(options.agpPath())) {
      logger.accept("HICT_ASSEMBLY layout=" + options.agpPath() + " accepted for this .hic conversion request");
    }

    final var tmpDirectory = Files.createTempDirectory("hict-hic-pipeline-");
    try (final var input = stageHictkInput(options.inputPath())) {
      final var metadataStage = stagePlan.get(0);
      emitStage(logger, stagePlan, metadataStage.id(), 0.0d, "Reading .hic metadata");
      final var metadata = readMetadata(input.path(), toolchain, processSink, cancellationRequested);
      final var targetResolutions = resolveTargetResolutions(options.resolutions(), metadata.resolutions());
      final var automaticZoomifyPyramid = shouldUseAutomaticZoomifyPyramid(options.resolutions(), targetResolutions);
      final var baseResolution = targetResolutions.stream().mapToLong(Long::longValue).min()
        .orElseThrow(() -> new IllegalStateException("No target resolutions were resolved for " + options.inputPath().getFileName()));
      emitStage(
        logger,
        stagePlan,
        metadataStage.id(),
        1.0d,
        automaticZoomifyPyramid
          ? "Resolved sparse .hic resolution metadata; finest=" + baseResolution + ", hictk nice-step pyramid will be generated"
          : "Resolved " + targetResolutions.size() + " output resolution(s); finest=" + baseResolution
      );

      final var baseCoolPath = tmpDirectory.resolve(stripSuffix(input.path().getFileName().toString()) + ".base.cool");
      final var mcoolOutputPath = direction == ConversionDirection.HIC_TO_HICT
        ? tmpDirectory.resolve(stripSuffix(input.path().getFileName().toString()) + ".generated.mcool")
        : options.outputPath();

      final var convertStage = stagePlan.get(1);
      emitStage(logger, stagePlan, convertStage.id(), 0.0d, "Converting .hic base resolution " + baseResolution + " to .cool");
      runStreamingCommand(
        List.of(
          toolchain.hictkCommand().toString(),
          "convert",
          input.path().toString(),
          baseCoolPath.toString(),
          "--output-fmt",
          "cool",
          "--resolutions",
          Long.toString(baseResolution),
          "--threads",
          Integer.toString(normalizeParallelism(options.parallelism())),
          "--compression-lvl",
          Integer.toString(options.compressionLevel()),
          "--force"
        ),
        tmpDirectory,
        logger,
        line -> {
          logger.accept(line);
          if (line.toLowerCase(Locale.ROOT).contains("begin processing")) {
            emitStage(logger, stagePlan, convertStage.id(), 0.5d, "Copying base resolution " + baseResolution + " from .hic");
          }
        },
        processSink,
        cancellationRequested
      );
      emitStage(logger, stagePlan, convertStage.id(), 1.0d, "Created temporary base .cool at " + baseCoolPath.getFileName());

      final var zoomifyStage = stagePlan.get(2);
      emitStage(logger, stagePlan, zoomifyStage.id(), 0.0d, "Zoomifying .cool to .mcool");
      final var zoomifyState = new ZoomifyProgressState(automaticZoomifyPyramid ? 0 : targetResolutions.size());
      final var zoomifyCommand = new ArrayList<String>();
      zoomifyCommand.add(toolchain.hictkCommand().toString());
      zoomifyCommand.add("zoomify");
      zoomifyCommand.add(baseCoolPath.toString());
      zoomifyCommand.add(mcoolOutputPath.toString());
      zoomifyCommand.add("--force");
      zoomifyCommand.add("--threads");
      zoomifyCommand.add(Integer.toString(normalizeParallelism(options.parallelism())));
      zoomifyCommand.add("--compression-lvl");
      zoomifyCommand.add(Integer.toString(options.compressionLevel()));
      if (automaticZoomifyPyramid) {
        zoomifyCommand.add("--nice-steps");
        zoomifyCommand.add("--copy-base-resolution");
      } else {
        zoomifyCommand.add("--resolutions");
        targetResolutions.stream().map(String::valueOf).forEach(zoomifyCommand::add);
      }

      runStreamingCommand(
        zoomifyCommand,
        tmpDirectory,
        logger,
        line -> {
          logger.accept(line);
          zoomifyState.onLogLine(line).ifPresent(detail -> emitStage(
            logger,
            stagePlan,
            zoomifyStage.id(),
            zoomifyState.progress(),
            detail
          ));
        },
        processSink,
        cancellationRequested
      );
      final var generatedResolutions = automaticZoomifyPyramid
        ? readMetadata(mcoolOutputPath, toolchain, processSink, cancellationRequested).resolutions()
        : targetResolutions;
      emitStage(
        logger,
        stagePlan,
        zoomifyStage.id(),
        1.0d,
        "Generated .mcool pyramid at " + mcoolOutputPath.getFileName() + " with " + generatedResolutions.size() + " resolution(s)"
      );

      final var balanceStage = stagePlan.get(3);
      emitStage(logger, stagePlan, balanceStage.id(), 0.0d, "Balancing " + generatedResolutions.size() + " resolution(s)");
      for (int i = 0; i < generatedResolutions.size(); i++) {
        checkCancelled(cancellationRequested);
        final var resolution = generatedResolutions.get(i);
        final var localProgress = i / (double) generatedResolutions.size();
        emitStage(logger, stagePlan, balanceStage.id(), localProgress, "Balancing resolution " + resolution);
        runStreamingCommand(
          List.of(
            toolchain.hictkCommand().toString(),
            "balance",
            "ice",
            "--threads",
            Integer.toString(normalizeParallelism(options.parallelism())),
            "--tmpdir",
            tmpDirectory.toString(),
            "--ignore-diags",
            "2",
            mcoolOutputPath + "::/resolutions/" + resolution
          ),
          tmpDirectory,
          logger,
          logger::accept,
          processSink,
          cancellationRequested
        );
        emitStage(
          logger,
          stagePlan,
          balanceStage.id(),
          (i + 1) / (double) generatedResolutions.size(),
          "Balanced resolution " + resolution
        );
      }

      if (direction == ConversionDirection.HIC_TO_MCOOL) {
        return;
      }

      final var importStage = stagePlan.get(4);
      emitStage(logger, stagePlan, importStage.id(), 0.0d, "Importing generated .mcool into HiCT");
      final var wrappedLogger = createWrappedImportLogger(logger, stagePlan, importStage.id());
      final var importAgpPath = resolveHicImportAgpPath(
        options,
        mcoolOutputPath,
        generatedResolutions,
        tmpDirectory,
        logger
      );
      new McoolToHictConverter().convert(
        new ConversionOptions(
          mcoolOutputPath,
          options.outputPath(),
          generatedResolutions,
          options.chunkSize(),
          options.compressionLevel(),
          options.compressionAlgorithm(),
          importAgpPath,
          false,
          options.parallelism(),
          true,
          false,
          false,
          false,
          ConversionOptions.ExportMode.AUTO,
          false,
          options.engine()
        ),
        wrappedLogger
      );
      emitStage(logger, stagePlan, importStage.id(), 1.0d, "Created " + options.outputPath().getFileName());
    } finally {
      processSink.accept(null);
      deleteRecursively(tmpDirectory);
    }
  }

  private void convertHictkLoad(final @NotNull ConversionDirection direction,
                                final @NotNull ConversionOptions options,
                                final @NotNull ExternalToolchainManager.ResolvedToolchain toolchain,
                                final @NotNull Consumer<String> logger,
                                final @NotNull Consumer<Process> processSink,
                                final @NotNull BooleanSupplier cancellationRequested,
                                final @NotNull HictkLoadOptions requestedLoadOptions) throws Exception {
    final var stagePlan = List.of(
      new StageDefinition("prepare_load", "Prepare hictk load inputs", 0.10d),
      new StageDefinition("load_base", "Load text interactions to .cool", 0.25d),
      new StageDefinition("metadata", "Inspect loaded .cool metadata", 0.05d),
      new StageDefinition("zoomify", "Build .mcool pyramid", 0.25d),
      new StageDefinition("balance", "Balance generated .mcool resolutions", 0.15d),
      new StageDefinition("import_hict", "Import .mcool into HiCT", 0.20d)
    );

    logger.accept("HICT_TOOLCHAIN source=" + toolchain.source() + " platform=" + toolchain.platform());
    logger.accept("HICT_LOAD_FORMAT direction=" + direction.wireName());

    final var tmpDirectory = Files.createTempDirectory("hict-hictk-load-pipeline-");
    try (final var input = stageHictkInput(options.inputPath())) {
      emitStage(logger, stagePlan, "prepare_load", 0.0d, "Resolving hictk load options");
      final var loadOptions = resolveLoadOptions(direction, options.inputPath(), requestedLoadOptions, tmpDirectory);
      emitStage(logger, stagePlan, "prepare_load", 1.0d, describeLoadOptions(direction, loadOptions));

      final var baseCoolPath = tmpDirectory.resolve(stripSuffix(input.path().getFileName().toString()) + ".base.cool");
      final var mcoolOutputPath = tmpDirectory.resolve(stripSuffix(input.path().getFileName().toString()) + ".generated.mcool");

      emitStage(logger, stagePlan, "load_base", 0.0d, "Loading interactions with hictk");
      final var loadCommand = buildLoadCommand(direction, options, input.path(), toolchain, loadOptions, baseCoolPath, tmpDirectory);
      runStreamingCommand(
        loadCommand,
        tmpDirectory,
        logger,
        line -> {
          logger.accept(line);
          final var lower = line.toLowerCase(Locale.ROOT);
          if (lower.contains("sorting") || lower.contains("loading") || lower.contains("writing")) {
            emitStage(logger, stagePlan, "load_base", 0.5d, "hictk load is processing interactions");
          }
        },
        processSink,
        cancellationRequested
      );
      emitStage(logger, stagePlan, "load_base", 1.0d, "Created temporary base .cool at " + baseCoolPath.getFileName());

      emitStage(logger, stagePlan, "metadata", 0.0d, "Reading loaded .cool metadata");
      final var metadata = readMetadata(baseCoolPath, toolchain, processSink, cancellationRequested);
      final var targetResolutions = resolveLoadTargetResolutions(options.resolutions(), metadata.resolutions());
      final var baseResolution = targetResolutions.stream().mapToLong(Long::longValue).min()
        .orElseThrow(() -> new IllegalStateException("No target resolutions were resolved for " + options.inputPath().getFileName()));
      emitStage(logger, stagePlan, "metadata", 1.0d, "Loaded base resolution " + baseResolution);

      emitStage(logger, stagePlan, "zoomify", 0.0d, "Zoomifying .cool to .mcool");
      final var zoomifyState = new ZoomifyProgressState(
        options.resolutions() == null || options.resolutions().isEmpty() ? 0 : targetResolutions.size());
      final var zoomifyCommand = new ArrayList<String>();
      zoomifyCommand.add(Objects.requireNonNull(toolchain.hictkCommand()).toString());
      zoomifyCommand.add("zoomify");
      zoomifyCommand.add(baseCoolPath.toString());
      zoomifyCommand.add(mcoolOutputPath.toString());
      zoomifyCommand.add("--force");
      zoomifyCommand.add("--threads");
      zoomifyCommand.add(Integer.toString(normalizeParallelism(options.parallelism())));
      zoomifyCommand.add("--compression-lvl");
      zoomifyCommand.add(Integer.toString(normalizeHictkCompressionLevel(options.compressionLevel())));
      zoomifyCommand.add("--nice-steps");
      zoomifyCommand.add("--copy-base-resolution");
      if (options.resolutions() != null && !options.resolutions().isEmpty()) {
        zoomifyCommand.add("--resolutions");
        targetResolutions.stream().map(String::valueOf).forEach(zoomifyCommand::add);
      }
      runStreamingCommand(
        zoomifyCommand,
        tmpDirectory,
        logger,
        line -> {
          logger.accept(line);
          zoomifyState.onLogLine(line).ifPresent(detail -> emitStage(
            logger,
            stagePlan,
            "zoomify",
            zoomifyState.progress(),
            detail
          ));
        },
        processSink,
        cancellationRequested
      );
      final var generatedResolutions = readMetadata(mcoolOutputPath, toolchain, processSink, cancellationRequested).resolutions();
      emitStage(logger, stagePlan, "zoomify", 1.0d, "Generated " + generatedResolutions.size() + " .mcool resolution(s)");

      emitStage(logger, stagePlan, "balance", 0.0d, "Balancing " + generatedResolutions.size() + " resolution(s)");
      for (int i = 0; i < generatedResolutions.size(); i++) {
        checkCancelled(cancellationRequested);
        final var resolution = generatedResolutions.get(i);
        emitStage(logger, stagePlan, "balance", i / (double) generatedResolutions.size(), "Balancing resolution " + resolution);
        runStreamingCommand(
          List.of(
            Objects.requireNonNull(toolchain.hictkCommand()).toString(),
            "balance",
            "ice",
            "--threads",
            Integer.toString(normalizeParallelism(options.parallelism())),
            "--tmpdir",
            tmpDirectory.toString(),
            "--ignore-diags",
            "2",
            mcoolOutputPath + "::/resolutions/" + resolution
          ),
          tmpDirectory,
          logger,
          logger::accept,
          processSink,
          cancellationRequested
        );
        emitStage(logger, stagePlan, "balance", (i + 1) / (double) generatedResolutions.size(), "Balanced resolution " + resolution);
      }

      emitStage(logger, stagePlan, "import_hict", 0.0d, "Importing generated .mcool into HiCT");
      new McoolToHictConverter().convert(
        new ConversionOptions(
          mcoolOutputPath,
          options.outputPath(),
          generatedResolutions,
          options.chunkSize(),
          options.compressionLevel(),
          options.compressionAlgorithm(),
          ConversionOptions.NO_AGP,
          false,
          options.parallelism(),
          true,
          false,
          false,
          false,
          ConversionOptions.ExportMode.AUTO,
          false,
          options.engine()
        ),
        createWrappedImportLogger(logger, stagePlan, "import_hict")
      );
      emitStage(logger, stagePlan, "import_hict", 1.0d, "Created " + options.outputPath().getFileName());
    } finally {
      processSink.accept(null);
      deleteRecursively(tmpDirectory);
    }
  }

  private static void zoomifyExplicitResolutions(String baseUri, long baseResolution, Path combined, List<Long> resolutions,
                                                  ConversionOptions options,
                                                  ExternalToolchainManager.ResolvedToolchain toolchain,
                                                  Path work, List<StageDefinition> stages, Consumer<String> logger,
                                                  Consumer<Process> processSink, BooleanSupplier cancelled)
    throws Exception {
    final int workers = Math.min(Math.min(normalizeParallelism(options.parallelism()), 4), resolutions.size());
    final var parts = new ArrayList<Future<Path>>(resolutions.size());
    final Consumer<String> processLog = line -> {
      synchronized (logger) {
        logger.accept(line);
      }
    };
    try (var runners = new ParallelHictk(workers, processSink, cancelled)) {
      for (int index = 0; index < resolutions.size(); index++) {
        final long resolution = resolutions.get(index);
        final boolean first = index == 0;
        final var path = first ? combined : work.resolve("zoom-" + resolution + ".cool");
        parts.add(runners.submit(() -> {
          final var command = new ArrayList<>(List.of(
            Objects.requireNonNull(toolchain.hictkCommand()).toString(), "zoomify", baseUri, path.toString(),
            "--force", "--threads", "1", "--compression-lvl", Integer.toString(normalizeHictkCompressionLevel(options.compressionLevel())),
            first ? "--copy-base-resolution" : "--no-copy-base-resolution",
            "--resolutions"));
          if (first) {
            command.add(Long.toString(baseResolution));
          }
          command.add(Long.toString(resolution));
          runners.run(command, work, processLog, 1);
          return path;
        }));
      }
      runners.await(parts.getFirst());
      emitStage(processLog, stages, "zoomify", 1.0d / resolutions.size(), "Generated resolution " + resolutions.getFirst());
      HDF5LibraryInitializer.initializeHDF5Library();
      final long output = H5.H5Fopen(combined.toString(), HDF5Constants.H5F_ACC_RDWR, HDF5Constants.H5P_DEFAULT);
      try {
        for (int index = 1; index < resolutions.size(); index++) {
          final var file = runners.await(parts.get(index));
          final long resolution = resolutions.get(index);
          final long source = H5.H5Fopen(file.toString(), HDF5Constants.H5F_ACC_RDONLY, HDF5Constants.H5P_DEFAULT);
          try {
            // JHDF5's root copy copies only children. The Cooler root attributes belong to the copied resolution.
            H5.H5Ocopy(source, "/", output, "/resolutions/" + resolution,
              HDF5Constants.H5P_DEFAULT, HDF5Constants.H5P_DEFAULT);
          } finally {
            H5.H5Fclose(source);
          }
          Files.delete(file);
          emitStage(processLog, stages, "zoomify", (index + 1.0d) / resolutions.size(), "Generated resolution " + resolution);
        }
      } finally {
        H5.H5Fclose(output);
      }
    }
  }

  static void zoomifyForExport(Path baseCooler, long base, Path output, List<Long> requested,
                               ConversionOptions options, ExternalToolchainManager.ResolvedToolchain toolchain,
                               Path work, Consumer<String> logger, Consumer<Process> processSink,
                               BooleanSupplier cancelled) throws Exception {
    final var stages = List.of(new StageDefinition("zoomify", "Build requested Cooler resolutions", 1.0d));
    final boolean single = isSingleResolutionCooler(output);
    final var coarser = requested.stream().filter(resolution -> resolution > base).toList();
    emitStage(logger, stages, "zoomify", 0.0d, "Building requested resolutions");
    if (!single && coarser.size() > 1 && normalizeParallelism(options.parallelism()) > 1) {
      try {
        zoomifyExplicitResolutions(baseCooler.toString(), base, output, coarser, options, toolchain, work,
          stages, logger, processSink, cancelled);
        emitStage(logger, stages, "zoomify", 1.0d, "Built requested resolutions");
        return;
      } catch (RuntimeException | IOException failure) {
        checkCancelled(cancelled);
        logger.accept("WARNING: Independent Cooler coarsening failed. Retrying with one hictk zoomify command. "
          + failure.getMessage());
        Files.deleteIfExists(output);
      }
    }
    final var command = new ArrayList<>(List.of(Objects.requireNonNull(toolchain.hictkCommand()).toString(),
      "zoomify", baseCooler.toString(), output.toString(), "--force",
      "--threads", Integer.toString(normalizeParallelism(options.parallelism())),
      "--compression-lvl", Integer.toString(normalizeHictkCompressionLevel(options.compressionLevel()))));
    command.add(single ? "--no-copy-base-resolution" : "--copy-base-resolution");
    if (requested.isEmpty()) {
      command.add("--nice-steps");
    } else {
      command.add("--resolutions");
      if (!single) {
        command.add(Long.toString(base));
      }
      coarser.stream().map(String::valueOf).forEach(command::add);
    }
    final var progress = new ZoomifyProgressState(requested.size());
    runStreamingCommand(command, work, logger, line -> {
      logger.accept(line);
      progress.onLogLine(line).ifPresent(detail -> emitStage(logger, stages, "zoomify", progress.progress(), detail));
    }, processSink, cancelled);
    emitStage(logger, stages, "zoomify", 1.0d, "Built requested resolutions");
  }

  static void validateCoolerForExport(Path output, ExternalToolchainManager.ResolvedToolchain toolchain,
                                      Consumer<String> logger, Consumer<Process> processSink,
                                      BooleanSupplier cancelled) throws Exception {
    runStreamingCommand(List.of(Objects.requireNonNull(toolchain.hictkCommand()).toString(), "validate", output.toString()),
      output.toAbsolutePath().getParent(), logger, logger, processSink, cancelled);
  }

  public void convertCoolerToHictWithPyramid(final @NotNull ConversionOptions options,
                                             final @NotNull ExternalToolchainManager.ResolvedToolchain toolchain,
                                             final @NotNull Consumer<String> logger,
                                             final @NotNull Consumer<Process> processSink,
                                             final @NotNull BooleanSupplier cancellationRequested) throws Exception {
    if (toolchain.hictkCommand() == null) {
      throw new IllegalStateException("hictk command is not available");
    }
    final var stagePlan = List.of(
      new StageDefinition("metadata", "Inspect input Cooler metadata", 0.08d),
      new StageDefinition("extract_base", "Prepare finest .cool base", 0.12d),
      new StageDefinition("zoomify", "Build .mcool pyramid", 0.25d),
      new StageDefinition("balance", "Balance generated .mcool resolutions", 0.15d),
      new StageDefinition("import_hict", "Import .mcool into HiCT", 0.40d)
    );

    logger.accept("HICT_TOOLCHAIN source=" + toolchain.source() + " platform=" + toolchain.platform());
    final var tmpDirectory = Files.createTempDirectory("hict-mcool-pyramid-pipeline-");
    try (final var input = stageHictkInput(options.inputPath())) {
      emitStage(logger, stagePlan, "metadata", 0.0d, "Reading Cooler metadata");
      final var metadata = readMetadata(input.path(), toolchain, processSink, cancellationRequested);
      final var baseResolution = metadata.resolutions().stream().mapToLong(Long::longValue).min()
        .orElseThrow(() -> new IllegalStateException("No input resolutions were resolved for " + options.inputPath().getFileName()));
      final var requestedPyramidResolutions = resolvePyramidTargetResolutions(options.resolutions(), metadata.resolutions());
      emitStage(
        logger,
        stagePlan,
        "metadata",
        1.0d,
        "Resolved finest resolution " + baseResolution + " from " + metadata.resolutions().size() + " input resolution(s)"
      );

      final boolean singleResolution = isSingleResolutionCooler(options.inputPath());
      if (!options.buildResolutionPyramid()) {
        emitStage(logger, stagePlan, "extract_base", 0.0d, "Preparing Cooler file for balanced import");
        final var preparedName = input.path().equals(options.inputPath()) ? input.path().getFileName().toString()
          : singleResolution ? "prepared.cool" : "prepared.mcool";
        final var preparedCoolerPath = tmpDirectory.resolve(preparedName);
        Files.copy(options.inputPath(), preparedCoolerPath, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
        emitStage(logger, stagePlan, "extract_base", 1.0d, "Prepared Cooler file " + preparedCoolerPath.getFileName());
        emitStage(logger, stagePlan, "zoomify", 1.0d, "Resolution pyramid generation disabled");
        if (options.balanceInputCoolers()) {
          balanceMissingCoolerWeights(
            preparedCoolerPath,
            metadata.resolutions(),
            toolchain,
            tmpDirectory,
            stagePlan,
            logger,
            processSink,
            cancellationRequested,
            options
          );
        } else {
          emitStage(logger, stagePlan, "balance", 1.0d, "Input Cooler balancing disabled");
        }
        importPreparedCoolerToHict(options, preparedCoolerPath, metadata.resolutions(), logger, stagePlan);
        emitStage(logger, stagePlan, "import_hict", 1.0d, "Created " + options.outputPath().getFileName());
        return;
      }

      emitStage(logger, stagePlan, "extract_base", 0.0d, "Preparing base .cool at resolution " + baseResolution);
      final var baseCoolUri = coolerUriForResolution(input.path(), baseResolution, singleResolution);
      emitStage(logger, stagePlan, "extract_base", 1.0d, "Using input Cooler group " + baseCoolUri);

      final var generatedMcoolPath = tmpDirectory.resolve(stripSuffix(input.path().getFileName().toString()) + ".pyramid.mcool");
      emitStage(logger, stagePlan, "zoomify", 0.0d, "Zoomifying base .cool to .mcool");
      final var automaticPyramid = options.resolutions() == null || options.resolutions().isEmpty();
      final var zoomifyState = new ZoomifyProgressState(automaticPyramid ? 0 : requestedPyramidResolutions.size());
      final var zoomifyCommand = new ArrayList<String>();
      zoomifyCommand.add(Objects.requireNonNull(toolchain.hictkCommand()).toString());
      zoomifyCommand.add("zoomify");
      zoomifyCommand.add(baseCoolUri);
      zoomifyCommand.add(generatedMcoolPath.toString());
      zoomifyCommand.add("--force");
      zoomifyCommand.add("--threads");
      zoomifyCommand.add(Integer.toString(normalizeParallelism(options.parallelism())));
      zoomifyCommand.add("--compression-lvl");
      zoomifyCommand.add(Integer.toString(normalizeHictkCompressionLevel(options.compressionLevel())));
      if (automaticPyramid) {
        zoomifyCommand.add("--nice-steps");
        zoomifyCommand.add("--copy-base-resolution");
      } else {
        zoomifyCommand.add("--resolutions");
        requestedPyramidResolutions.stream().map(String::valueOf).forEach(zoomifyCommand::add);
      }
      final var coarser = requestedPyramidResolutions.stream().filter(value -> value > baseResolution).toList();
      List<Long> generatedResolutions = null;
      if (options.engine() == ConversionOptions.Engine.AUTO && !automaticPyramid && options.parallelism() > 1
        && coarser.size() > 1 && coarser.stream().allMatch(value -> value % baseResolution == 0)) {
        try {
          zoomifyExplicitResolutions(baseCoolUri, baseResolution, generatedMcoolPath, coarser, options, toolchain, tmpDirectory,
            stagePlan, logger, processSink, cancellationRequested);
          final var available = readMetadata(generatedMcoolPath, toolchain, processSink, cancellationRequested).resolutions();
          if (!available.equals(requestedPyramidResolutions)) {
            throw new IllegalStateException("Generated resolutions differ from the requested Cooler pyramid");
          }
          generatedResolutions = available;
        } catch (RuntimeException | IOException failure) {
          logger.accept("WARNING: Independent Cooler coarsening failed. Retrying with one hictk zoomify command. "
            + failure.getMessage());
          Files.deleteIfExists(generatedMcoolPath);
        }
      }
      if (generatedResolutions == null) {
        runStreamingCommand(
          zoomifyCommand,
          tmpDirectory,
          logger,
          line -> {
            logger.accept(line);
            zoomifyState.onLogLine(line).ifPresent(detail -> emitStage(
              logger,
              stagePlan,
              "zoomify",
              zoomifyState.progress(),
              detail
            ));
          },
          processSink,
          cancellationRequested
        );
        generatedResolutions = readMetadata(generatedMcoolPath, toolchain, processSink, cancellationRequested).resolutions();
      }
      ensureRequestedPyramidWasGenerated(metadata.resolutions(), generatedResolutions, options.inputPath());
      generatedResolutions = preserveInputCoolerResolutions(input.path(), generatedMcoolPath,
        metadata.resolutions(), generatedResolutions, singleResolution, automaticPyramid, cancellationRequested);
      emitStage(logger, stagePlan, "zoomify", 1.0d, "Generated " + generatedResolutions.size() + " resolution(s)");

      if (options.balanceInputCoolers()) {
        balanceMissingCoolerWeights(
          generatedMcoolPath,
          generatedResolutions,
          toolchain,
          tmpDirectory,
          stagePlan,
          logger,
          processSink,
          cancellationRequested,
          options
        );
      } else {
        emitStage(logger, stagePlan, "balance", 1.0d, "Generated Cooler balancing disabled");
      }

      importPreparedCoolerToHict(options, generatedMcoolPath, generatedResolutions, logger, stagePlan);
      emitStage(logger, stagePlan, "import_hict", 1.0d, "Created " + options.outputPath().getFileName());
    } finally {
      processSink.accept(null);
      deleteRecursively(tmpDirectory);
    }
  }

  static List<Long> preserveInputCoolerResolutions(Path input, Path prepared, List<Long> originalResolutions,
      List<Long> generatedResolutions, boolean single, boolean keepAllOriginal, BooleanSupplier cancelled) throws InterruptedException {
    HDF5LibraryInitializer.initializeHDF5Library();
    final var resolutions = new java.util.TreeSet<>(generatedResolutions);
    try (final var source = HDF5Factory.openForReading(input.toFile());
         final var output = HDF5Factory.open(prepared.toFile())) {
      for (final long resolution : originalResolutions) {
        checkCancelled(cancelled);
        final var target = "/resolutions/" + resolution;
        if (!resolutions.contains(resolution)) {
          if (keepAllOriginal && !single) {
            source.object().copy(target, output, target);
            resolutions.add(resolution);
          }
          continue;
        }
        final var original = single ? "" : target;
        final var originalWeights = original + "/bins/weight";
        if (!source.object().isDataSet(originalWeights)) continue;
        final long count = source.object().getDataSetInformation(originalWeights).getDimensions()[0];
        final long preparedCount = output.object().getDataSetInformation(target + "/bins/start").getDimensions()[0];
        if (count != preparedCount
            || !java.util.Arrays.equals(source.string().readArray(original + "/chroms/name"), output.string().readArray(target + "/chroms/name"))
            || !java.util.Arrays.equals(source.int64().readArray(original + "/indexes/chrom_offset"), output.int64().readArray(target + "/indexes/chrom_offset"))) {
          throw new IllegalStateException("Cannot preserve source Cooler weights: the bin layout changed at resolution " + resolution);
        }
        final var preparedWeights = target + "/bins/weight";
        if (output.object().exists(preparedWeights)) output.object().delete(preparedWeights);
        final int chunk = (int) Math.max(1, Math.min(65536, count));
        output.float64().createArray(preparedWeights, count, chunk, ch.systemsx.cisd.hdf5.HDF5FloatStorageFeatures.createDeflation(1));
        for (long offset = 0; offset < count; offset += chunk) {
          checkCancelled(cancelled);
          final int size = (int) Math.min(chunk, count - offset);
          for (final var column : List.of("/bins/start", "/bins/end")) {
            if (!java.util.Arrays.equals(source.int64().readArrayBlockWithOffset(original + column, size, offset),
                output.int64().readArrayBlockWithOffset(target + column, size, offset))) {
              throw new IllegalStateException("Cannot preserve source Cooler weights: the bin order changed at resolution " + resolution);
            }
          }
          final var weights = source.float64().readArrayBlockWithOffset(originalWeights, size, offset);
          output.float64().writeArrayBlockWithOffset(preparedWeights, weights, size, offset);
        }
      }
    }
    return List.copyOf(resolutions);
  }

  private void balanceMissingCoolerWeights(Path coolerPath, List<Long> availableResolutions,
      ExternalToolchainManager.ResolvedToolchain toolchain, Path tmpDirectory, List<StageDefinition> stagePlan,
      Consumer<String> logger, Consumer<Process> processSink, BooleanSupplier cancelled, ConversionOptions options) throws Exception {
    HDF5LibraryInitializer.initializeHDF5Library();
    final boolean single = isSingleResolutionCooler(coolerPath);
    final List<Long> missing;
    try (final var reader = HDF5Factory.openForReading(coolerPath.toFile())) {
      missing = availableResolutions.stream().filter(r -> !reader.object().isDataSet(coolerWeightPath(single, r))).toList();
    }
    if (missing.isEmpty()) {
      emitStage(logger, stagePlan, "balance", 1.0d, "Kept existing Cooler weights at all resolutions");
      return;
    }
    balanceCoolerResolutions(coolerPath, missing, toolchain, tmpDirectory, stagePlan, logger, processSink, cancelled, options);
    try (final var writer = HDF5Factory.open(coolerPath.toFile())) {
      for (final long resolution : missing) {
        checkCancelled(cancelled);
        final var path = coolerWeightPath(single, resolution);
        if (writer.object().isDataSet(path) && !hasUsableCoolerWeights(writer, path)) {
          writer.object().delete(path);
          logger.accept("WARNING: ICE produced no usable weights at resolution " + resolution + "; using raw contacts at this resolution.");
        }
      }
    }
  }

  private static String coolerWeightPath(boolean single, long resolution) {
    return (single ? "" : "/resolutions/" + resolution) + "/bins/weight";
  }

  static boolean hasUsableCoolerWeights(IHDF5Reader reader, String path) {
    final long count = reader.object().getDataSetInformation(path).getDimensions()[0];
    for (long offset = 0; offset < count; offset += 65536) {
      final int size = (int) Math.min(65536, count - offset);
      for (final double weight : reader.float64().readArrayBlockWithOffset(path, size, offset)) {
        if (Double.isFinite(weight) && weight > 0) return true;
      }
    }
    return false;
  }

  private void balanceCoolerResolutions(final @NotNull Path coolerPath,
                                        final @NotNull List<Long> resolutions,
                                        final @NotNull ExternalToolchainManager.ResolvedToolchain toolchain,
                                        final @NotNull Path tmpDirectory,
                                        final @NotNull List<StageDefinition> stagePlan,
                                        final @NotNull Consumer<String> logger,
                                        final @NotNull Consumer<Process> processSink,
                                        final @NotNull BooleanSupplier cancellationRequested,
                                        final ConversionOptions options) throws Exception {
    final int parallelism = options.parallelism();
    if (options.engine() == ConversionOptions.Engine.AUTO && resolutions.size() > 1 && parallelism > 1
      && ConversionResources.parallelHeapAvailable()) {
      final var resources = ConversionResources.forImport(parallelism, logger);
      if (resources.budgetBytes() > BALANCE_PROCESS_RESERVE + BALANCE_BYTES_PER_PIXEL) {
        balanceCoolersInParallel(coolerPath, resolutions, toolchain, tmpDirectory, stagePlan, logger,
          processSink, cancellationRequested, resources);
        return;
      }
    }
    emitStage(logger, stagePlan, "balance", 0.0d, "Balancing " + resolutions.size() + " Cooler resolution(s)");
    for (int i = 0; i < resolutions.size(); i++) {
      checkCancelled(cancellationRequested);
      final var resolution = resolutions.get(i);
      emitStage(logger, stagePlan, "balance", i / (double) resolutions.size(), "Balancing resolution " + resolution);
      try {
        runStreamingCommand(
          List.of(
            Objects.requireNonNull(toolchain.hictkCommand()).toString(),
            "balance",
            "ice",
            "--force",
            "--threads",
            Integer.toString(normalizeParallelism(parallelism)),
            "--tmpdir",
            tmpDirectory.toString(),
            "--ignore-diags",
            "2",
            coolerUriForResolution(coolerPath, resolution)
          ),
          tmpDirectory,
          logger,
          logger::accept,
          processSink,
          cancellationRequested
        );
      } catch (IllegalStateException balanceFailure) {
        logger.accept("WARNING: hictk balance failed for resolution " + resolution + "; keeping unbalanced pixels. " + balanceFailure.getMessage());
      }
      emitStage(logger, stagePlan, "balance", (i + 1) / (double) resolutions.size(), "Processed balance for resolution " + resolution);
    }
  }

  private static void balanceCoolersInParallel(Path coolerPath, List<Long> resolutions,
                                                ExternalToolchainManager.ResolvedToolchain toolchain, Path work,
                                                List<StageDefinition> stages, Consumer<String> logConsumer,
                                                Consumer<Process> processSink, BooleanSupplier cancelled,
                                                ConversionResources resources) throws Exception {
    balanceCoolersInParallel(coolerPath, resolutions, toolchain, work, stages, logConsumer, processSink, cancelled,
      resources, ConversionOptions.Balancing.ICE, false);
  }

  private static void balanceCoolersInParallel(Path coolerPath, List<Long> resolutions,
                                                ExternalToolchainManager.ResolvedToolchain toolchain, Path work,
                                                List<StageDefinition> stages, Consumer<String> logConsumer,
                                                Consumer<Process> processSink, BooleanSupplier cancelled,
                                                ConversionResources resources, ConversionOptions.Balancing balancing,
                                                boolean export) throws Exception {
    final Consumer<String> logger = line -> {
      synchronized (logConsumer) {
        logConsumer.accept(line);
      }
    };
    final int memorySlots = (int) Math.clamp(resources.budgetBytes() / (2 * BALANCE_PROCESS_RESERVE), 1, 24);
    final int workers = Math.min(Math.min(resources.threads(), memorySlots), resolutions.size());
    final int threadsPerProcess = Math.max(1, Math.min(resources.threads(), 24) / workers);
    final var jobs = new ArrayList<BalanceJob>(resolutions.size());
    HDF5LibraryInitializer.initializeHDF5Library();
    emitStage(logger, stages, "balance", 0.0d, "Preparing " + resolutions.size() + " independent resolutions for balancing");
    // The original Cooler stays closed while hictk writes to the independent files.
    // Copy groups at the same paths so existing absolute links still resolve.
    try (final var input = HDF5Factory.openForReading(coolerPath.toFile())) {
      for (final long resolution : resolutions) {
        checkCancelled(cancelled);
        final var group = "/resolutions/" + resolution;
        final long pixels = input.object().getDataSetInformation(group + "/pixels/count").getDimensions()[0];
        final var directory = Files.createDirectory(work.resolve("balance-" + resolution));
        final var file = directory.resolve("input.mcool");
        try (final var staged = HDF5Factory.open(file.toFile())) {
          staged.object().createGroup("/resolutions");
          input.object().copy(group, staged, group);
        }
        jobs.add(new BalanceJob(resolution, group, file, pixels));
      }
    }

    final var results = new ArrayList<Future<Boolean>>(jobs.size());
    try (var memory = new MemoryGovernor(resources, logger);
         var runners = new ParallelHictk(workers, processSink, cancelled)) {
      for (final var job : jobs) {
        results.add(runners.submit(() -> {
          final long requested = Math.multiplyExact(job.pixels(), BALANCE_BYTES_PER_PIXEL);
          final long available = resources.budgetBytes() - BALANCE_PROCESS_RESERVE;
          final boolean inMemory = requested <= available;
          final long pixelsPerChunk = Math.max(1, Math.min(10_000_000L, (available / workers) / BALANCE_BYTES_PER_PIXEL));
          final long admitted = BALANCE_PROCESS_RESERVE + (inMemory ? requested : pixelsPerChunk * BALANCE_BYTES_PER_PIXEL);
          try (var lease = memory.acquire(Math.max(1, admitted), runners::stopped)) {
            final var command = balanceCommand(toolchain, balancing, job.file() + "::" + job.group(),
              job.file().getParent(), threadsPerProcess, inMemory, pixelsPerChunk, export);
            try {
              runners.run(command, job.file().getParent(), logger, threadsPerProcess);
              return true;
            } catch (IllegalStateException failure) {
              if (export) {
                throw failure;
              }
              logger.accept("WARNING: hictk balance failed for resolution " + job.resolution()
                + "; keeping unbalanced pixels. " + failure.getMessage());
              return false;
            }
          }
        }));
      }
      try (final var output = HDF5Factory.open(coolerPath.toFile())) {
        for (int index = 0; index < jobs.size(); index++) {
          final var job = jobs.get(index);
          if (runners.await(results.get(index))) {
            final var bins = job.group() + "/bins";
            try (final var balanced = HDF5Factory.openForReading(job.file().toFile())) {
              output.object().delete(bins);
              balanced.object().copy(bins, output, bins);
            }
            if (export) {
              output.string().setAttr(job.group(), ru.itmo.ctlab.hict.hict_library.chunkedfile.SourceMetadata.WEIGHTS, "PRESENT");
            }
          }
          deleteRecursively(job.file().getParent());
          emitStage(logger, stages, "balance", (index + 1.0d) / jobs.size(),
            "Processed balance for resolution " + job.resolution());
        }
      }
    }
  }

  private static List<String> balanceCommand(ExternalToolchainManager.ResolvedToolchain toolchain,
                                              ConversionOptions.Balancing method, String uri, Path work,
                                              int threads, boolean inMemory, long pixelsPerChunk,
                                              boolean createWeightLink) {
    final var command = new ArrayList<>(List.of(
      Objects.requireNonNull(toolchain.hictkCommand()).toString(), "balance", method.name().toLowerCase(Locale.ROOT),
      "--force"));
    if (method == ConversionOptions.Balancing.ICE) {
      command.addAll(List.of("--ignore-diags", "2"));
    }
    if (method != ConversionOptions.Balancing.VC) {
      command.addAll(List.of("--threads", Integer.toString(threads), "--tmpdir", work.toString()));
      if (inMemory) {
        command.add("--in-memory");
      } else {
        command.addAll(List.of("--chunk-size", Long.toString(pixelsPerChunk)));
      }
    }
    if (createWeightLink) {
      command.add("--create-weight-link");
    }
    command.add(uri);
    return command;
  }

  static void balanceExportedCooler(Path cooler, List<Long> resolutions, ConversionOptions.Balancing method,
                                     ExternalToolchainManager.ResolvedToolchain toolchain,
                                     Path work, Consumer<String> logger, Consumer<Process> processSink,
                                     BooleanSupplier cancelled, ConversionResources resources) throws Exception {
    if (method == ConversionOptions.Balancing.NONE || resolutions.isEmpty()) {
      return;
    }
    final var stages = List.of(new StageDefinition("balance", "Balance output Cooler resolutions", 1.0d));
    if (!isSingleResolutionCooler(cooler)) {
      balanceCoolersInParallel(cooler, resolutions, toolchain, work, stages, logger, processSink, cancelled,
        resources, method, true);
      return;
    }
    final long pixels;
    try (var input = HDF5Factory.openForReading(cooler.toFile())) {
      pixels = input.object().getDataSetInformation("/pixels/count").getDimensions()[0];
    }
    final int threads = Math.min(24, resources.threads());
    final long contentBudget = Math.max(1, resources.budgetBytes() - BALANCE_PROCESS_RESERVE);
    final long batch = Math.max(1, Math.min(10_000_000L, contentBudget / BALANCE_BYTES_PER_PIXEL));
    emitStage(logger, stages, "balance", 0.0d, "Balancing resolution " + resolutions.getFirst());
    runStreamingCommand(balanceCommand(toolchain, method, cooler.toString(), work, threads,
        pixels <= contentBudget / BALANCE_BYTES_PER_PIXEL, batch, true),
      work, logger, logger, processSink, cancelled, threads);
    try (var output = HDF5Factory.open(cooler.toFile())) {
      output.string().setAttr("/", ru.itmo.ctlab.hict.hict_library.chunkedfile.SourceMetadata.WEIGHTS, "PRESENT");
    }
    emitStage(logger, stages, "balance", 1.0d, "Balanced resolution " + resolutions.getFirst());
  }

  private static final class ParallelHictk implements AutoCloseable {
    private final ExecutorService workers;
    private final ConcurrentHashMap<Thread, Process> live = new ConcurrentHashMap<>();
    private final Consumer<Process> processSink;
    private final BooleanSupplier cancelled;

    private ParallelHictk(int workers, Consumer<Process> processSink, BooleanSupplier cancelled) {
      this.workers = Executors.newFixedThreadPool(workers);
      this.processSink = processSink;
      this.cancelled = cancelled;
    }

    private boolean stopped() {
      return cancelled.getAsBoolean() || Thread.currentThread().isInterrupted();
    }

    private <T> Future<T> submit(Callable<T> job) {
      return workers.submit(job);
    }

    private void run(List<String> command, Path work, Consumer<String> logger, int maximumThreads)
      throws Exception {
      runStreamingCommand(command, work, logger, logger, process -> {
        if (process == null) {
          live.remove(Thread.currentThread());
        } else {
          live.put(Thread.currentThread(), process);
        }
        processSink.accept(live.values().stream().findFirst().orElse(null));
      }, this::stopped, maximumThreads);
    }

    private <T> T await(Future<T> result) throws Exception {
      while (true) {
        checkCancelled(this::stopped);
        try {
          return result.get(100, TimeUnit.MILLISECONDS);
        } catch (TimeoutException ignored) {
          // Keep cancellation responsive even when an external tool is silent.
        } catch (ExecutionException failure) {
          if (failure.getCause() instanceof Exception exception) {
            throw exception;
          }
          throw new IllegalStateException("Parallel hictk command failed", failure.getCause());
        }
      }
    }

    @Override
    public void close() {
      workers.shutdownNow();
      // Interrupting a worker does not wake a blocked process stream reader.
      live.values().forEach(Process::destroyForcibly);
      boolean interrupted = Thread.interrupted();
      while (!workers.isTerminated()) {
        try {
          workers.awaitTermination(100, TimeUnit.MILLISECONDS);
        } catch (InterruptedException ignored) {
          interrupted = true;
        }
        live.values().forEach(Process::destroyForcibly);
      }
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
      processSink.accept(null);
    }
  }

  private record BalanceJob(long resolution, String group, Path file, long pixels) {
  }

  private void importPreparedCoolerToHict(final @NotNull ConversionOptions options,
                                          final @NotNull Path coolerPath,
                                          final @NotNull List<Long> resolutions,
                                          final @NotNull Consumer<String> logger,
                                          final @NotNull List<StageDefinition> stagePlan) {
    emitStage(logger, stagePlan, "import_hict", 0.0d, "Importing prepared Cooler into HiCT");
    new McoolToHictConverter().convert(
      new ConversionOptions(
        coolerPath,
        options.outputPath(),
        resolutions,
        options.chunkSize(),
        options.compressionLevel(),
        options.compressionAlgorithm(),
        options.agpPath(),
        false,
        options.parallelism(),
        true,
        false,
        false,
        false,
        ConversionOptions.ExportMode.AUTO,
        false,
        options.engine()
      ),
      createWrappedImportLogger(logger, stagePlan, "import_hict")
    );
    ru.itmo.ctlab.hict.hict_library.chunkedfile.ApproximationProvenance.copyOriginalInput(
      options.inputPath(), options.outputPath(), resolutions);
  }

  private static @NotNull String resolveHicImportAgpPath(final @NotNull ConversionOptions options,
                                                         final @NotNull Path mcoolPath,
                                                         final @NotNull List<Long> resolutions,
                                                         final @NotNull Path tmpDirectory,
                                                         final @NotNull Consumer<String> logger) throws IOException {
    if (!ConversionOptions.NO_AGP.equals(options.agpPath())) {
      return options.agpPath();
    }
    final var syntheticAgp = tmpDirectory.resolve(stripSuffix(options.inputPath().getFileName().toString()) + ".sealed-singleton.agp");
    createSingletonScaffoldAgpFromCooler(mcoolPath, resolutions, syntheticAgp, logger);
    return syntheticAgp.toString();
  }

  private static void createSingletonScaffoldAgpFromCooler(final @NotNull Path coolerPath,
                                                           final @NotNull List<Long> resolutions,
                                                           final @NotNull Path outputPath,
                                                           final @NotNull Consumer<String> logger) throws IOException {
    final var finestResolution = resolutions.stream()
      .mapToLong(Long::longValue)
      .min()
      .orElseThrow(() -> new IllegalArgumentException("No resolutions available for sealed .hic assembly synthesis"));
    HDF5LibraryInitializer.initializeHDF5Library();
    try (final var reader = HDF5Factory.openForReading(coolerPath.toFile())) {
      final var chromsRoot = resolveCoolerChromsRoot(reader, finestResolution);
      writeSingletonScaffoldAgp(
        outputPath,
        reader.string().readArray(chromsRoot + "/name"),
        reader.int64().readArray(chromsRoot + "/length")
      );
    }
    logger.accept("HICT_ASSEMBLY synthesized singleton scaffolds for sealed .hic import: " + outputPath);
  }

  private static @NotNull String resolveCoolerChromsRoot(final @NotNull IHDF5Reader reader, final long resolution) {
    final var perResolution = "/resolutions/" + resolution + "/chroms";
    if (reader.object().isGroup(perResolution)
      && reader.object().isDataSet(perResolution + "/name")
      && reader.object().isDataSet(perResolution + "/length")) {
      return perResolution;
    }
    final var global = "/chroms";
    if (reader.object().isGroup(global)
      && reader.object().isDataSet(global + "/name")
      && reader.object().isDataSet(global + "/length")) {
      return global;
    }
    throw new IllegalStateException("Cannot resolve Cooler chromosome metadata for resolution " + resolution);
  }

  static @NotNull Path writeSingletonScaffoldAgp(final @NotNull Path outputPath,
                                                 final String @NotNull [] chromNames,
                                                 final long @NotNull [] chromLengths) throws IOException {
    if (chromNames.length != chromLengths.length) {
      throw new IllegalArgumentException("Chromosome names and lengths have different sizes");
    }
    final var lines = new ArrayList<String>(chromNames.length);
    for (int i = 0; i < chromNames.length; i++) {
      final var name = chromNames[i] == null ? "" : chromNames[i].trim();
      final var length = chromLengths[i];
      if (name.isBlank() || length <= 0L) {
        continue;
      }
      lines.add(name + "\t1\t" + length + "\t1\tW\t" + name + "\t1\t" + length + "\t+");
    }
    if (lines.isEmpty()) {
      throw new IllegalArgumentException("Cannot synthesize AGP from empty chromosome metadata");
    }
    Files.write(outputPath, lines, StandardCharsets.UTF_8);
    return outputPath;
  }

  private static @NotNull String coolerUriForResolution(final @NotNull Path coolerPath, final long resolution) {
    return coolerUriForResolution(coolerPath, resolution, isSingleResolutionCooler(coolerPath));
  }

  private static String coolerUriForResolution(Path coolerPath, long resolution, boolean singleResolution) {
    return singleResolution ? coolerPath.toString()
      : coolerPath + "::/resolutions/" + resolution;
  }

  private @NotNull HicMetadata readMetadata(final @NotNull Path inputPath,
                                            final @NotNull ExternalToolchainManager.ResolvedToolchain toolchain,
                                            final @NotNull Consumer<Process> processSink,
                                            final @NotNull BooleanSupplier cancellationRequested) throws Exception {
    final var command = List.of(
      Objects.requireNonNull(toolchain.hictkCommand()).toString(),
      "metadata",
      inputPath.toString(),
      "--output-format",
      "json"
    );
    final var output = runCollectingCommand(command, inputPath.getParent(), processSink, cancellationRequested);
    final var json = new JsonObject(output);
    final var resolutionsJson = json.getJsonArray("resolutions", new JsonArray());
    final var resolutions = new ArrayList<Long>(resolutionsJson.size());
    for (int i = 0; i < resolutionsJson.size(); i++) {
      final var value = resolutionsJson.getValue(i);
      if (value instanceof Number number) {
        resolutions.add(number.longValue());
      }
    }
    if (resolutions.isEmpty()) {
      final var binSize = json.getValue("bin-size");
      if (binSize instanceof Number number && number.longValue() > 0L) {
        resolutions.add(number.longValue());
      }
    }
    if (resolutions.isEmpty()) {
      throw new IllegalStateException("hictk metadata did not return any resolutions for " + inputPath.getFileName());
    }
    resolutions.sort(Comparator.naturalOrder());
    return new HicMetadata(resolutions, json.getString("assembly", ""));
  }

  private static @NotNull HictkLoadOptions resolveLoadOptions(final @NotNull ConversionDirection direction,
                                                              final @NotNull Path inputPath,
                                                              final @NotNull HictkLoadOptions requested,
                                                              final @NotNull Path tmpDirectory) throws IOException {
    if (direction == ConversionDirection.PAIRS_TO_HICT) {
      if (requested.binTablePath() != null) {
        if (requested.binSize() != null || requested.chromSizesPath() != null)
          throw new IllegalArgumentException("Choose a bin table or a fixed bin size for pairs conversion.");
        return requested;
      }
      // 4DN pairs contain chromosome lengths but have no native bin resolution.
      final long size = requested.binSize() == null ? 1000L : requirePositiveBinSize(requested.binSize(), direction);
      return new HictkLoadOptions(null, requested.chromSizesPath(), size, requested.oneBased(), requested.countAsFloat());
    }
    final var binTable = requested.binTablePath() != null
      ? requested.binTablePath()
      : discoverSibling(inputPath, List.of(".bed", ".bins.bed", ".bin_table.bed"));
    final var chromSizes = requested.chromSizesPath() != null
      ? requested.chromSizesPath()
      : discoverSibling(inputPath, List.of(".chrom.sizes", ".chromsizes", ".chrom_sizes.txt"));
    final var binSize = requested.binSize();

    return switch (direction) {
      case HICPRO_MATRIX_TO_HICT -> {
        final var geometry = bedToChromSizes(
          requireRegularPath(
            binTable,
            "Hi-C Pro .matrix conversion requires the matching BED3+ bin table. Select it explicitly or place a same-stem .bed file next to the .matrix file."
          ),
          tmpDirectory
        );
        yield new HictkLoadOptions(null, geometry.chromSizesPath(), geometry.binSize(), true, requested.countAsFloat());
      }
      case COO_TO_HICT -> {
        if (binTable != null) {
          final var geometry = bedToChromSizes(
            requireRegularPath(binTable, "Selected COO bin table does not exist: " + binTable.getFileName()),
            tmpDirectory
          );
          yield new HictkLoadOptions(null, geometry.chromSizesPath(), geometry.binSize(), requested.oneBased(), requested.countAsFloat());
        }
        if (chromSizes != null && binSize != null && binSize > 0) {
          yield new HictkLoadOptions(null, chromSizes, binSize, requested.oneBased(), requested.countAsFloat());
        }
        final var synthetic = createSyntheticChromSizes(inputPath, tmpDirectory, binSize == null || binSize <= 0 ? 1L : binSize);
        yield new HictkLoadOptions(null, synthetic.chromSizesPath(), synthetic.binSize(), requested.oneBased(), requested.countAsFloat());
      }
      case BG2_TO_HICT, VALIDPAIRS_TO_HICT -> new HictkLoadOptions(
        null,
        requireRegularPath(
          chromSizes,
          direction == ConversionDirection.BG2_TO_HICT
            ? "BEDPE/bedGraph2 conversion requires a .chrom.sizes file and bin size."
            : "validPairs conversion requires a .chrom.sizes file and bin size."
        ),
        requirePositiveBinSize(binSize, direction),
        requested.oneBased(),
        requested.countAsFloat()
      );
      default -> throw new IllegalArgumentException("Unsupported hictk load direction: " + direction.wireName());
    };
  }

  private static @NotNull List<String> buildLoadCommand(final @NotNull ConversionDirection direction,
                                                        final @NotNull ConversionOptions options,
                                                        final @NotNull Path inputPath,
                                                        final @NotNull ExternalToolchainManager.ResolvedToolchain toolchain,
                                                        final @NotNull HictkLoadOptions loadOptions,
                                                        final @NotNull Path baseCoolPath,
                                                        final @NotNull Path tmpDirectory) {
    final var command = new ArrayList<String>();
    command.add(Objects.requireNonNull(toolchain.hictkCommand()).toString());
    command.add("load");
    command.add(inputPath.toString());
    command.add(baseCoolPath.toString());
    command.add("--format");
    command.add(hictkLoadFormat(direction));
    command.add("--output-fmt");
    command.add("cool");
    command.add("--force");
    command.add("--tmpdir");
    command.add(tmpDirectory.toString());
    command.add("--threads");
    command.add(Integer.toString(normalizeParallelism(options.parallelism())));
    command.add("--compression-lvl");
    command.add(Integer.toString(normalizeHictkCompressionLevel(options.compressionLevel())));
    if (loadOptions.binTablePath() != null) {
      command.add("--bin-table");
      command.add(loadOptions.binTablePath().toString());
    }
    if (loadOptions.chromSizesPath() != null) {
      command.add("--chrom-sizes");
      command.add(loadOptions.chromSizesPath().toString());
    }
    if (loadOptions.binSize() != null) {
      command.add("--bin-size");
      command.add(Long.toString(loadOptions.binSize()));
    }
    if (direction == ConversionDirection.HICPRO_MATRIX_TO_HICT || direction == ConversionDirection.COO_TO_HICT || direction == ConversionDirection.BG2_TO_HICT) {
      if (loadOptions.oneBased()) {
        command.add("--one-based");
      } else {
        command.add("--zero-based");
      }
    }
    if (loadOptions.countAsFloat()) {
      command.add("--count-as-float");
    }
    if (direction == ConversionDirection.PAIRS_TO_HICT || direction == ConversionDirection.COO_TO_HICT || direction == ConversionDirection.HICPRO_MATRIX_TO_HICT) {
      command.add("--transpose-lower-triangular-pixels");
    }
    return command;
  }

  private static @NotNull String hictkLoadFormat(final @NotNull ConversionDirection direction) {
    return switch (direction) {
      case HICPRO_MATRIX_TO_HICT, COO_TO_HICT -> "coo";
      case BG2_TO_HICT -> "bg2";
      case PAIRS_TO_HICT -> "4dn";
      case VALIDPAIRS_TO_HICT -> "validpairs";
      default -> throw new IllegalArgumentException("Unsupported hictk load direction: " + direction.wireName());
    };
  }

  private static @NotNull List<Long> resolveLoadTargetResolutions(final @NotNull List<Long> requested,
                                                                  final @NotNull List<Long> loadedResolutions) {
    if (requested == null || requested.isEmpty()) {
      return List.copyOf(loadedResolutions);
    }
    final var baseResolution = loadedResolutions.stream().mapToLong(Long::longValue).min()
      .orElseThrow(() -> new IllegalStateException("hictk load did not create any base resolution"));
    final var out = new ArrayList<Long>();
    out.add(baseResolution);
    requested.stream()
      .filter(value -> value != null && value > 0)
      .sorted()
      .distinct()
      .forEach(value -> {
        if (!out.contains(value)) {
          out.add(value);
        }
      });
    out.sort(Comparator.naturalOrder());
    return List.copyOf(out);
  }

  private static @NotNull String describeLoadOptions(final @NotNull ConversionDirection direction,
                                                     final @NotNull HictkLoadOptions options) {
    final var parts = new ArrayList<String>();
    parts.add("format=" + hictkLoadFormat(direction));
    if (options.binTablePath() != null) {
      parts.add("bin-table=" + options.binTablePath().getFileName());
    }
    if (options.chromSizesPath() != null) {
      parts.add("chrom-sizes=" + options.chromSizesPath().getFileName());
    }
    if (options.binSize() != null) {
      parts.add("bin-size=" + options.binSize());
    }
    return "Resolved " + String.join(", ", parts);
  }

  private static Path discoverSibling(final @NotNull Path inputPath,
                                      final @NotNull List<String> suffixes) {
    final var parent = inputPath.getParent();
    if (parent == null) {
      return null;
    }
    final var base = stripCompressionSuffix(inputPath.getFileName().toString());
    final var stem = stripExtension(base);
    for (final var suffix : suffixes) {
      final var candidate = parent.resolve(stem + suffix);
      if (Files.isRegularFile(candidate)) {
        return candidate;
      }
    }
    for (final var suffix : suffixes) {
      final var candidate = parent.resolve(suffix.startsWith(".") ? suffix.substring(1) : suffix);
      if (Files.isRegularFile(candidate)) {
        return candidate;
      }
    }
    return null;
  }

  private static @NotNull Path requireRegularPath(final Path path,
                                                  final @NotNull String message) {
    if (path == null || !Files.isRegularFile(path)) {
      throw new IllegalArgumentException(message);
    }
    return path;
  }

  private static long requirePositiveBinSize(final Long binSize,
                                             final @NotNull ConversionDirection direction) {
    if (binSize == null || binSize <= 0) {
      throw new IllegalArgumentException(
        direction.wireName() + " requires a positive bin size. Provide binSize in the conversion request."
      );
    }
    return binSize;
  }

  static @NotNull BedLoadGeometry createSyntheticChromSizes(final @NotNull Path inputPath,
                                                            final @NotNull Path tmpDirectory,
                                                            final long binSize) throws IOException {
    if (!isPlainOrGzip(inputPath)) {
      throw new IllegalArgumentException(
        "Generic COO conversion without explicit chrom sizes can only auto-scan plain text or .gz files. "
          + "For .xz/.zst/.bz2 and other compressed COO inputs, provide a .chrom.sizes file and bin size."
      );
    }
    long maxBin = -1L;
    try (final var reader = openTextReader(inputPath)) {
      String line;
      long lineNumber = 0L;
      while ((line = reader.readLine()) != null) {
        lineNumber++;
        final var trimmed = line.trim();
        if (trimmed.isEmpty() || trimmed.startsWith("#")) {
          continue;
        }
        final var tokens = splitInteractionLine(trimmed);
        if (tokens.length < 3) {
          throw new IllegalArgumentException("COO row " + lineNumber + " has fewer than 3 columns");
        }
        final var row = Long.parseLong(tokens[0]);
        final var col = Long.parseLong(tokens[1]);
        if (row < 0 || col < 0) {
          throw new IllegalArgumentException("COO row " + lineNumber + " uses a negative bin index");
        }
        maxBin = Math.max(maxBin, Math.max(row, col));
      }
    }
    if (maxBin < 0) {
      throw new IllegalArgumentException("COO input does not contain any interaction rows");
    }
    final var chromSizes = tmpDirectory.resolve("synthetic-coo.chrom.sizes");
    try (final var writer = Files.newBufferedWriter(chromSizes, StandardCharsets.UTF_8)) {
      writer.write("assembly\t" + ((maxBin + 1L) * binSize));
      writer.newLine();
    }
    return new BedLoadGeometry(chromSizes, binSize);
  }

  private static @NotNull BedLoadGeometry bedToChromSizes(final @NotNull Path bedPath,
                                                          final @NotNull Path tmpDirectory) throws IOException {
    final var chromSizes = new java.util.LinkedHashMap<String, Long>();
    Long binSize = null;
    try (final var reader = Files.newBufferedReader(bedPath, StandardCharsets.UTF_8)) {
      String line;
      long lineNumber = 0L;
      while ((line = reader.readLine()) != null) {
        lineNumber++;
        final var trimmed = line.trim();
        if (trimmed.isEmpty() || trimmed.startsWith("#")) {
          continue;
        }
        final var tokens = trimmed.split("\\s+");
        if (tokens.length < 3) {
          throw new IllegalArgumentException("BED bin table row " + lineNumber + " has fewer than 3 columns");
        }
        final var chrom = tokens[0];
        final var start = Long.parseLong(tokens[1]);
        final var end = Long.parseLong(tokens[2]);
        if (start < 0 || end <= start) {
          throw new IllegalArgumentException("BED bin table row " + lineNumber + " has invalid coordinates");
        }
        final var localBinSize = end - start;
        if (binSize == null) {
          binSize = localBinSize;
        } else if (!binSize.equals(localBinSize) && localBinSize > binSize) {
          throw new IllegalArgumentException("BED bin table must use a fixed bin size; row " + lineNumber + " has width " + localBinSize + " but expected " + binSize);
        }
        chromSizes.merge(chrom, end, Math::max);
      }
    }
    if (chromSizes.isEmpty() || binSize == null || binSize <= 0) {
      throw new IllegalArgumentException("BED bin table does not contain any bins");
    }
    final var chromSizesPath = tmpDirectory.resolve("bed-derived.chrom.sizes");
    try (final var writer = Files.newBufferedWriter(chromSizesPath, StandardCharsets.UTF_8)) {
      for (final var entry : chromSizes.entrySet()) {
        writer.write(entry.getKey() + "\t" + entry.getValue());
        writer.newLine();
      }
    }
    return new BedLoadGeometry(chromSizesPath, binSize);
  }

  private static @NotNull BufferedReader openTextReader(final @NotNull Path inputPath) throws IOException {
    final Reader reader;
    if (inputPath.getFileName().toString().toLowerCase(Locale.ROOT).endsWith(".gz")) {
      reader = new InputStreamReader(new GZIPInputStream(Files.newInputStream(inputPath)), StandardCharsets.UTF_8);
    } else {
      reader = Files.newBufferedReader(inputPath, StandardCharsets.UTF_8);
    }
    return new BufferedReader(reader);
  }

  private static boolean isPlainOrGzip(final @NotNull Path inputPath) {
    final var lowered = inputPath.getFileName().toString().toLowerCase(Locale.ROOT);
    return !lowered.matches(".*\\.(xz|zst|zstd|bz2|lz4|lzo)$");
  }

  private static @NotNull String[] splitInteractionLine(final @NotNull String line) {
    return line.indexOf(',') >= 0 ? line.split("\\s*,\\s*") : line.split("\\s+");
  }

  static @NotNull List<Long> resolveTargetResolutions(final @NotNull List<Long> requested,
                                                      final @NotNull List<Long> available) {
    if (requested == null || requested.isEmpty()) {
      return List.copyOf(available);
    }
    final var availableSet = new LinkedHashSet<>(available);
    final var requestedUnique = requested.stream()
      .filter(availableSet::contains)
      .sorted()
      .distinct()
      .toList();
    if (requestedUnique.isEmpty()) {
      throw new IllegalArgumentException("None of the requested resolutions are available in the input .hic file");
    }
    return requestedUnique;
  }

  static boolean shouldUseAutomaticZoomifyPyramid(final @NotNull List<Long> requested,
                                                 final @NotNull List<Long> targetResolutions) {
    if (requested != null && !requested.isEmpty()) {
      return false;
    }
    return true;
  }

  static @NotNull List<Long> resolvePyramidTargetResolutions(final @NotNull List<Long> requested,
                                                             final @NotNull List<Long> available) {
    final var baseResolution = available.stream().mapToLong(Long::longValue).min()
      .orElseThrow(() -> new IllegalStateException("Input Cooler does not contain any resolutions"));
    if (requested == null || requested.isEmpty()) {
      return List.of(baseResolution);
    }
    final var out = new ArrayList<Long>();
    out.add(baseResolution);
    requested.stream()
      .filter(value -> value != null && value >= baseResolution)
      .sorted()
      .distinct()
      .forEach(value -> {
        if (!out.contains(value)) {
          out.add(value);
        }
      });
    out.sort(Comparator.naturalOrder());
    return List.copyOf(out);
  }

  private static boolean isSingleResolutionCooler(final @NotNull Path inputPath) {
    final var lowered = inputPath.getFileName().toString().toLowerCase(Locale.ROOT);
    return lowered.endsWith(".cool") && !lowered.endsWith(".mcool");
  }

  static void ensureRequestedPyramidWasGenerated(final @NotNull List<Long> inputResolutions,
                                                 final @NotNull List<Long> generatedResolutions,
                                                 final @NotNull Path inputPath) {
    if (inputResolutions.size() <= 1 && generatedResolutions.size() <= 1) {
      throw new IllegalStateException(
        "hictk zoomify was requested for single-resolution Cooler input "
          + inputPath.getFileName()
          + ", but the prepared .mcool still contains only one resolution"
      );
    }
  }

  private @NotNull Consumer<String> createWrappedImportLogger(final @NotNull Consumer<String> logger,
                                                              final @NotNull List<StageDefinition> stagePlan,
                                                              final @NotNull String stageId) {
    return message -> {
      if (message.startsWith("HICT_ENGINE ")) {
        logger.accept(message);
        return;
      }
      final var parsedProgress = tryParseOverallProgress(message);
      if (parsedProgress.isPresent()) {
        emitStage(logger, stagePlan, stageId, parsedProgress.getAsLong() / 100.0d, "Importing .mcool into HiCT");
        logger.accept("IMPORT: " + message);
        return;
      }
      logger.accept("IMPORT: " + message);
    };
  }

  static @NotNull OptionalLong tryParseOverallProgress(final @NotNull String message) {
    final var matcher = INTERNAL_OVERALL_PROGRESS_PATTERN.matcher(message);
    if (!matcher.find()) {
      return OptionalLong.empty();
    }
    return OptionalLong.of(Long.parseLong(matcher.group(1)));
  }

  private static void runStreamingCommand(final @NotNull List<String> command,
                                          final @NotNull Path workingDirectory,
                                          final @NotNull Consumer<String> logger,
                                          final @NotNull Consumer<String> lineObserver,
                                          final @NotNull Consumer<Process> processSink,
                                          final @NotNull BooleanSupplier cancellationRequested) throws Exception {
    runStreamingCommand(command, workingDirectory, logger, lineObserver, processSink,
      cancellationRequested, Integer.MAX_VALUE);
  }

  private static void runStreamingCommand(List<String> command, Path workingDirectory, Consumer<String> logger,
                                          Consumer<String> lineObserver, Consumer<Process> processSink,
                                          BooleanSupplier cancellationRequested, int maximumThreads) throws Exception {
    checkCancelled(cancellationRequested);
    logger.accept("Executing external command: " + String.join(" ", command));
    final var process = new ProcessBuilder(BundledToolThreads.hictk(command, maximumThreads, logger))
      .directory(workingDirectory.toFile())
      .redirectErrorStream(true)
      .start();
    processSink.accept(process);
    final var output = new StringBuilder();
    try (final var reader = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
      String line;
      while ((line = reader.readLine()) != null) {
        if (cancellationRequested.getAsBoolean()) {
          process.destroyForcibly();
          throw new InterruptedException("External conversion was cancelled");
        }
        output.append(line).append(System.lineSeparator());
        lineObserver.accept(line);
      }
    } finally {
      processSink.accept(null);
    }
    final var exitCode = process.waitFor();
    if (exitCode != 0) {
      throw externalCommandFailure(command, exitCode, output.toString());
    }
  }

  private static @NotNull String runCollectingCommand(final @NotNull List<String> command,
                                                      final @NotNull Path workingDirectory,
                                                      final @NotNull Consumer<Process> processSink,
                                                      final @NotNull BooleanSupplier cancellationRequested) throws Exception {
    checkCancelled(cancellationRequested);
    final var process = new ProcessBuilder(command)
      .directory(workingDirectory.toFile())
      .redirectErrorStream(true)
      .start();
    processSink.accept(process);
    final var output = new StringBuilder();
    try (final var reader = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
      String line;
      while ((line = reader.readLine()) != null) {
        if (cancellationRequested.getAsBoolean()) {
          process.destroyForcibly();
          throw new InterruptedException("External conversion was cancelled");
        }
        output.append(line).append(System.lineSeparator());
      }
    } finally {
      processSink.accept(null);
    }
    final var exitCode = process.waitFor();
    if (exitCode != 0) {
      throw externalCommandFailure(command, exitCode, output.toString());
    }
    return output.toString().trim();
  }

  private static @NotNull IllegalStateException externalCommandFailure(final @NotNull List<String> command,
                                                                       final int exitCode,
                                                                       final @NotNull String output) {
    final var message = new StringBuilder()
      .append("External command failed with exit code ")
      .append(exitCode)
      .append(": ")
      .append(String.join(" ", command));
    final var trimmedOutput = output.trim();
    if (!trimmedOutput.isBlank()) {
      message
        .append(System.lineSeparator())
        .append("External command output:")
        .append(System.lineSeparator())
        .append(trimmedOutput);
    }
    return new IllegalStateException(message.toString());
  }

  static void emitStage(final @NotNull Consumer<String> logger,
                                final @NotNull List<StageDefinition> stagePlan,
                                final @NotNull String stageId,
                                final double stageProgress,
                                final @NotNull String detail) {
    final var boundedStageProgress = Math.max(0.0d, Math.min(1.0d, stageProgress));
    double completedWeight = 0.0d;
    final double totalWeight = stagePlan.stream().mapToDouble(StageDefinition::weight).sum();
    double currentWeight = 0.0d;
    int stageIndex = 1;
    for (final var stage : stagePlan) {
      if (stage.id().equals(stageId)) {
        currentWeight = stage.weight();
        break;
      }
      completedWeight += stage.weight();
      stageIndex++;
    }
    final var overall = totalWeight <= 0.0d ? boundedStageProgress : (completedWeight + currentWeight * boundedStageProgress) / totalWeight;
    final var step = stageIndex <= stagePlan.size() ? " step=" + stageIndex + "/" + stagePlan.size() : "";
    logger.accept(
      "HICT_STAGE stage=" + stageId
        + " progress=" + String.format(Locale.ROOT, "%.4f", boundedStageProgress)
        + " overall=" + String.format(Locale.ROOT, "%.4f", overall)
        + step
        + ConversionProgress.timestamp() + " detail=" + sanitizeDetail(detail)
    );
  }

  private static @NotNull String sanitizeDetail(final @NotNull String detail) {
    return detail.replace('\n', ' ').replace('\r', ' ').trim();
  }

  private static void checkCancelled(final @NotNull BooleanSupplier cancellationRequested) throws InterruptedException {
    if (cancellationRequested.getAsBoolean()) {
      throw new InterruptedException("External conversion was cancelled");
    }
  }

  private static int normalizeParallelism(final int parallelism) {
    return ru.itmo.ctlab.hict.hict_library.util.ProcessingThreads.resolve(parallelism, "HICT_CONVERSION_THREADS");
  }

  private static int normalizeHictkCompressionLevel(final int compressionLevel) {
    if (compressionLevel <= 0) {
      return 6;
    }
    return Math.max(1, Math.min(12, compressionLevel));
  }

  private static @NotNull String stripSuffix(final @NotNull String filename) {
    final var lowered = filename.toLowerCase(Locale.ROOT);
    if (lowered.endsWith(".hic")) {
      return filename.substring(0, filename.length() - ".hic".length());
    }
    return stripExtension(stripCompressionSuffix(filename));
  }

  private static @NotNull String stripCompressionSuffix(final @NotNull String filename) {
    return ConversionDirection.stripCompressionSuffix(filename);
  }

  private static @NotNull String stripExtension(final @NotNull String filename) {
    final var dot = filename.lastIndexOf('.');
    if (dot <= 0) {
      return filename;
    }
    return filename.substring(0, dot);
  }

  private static void deleteRecursively(final @NotNull Path root) {
    if (!Files.exists(root)) {
      return;
    }
    try (final var walk = Files.walk(root)) {
      walk.sorted(Comparator.reverseOrder()).forEach(path -> {
        try {
          Files.deleteIfExists(path);
        } catch (final IOException ignored) {
          // Best-effort cleanup only.
        }
      });
    } catch (final IOException ignored) {
      // Best-effort cleanup only.
    }
  }

  record StageDefinition(@NotNull String id, @NotNull String label, double weight) {
  }

  private record HicMetadata(@NotNull List<Long> resolutions, @NotNull String assembly) {
  }

  record BedLoadGeometry(@NotNull Path chromSizesPath, long binSize) {
  }

  static final class ZoomifyProgressState {
    private int plannedResolutions;
    private final LinkedHashSet<Long> startedResolutions = new LinkedHashSet<>();

    ZoomifyProgressState(final int plannedResolutions) {
      this.plannedResolutions = plannedResolutions;
    }

    @NotNull java.util.Optional<String> onLogLine(final @NotNull String line) {
      final var plan = ZOOMIFY_PLAN_PATTERN.matcher(line);
      if (plan.find() && startedResolutions.isEmpty()) {
        plannedResolutions = Integer.parseInt(plan.group(1));
      }
      final var matcher = ZOOMIFY_RESOLUTION_PATTERN.matcher(line);
      if (!matcher.find()) {
        return java.util.Optional.empty();
      }
      final var resolution = Long.parseLong(matcher.group(2));
      this.startedResolutions.add(resolution);
      final var action = matcher.group(1).equalsIgnoreCase("copying") ? "Copying" : "Generating";
      return java.util.Optional.of(action + " resolution " + resolution);
    }

    double progress() {
      if (plannedResolutions <= 0) {
        return 0.0d;
      }
      // A start marker completes the previous level. Only a successful exit
      // completes the final level, even when the tool logs unexpected levels.
      final int completed = Math.max(0, Math.min(plannedResolutions - 1, startedResolutions.size() - 1));
      return completed / (double) plannedResolutions;
    }
  }
}
