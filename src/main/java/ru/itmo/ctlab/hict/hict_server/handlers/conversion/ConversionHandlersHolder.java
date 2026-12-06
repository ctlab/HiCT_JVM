package ru.itmo.ctlab.hict.hict_server.handlers.conversion;

import ch.systemsx.cisd.hdf5.HDF5DataClass;
import ch.systemsx.cisd.hdf5.HDF5Factory;
import ru.itmo.ctlab.hict.hict_server.util.ProcessTree;

import ru.itmo.ctlab.hict.hict_server.jobs.JobArtifacts;

import ru.itmo.ctlab.hict.hict_server.jobs.BackgroundJob;
import ru.itmo.ctlab.hict.hict_server.examples.ExampleConversionContext;

import io.vertx.core.Vertx;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.core.shareddata.LocalMap;
import io.vertx.ext.web.Router;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import org.jetbrains.annotations.NotNull;
import ru.itmo.ctlab.hict.hict_library.assembly.AssemblyLayoutConverter;
import ru.itmo.ctlab.hict.hict_library.converters.ConversionOptions;
import ru.itmo.ctlab.hict.hict_library.converters.HictToMcoolConverter;
import ru.itmo.ctlab.hict.hict_server.HandlersHolder;
import ru.itmo.ctlab.hict.hict_server.concurrent.RequestTaskScheduler;
import ru.itmo.ctlab.hict.hict_server.dto.response.conversion.ConversionJobDTO;
import ru.itmo.ctlab.hict.hict_server.dto.response.conversion.ConversionSubmitResponseDTO;
import ru.itmo.ctlab.hict.hict_server.dto.response.conversion.MatrixExportInfoDTO;
import ru.itmo.ctlab.hict.hict_server.util.cache.FileFingerprintService;
import ru.itmo.ctlab.hict.hict_server.util.cache.MatrixConversionCacheManager;
import ru.itmo.ctlab.hict.hict_server.util.shareable.ShareableWrappers;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.format.DateTimeFormatter;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static ru.itmo.ctlab.hict.hict_server.tools.ConversionCliLauncher.JOB_TOOLCHAIN_PREFIX;
import static ru.itmo.ctlab.hict.hict_library.chunkedfile.util.PathGenerators.getBlockValuesDatasetPath;
import static ru.itmo.ctlab.hict.hict_library.chunkedfile.util.PathGenerators.getContigLengthBpDatasetPath;
import static ru.itmo.ctlab.hict.hict_library.chunkedfile.util.PathGenerators.getDenseBlockDatasetPath;

@Slf4j
public class ConversionHandlersHolder extends HandlersHolder implements AutoCloseable {

    private static int boundedInteger(io.vertx.core.json.JsonObject json, String key, int fallback, int min, int max) {
        Object value = json.getValue(key, fallback);
        if (!(value instanceof Number number) || !Double.isFinite(number.doubleValue())
            || number.doubleValue() != number.intValue() || number.intValue() < min || number.intValue() > max)
            throw new IllegalArgumentException(key + " must be a whole number from " + min + " to " + max);
        return number.intValue();
    }

    private final Vertx vertx;
    private final Clock clock;
    private final FreeSpaceProbe freeSpaceProbe;
    private volatile double directPixelsPerSecond;
    private volatile double rebuildPixelsPerSecond;

    public ConversionHandlersHolder(Vertx vertx) {
        this(vertx, Clock.systemDefaultZone());
    }

    ConversionHandlersHolder(Vertx vertx, Clock clock) {
        this(vertx, clock, path -> Files.getFileStore(path).getUsableSpace());
    }

    ConversionHandlersHolder(Vertx vertx, Clock clock, FreeSpaceProbe freeSpaceProbe) {
        this.vertx = vertx;
        this.clock = clock;
        this.freeSpaceProbe = freeSpaceProbe;
        ConversionScratch.sweep();
    }

    @FunctionalInterface
    interface FreeSpaceProbe {
        long usableBytes(Path path) throws IOException;
    }

    public static final String UPLOAD_DIRECTORY_NAME = ".hict-uploads";
    private static final long MAX_UPLOAD_BYTES = 2L * 1024 * 1024 * 1024;
    private static final long JOB_TTL_MS = 60 * 60 * 1000;
    private static final int MAX_CONVERSION_LOG_LINES = 1_000;
    private static final DateTimeFormatter LOG_TIME = DateTimeFormatter.ofPattern("HH:mm:ss");
    private static final Pattern STAGE_PROGRESS_PATTERN = Pattern.compile(
      "HICT_STAGE stage=(\\S+) progress=([0-9.]+) overall=([0-9.]+)(?: step=(\\d+)/(\\d+))?(?: t=\\d+)? detail=(.*)"
    );
    private static final Pattern TOOLCHAIN_PATTERN = Pattern.compile(
      "HICT_TOOLCHAIN source=(\\S+) platform=(\\S+)"
    );

    private static final Pattern OVERALL_PROGRESS_PATTERN = Pattern.compile(
      "Overall progress: (\\d+)% \\((\\d+)/(\\d+)\\), elapsed=([0-9:]+), eta=([0-9:]+|warming-up)"
    );
    private static final Pattern RESOLUTION_PROGRESS_PATTERN = Pattern.compile(
      "Resolution (\\d+) (?:write|[^:]+): (\\d+)% \\((\\d+)/(\\d+)(?: stripes)?\\), elapsed=([0-9:]+), eta=([0-9:]+|warming-up)"
    );
    private static final Pattern STAGE_RESOLUTION = Pattern.compile("(?i)\\bresolution (\\d+)\\b");
    private static final Pattern EXPORT_RESOLUTION = Pattern.compile(
      "^HICT_EXPORT_RESOLUTION resolution=(\\d+) phase=(\\w+) done=(\\d+) total=(\\d+) temporaryBytes=(\\d+)"
    );
    private static final Pattern ENGINE_RESOURCES = Pattern.compile(
      "^HICT_ENGINE (?:inflight=(\\d+) limit=\\d+ )?budget=(\\d+) threads=(\\d+)"
        + "(?: taskBudget=\\d+)?(?: peakReserved=(\\d+))?(?: |$)"
    );

    private final ConcurrentHashMap<String, ConversionJob> jobs = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, ConversionJobGroup> groups = new ConcurrentHashMap<>();
    private boolean closed;

    public List<BackgroundJob> backgroundJobs() {
        return jobs.values().stream().map(job -> {
            final boolean opensMap = job.dataDirectory != null && job.outputPath.startsWith(job.dataDirectory)
              && job.outputPath.getFileName().toString().endsWith(".hict.hdf5");
            final var example = job.example;
            final var outputs = "finished".equals(job.status)
              ? List.of(new BackgroundJob.Output(
                  example != null ? example.id() : opensMap ? toClientFilename(job.outputPath, job.dataDirectory) : "/convert/download/" + job.jobId,
                  example != null ? "example" : opensMap ? "open_map" : "download", null, null, null, null, job.outputPath.getFileName().toString()))
              : List.<BackgroundJob.Output>of();
            return new BackgroundJob(job.jobId, "conversion", job.status,
              job.overallProgress, job.createdAtMs, job.startedAtMs, job.finishedAtMs,
              job.workerMessage(), job.error, outputs, new BackgroundJob.Details(
                example == null ? job.sourcePath.getFileName().toString() : example.title(),
                job.workerProgress == null ? null : job.workerProgress.completedBytes(), null, null, List.of(),
                example == null ? null : example.id(), job.resourceSummary()));
        }).toList();
    }

    public boolean cancelBackgroundJob(String id) {
        final var job = jobs.get(id);
        if (job == null) return false;
        job.requestCancel();
        return true;
    }

    @Override
    public synchronized void close() {
        closed = true;
        jobs.values().forEach(ConversionJob::requestCancel);
        groups.values().forEach(group -> group.executor.shutdownNow());
    }
    private final ExternalToolchainManager toolchainManager = new ExternalToolchainManager();
    private final FileFingerprintService fingerprintService = new FileFingerprintService();

    @Override
    public void addHandlersToRouter(final @NotNull Router router) {
        router.post("/convert/export-info").handler(ctx -> {
            final var scheduler = getScheduler(ctx);
            if (scheduler == null) {
                return;
            }
            scheduler.submit(ctx, RequestTaskScheduler.RequestPriority.UI_UX, null, () -> {
                final var request = ctx.body().asJsonObject();
                final var data = (ShareableWrappers.PathWrapper) vertx.sharedData().getLocalMap("hict_server").get("dataDirectory");
                if (data == null) {
                    throw new IllegalStateException("Data directory is not present in local map");
                }
                try {
                    return matrixExportInfo(data.getPath(), request.getString("filename", ""),
                      request.getString("outputFilename", ""));
                } catch (IOException failure) {
                    throw new java.io.UncheckedIOException(failure);
                }
            }, response -> ctx.response().putHeader("content-type", "application/json").end(Json.encode(response)));
        });

        router.post("/convert/toolchain").handler(ctx -> {
            final var scheduler = getScheduler(ctx);
            if (scheduler == null) {
                return;
            }
            scheduler.submit(
              ctx,
              RequestTaskScheduler.RequestPriority.UI_UX,
              null,
              this.toolchainManager::inspect,
              response -> ctx.response().putHeader("content-type", "application/json").end(Json.encode(response))
            );
        });

        router.post("/convert/toolchain/dotplot-aligner").handler(ctx -> {
            final var scheduler = getScheduler(ctx);
            if (scheduler == null) {
                return;
            }
            scheduler.submit(
              ctx,
              RequestTaskScheduler.RequestPriority.UI_UX,
              null,
              () -> {
                  final var body = ctx.body().asJsonObject();
                  ExternalToolchainManager.setDotplotAlignerPreference(body.getString("alignerPreference", "auto"));
                  return this.toolchainManager.inspect();
              },
              response -> ctx.response().putHeader("content-type", "application/json").end(Json.encode(response))
            );
        });

        router.post("/convert/upload").handler(ctx -> {
            final var scheduler = getScheduler(ctx);
            if (scheduler == null) {
                return;
            }
            scheduler.submit(
                ctx,
                RequestTaskScheduler.RequestPriority.EXPORT,
                RequestTaskScheduler.CancellationDomain.EXPORT,
                () -> {
                    cleanupOldJobs();
                    Path sourcePath = null;
                    boolean submitted = false;
                    try {
                        final var upload = ctx.fileUploads().stream()
                            .findFirst()
                            .orElseThrow(() -> new IllegalArgumentException("No file uploaded"));
                        final var uploadPath = Path.of(upload.uploadedFileName());
                        if (Files.size(uploadPath) > MAX_UPLOAD_BYTES) {
                            throw new IllegalArgumentException("Uploaded file is too large");
                        }
                        final var originalName = Path.of(upload.fileName()).getFileName();
                        if (originalName == null) throw new IllegalArgumentException("Uploaded file has no name");
                        final var req = ctx.request();
                        final var direction = ConversionDirection.fromRequestOrSource(req.getParam("direction"), originalName);

                        final var resolutionCsv = req.getParam("resolutions");
                        final var resolutions = parseResolutions(resolutionCsv);
                        final var compression = parseInteger(req.getParam("compression"), 6);
                        final var compressionAlgorithm = ConversionOptions.CompressionAlgorithm.parse(
                            req.getParam("compressionAlgorithm") == null ? "deflate" : req.getParam("compressionAlgorithm")
                        );
                        final var chunkSize = parseInteger(req.getParam("chunkSize"), 8192);
                        final var applyAgpRaw = Boolean.parseBoolean(req.getParam("applyAgp"));
                        final var agpPathRaw = req.getParam("agpPath") == null ? ConversionOptions.NO_AGP : req.getParam("agpPath");
                        final var parallelism = parseInteger(req.getParam("parallelism"), -1);
                        final var exportAllResolutions = Boolean.parseBoolean(req.getParam("exportAllResolutions"));
                        final var buildResolutionPyramid = parseBoolean(req.getParam("buildResolutionPyramid"), ConversionOptions.defaultBuildResolutionPyramid());
                        final var balanceInputCoolers = parseBoolean(req.getParam("balanceInputCoolers"), ConversionOptions.defaultBalanceInputCoolers());
                        final var approximateRebin = Boolean.parseBoolean(req.getParam("approximateRebin"));
                        final var balanceExportedCoolers = parseBoolean(req.getParam("balanceExportedCoolers"), !approximateRebin && ConversionOptions.defaultBalanceExportedCoolers());
                        if (approximateRebin && balanceExportedCoolers) throw new IllegalArgumentException("Approximate rebinning exports unbalanced fractional counts; disable export balancing");
                        final var exportMode = ConversionOptions.ExportMode.parse(
                          req.getParam("exportMode") == null ? "auto" : req.getParam("exportMode")
                        );
                        final var baseResolution = req.getParam("baseResolution");
                        final var balancing = req.getParam("balancing");
                        final var exportMemory = req.getParam("memoryLimitBytes");
                        final var export = new ConversionOptions.ExportSettings(
                          baseResolution == null ? null : Long.parseLong(baseResolution),
                          parseResolutions(req.getParam("targetResolutions")),
                          balancing == null ? null : ConversionOptions.Balancing.parse(balancing),
                          Boolean.parseBoolean(req.getParam("rebalanceDirect")),
                          exportMemory == null ? null : Long.parseLong(exportMemory));

                        final var dataDirectoryWrapper = (ShareableWrappers.PathWrapper) vertx.sharedData().getLocalMap("hict_server").get("dataDirectory");
                        if (dataDirectoryWrapper == null) {
                            throw new IllegalStateException("Data directory is not present in local map");
                        }
                        final var dataDirectory = dataDirectoryWrapper.getPath();

                        final var useAgp = direction == ConversionDirection.HICT_TO_MCOOL && applyAgpRaw;
                        final var agpPath = useAgp
                          ? resolveOptionalAssemblyPath(dataDirectory, agpPathRaw).toString()
                          : ConversionOptions.NO_AGP;
                        final var uploadDirectory = Files.createDirectories(dataDirectory.resolve(UPLOAD_DIRECTORY_NAME));
                        final String filename = originalName.toString();
                        final String suffix = filename.substring(Math.max(0, filename.length() - 64))
                          .replaceAll("[^A-Za-z0-9._-]", "_");
                        sourcePath = Files.createTempFile(uploadDirectory, "input-", "-" + suffix);
                        Files.move(uploadPath, sourcePath, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
                        final var outputPath = uploadDirectory.resolve("output-" + UUID.randomUUID() + direction.outputExtension());
                        final var options = new ConversionOptions(
                            sourcePath,
                            outputPath,
                            resolutions,
                            chunkSize,
                            compression,
                            compressionAlgorithm,
                            agpPath,
                            useAgp,
                            parallelism,
                            exportAllResolutions,
                            buildResolutionPyramid,
                            balanceInputCoolers,
                            balanceExportedCoolers,
                            exportMode,
                            approximateRebin, null, export
                        );

                        validateExportRequest(direction, options);
                        final var job = createJob(sourcePath, outputPath, null, direction, parallelism, true, true, HictkLoadOptions.EMPTY);
                        submitJob(job, options, ensureGroup(job.jobId, 1));
                        submitted = true;
                        return new ConversionSubmitResponseDTO("submitted", job.jobId);
                    } catch (IOException e) {
                        throw new java.io.UncheckedIOException(e);
                    } finally {
                        if (!submitted) {
                            deleteTemporaryFile(sourcePath);
                        }
                    }
                },
                response -> ctx.response().end(Json.encode(response)),
                () -> ctx.response().end(Json.encode(Map.of("status", "cancelled")))
            );
        });

        router.post("/convert/assembly-to-agp").handler(ctx -> {
            final var scheduler = getScheduler(ctx);
            if (scheduler == null) {
                return;
            }
            scheduler.submit(
              ctx,
              RequestTaskScheduler.RequestPriority.UI_UX,
              null,
              () -> {
                cleanupOldJobs();
                final var requestJson = ctx.body().asJsonObject();
                final var filename = requestJson.getString("filename");
                if (filename == null || filename.isBlank()) {
                  throw new IllegalArgumentException("filename is required");
                }
                final var overwrite = requestJson.getBoolean("overwrite", false);

                final var dataDirectoryWrapper = (ShareableWrappers.PathWrapper) vertx.sharedData().getLocalMap("hict_server").get("dataDirectory");
                if (dataDirectoryWrapper == null) {
                  throw new IllegalStateException("Data directory is not present in local map");
                }
                final var dataDirectory = dataDirectoryWrapper.getPath();
                final var sourcePath = dataDirectory.resolve(filename).normalize();
                if (!sourcePath.startsWith(dataDirectory)) {
                  throw new IllegalArgumentException("Invalid filename");
                }
                if (!Files.isRegularFile(sourcePath)) {
                  throw new IllegalArgumentException("Source file not found: " + filename);
                }

                final var outputFilename = requestJson.getString("outputFilename", "");
                final var outputPath = outputFilename == null || outputFilename.isBlank()
                  ? deriveAgpOutputPath(sourcePath)
                  : dataDirectory.resolve(outputFilename).normalize();
                if (!outputPath.startsWith(dataDirectory)) {
                  throw new IllegalArgumentException("Invalid output filename");
                }
                if (!overwrite && Files.exists(outputPath)) {
                  throw new IllegalArgumentException("Output file already exists: " + dataDirectory.relativize(outputPath));
                }
                if (overwrite) {
                  Files.deleteIfExists(outputPath);
                }

                AssemblyLayoutConverter.convertToAgp(sourcePath, outputPath);
                return Map.of(
                  "status", "converted",
                  "inputFilename", filename,
                  "outputFilename", dataDirectory.relativize(outputPath).toString()
                );
              },
              response -> ctx.response().putHeader("content-type", "application/json").end(Json.encode(response))
            );
        });

        router.post("/convert/jobs").handler(ctx -> {
            final var scheduler = getScheduler(ctx);
            if (scheduler == null) {
                return;
            }
            scheduler.submit(
                ctx,
                RequestTaskScheduler.RequestPriority.EXPORT,
                RequestTaskScheduler.CancellationDomain.EXPORT,
                () -> {
                    cleanupOldJobs();
                    final var requestJson = ctx.body().asJsonObject();
                    final var filename = requestJson.getString("filename");
                    if (filename == null || filename.isBlank()) {
                        throw new IllegalArgumentException("filename is required");
                    }
                    final var parallelism = boundedInteger(requestJson, "parallelism", -1, -1, Integer.MAX_VALUE);
                    final var overwrite = requestJson.getBoolean("overwrite", false);
                    final var resolutions = parseResolutions(requestJson.getString("resolutions"));
                    final var compression = boundedInteger(requestJson, "compression", 6, 0, 9);
                    final var compressionAlgorithm = ConversionOptions.CompressionAlgorithm.parse(requestJson.getString("compressionAlgorithm", "deflate"));
                    final var chunkSize = requestJson.getInteger("chunkSize", 8192);
                    final var assemblyFilename = requestJson.getString("assemblyFilename", "");
                    final var useCurrentAssembly = requestJson.getBoolean("useCurrentAssembly", false);
                    final var exportAllResolutions = requestJson.getBoolean("exportAllResolutions", false);
                    final var buildResolutionPyramid = requestJson.getBoolean("buildResolutionPyramid", ConversionOptions.defaultBuildResolutionPyramid());
                    final var balanceInputCoolers = requestJson.getBoolean("balanceInputCoolers", ConversionOptions.defaultBalanceInputCoolers());
                    final var approximateRebin = requestJson.getBoolean("approximateRebin", false);
                    final var balanceExportedCoolers = requestJson.getBoolean("balanceExportedCoolers", !approximateRebin && ConversionOptions.defaultBalanceExportedCoolers());
                    if (approximateRebin && balanceExportedCoolers) throw new IllegalArgumentException("Approximate rebinning exports unbalanced fractional counts; disable export balancing");
                    final var exportMode = ConversionOptions.ExportMode.parse(requestJson.getString("exportMode", "auto"));
                    final var export = readExportSettings(requestJson);

                    final var dataDirectoryWrapper = (ShareableWrappers.PathWrapper) vertx.sharedData().getLocalMap("hict_server").get("dataDirectory");
                    if (dataDirectoryWrapper == null) {
                        throw new IllegalStateException("Data directory is not present in local map");
                    }
                    final var dataDirectory = dataDirectoryWrapper.getPath();
                    final var sourcePath = dataDirectory.resolve(filename).normalize();
                    if (!sourcePath.startsWith(dataDirectory)) {
                        throw new IllegalArgumentException("Invalid filename");
                    }
                    if (!Files.exists(sourcePath)) {
                        throw new IllegalArgumentException("Source file not found: " + filename);
                    }

                    final var direction = ConversionDirection.fromRequestOrSource(requestJson.getString("direction"), sourcePath);
                    final var example = ExampleConversionContext.resolve(dataDirectory, sourcePath, direction, requestJson.getString("exampleId"));
                    final var outputPath = resolveOutputPath(dataDirectory, sourcePath, direction, requestJson.getString("outputFilename", ""));
                    if (example != null && !outputPath.toAbsolutePath().normalize()
                      .equals(direction.deriveOutputPath(sourcePath).toAbsolutePath().normalize())) {
                        throw new IllegalArgumentException("Example opening requires its standard cached conversion destination");
                    }
                    if (overwrite) JobArtifacts.requireClosedMap(vertx.sharedData().getLocalMap("hict_server"), outputPath);
                    prepareOutputPath(outputPath, overwrite);
                    final var requestedAssemblyPath = resolveOptionalAssemblyPath(dataDirectory, assemblyFilename);
                    final var loadOptions = parseHictkLoadOptions(dataDirectory, requestJson);
                    final ConversionJob job;
                    try {
                        job = createJob(sourcePath, outputPath, dataDirectory, direction, parallelism, false, false, loadOptions);
                    } catch (IOException e) {
                        throw new RuntimeException("Failed to create conversion job", e);
                    }
                    job.overwrite = overwrite;
                    job.example = example;
                    if (useCurrentAssembly && direction == ConversionDirection.HICT_TO_MCOOL) {
                        job.assemblySnapshot = writeCurrentAssemblySnapshot(job.jobId);
                    }
                    boolean submitted = false;
                    try {
                        final var assemblyPath = job.assemblySnapshot != null ? job.assemblySnapshot : requestedAssemblyPath;
                        final var options = new ConversionOptions(
                            sourcePath, outputPath, resolutions, chunkSize, compression, compressionAlgorithm,
                            assemblyPath == null ? ConversionOptions.NO_AGP : assemblyPath.toString(),
                            direction == ConversionDirection.HICT_TO_MCOOL && assemblyPath != null,
                            parallelism, exportAllResolutions, buildResolutionPyramid, balanceInputCoolers,
                            balanceExportedCoolers, exportMode, approximateRebin, null, export);
                        validateExportRequest(direction, options);
                        submitJob(job, options, ensureGroup(job.jobId, 1));
                        submitted = true;
                    } finally {
                        if (!submitted) job.removeTemporaryInputs();
                    }
                    return new ConversionSubmitResponseDTO("submitted", job.jobId);
                },
                response -> ctx.response().end(Json.encode(response)),
                () -> ctx.response().end(Json.encode(Map.of("status", "cancelled")))
            );
        });

        router.post("/convert/jobs/batch").handler(ctx -> {
            final var scheduler = getScheduler(ctx);
            if (scheduler == null) {
                return;
            }
            scheduler.submit(
                ctx,
                RequestTaskScheduler.RequestPriority.EXPORT,
                RequestTaskScheduler.CancellationDomain.EXPORT,
                () -> {
                    cleanupOldJobs();
                    final var requestJson = ctx.body().asJsonObject();
                    final var files = requestJson.getJsonArray("files", null);
                    if (files == null || files.isEmpty()) {
                        throw new IllegalArgumentException("files is required");
                    }
                    final var parallelJobs = Math.max(1, requestJson.getInteger("parallelJobs", 1));
                    final var parallelism = boundedInteger(requestJson, "parallelism", -1, -1, Integer.MAX_VALUE);
                    final var overwrite = requestJson.getBoolean("overwrite", false);
                    final var resolutions = parseResolutions(requestJson.getString("resolutions"));
                    final var compression = boundedInteger(requestJson, "compression", 6, 0, 9);
                    final var compressionAlgorithm = ConversionOptions.CompressionAlgorithm.parse(requestJson.getString("compressionAlgorithm", "deflate"));
                    final var chunkSize = requestJson.getInteger("chunkSize", 8192);
                    final var assemblyFilename = requestJson.getString("assemblyFilename", "");
                    final var assemblyByFileJson = requestJson.getJsonObject("assemblyFilenameByFile");
                    final var exportAllResolutions = requestJson.getBoolean("exportAllResolutions", false);
                    final var buildResolutionPyramid = requestJson.getBoolean("buildResolutionPyramid", ConversionOptions.defaultBuildResolutionPyramid());
                    final var balanceInputCoolers = requestJson.getBoolean("balanceInputCoolers", ConversionOptions.defaultBalanceInputCoolers());
                    final var approximateRebin = requestJson.getBoolean("approximateRebin", false);
                    final var balanceExportedCoolers = requestJson.getBoolean("balanceExportedCoolers", !approximateRebin && ConversionOptions.defaultBalanceExportedCoolers());
                    if (approximateRebin && balanceExportedCoolers) throw new IllegalArgumentException("Approximate rebinning exports unbalanced fractional counts; disable export balancing");
                    final var exportMode = ConversionOptions.ExportMode.parse(requestJson.getString("exportMode", "auto"));
                    final var export = readExportSettings(requestJson);

                    final var dataDirectoryWrapper = (ShareableWrappers.PathWrapper) vertx.sharedData().getLocalMap("hict_server").get("dataDirectory");
                    if (dataDirectoryWrapper == null) {
                        throw new IllegalStateException("Data directory is not present in local map");
                    }
                    final var dataDirectory = dataDirectoryWrapper.getPath();

                    final var groupId = UUID.randomUUID().toString();
                    final var group = ensureGroup(groupId, parallelJobs);
                    final var jobIds = new ArrayList<String>();

                    for (int i = 0; i < files.size(); i++) {
                        final var filename = files.getString(i);
                        final var sourcePath = dataDirectory.resolve(filename).normalize();
                        if (!sourcePath.startsWith(dataDirectory)) {
                            throw new IllegalArgumentException("Invalid filename: " + filename);
                        }
                        if (!Files.exists(sourcePath)) {
                            throw new IllegalArgumentException("Source file not found: " + filename);
                        }
                        final var direction = ConversionDirection.fromRequestOrSource(null, sourcePath);
                        final var outputPath = deriveOutputPath(sourcePath, direction);
                        if (overwrite) JobArtifacts.requireClosedMap(vertx.sharedData().getLocalMap("hict_server"), outputPath);
                        prepareOutputPath(outputPath, overwrite);
                        final var perFileAssembly = assemblyByFileJson == null
                          ? assemblyFilename
                          : assemblyByFileJson.getString(filename, assemblyFilename);
                        final var assemblyPath = resolveOptionalAssemblyPath(dataDirectory, perFileAssembly);
                        final var assemblyPathForOptions = assemblyPath == null
                          ? ConversionOptions.NO_AGP
                          : assemblyPath.toString();
                        final var applyAgpBeforeExport = direction == ConversionDirection.HICT_TO_MCOOL && assemblyPath != null;
                        final var loadOptions = parseHictkLoadOptions(dataDirectory, requestJson);
                        final var options = new ConversionOptions(
                            sourcePath,
                            outputPath,
                            resolutions,
                            chunkSize,
                            compression,
                            compressionAlgorithm,
                            assemblyPathForOptions,
                            applyAgpBeforeExport,
                            parallelism,
                            exportAllResolutions,
                            buildResolutionPyramid,
                            balanceInputCoolers,
                            balanceExportedCoolers,
                            exportMode,
                            approximateRebin, null, export
                        );
                        validateExportRequest(direction, options);
                        final ConversionJob job;
                        try {
                            job = createJob(sourcePath, outputPath, dataDirectory, direction, parallelism, false, false, loadOptions);
                        job.overwrite = overwrite;
                        } catch (IOException e) {
                            throw new RuntimeException("Failed to create conversion job for " + filename, e);
                        }
                        submitJob(job, options, group);
                        jobIds.add(job.jobId);
                    }
                    return Map.of("status", "submitted", "groupId", groupId, "jobIds", jobIds);
                },
                response -> ctx.response().end(Json.encode(response)),
                () -> ctx.response().end(Json.encode(Map.of("status", "cancelled")))
            );
        });

        router.get("/convert/jobs").handler(ctx -> {
            final var scheduler = getScheduler(ctx);
            if (scheduler == null) {
                return;
            }
            scheduler.submit(
                ctx,
                RequestTaskScheduler.RequestPriority.UI_UX,
                null,
                () -> {
                    cleanupOldJobs();
                    return jobs.values().stream().map(ConversionJob::toDto).toList();
                },
                response -> ctx.response().end(Json.encode(response))
            );
        });
        router.post("/convert/jobs/list").handler(ctx -> {
            final var scheduler = getScheduler(ctx);
            if (scheduler == null) {
                return;
            }
            scheduler.submit(
                ctx,
                RequestTaskScheduler.RequestPriority.UI_UX,
                null,
                () -> {
                    cleanupOldJobs();
                    return jobs.values().stream().map(ConversionJob::toDto).toList();
                },
                response -> ctx.response().end(Json.encode(response))
            );
        });

        router.get("/convert/jobs/:jobId").handler(ctx -> {
            final var scheduler = getScheduler(ctx);
            if (scheduler == null) {
                return;
            }
            scheduler.submit(
                ctx,
                RequestTaskScheduler.RequestPriority.UI_UX,
                null,
                () -> {
                    final var job = jobs.get(ctx.pathParam("jobId"));
                    if (job == null) {
                        throw new IllegalArgumentException("Job not found");
                    }
                    return job.toDto();
                },
                response -> ctx.response().end(Json.encode(response))
            );
        });
        router.post("/convert/jobs/:jobId").handler(ctx -> {
            final var scheduler = getScheduler(ctx);
            if (scheduler == null) {
                return;
            }
            scheduler.submit(
                ctx,
                RequestTaskScheduler.RequestPriority.UI_UX,
                null,
                () -> {
                    final var job = jobs.get(ctx.pathParam("jobId"));
                    if (job == null) {
                        throw new IllegalArgumentException("Job not found");
                    }
                    return job.toDto();
                },
                response -> ctx.response().end(Json.encode(response))
            );
        });

        router.post("/convert/jobs/:jobId/stop").handler(ctx -> {
            final var scheduler = getScheduler(ctx);
            if (scheduler == null) {
                return;
            }
            scheduler.submit(
                ctx,
                RequestTaskScheduler.RequestPriority.UI_UX,
                null,
                () -> {
                    final var job = jobs.get(ctx.pathParam("jobId"));
                    if (job == null) {
                        throw new IllegalArgumentException("Job not found");
                    }
                    job.requestCancel();
                    return Map.of("status", "cancelling", "jobId", job.jobId);
                },
                response -> ctx.response().end(Json.encode(response))
            );
        });

        router.get("/convert/download/:jobId").handler(ctx -> {
            final var scheduler = getScheduler(ctx);
            if (scheduler == null) {
                return;
            }
            scheduler.submit(
                ctx,
                RequestTaskScheduler.RequestPriority.EXPORT,
                RequestTaskScheduler.CancellationDomain.EXPORT,
                () -> {
                    final var job = jobs.get(ctx.pathParam("jobId"));
                    if (job == null) {
                        throw new IllegalArgumentException("Job not found");
                    }
                    if (!"finished".equals(job.status)) {
                        throw new IllegalStateException("Job is not finished yet");
                    }
                    if (!Files.exists(job.outputPath)) {
                        throw new IllegalStateException("Converted file was already cleaned up");
                    }
                    return job.outputPath;
                },
                outputPath -> {
                    ctx.response().putHeader("Content-Type", "application/octet-stream");
                    ctx.response().putHeader("Content-Disposition", "attachment; filename=\"" + outputPath.getFileName() + "\"");
                    ctx.response().sendFile(outputPath.toString());
                },
                () -> ctx.response().setStatusCode(200).end()
            );
        });
    }

    private static int parseInteger(final String value, final int defaultValue) {
        if (value == null || value.isBlank()) {
            return defaultValue;
        }
        return Integer.parseInt(value);
    }

    private static boolean parseBoolean(final String value, final boolean defaultValue) {
        if (value == null || value.isBlank()) {
            return defaultValue;
        }
        final var normalized = value.trim().toLowerCase(Locale.ROOT);
        return normalized.equals("1")
          || normalized.equals("true")
          || normalized.equals("yes")
          || normalized.equals("y")
          || normalized.equals("on");
    }

    private static int defaultConversionParallelism() {
        return ru.itmo.ctlab.hict.hict_library.util.ProcessingThreads.resolve(-1, "HICT_CONVERSION_THREADS");
    }

    MatrixExportInfoDTO matrixExportInfo(Path dataDirectory, String filename, String outputName) throws IOException {
        final var input = dataDirectory.resolve(filename).normalize();
        if (!input.startsWith(dataDirectory) || !Files.isRegularFile(input)
          || !input.toRealPath().startsWith(dataDirectory.toRealPath())
          || !filename.toLowerCase(Locale.ROOT).endsWith(".hict.hdf5")) {
            throw new IllegalArgumentException("Select a .hict.hdf5 source matrix");
        }
        final var output = resolveOutputPath(dataDirectory, input, ConversionDirection.HICT_TO_MCOOL, outputName);
        Path parent = output.toAbsolutePath().getParent();
        while (!Files.isDirectory(parent)) {
            parent = parent.getParent();
        }
        final long free = freeSpaceProbe.usableBytes(parent);
        final var resolutions = HictToMcoolConverter.readAvailableResolutions(input);
        final var levels = new ArrayList<MatrixExportInfoDTO.Level>();
        final long[] contigLengths;
        try (var reader = HDF5Factory.openForReading(input.toFile())) {
            contigLengths = reader.int64().readArray(getContigLengthBpDatasetPath());
            for (int index = 1; index < resolutions.length; index++) {
                final long resolution = resolutions[index];
                final var sparse = reader.object().getDataSetInformation(getBlockValuesDatasetPath(resolution));
                final var densePath = getDenseBlockDatasetPath(resolution);
                final long denseBlocks = reader.object().isDataSet(densePath)
                  ? reader.object().getDataSetInformation(densePath).getDimensions()[0] : 0;
                final long estimatedPixels = Math.addExact(sparse.getDimensions()[0], Math.multiplyExact(denseBlocks, 65_536));
                levels.add(new MatrixExportInfoDTO.Level(resolution, estimatedPixels,
                  sparse.getTypeInformation().getDataClass() == HDF5DataClass.FLOAT));
            }
        }
        final long memory = HictToMcoolConverter.resolveExportMemoryLimitBytes(ignored -> {});
        return new MatrixExportInfoDTO(levels, Files.size(input), free, defaultConversionParallelism(),
          memory == Long.MAX_VALUE ? Runtime.getRuntime().maxMemory() : memory, toolchainManager.inspect().hictkAvailable(),
          directPixelsPerSecond, rebuildPixelsPerSecond, contigLengths.length, java.util.Arrays.stream(contigLengths).sum());
    }

    private static ConversionOptions.ExportSettings readExportSettings(JsonObject requested) {
        final var targets = requested.getJsonArray("targetResolutions", new JsonArray());
        final var resolutions = new ArrayList<Long>(targets.size());
        for (final var target : targets) {
            if (!(target instanceof Long || target instanceof Integer)) {
                throw new IllegalArgumentException("Target resolutions must be whole numbers");
            }
            resolutions.add(((Number) target).longValue());
        }
        final var balancing = requested.getString("balancing");
        return new ConversionOptions.ExportSettings(
          requested.getLong("baseResolution"), resolutions,
          balancing == null ? null : ConversionOptions.Balancing.parse(balancing),
          requested.getBoolean("rebalanceDirect", false), requested.getLong("memoryLimitBytes"));
    }

    private static void validateExportRequest(ConversionDirection direction, ConversionOptions options) {
        if (direction == ConversionDirection.HICT_TO_MCOOL && options.exportMode() == ConversionOptions.ExportMode.HICTK
          && options.engine() != ConversionOptions.Engine.LEGACY) {
            HictToMcoolExportPipeline.resolveRebuildPlan(options);
        }
    }

    private static String firstNonBlank(final String... values) {
        for (final var value : values) {
            if (value != null && !value.isBlank()) {
                return value;
            }
        }
        return null;
    }

    private static @NotNull List<Long> parseResolutions(final String csv) {
        if (csv == null || csv.isBlank()) {
            return List.of();
        }
        final var out = new ArrayList<Long>();
        for (final var token : csv.split(",")) {
            final var trimmed = token.trim();
            if (!trimmed.isBlank()) {
                out.add(Long.parseLong(trimmed));
            }
        }
        return out;
    }

    private static Path deriveOutputPath(final @NotNull Path sourcePath,
                                         final @NotNull ConversionDirection direction) {
        return direction.deriveOutputPath(sourcePath);
    }

    private static Path resolveOutputPath(final @NotNull Path dataDirectory,
                                          final @NotNull Path sourcePath,
                                          final @NotNull ConversionDirection direction,
                                          final String requestedOutputFilename) {
        final var outputPath = requestedOutputFilename == null || requestedOutputFilename.isBlank()
          ? deriveOutputPath(sourcePath, direction)
          : dataDirectory.resolve(requestedOutputFilename).normalize();
        if (!outputPath.startsWith(dataDirectory)) {
            throw new IllegalArgumentException("Invalid output filename");
        }
        final var outputFilename = outputPath.getFileName();
        if (outputFilename == null || outputFilename.toString().isBlank()) {
            throw new IllegalArgumentException("Invalid output filename");
        }
        final var lowered = outputFilename.toString().toLowerCase(Locale.ROOT);
        if (direction == ConversionDirection.HICT_TO_MCOOL) {
            if (!lowered.endsWith(".mcool") && !lowered.endsWith(".cool")) {
                throw new IllegalArgumentException("HiCT matrix export output must end with .mcool or .cool");
            }
        } else if (!lowered.endsWith(direction.outputExtension())) {
            throw new IllegalArgumentException("Output file for " + direction.wireName() + " must end with " + direction.outputExtension());
        }
        return outputPath;
    }

    private static Path deriveAgpOutputPath(final @NotNull Path sourcePath) {
        final var filename = sourcePath.getFileName().toString();
        final var lowerFilename = filename.toLowerCase(Locale.ROOT);
        if (lowerFilename.endsWith(".assembly")) {
            return sourcePath.resolveSibling(filename.substring(0, filename.length() - ".assembly".length()) + ".agp");
        }
        if (lowerFilename.endsWith(".agp")) {
            return sourcePath.resolveSibling(filename);
        }
        return sourcePath.resolveSibling(filename + ".agp");
    }

    private static void prepareOutputPath(final @NotNull Path outputPath, final boolean overwrite) {
        if (!Files.exists(outputPath)) {
            return;
        }
        if (!overwrite) {
            throw new IllegalArgumentException("Output file already exists: " + outputPath.getFileName());
        }

    }

    private static Path resolveOptionalAssemblyPath(final @NotNull Path dataDirectory, final String filename) {
        if (filename == null || filename.isBlank()) {
            return null;
        }
        final var lowerFilename = filename.toLowerCase(Locale.ROOT);
        if (!lowerFilename.endsWith(".assembly") && !lowerFilename.endsWith(".agp")) {
            throw new IllegalArgumentException("Assembly layout file must be .assembly or .agp: " + filename);
        }
        final var assemblyPath = dataDirectory.resolve(filename).normalize();
        if (!assemblyPath.startsWith(dataDirectory)) {
            throw new IllegalArgumentException("Invalid assembly layout filename");
        }
        if (!Files.isRegularFile(assemblyPath)) {
            throw new IllegalArgumentException("Assembly layout file not found: " + filename);
        }
        return assemblyPath;
    }

    private @NotNull Path writeCurrentAssemblySnapshot(String jobId) {
        final @NotNull LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
        final var chunkedFileWrapper = ((ShareableWrappers.ChunkedFileWrapper) (map.get("chunkedFile")));
        if (chunkedFileWrapper == null) {
            throw new IllegalStateException("Open a .hict.hdf5 matrix before exporting with the current assembly state");
        }
        final var chunkedFile = chunkedFileWrapper.getChunkedFile();
        final var builder = new StringBuilder();
        chunkedFile.getAgpProcessor().getAGPStream().forEach(builder::append);
        Path path = null;
        try {
            path = Files.createTempFile("hict-current-assembly-" + jobId + "-", ".agp");
            Files.writeString(path, builder.toString(), StandardCharsets.UTF_8);
            return path;
        } catch (final IOException e) {
            deleteTemporaryFile(path);
            throw new RuntimeException("Failed to create current assembly AGP snapshot", e);
        }
    }

    private static @NotNull HictkLoadOptions parseHictkLoadOptions(final @NotNull Path dataDirectory,
                                                                   final @NotNull io.vertx.core.json.JsonObject requestJson) {
        final var binTablePath = resolveOptionalRegularDataPath(dataDirectory, requestJson.getString("binTableFilename", ""));
        final var chromSizesPath = resolveOptionalRegularDataPath(dataDirectory, requestJson.getString("chromSizesFilename", ""));
        final var binSizeValue = requestJson.getValue("binSize");
        final Long binSize = binSizeValue instanceof Number number ? number.longValue() : null;
        final var oneBased = requestJson.getBoolean("oneBased", false);
        final var countAsFloat = requestJson.getBoolean("countAsFloat", false);
        return new HictkLoadOptions(binTablePath, chromSizesPath, binSize, oneBased, countAsFloat);
    }

    private static Path resolveOptionalRegularDataPath(final @NotNull Path dataDirectory,
                                                       final String filename) {
        if (filename == null || filename.isBlank()) {
            return null;
        }
        final var path = dataDirectory.resolve(filename).normalize();
        if (!path.startsWith(dataDirectory)) {
            throw new IllegalArgumentException("Invalid sidecar filename");
        }
        if (!Files.isRegularFile(path)) {
            throw new IllegalArgumentException("Sidecar file not found: " + filename);
        }
        return path;
    }

    private ConversionJob createJob(final @NotNull Path sourcePath,
                                    final @NotNull Path outputPath,
                                    final Path dataDirectory,
                                    final @NotNull ConversionDirection direction,
                                    final int parallelism,
                                    final boolean deleteSourceOnCleanup,
                                    final boolean deleteOutputOnCleanup,
                                    final @NotNull HictkLoadOptions loadOptions) throws IOException {
        final var jobId = UUID.randomUUID().toString();
        final var job = new ConversionJob(clock, jobId, sourcePath, outputPath, dataDirectory, direction, parallelism, deleteSourceOnCleanup, deleteOutputOnCleanup, loadOptions);
        job.inputSizeBytes = Files.exists(sourcePath) ? Files.size(sourcePath) : 0L;
        return job;
    }

    private ConversionJobGroup ensureGroup(final @NotNull String groupId, final int maxParallelJobs) {
        return groups.computeIfAbsent(groupId, id -> new ConversionJobGroup(groupId, maxParallelJobs));
    }

    private synchronized void submitJob(final @NotNull ConversionJob job, final @NotNull ConversionOptions options, final @NotNull ConversionJobGroup group) {
        if (closed) throw new IllegalStateException("The conversion service is closed");
        group.totalJobs.incrementAndGet();
        group.executor.submit(() -> runJob(job, options, group));
        jobs.put(job.jobId, job);
    }

    ConversionScratch createScratch(java.util.function.Consumer<String> logger) {
        return new ConversionScratch(logger);
    }

    private void runJob(final @NotNull ConversionJob job, final @NotNull ConversionOptions requestedOptions, final @NotNull ConversionJobGroup group) {
        if (!job.start()) {
            group.onJobFinished();
            return;
        }
        final java.util.function.Consumer<String> conversionLogger = message -> {
            if (message.startsWith(JOB_TOOLCHAIN_PREFIX)) {
                job.setToolchainDetails(new JsonObject(message.substring(JOB_TOOLCHAIN_PREFIX.length())));
                return;
            }
            synchronized (System.out) {
                System.out.println(message);
            }
            job.appendLog(message);
            parseProgress(job, message);
            job.updateOutputSize();
        };
        job.beginResources(requestedOptions.parallelism());
        conversionLogger.accept(job.describeThreads());

        Path staging = null;
        String finalStatus = "failed";
        try (var scratch = createScratch(conversionLogger)) {
            staging = JobArtifacts.stage(job.outputPath.getParent(), job.jobId);
            final var options = requestedOptions.withOutputPath(staging.resolve(job.outputPath.getFileName()));
            job.workingOutputPath = options.outputPath();
            ConversionChildProcess.run(job.direction, options, job.loadOptions, conversionLogger,
              job::trackProcess, job.cancelRequested::get, scratch, progress -> job.workerProgress = progress);
            synchronized (job) {
                if (job.cancelRequested.get()) throw new java.util.concurrent.CancellationException();
                JobArtifacts.publish(vertx.sharedData().getLocalMap("hict_server"), options.outputPath(), job.outputPath, job.overwrite);
                job.outputPublished = true;
            }
            finalStatus = "finished";
            job.overallProgress = 1.0d;
            job.stageProgress = 1.0d;
            try {
                recordSuccessfulConversionIfPossible(job, requestedOptions);
            } catch (RuntimeException cacheError) {
                log.warn("Could not record published conversion {} in the cache", job.jobId, cacheError);
            }
        } catch (Exception e) {
            if (job.cancelRequested.get()) {
                finalStatus = "cancelled";
                job.error = "Cancelled";
            } else {
                job.error = ConversionScratch.describe(e);
                job.appendLog("ERROR: " + job.error);
            }
        } finally {
            job.workingOutputPath = null;
            try { JobArtifacts.remove(staging); }
            catch (IOException cleanup) { log.warn("Could not remove incomplete conversion outputs", cleanup); }
            job.updateOutputSize();
            job.logFinalResources();
            job.finish(finalStatus);
            if ("finished".equals(job.status) && !job.exportMethod.isBlank()) {
                final long pixels = job.exportResolutions.values().stream().mapToLong(ConversionJobDTO.ExportResolution::total).sum();
                final long elapsed = job.finishedAtMs - job.startedAtMs;
                if (pixels > 0 && elapsed > 0) {
                    final double rate = pixels * 1000.0 / elapsed;
                    if ("direct".equals(job.exportMethod)) directPixelsPerSecond = rate;
                    if ("hictk".equals(job.exportMethod)) rebuildPixelsPerSecond = rate;
                }
            }
            group.onJobFinished();
        }
    }

    private void recordSuccessfulConversionIfPossible(final @NotNull ConversionJob job,
                                                      final @NotNull ConversionOptions options) {
        // Estimated, assembly-dependent exports are not ordinary source conversions.
        if (options.approximateRebin()) return;
        final var map = this.vertx.sharedData().getLocalMap("hict_server");
        final var dataDirectoryWrapper = (ShareableWrappers.PathWrapper) map.get("dataDirectory");
        if (dataDirectoryWrapper == null) {
            return;
        }
        final var dataDirectory = dataDirectoryWrapper.getPath();
        final var processedDirectoryWrapper = (ShareableWrappers.PathWrapper) map.get("processedDirectory");
        final var processedDirectory = processedDirectoryWrapper != null
            ? processedDirectoryWrapper.getPath()
            : dataDirectory.resolve("processed").normalize().toAbsolutePath();
        final var cacheManager = new MatrixConversionCacheManager(dataDirectory, processedDirectory, this.fingerprintService);
        cacheManager.recordSuccessfulConversion(
          job.sourcePath,
          job.outputPath,
          job.direction,
          job.loadOptions.dependencyPaths(),
          options.buildResolutionPyramid(),
          options.balanceInputCoolers()
        );
    }

    static void parseProgress(final @NotNull ConversionJob job, final @NotNull String message) {
        synchronized (job) {
            updateProgress(job, message);
        }
    }

    private static void updateProgress(final @NotNull ConversionJob job, final @NotNull String message) {
        final var resources = ENGINE_RESOURCES.matcher(message);
        if (resources.find()) {
            job.recordResources(Integer.parseInt(resources.group(3)), Long.parseLong(resources.group(2)),
              resources.group(1) == null ? null : Long.valueOf(resources.group(1)),
              resources.group(4) == null ? null : Long.valueOf(resources.group(4)));
            return;
        }
        if (message.startsWith("HICT_EXPORT_METHOD ")) {
            job.exportMethod = message.substring("HICT_EXPORT_METHOD ".length()).strip();
            return;
        }
        if (message.startsWith("HICT_EXPORT_VALIDATION ")) {
            job.exportValidation = message.substring("HICT_EXPORT_VALIDATION ".length()).strip();
            return;
        }
        final var export = EXPORT_RESOLUTION.matcher(message);
        if (export.find()) {
            final long resolution = Long.parseLong(export.group(1));
            job.exportResolutions.put(resolution, new ConversionJobDTO.ExportResolution(resolution, export.group(2),
              Long.parseLong(export.group(3)), Long.parseLong(export.group(4))));
            job.temporaryBytes = Long.parseLong(export.group(5));
            return;
        }
        Matcher stageMatcher = STAGE_PROGRESS_PATTERN.matcher(message);
        if (stageMatcher.find()) {
            job.enterStage(stageMatcher.group(1));
            job.stageIndex = stageMatcher.group(4) == null ? null : Integer.valueOf(stageMatcher.group(4));
            job.stageCount = stageMatcher.group(5) == null ? null : Integer.valueOf(stageMatcher.group(5));
            job.stageProgress = clampUnit(stageMatcher.group(2));
            job.overallProgress = clampUnit(stageMatcher.group(3));
            job.stageDetail = stageMatcher.group(6).trim();
            var resolution = STAGE_RESOLUTION.matcher(job.stageDetail);
            if (resolution.find()) {
                job.currentResolution = Long.parseLong(resolution.group(1));
                if (job.exportMethod.equals("hictk") || (job.exportMethod.equals("direct") && job.currentStage.equals("balance"))) {
                    final boolean done = job.stageDetail.startsWith("Generated ") || job.stageDetail.startsWith("Processed ") ||
                      job.stageDetail.startsWith("Balanced ");
                    final String phase = job.currentStage.equals("balance") ? "balance" : "build";
                    job.exportResolutions.put(job.currentResolution,
                      new ConversionJobDTO.ExportResolution(job.currentResolution, phase, done ? 1 : 0, 1));
                }
            }
            return;
        }
        Matcher toolchainMatcher = TOOLCHAIN_PATTERN.matcher(message);
        if (toolchainMatcher.find()) {
            job.toolchainSource = toolchainMatcher.group(1);
            if (job.toolchainSummary == null || job.toolchainSummary.isBlank()) {
                job.toolchainSummary = "Using " + (job.toolchainSource.equals("bundled") ? "bundled " : "") + "hictk";
            }
            return;
        }
        Matcher overall = OVERALL_PROGRESS_PATTERN.matcher(message);
        if (overall.find()) {
            if (job.stageCount == null) {
                job.overallProgress = clampPercent(overall.group(1));
                job.reportedEtaMillis = parseDurationMillis(overall.group(5));
            } else {
                // Lines from the tool describe only the current stage of an enclosing pipeline.
                job.reportedStageEtaMillis = parseDurationMillis(overall.group(5));
            }
            return;
        }
        Matcher res = RESOLUTION_PROGRESS_PATTERN.matcher(message);
        if (res.find()) {
            if (job.currentStage == null || job.currentStage.isBlank()) {
                job.enterStage(job.direction == ConversionDirection.HICT_TO_MCOOL ? "export_mcool" : "import_hict");
            }
            job.currentResolution = Long.parseLong(res.group(1));
            job.resolutionProgress = clampPercent(res.group(2));
            if (job.stageCount == null) {
                job.stageProgress = job.resolutionProgress;
                job.reportedStageEtaMillis = parseDurationMillis(res.group(6));
            }
        }
    }

    static @NotNull String toClientFilename(final @NotNull Path path, final Path dataDirectory) {
        if (dataDirectory == null) {
            final var fileName = path.getFileName();
            return fileName == null ? path.toString() : fileName.toString();
        }
        final var normalizedDataDirectory = dataDirectory.normalize().toAbsolutePath();
        final var normalizedPath = path.normalize().toAbsolutePath();
        if (normalizedPath.startsWith(normalizedDataDirectory)) {
            return normalizedDataDirectory.relativize(normalizedPath).toString();
        }
        final var fileName = normalizedPath.getFileName();
        return fileName == null ? normalizedPath.toString() : fileName.toString();
    }

    private static @NotNull String humanizeStageName(final @NotNull String stageName) {
        return switch (stageName) {
            case "metadata" -> "Reading metadata";
            case "convert_base" -> "Base .cool conversion";
            case "zoomify" -> "Zoomify";
            case "balance" -> "Balancing";
            case "import_hict" -> "HiCT import";
            case "export_mcool" -> "Export .mcool";
            case "extract_base" -> "Preparing base .cool";
            case "prepare_load" -> "Preparing inputs";
            case "load_base" -> "Loading interactions";
            case "approximate_grid" -> "Preparing export grid";
            case "approximate_scan" -> "Estimating contacts";
            case "approximate_merge" -> "Writing approximate Cooler";
            case "approximate_export" -> "Approximate Cooler export";
            case "export_float" -> "Writing matrix values";
            default -> stageName.replace('_', ' ');
        };
    }

    private static double clampPercent(final String value) {
        try {
            final var percent = Double.parseDouble(value);
            return Math.max(0.0d, Math.min(100.0d, percent)) / 100.0d;
        } catch (NumberFormatException ignored) {
            return 0.0d;
        }
    }

    private static double clampUnit(final String value) {
        try {
            final var parsed = Double.parseDouble(value);
            return Math.max(0.0d, Math.min(1.0d, parsed));
        } catch (NumberFormatException ignored) {
            return 0.0d;
        }
    }

    private static long parseDurationMillis(final String value) {
        if (value == null || value.isBlank()) {
            return -1L;
        }
        final var parts = value.split(":");
        if (parts.length == 2) {
            final long minutes = Long.parseLong(parts[0]);
            final long seconds = Long.parseLong(parts[1]);
            return (minutes * 60 + seconds) * 1000L;
        }
        if (parts.length == 3) {
            final long hours = Long.parseLong(parts[0]);
            final long minutes = Long.parseLong(parts[1]);
            final long seconds = Long.parseLong(parts[2]);
            return (hours * 3600 + minutes * 60 + seconds) * 1000L;
        }
        return -1L;
    }

    private static void deleteTemporaryFile(Path path) {
        if (path == null) return;
        try {
            Files.deleteIfExists(path);
        } catch (IOException e) {
            log.warn("Unable to remove temporary conversion file {}", path, e);
        }
    }

    private void cleanupOldJobs() {
        final var now = clock.millis();
        jobs.values().removeIf(job -> {
            final boolean expired = isExpired(job.finishedAtMs, now);
            if (expired) {
                try {
                    job.removeTemporaryInputs();
                    if (job.deleteOutputOnCleanup && job.outputPublished) {
                        Files.deleteIfExists(job.outputPath);
                    }
                } catch (IOException e) {
                    log.warn("Unable to cleanup temp files for {}", job.jobId, e);
                }
            }
            return expired;
        });
    }

    static boolean isExpired(long finishedAt, long now) {
        return finishedAt > 0 && now - finishedAt > JOB_TTL_MS;
    }

    private RequestTaskScheduler getScheduler(final @NotNull io.vertx.ext.web.RoutingContext ctx) {
        final @NotNull @NonNull LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
        final var wrapper = (ShareableWrappers.RequestTaskSchedulerWrapper) map.get(RequestTaskScheduler.LOCAL_MAP_KEY);
        if (wrapper == null) {
            ctx.fail(new IllegalStateException("Request scheduler is not initialized"));
            return null;
        }
        return wrapper.getRequestTaskScheduler();
    }

    private static class ConversionJobGroup {
        private final String groupId;
        private final ExecutorService executor;
        private final AtomicInteger totalJobs = new AtomicInteger(0);
        private final AtomicInteger finishedJobs = new AtomicInteger(0);

        private ConversionJobGroup(final String groupId, final int maxParallelJobs) {
            this.groupId = groupId;
            this.executor = Executors.newFixedThreadPool(maxParallelJobs);
        }

        private void onJobFinished() {
            if (finishedJobs.incrementAndGet() >= totalJobs.get()) {
                executor.shutdown();
            }
        }
    }

    static class ConversionJob {
        private final Clock clock;
        private final String jobId;
        private final long createdAtMs;
        private final Path sourcePath;
        private final Path outputPath;
        private final Path dataDirectory;
        private final ConversionDirection direction;
        private final int requestedThreads;
        private final boolean deleteSourceOnCleanup;
        private final boolean deleteOutputOnCleanup;
        private final HictkLoadOptions loadOptions;
        private volatile ExampleConversionContext example;
        private volatile String status = "queued";
        private volatile String error = "";
        private final Deque<String> logs = new ArrayDeque<>();
        private long omittedLogLines = 0L;
        private volatile String currentStage = "";
        private volatile String currentStageLabel = "";
        private volatile String stageDetail = "";
        private volatile double stageProgress = 0.0d;
        private volatile double overallProgress = 0.0d;
        private volatile double resolutionProgress = 0.0d;
        private volatile long currentResolution = 0L;
        private volatile String exportMethod = "";
        private volatile String exportValidation = "";
        private volatile Long temporaryBytes;
        private ConversionJobDTO.Resources resources;
        private int selectedThreads;
        private final Map<Long, ConversionJobDTO.ExportResolution> exportResolutions = new java.util.TreeMap<>();
        private volatile Integer stageIndex;
        private volatile Integer stageCount;
        private volatile long reportedEtaMillis = -1L;
        private volatile long reportedStageEtaMillis = -1L;
        private volatile long stageStartedAtMs;
        private volatile long inputSizeBytes = 0L;
        private volatile long outputSizeBytes = 0L;
        private volatile long startedAtMs = 0L;
        private volatile long finishedAtMs = 0L;
        private volatile Thread workerThread = null;
        private volatile Process activeProcess = null;
        private volatile ru.itmo.ctlab.hict.hict_server.workers.WorkerProcess.Progress workerProgress;
        private volatile Path workingOutputPath;
        private Path assemblySnapshot;
        private boolean overwrite;
        private boolean outputPublished;
        private volatile String toolchainSource = "";
        private volatile String toolchainSummary = "";
        private final CopyOnWriteArrayList<String> toolchainNotices = new CopyOnWriteArrayList<>();
        private final CopyOnWriteArrayList<String> toolchainCitations = new CopyOnWriteArrayList<>();
        private final AtomicBoolean cancelRequested = new AtomicBoolean(false);

        ConversionJob(Clock clock, String jobId, Path sourcePath, Path outputPath, Path dataDirectory, ConversionDirection direction, int parallelism, boolean deleteSourceOnCleanup, boolean deleteOutputOnCleanup, HictkLoadOptions loadOptions) {
            this.clock = clock;
            this.createdAtMs = clock.millis();
            this.jobId = jobId;
            this.sourcePath = sourcePath;
            this.outputPath = outputPath;
            this.dataDirectory = dataDirectory;
            this.direction = direction;
            this.requestedThreads = parallelism;
            this.deleteSourceOnCleanup = deleteSourceOnCleanup;
            this.deleteOutputOnCleanup = deleteOutputOnCleanup;
            this.loadOptions = loadOptions == null ? HictkLoadOptions.EMPTY : loadOptions;
        }

        synchronized boolean start() {
            if (cancelRequested.get()) return false;
            workerThread = Thread.currentThread();
            startedAtMs = clock.millis();
            status = "running";
            return true;
        }

        synchronized void beginResources(int selectedThreads) {
            this.selectedThreads = selectedThreads;
            recordResources(selectedThreads, null, null, null);
        }

        private synchronized ConversionJobDTO.Resources resourceSummary() {
            return resources;
        }

        private String workerMessage() {
            final var progress = workerProgress;
            if (progress == null || !"running".equals(status)) return currentStageLabel;
            return progress.stalled() ? "Not responding" : progress.step();
        }

        private void recordResources(int used, Long budget, Long reserved, Long peak) {
            final var reason = used < selectedThreads ? "limited by this conversion stage"
              : used < requestedThreads ? "limited by available CPUs" : null;
            final long previousPeak = resources == null || resources.peakReservedMemoryBytes() == null
              ? 0L : resources.peakReservedMemoryBytes();
            final long peakBytes = Math.max(previousPeak, Math.max(peak == null ? 0L : peak, reserved == null ? 0L : reserved));
            resources = new ConversionJobDTO.Resources(used, requestedThreads, reason, budget, reserved,
              peakBytes == 0 && reserved == null ? null : peakBytes);
        }

        private synchronized String describeThreads() {
            final String requested = requestedThreads > 0 ? Integer.toString(requestedThreads) : "Automatic";
            final String reason = resources.threadLimitReason();
            return "Threads: requested " + requested + " · used " + resources.threads()
              + (reason == null ? "" : " (" + reason + ")");
        }

        synchronized void logFinalResources() {
            if (resources == null) return;
            appendLog(describeThreads());
            if (resources.peakReservedMemoryBytes() != null) {
                appendLog("Peak reserved memory: " + String.format(Locale.ROOT, "%,d bytes", resources.peakReservedMemoryBytes()));
            }
        }

        synchronized void finish(String finalStatus) {
            removeTemporaryInputs();
            workerThread = null;
            activeProcess = null;
            finishedAtMs = clock.millis();
            status = cancelRequested.get() ? "cancelled" : finalStatus;
        }

        private void removeTemporaryInputs() {
            deleteTemporaryFile(assemblySnapshot);
            if (deleteSourceOnCleanup) deleteTemporaryFile(sourcePath);
        }

        private void enterStage(String stage) {
            if (stage.equals(currentStage)) return;
            currentStage = stage;
            currentStageLabel = humanizeStageName(stage);
            stageStartedAtMs = clock.millis();
            reportedStageEtaMillis = -1L;
            currentResolution = 0L;
            resolutionProgress = 0.0;
        }

        private static long timeLeft(boolean running, long reported, long elapsed, double progress) {
            if (!running) return -1L;
            if (reported >= 0) return reported;
            if (elapsed < 5_000 || progress < 0.02 || progress >= 1.0) return -1L;
            return Math.round(elapsed * (1.0 - progress) / progress);
        }

        private void updateOutputSize() {
            try {
                final var current = workingOutputPath == null ? outputPath : workingOutputPath;
                if (Files.exists(current)) outputSizeBytes = Files.size(current);
            } catch (IOException ignored) {
                // ignore
            }
        }

        private synchronized void appendLog(final @NotNull String message) {
            final var timestamp = LOG_TIME.withZone(clock.getZone()).format(clock.instant());
            for (var line : message.lines().toList()) {
                if (logs.size() >= MAX_CONVERSION_LOG_LINES) {
                    logs.removeFirst();
                    omittedLogLines++;
                }
                logs.addLast(timestamp + " " + line);
            }
        }

        private synchronized List<String> snapshotLogs() {
            if (logs.isEmpty()) {
                return List.of();
            }
            final var snapshot = new ArrayList<String>(logs.size() + (omittedLogLines > 0 ? 1 : 0));
            if (omittedLogLines > 0) {
                snapshot.add(
                  "... omitted " + omittedLogLines + " older conversion log line(s); showing the last "
                    + MAX_CONVERSION_LOG_LINES + " ..."
                );
            }
            snapshot.addAll(logs);
            return snapshot;
        }

        private synchronized void setToolchainDetails(JsonObject details) {
            toolchainSource = details.getString("source");
            toolchainSummary = details.getString("summary");
            toolchainNotices.clear();
            details.getJsonArray("notices").forEach(notice -> toolchainNotices.add((String) notice));
            toolchainCitations.clear();
            details.getJsonArray("citations").forEach(citation -> toolchainCitations.add((String) citation));
        }

        private synchronized void trackProcess(Process process) {
            activeProcess = process;
            if (cancelRequested.get()) ProcessTree.stop(process);
        }

        private synchronized void requestCancel() {
            if (finishedAtMs > 0 || outputPublished) return;
            cancelRequested.set(true);
            if (workerThread == null) {
                finish("cancelled");
            }
            if (activeProcess != null) {
                ProcessTree.stop(activeProcess);
            }
            if (workerThread != null) {
                workerThread.interrupt();
            }
        }

        synchronized ConversionJobDTO toDto() {
            final boolean running = status.equals("running");
            final long end = running ? clock.millis() : finishedAtMs;
            final long elapsed = startedAtMs == 0L ? 0L : Math.max(0L, end - startedAtMs);
            final long stageElapsed = stageStartedAtMs == 0L ? 0L : Math.max(0L, end - stageStartedAtMs);
            return new ConversionJobDTO(
                    jobId,
                    status,
                    toClientFilename(sourcePath, dataDirectory),
                    toClientFilename(outputPath, dataDirectory),
                    direction.wireName(),
                    currentStage == null ? "" : currentStage,
                    currentStageLabel == null ? "" : currentStageLabel,
                    stageDetail == null ? "" : stageDetail,
                    stageProgress,
                    overallProgress,
                    resolutionProgress,
                    currentResolution,
                    elapsed,
                    timeLeft(running, reportedEtaMillis, elapsed, overallProgress),
                    stageElapsed,
                    timeLeft(running, reportedStageEtaMillis, stageElapsed, stageProgress),
                    inputSizeBytes,
                    outputSizeBytes,
                    toolchainSource == null ? "" : toolchainSource,
                    toolchainSummary == null ? "" : toolchainSummary,
                    List.copyOf(toolchainNotices),
                    List.copyOf(toolchainCitations),
                    snapshotLogs(),
                    error == null ? "" : error,
                    stageIndex,
                    stageCount,
                    exportMethod,
                    exportValidation,
                    List.copyOf(exportResolutions.values()),
                    temporaryBytes,
                    resources
            );
        }
    }
}
