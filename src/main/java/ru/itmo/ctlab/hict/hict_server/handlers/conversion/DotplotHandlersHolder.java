package ru.itmo.ctlab.hict.hict_server.handlers.conversion;

import ru.itmo.ctlab.hict.hict_server.util.ProcessTree;

import ru.itmo.ctlab.hict.hict_server.jobs.JobArtifacts;

import ru.itmo.ctlab.hict.hict_server.jobs.BackgroundJob;

import io.vertx.core.Vertx;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.web.handler.HttpException;
import io.vertx.core.shareddata.LocalMap;
import io.vertx.ext.web.Router;
import lombok.NonNull;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.jetbrains.annotations.NotNull;
import ru.itmo.ctlab.hict.hict_server.HandlersHolder;
import ru.itmo.ctlab.hict.hict_server.concurrent.RequestTaskScheduler;
import ru.itmo.ctlab.hict.hict_server.dto.response.conversion.ConversionJobDTO;
import ru.itmo.ctlab.hict.hict_server.dto.request.sequence.SequenceAnalysisBudgetRequestDTO;
import ru.itmo.ctlab.hict.hict_server.dto.response.sequence.SequenceAnalysisEstimateResponseDTO;
import ru.itmo.ctlab.hict.hict_server.util.shareable.ShareableWrappers;
import ru.itmo.ctlab.hict.hict_server.workers.WorkerProcess;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

@RequiredArgsConstructor
@Slf4j
public class DotplotHandlersHolder extends HandlersHolder implements AutoCloseable {
  private static final long JOB_TTL_MS = 60 * 60 * 1000L;

  private final @NotNull Vertx vertx;
  private final @NotNull ConcurrentHashMap<String, DotplotJob> jobs = new ConcurrentHashMap<>();
  private final @NotNull ExecutorService executor = Executors.newFixedThreadPool(Math.max(1, Math.min(2, Runtime.getRuntime().availableProcessors())));
  private final @NotNull ExternalToolchainManager toolchainManager = new ExternalToolchainManager();
  private final ScheduledExecutorService diskMonitor = Executors.newSingleThreadScheduledExecutor(runnable -> {
    var thread = new Thread(runnable, "hict-fasta-dotplot-disk-monitor");
    thread.setDaemon(true);
    return thread;
  });

  public List<BackgroundJob> backgroundJobs() {
    final var data = requireDataDirectory().toAbsolutePath().normalize();
    return jobs.values().stream().map(job -> new BackgroundJob(
      job.jobId, "legacy_dotplot", job.status, job.overallProgress, job.createdAtMs,
      job.startedAtMs, job.finishedAtMs, job.workerMessage(), job.error,
      "finished".equals(job.status)
        ? List.of(new BackgroundJob.Output(
          job.outputPath.startsWith(data) ? data.relativize(job.outputPath).toString().replace('\\', '/')
            : "/dotplot/jobs/" + job.jobId + "/download",
          job.outputPath.startsWith(data) ? "open_map" : "download",
          data.relativize(job.sourcePath).toString().replace('\\', '/')))
        : List.of(), new BackgroundJob.Details(job.sourcePath.getFileName().toString(), null, null, null))).toList();
  }

  public boolean cancelBackgroundJob(String id) {
    final var job = jobs.get(id);
    if (job == null) return false;
    job.requestCancel();
    return true;
  }

  @Override
  public void close() {
    jobs.values().forEach(DotplotJob::requestCancel);
    executor.shutdownNow();
    diskMonitor.shutdownNow();
  }

  @Override
  public void addHandlersToRouter(final @NotNull Router router) {
    router.get("/dotplot/jobs/:jobId/download").handler(ctx -> {
      final var job = jobs.get(ctx.pathParam("jobId"));
      if (job == null || !"finished".equals(job.status) || !Files.isRegularFile(job.outputPath)) {
        ctx.fail(new io.vertx.ext.web.handler.HttpException(404, "The dotplot output is unavailable"));
        return;
      }
      ctx.response().putHeader("content-type", "application/octet-stream")
        .putHeader("content-disposition", "attachment; filename*=UTF-8''"
          + java.net.URLEncoder.encode(job.outputPath.getFileName().toString(), java.nio.charset.StandardCharsets.UTF_8).replace("+", "%20"))
        .sendFile(job.outputPath.toString());
    });
    router.post("/dotplot/estimate").handler(ctx -> {
      var body = ctx.body().asJsonObject();
      vertx.executeBlocking(() -> prepareDotplots(body, true), false)
        .onSuccess(response -> ctx.response().putHeader("content-type", "application/json").end(Json.encode(response)))
        .onFailure(ctx::fail);
    });
    router.post("/dotplot/jobs").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) return;
      var body = ctx.body().asJsonObject();
      scheduler.submit(ctx, RequestTaskScheduler.RequestPriority.EXPORT, RequestTaskScheduler.CancellationDomain.EXPORT,
        () -> prepareDotplots(body, false),
        response -> ctx.response().putHeader("content-type", "application/json").end(Json.encode(response)),
        () -> ctx.response().putHeader("content-type", "application/json").end(Json.encode(Map.of("status", "cancelled"))));
    });

    router.post("/dotplot/jobs/list").handler(ctx -> {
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
          return jobs.values().stream().map(DotplotJob::toDto).toList();
        },
        response -> ctx.response().putHeader("content-type", "application/json").end(Json.encode(response))
      );
    });

    router.post("/dotplot/jobs/:jobId/stop").handler(ctx -> {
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
            throw new IllegalArgumentException("Dotplot job not found");
          }
          job.requestCancel();
          return Map.of("status", "cancelling", "jobId", job.jobId);
        },
        response -> ctx.response().putHeader("content-type", "application/json").end(Json.encode(response))
      );
    });
  }

  private Object prepareDotplots(JsonObject body, boolean preview) throws IOException {
    if (body == null) throw new HttpException(400, "fastaFiles is required");
    var fastaFiles = body.getJsonArray("fastaFiles");
    if (fastaFiles == null || fastaFiles.isEmpty()) throw new HttpException(400, "fastaFiles is required");
    try {
      var dataDirectory = requireDataDirectory();
      var outputDirectory = resolveOutputDirectory(body.getString("outputDirectory"));
      var options = options(body, dataDirectory);
      var paths = new ArrayList<Path>();
      for (var value : fastaFiles) {
        if (!(value instanceof String filename)) throw new IllegalArgumentException("fastaFiles must contain paths");
        var fasta = dataDirectory.resolve(filename).normalize();
        if (!fasta.startsWith(dataDirectory) || !Files.isRegularFile(fasta))
          throw new IllegalArgumentException("FASTA file not found: " + filename);
        paths.add(fasta);
      }
      Files.createDirectories(outputDirectory);
      long usable = Files.getFileStore(outputDirectory).getUsableSpace();
      long expected = 0, worst = 0, temporary = 0, bases = 0;
      var overview = new TreeSet<Long>();
      Long warning = null, limit = null;
      String reason = null;
      for (var fasta : paths) {
        var estimate = SelfDotplotPipeline.estimate(options.pipeline(fasta, outputDirectory, "estimate"), usable);
        expected = Math.addExact(expected, estimate.expectedBytes());
        worst = Math.addExact(worst, estimate.worstCaseBytes());
        temporary = Math.addExact(temporary, estimate.temporaryBytes());
        bases = Math.addExact(bases, estimate.rowBp());
        overview.addAll(estimate.overviewLevels());
        if (warning == null) warning = estimate.warningLevel();
        if (limit == null && estimate.limitingLevel() != null) {
          limit = estimate.limitingLevel();
          reason = estimate.hardLimitReason();
        }
      }
      long base = options.binSize();
      long budget = usable / 2;
      if (warning == null && Math.addExact(worst, temporary) > budget) warning = base;
      if (limit == null && Math.addExact(expected, temporary) > usable - SequenceAnalysisHandlersHolder.MINIMUM_FREE_DISK_BYTES) {
        limit = base;
        reason = "The analysis exceeds the memory or disk budget at " + base + " bp. Select a smaller region or fewer resolutions.";
      }
      var cost = new SequenceAnalysisEstimateResponseDTO(bases, bases, List.of(base), List.copyOf(overview),
        expected, worst, temporary, budget, warning, limit, reason);
      if (preview) return cost.toJson();
      SequenceAnalysisHandlersHolder.requireOverlayBudget(cost, SequenceAnalysisBudgetRequestDTO.fromJson(body).acceptLargeOutput());
      cleanupOldJobs();
      var ids = new ArrayList<String>();
      for (var path : paths) {
        var job = new DotplotJob(UUID.randomUUID().toString(), path, outputDirectory, options);
        jobs.put(job.jobId, job);
        ids.add(job.jobId);
        executor.submit(() -> runJob(job));
      }
      return Map.of("status", "submitted", "groupId", UUID.randomUUID().toString(), "jobIds", ids);
    } catch (ArithmeticException overflow) {
      throw new HttpException(413, "This analysis is too large. Select a smaller region or fewer resolutions.");
    } catch (IllegalArgumentException invalid) {
      throw new HttpException(400, invalid.getMessage());
    }
  }

  private DotplotOptions options(JsonObject body, Path dataDirectory) {
    var referenceMapPath = resolveOptionalReferenceMap(dataDirectory, body.getString("referenceMapFilename"));
    var assemblyAgpPath = resolveOptionalAgp(dataDirectory, body.getString("assemblyAgpFilename"));
    return new DotplotOptions(
      Math.max(1, body.getInteger("binSize", 1000)),
      body.getString("resolutions", ""),
      referenceMapPath,
      assemblyAgpPath,
      Math.max(1, body.getInteger("minimizerK", 17)),
      Math.max(1, body.getInteger("minimizerWindow", 5)),
      Math.max(0, body.getInteger("minChainScore", 40)),
      body.getBoolean("skipDiagonal", false),
      Math.max(0, body.getInteger("dropNearDiagonalBins", 0)),
      body.getInteger("alignmentThreads", -1),
      ru.itmo.ctlab.hict.hict_library.util.ProcessingThreads.resolve(body.getInteger("conversionThreads", -1), "HICT_CONVERSION_THREADS"),
      body.getBoolean("overwrite", false),
      Math.max(1, body.getInteger("sampleBp", 250)),
      Math.max(0, body.getInteger("minAlignmentLength", 50)),
      body.getString("extraMinimap2Args", body.getString("extraAlignerArgs", "")),
      body.getString("alignerPreference", ExternalToolchainManager.dotplotAlignerPreference())
    );
  }

  private void runJob(final @NotNull DotplotJob job) {
    synchronized (job) {
      if (job.cancelRequested.get()) return;
      job.status = "running";
      job.workerThread = Thread.currentThread();
      job.startedAtMs = Instant.now().toEpochMilli();
    }
    Path staging = null;
    ScheduledFuture<?> monitoring = null;
    String terminal = "finished";
    try (var scratch = new ConversionScratch(job::log)) {
      job.log("Starting integrated dotplot generation for " + job.sourcePath.getFileName());
      Files.createDirectories(job.outputDirectory);
      checkFreeDisk(job);
      job.diskMonitorActive = true;
      monitoring = diskMonitor.scheduleWithFixedDelay(() -> monitorDisk(job), 1, 1, TimeUnit.SECONDS);
      final var prefix = stripFastaSuffix(job.sourcePath.getFileName().toString()) + ".self.k" + job.options.minimizerK() + "w" + job.options.minimizerWindow();
      final var hictPath = job.outputDirectory.resolve(prefix + ".hict.hdf5");
      job.outputPath = hictPath;
      if (Files.exists(hictPath) && !job.options.overwrite()) {
        throw new IllegalArgumentException("Output file already exists: " + hictPath.getFileName());
      }
      final var toolchain = toolchainManager.requireDotplotToolchain(job.options.alignerPreference());
      final var alignerName = toolchain.selectedDotplotAlignerName(job.options.alignerPreference());
      final var alignerCommand = toolchain.selectedDotplotAlignerCommand(job.options.alignerPreference());
      job.toolchainSource = toolchain.source();
      job.toolchainSummary = alignerName + " alignment with Java PAF/BG2 conversion and " + toolchain.source() + " hictk command " + toolchain.hictkCommand();
      job.toolchainNotices.clear();
      job.toolchainNotices.add("Dotplot generation uses " + alignerName + " (" + alignerCommand + ") for self-alignment and integrated Java PAF/BG2 conversion; Python and Cooler are not required.");
      if (job.options.referenceMapPath() != null) {
        job.toolchainNotices.add("Dotplot zoom resolutions will mirror " + job.options.referenceMapPath().getFileName() + ", with intermediate finer resolutions added from the selected base bin size when needed.");
      }
      if (job.options.assemblyAgpPath() != null) {
        job.toolchainNotices.add("Dotplot FASTA will be transformed with AGP " + job.options.assemblyAgpPath().getFileName() + " before self-alignment.");
      }
      job.toolchainNotices.addAll(toolchain.notices());
      job.toolchainCitations.clear();
      job.toolchainCitations.addAll(toolchain.citations());
      staging = JobArtifacts.stage(job.outputDirectory, job.jobId);
      final var plan = scratch.createRuntimeDirectory().resolve("dotplot.json");
      Files.writeString(plan, io.vertx.core.json.Json.encode(job.options.pipeline(job.sourcePath, staging, prefix)));
      WorkerProcess.runTask("self-dotplot", List.of(plan.toString()), Long.MAX_VALUE, false,
        job::log, progress -> job.workerProgress = progress, job::setActiveProcess, job.cancelRequested::get);
      final var output = staging.resolve(hictPath.getFileName());
      stopMonitoring(job, monitoring);
      checkFreeDisk(job);
      synchronized (job) {
        if (job.cancelRequested.get()) throw new java.util.concurrent.CancellationException();
        try (var files = Files.list(staging)) {
          for (var file : files.filter(path -> !path.equals(output)).toList()) {
            JobArtifacts.publish(vertx.sharedData().getLocalMap("hict_server"), file, job.outputDirectory.resolve(file.getFileName()), job.options.overwrite());
          }
        }
        JobArtifacts.publish(vertx.sharedData().getLocalMap("hict_server"), output, hictPath, job.options.overwrite());
        job.outputPath = hictPath;
        job.overallProgress = 1.0d;
        job.stageProgress = 1.0d;
        job.currentStageLabel = "Dotplot ready";
        job.status = "finished";
        job.finishedAtMs = Instant.now().toEpochMilli();
      }
      job.log("Dotplot generated: " + output.getFileName());
    } catch (Exception | OutOfMemoryError e) {
      if (e instanceof OutOfMemoryError) job.stopReason = SequenceAnalysisHandlersHolder.MEMORY_ERROR;
      terminal = job.stopReason == null && job.cancelRequested.get() ? "cancelled" : "failed";
      job.error = job.stopReason != null ? job.stopReason : ConversionScratch.describe(e);
      job.log("ERROR: " + job.error);
      log.warn("Dotplot job failed", e);
    } finally {
      stopMonitoring(job, monitoring);
      synchronized (job) { job.workerThread = null; }
      Thread.interrupted();
      try { JobArtifacts.remove(staging); }
      catch (IOException cleanup) { log.warn("Could not remove incomplete dotplot outputs", cleanup); }
      synchronized (job) {
        if (job.finishedAtMs == 0) {
          job.status = terminal;
          job.finishedAtMs = Instant.now().toEpochMilli();
        }
      }
    }
  }

  private static void checkFreeDisk(DotplotJob job) throws IOException {
    if (Files.getFileStore(job.outputDirectory).getUsableSpace() < SequenceAnalysisHandlersHolder.MINIMUM_FREE_DISK_BYTES) {
      job.stopReason = SequenceAnalysisHandlersHolder.LOW_DISK_ERROR;
      throw new IOException(job.stopReason);
    }
  }

  private static void monitorDisk(DotplotJob job) {
    synchronized (job) {
      if (!job.diskMonitorActive || job.cancelRequested.get()) return;
      try { checkFreeDisk(job); }
      catch (IOException failure) {
        job.stopReason = failure.getMessage();
        job.requestCancel();
      }
    }
  }

  private static void stopMonitoring(DotplotJob job, ScheduledFuture<?> monitoring) {
    if (monitoring == null) return;
    synchronized (job) { job.diskMonitorActive = false; }
    monitoring.cancel(false);
  }

  private @NotNull Path requireDataDirectory() {
    final var wrapper = (ShareableWrappers.PathWrapper) vertx.sharedData().getLocalMap("hict_server").get("dataDirectory");
    if (wrapper == null) {
      throw new IllegalStateException("Data directory is not present in local map");
    }
    return wrapper.getPath();
  }

  private @NotNull Path resolveOutputDirectory(final String requested) {
    if (requested != null && !requested.isBlank()) {
      final var dataDirectory = requireDataDirectory();
      final var output = dataDirectory.resolve(requested).normalize();
      if (!output.startsWith(dataDirectory)) {
        throw new IllegalArgumentException("Invalid output directory");
      }
      return output;
    }
    final var wrapper = (ShareableWrappers.PathWrapper) vertx.sharedData().getLocalMap("hict_server").get("processedDirectory");
    if (wrapper != null) {
      return wrapper.getPath();
    }
    return requireDataDirectory().resolve("processed").normalize();
  }

  private @org.jetbrains.annotations.Nullable Path resolveOptionalReferenceMap(final @NotNull Path dataDirectory,
                                                                               final String requested) {
    if (requested == null || requested.isBlank()) {
      return null;
    }
    if (!requested.endsWith(".hict.hdf5")) {
      throw new IllegalArgumentException("Reference map must be a .hict.hdf5 file: " + requested);
    }
    final var path = dataDirectory.resolve(requested).normalize();
    if (!path.startsWith(dataDirectory) || !Files.isRegularFile(path)) {
      throw new IllegalArgumentException("Reference .hict.hdf5 file not found: " + requested);
    }
    return path;
  }

  private @org.jetbrains.annotations.Nullable Path resolveOptionalAgp(final @NotNull Path dataDirectory,
                                                                      final String requested) {
    if (requested == null || requested.isBlank()) {
      return null;
    }
    if (!requested.toLowerCase(Locale.ROOT).endsWith(".agp")) {
      throw new IllegalArgumentException("Dotplot FASTA transformation currently accepts .agp files only: " + requested);
    }
    final var path = dataDirectory.resolve(requested).normalize();
    if (!path.startsWith(dataDirectory) || !Files.isRegularFile(path)) {
      throw new IllegalArgumentException("AGP file not found: " + requested);
    }
    return path;
  }

  private static @NotNull String stripFastaSuffix(final @NotNull String filename) {
    var name = filename;
    if (name.toLowerCase(Locale.ROOT).endsWith(".gz")) {
      name = name.substring(0, name.length() - 3);
    }
    for (final var suffix : List.of(".fasta", ".fa", ".fna", ".fas")) {
      if (name.toLowerCase(Locale.ROOT).endsWith(suffix)) {
        return name.substring(0, name.length() - suffix.length());
      }
    }
    return name;
  }

  private void cleanupOldJobs() {
    final var cutoff = Instant.now().toEpochMilli() - JOB_TTL_MS;
    jobs.entrySet().removeIf(entry -> {
      final var job = entry.getValue();
      return job.finishedAtMs > 0L && job.finishedAtMs < cutoff;
    });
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

  private record DotplotOptions(
    int binSize,
    @NotNull String resolutions,
    Path referenceMapPath,
    Path assemblyAgpPath,
    int minimizerK,
    int minimizerWindow,
    int minChainScore,
    boolean skipDiagonal,
    int dropNearDiagonalBins,
    int alignmentThreads,
    int conversionThreads,
    boolean overwrite,
    int sampleBp,
    int minAlignmentLength,
    @NotNull String extraAlignerArgs,
    @NotNull String alignerPreference
  ) {
    SelfDotplotPipeline.Options pipeline(Path fasta, Path directory, String prefix) {
      return new SelfDotplotPipeline.Options(fasta, directory, prefix, binSize, resolutions, referenceMapPath,
        assemblyAgpPath, minimizerK, minimizerWindow, minChainScore, skipDiagonal, dropNearDiagonalBins,
        alignmentThreads, conversionThreads, overwrite, false, sampleBp, minAlignmentLength, extraAlignerArgs,
        alignerPreference);
    }
  }

  private static final class DotplotJob {
    private final @NotNull String jobId;
    private final long createdAtMs = Instant.now().toEpochMilli();
    private final @NotNull Path sourcePath;
    private volatile @NotNull Path outputPath;
    private final @NotNull Path outputDirectory;
    private final @NotNull DotplotOptions options;
    private volatile @NotNull String status = "queued";
    private volatile @NotNull String error = "";
    private final @NotNull CopyOnWriteArrayList<String> logs = new CopyOnWriteArrayList<>();
    private volatile @NotNull String currentStage = "";
    private volatile @NotNull String currentStageLabel = "";
    private volatile double stageProgress = 0.0d;
    private volatile double overallProgress = 0.0d;
    private volatile long startedAtMs = 0L;
    private volatile long finishedAtMs = 0L;
    private volatile Thread workerThread = null;
    private volatile Process activeProcess = null;
    private volatile WorkerProcess.Progress workerProgress;
    private volatile String stopReason;
    private volatile boolean diskMonitorActive;
    private final @NotNull AtomicBoolean cancelRequested = new AtomicBoolean(false);
    private final @NotNull CopyOnWriteArrayList<String> toolchainNotices = new CopyOnWriteArrayList<>(
      List.of("Dotplot generation uses mm2-plus or minimap2 plus integrated Java PAF/BG2 conversion and hictk load/zoomify; Python and Cooler are not required.")
    );
    private final @NotNull CopyOnWriteArrayList<String> toolchainCitations = new CopyOnWriteArrayList<>(
      List.of(
        ru.itmo.ctlab.hict.hict_server.info.AttributionInfo.MINIMAP2.text(),
        ru.itmo.ctlab.hict.hict_server.info.AttributionInfo.MM2_PLUS.text(),
        ru.itmo.ctlab.hict.hict_server.info.AttributionInfo.HICTK.text()
      )
    );
    private volatile @NotNull String toolchainSource = "hictk";
    private volatile @NotNull String toolchainSummary = "Integrated self-alignment dotplot pipeline";

    private DotplotJob(final @NotNull String jobId,
                       final @NotNull Path sourcePath,
                       final @NotNull Path outputDirectory,
                       final @NotNull DotplotOptions options) {
      this.jobId = jobId;
      this.sourcePath = sourcePath;
      this.outputDirectory = outputDirectory;
      this.outputPath = outputDirectory.resolve(stripFastaSuffix(sourcePath.getFileName().toString()) + ".self.hict.hdf5");
      this.options = options;
    }

    private void log(final @NotNull String message) {
      logs.add(message);
      updateProgressFromStageMessage(message);
      synchronized (System.out) {
        System.out.println("[dotplot] " + message);
      }
    }

    private String workerMessage() {
      final var progress = workerProgress;
      if (progress == null || !"running".equals(status)) return currentStageLabel;
      return progress.stalled() ? "Not responding" : progress.step();
    }

    private void updateProgressFromStageMessage(final @NotNull String message) {
      if (!message.startsWith("HICT_STAGE ")) {
        return;
      }
      final var detailIndex = message.indexOf(" detail=");
      final var metadata = detailIndex >= 0 ? message.substring("HICT_STAGE ".length(), detailIndex) : message.substring("HICT_STAGE ".length());
      if (detailIndex >= 0) {
        currentStageLabel = message.substring(detailIndex + " detail=".length());
      }
      for (final var token : metadata.split("\\s+")) {
        final var separator = token.indexOf('=');
        if (separator <= 0 || separator + 1 >= token.length()) {
          continue;
        }
        final var key = token.substring(0, separator);
        final var value = token.substring(separator + 1);
        try {
          switch (key) {
            case "stage" -> currentStage = value;
            case "progress" -> stageProgress = Double.parseDouble(value);
            case "overall" -> overallProgress = Double.parseDouble(value);
            default -> {
            }
          }
        } catch (NumberFormatException ignored) {
          // Keep the previous progress value if a malformed diagnostic line reaches the UI.
        }
      }
    }

    private synchronized void setActiveProcess(Process process) {
      activeProcess = process;
      if (process != null && cancelRequested.get()) ProcessTree.stop(process);
    }

    private synchronized void requestCancel() {
      if (finishedAtMs > 0) return;
      cancelRequested.set(true);
      if ("queued".equals(status)) {
        status = "cancelled";
        currentStageLabel = "Cancellation requested";
        finishedAtMs = Instant.now().toEpochMilli();
      } else if ("running".equals(status)) {
        currentStageLabel = "Cancelling";
      }
      final var process = activeProcess;
      if (process != null) {
        ProcessTree.stop(process);
      }
      final var thread = workerThread;
      if (thread != null) {
        thread.interrupt();
      }
      log("Cancellation requested.");
    }

    private ConversionJobDTO toDto() {
      final var elapsed = startedAtMs <= 0L
        ? 0L
        : (finishedAtMs > 0L ? finishedAtMs : Instant.now().toEpochMilli()) - startedAtMs;
      return new ConversionJobDTO(
        jobId,
        status,
        sourcePath.getFileName().toString(),
        outputPath.getFileName().toString(),
        "fasta-to-dotplot",
        currentStage,
        currentStageLabel,
        "",
        stageProgress,
        overallProgress,
        0.0d,
        0L,
        elapsed,
        0L,
        0L,
        0L,
        safeSize(sourcePath),
        safeSize(outputPath),
        toolchainSource,
        toolchainSummary,
        List.copyOf(toolchainNotices),
        List.copyOf(toolchainCitations),
        List.copyOf(logs),
        error,
        null,
        null,
        "", "", List.of(), null, null
      );
    }

    private static long safeSize(final @NotNull Path path) {
      try {
        return Files.exists(path) ? Files.size(path) : 0L;
      } catch (IOException ignored) {
        return 0L;
      }
    }
  }
}
