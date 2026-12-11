/*
 * MIT License
 *
 * Copyright (c) 2021-2026. Aleksandr Serdiukov, Anton Zamyatin, Aleksandr Sinitsyn, Vitalii Dravgelis and Computer Technologies Laboratory ITMO University team.
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 */

package ru.itmo.ctlab.hict.hict_server;

import ru.itmo.ctlab.hict.hict_server.jobs.BackgroundJobsHandlersHolder;

import ru.itmo.ctlab.hict.hict_server.handlers.normalization.NormalizationHandlersHolder;
import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import io.vertx.config.ConfigRetriever;
import io.vertx.config.ConfigRetrieverOptions;
import io.vertx.config.ConfigStoreOptions;
import io.vertx.core.AbstractVerticle;
import io.vertx.core.Future;
import io.vertx.core.Launcher;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.http.HttpServer;
import io.vertx.core.http.HttpServerOptions;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.core.logging.SLF4JLogDelegateFactory;
import io.vertx.core.shareddata.LocalMap;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.handler.BodyHandler;
import io.vertx.ext.web.handler.CorsHandler;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import org.jetbrains.annotations.NotNull;
import org.slf4j.LoggerFactory;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.hdf5.HDF5LibraryInitializer;
import ru.itmo.ctlab.hict.hict_library.visualization.SimpleVisualizationOptions;
import ru.itmo.ctlab.hict.hict_library.visualization.colormap.gradient.SimpleLinearGradient;
import ru.itmo.ctlab.hict.hict_server.concurrent.RequestTaskScheduler;
import ru.itmo.ctlab.hict.hict_server.diagnostics.RequestStatistics;
import ru.itmo.ctlab.hict.hict_server.handlers.fileop.FileOpHandlersHolder;
import ru.itmo.ctlab.hict.hict_server.handlers.fileop.SessionAutosaveService;
import ru.itmo.ctlab.hict.hict_server.history.AssemblyHistoryHandlersHolder;
import ru.itmo.ctlab.hict.hict_server.handlers.files.FSHandlersHolder;
import ru.itmo.ctlab.hict.hict_server.handlers.files.ProcessedStorageHandlersHolder;
import ru.itmo.ctlab.hict.hict_server.handlers.names.NameMappingHandlersHolder;
import ru.itmo.ctlab.hict.hict_server.handlers.operations.ScaffoldingOpHandlersHolder;
import ru.itmo.ctlab.hict.hict_server.handlers.conversion.ConversionHandlersHolder;
import ru.itmo.ctlab.hict.hict_server.handlers.conversion.DotplotHandlersHolder;
import ru.itmo.ctlab.hict.hict_server.handlers.info.ApiDocsHandlersHolder;
import ru.itmo.ctlab.hict.hict_server.handlers.info.InfoHandlersHolder;
import ru.itmo.ctlab.hict.hict_server.handlers.tiles.RenderPipelineConfig;
import ru.itmo.ctlab.hict.hict_server.handlers.tiles.TileHandlersHolder;
import ru.itmo.ctlab.hict.hict_server.handlers.tracks.TrackHandlersHolder;
import ru.itmo.ctlab.hict.hict_server.info.AttributionInfo;
import ru.itmo.ctlab.hict.hict_server.util.shareable.ShareableWrappers;

import java.awt.*;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

@Slf4j(topic = "MainVerticle")
public class MainVerticle extends AbstractVerticle {
  private RequestTaskScheduler requestTaskScheduler;
  private ru.itmo.ctlab.hict.hict_server.handlers.conversion.SequenceAnalysisHandlersHolder sequenceAnalysis;
  private BackgroundJobsHandlersHolder backgroundJobs;
  private FileOpHandlersHolder fileOperations;
  private SessionAutosaveService autosave;
  private String bindHost = "0.0.0.0";

  public static void main(final String[] args) {
    Launcher.executeCommand("run", MainVerticle.class.getName());
  }

  @Override
  public void start(final Promise<Void> startPromise) throws Exception {
    javax.imageio.ImageIO.setUseCache(false);
    // set vertx logger delegate factory to slf4j
    String logFactory = System.getProperty("org.vertx.logger-delegate-factory-class-name");
    if (logFactory == null) {
      System.setProperty("org.vertx.logger-delegate-factory-class-name", SLF4JLogDelegateFactory.class.getName());
    }

    final Logger root = (Logger) LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
    final var rootLogLevel = resolveRootLogLevel();
    root.setLevel(rootLogLevel);

    log.info("Logging initialized at {} level", rootLogLevel);

    // Extracting/loading native libraries can take seconds on first startup.
    // Keep it off the Vert.x event loop and propagate failures to deployment.
    vertx.<Void>executeBlocking(loading -> {
      try {
        initializeNativeLibraries();
        loading.complete();
      } catch (Throwable failure) {
        loading.fail(failure);
      }
    }, false).onSuccess(ignored -> configureAndStartServer(startPromise))
      .onFailure(startPromise::fail);
  }

  protected void initializeNativeLibraries() {
    HDF5LibraryInitializer.initializeHDF5Library();
  }

  private void configureAndStartServer(final Promise<Void> startPromise) {
    final ConfigStoreOptions jsonEnvConfig = new ConfigStoreOptions().setType("env")
        .setConfig(new JsonObject().put("keys",
            new JsonArray()
              .add("DATA_DIR")
              .add("HICT_DATA_DIR")
              .add("PROCESSED_DIR")
              .add("HICT_AUTOSAVE_MINUTES")
              .add("HICT_AUTOSAVE_KEEP")
              .add("TILE_SIZE")
              .add("HICT_PORT")
              .add("VXPORT")
              .add("WEBUI_PORT")
              .add("SERVE_WEBUI")
              .add("AUTO_OPEN_BROWSER")
              .add("HICT_BIND_HOST")
              .add("MIN_DS_POOL")
              .add("MAX_DS_POOL")
              .add("HICT_WORKERS_TOTAL_MAX")
              .add("HICT_WORKERS_QUEUE_CAPACITY")
              .add("HICT_WORKERS_KEEPALIVE_SECONDS")
              .add("HICT_WORKERS_UI_MIN")
              .add("HICT_WORKERS_UI_MAX")
              .add("HICT_WORKERS_ASSEMBLY_MIN")
              .add("HICT_WORKERS_ASSEMBLY_MAX")
              .add("HICT_WORKERS_TILE_MIN")
              .add("HICT_WORKERS_TILE_MAX")
              .add("HICT_WORKERS_TRACK_MIN")
              .add("HICT_WORKERS_TRACK_MAX")
              .add("HICT_WORKERS_EXPORT_MIN")
              .add("HICT_WORKERS_EXPORT_MAX")));
    final ConfigRetrieverOptions myOptions = new ConfigRetrieverOptions().addStore(jsonEnvConfig);
    final ConfigRetriever configRetriever = ConfigRetriever.create(vertx, myOptions);
    configRetriever.getConfig(event -> {
      if (event.failed()) {
        log.error("Failed to load server configuration", event.cause());
        startPromise.fail(event.cause());
        return;
      }

      final var config = event.result();
      final int hictPort = getIntegerSetting(config, "HICT_PORT", -1);
      final int vxPort = getIntegerSetting(config, "VXPORT", -1);
      final int webUiPort = getIntegerSetting(config, "WEBUI_PORT", -1);
      final int port = hictPort >= 0 ? hictPort : vxPort >= 0 ? vxPort : webUiPort >= 0 ? webUiPort : 8080;
      final boolean legacyTwoPorts = hictPort < 0 && vxPort >= 0 && webUiPort >= 0 && vxPort != webUiPort;
      final boolean serveWebUi = getBooleanSetting(config, "SERVE_WEBUI", true);
      final Router router;
      try {
        configureServerState(config, port);
        router = createRouter(serveWebUi);
      } catch (final Exception ex) {
        log.error("Failed to initialize server state", ex);
        startPromise.fail(ex);
        return;
      }

      listen(router, port, serveWebUi)
        .compose(primary -> {
          final var state = vertx.sharedData().getLocalMap("hict_server");
          state.put("VXPORT", primary.actualPort());
          state.put("HICT_PORT", primary.actualPort());
          if (!legacyTwoPorts) {
            return Future.succeededFuture(primary);
          }
          return listen(router, webUiPort, serveWebUi)
            .recover(failure -> primary.close().compose(ignored -> Future.failedFuture(failure)));
        })
        .onSuccess(browserServer -> {
          AttributionInfo.startupBannerLines().forEach(log::info);
          if (serveWebUi && getBooleanSetting(config, "AUTO_OPEN_BROWSER", false)) {
            tryOpenBrowser(browserServer.actualPort());
          }
          startPromise.complete();
        })
        .onFailure(failure -> {
          log.error("Failed to start HiCT HTTP server", failure);
          startPromise.fail(failure);
        });
    });
  }

  @Override
  public void stop(final Promise<Void> stopPromise) {
    vertx.<Void>executeBlocking(blocking -> {
      try {
        try {
          if (this.backgroundJobs != null) this.backgroundJobs.close();
          else {
            if (this.normalization != null) this.normalization.close();
            if (this.sequenceAnalysis != null) this.sequenceAnalysis.close();
          }
        } finally {
          try {
            if (this.autosave != null) this.autosave.close();
            if (this.requestTaskScheduler != null) {
              this.requestTaskScheduler.close();
              this.requestTaskScheduler = null;
            }
          } finally {
            if (this.fileOperations != null) this.fileOperations.closeSession();
          }
        }
        blocking.complete();
      } catch (Throwable failure) {
        blocking.fail(failure);
      }
    }, false).onComplete(result -> {
      if (result.succeeded()) stopPromise.complete();
      else stopPromise.fail(result.cause());
    });
  }

  private static @NotNull Level resolveRootLogLevel() {
    final var value = firstNonBlank(
      System.getProperty("HICT_LOG_LEVEL"),
      System.getenv("HICT_LOG_LEVEL")
    );
    if (value == null) {
      return Level.INFO;
    }
    return Level.toLevel(value.trim().toUpperCase(Locale.ROOT), Level.INFO);
  }

  private static String firstNonBlank(final String... values) {
    for (final var value : values) {
      if (value != null && !value.isBlank()) {
        return value;
      }
    }
    return null;
  }

  private static int getIntegerSetting(final @NotNull JsonObject config,
                                       final @NotNull String key,
                                       final int defaultValue) {
    final Object raw = config.getValue(key);
    if (raw instanceof Number number) {
      return number.intValue();
    }
    if (raw instanceof String value && !value.isBlank()) {
      try {
        return Integer.parseInt(value.trim());
      } catch (final NumberFormatException ignored) {
        // Fall through to system property/default.
      }
    }
    final String systemPropertyValue = System.getProperty(key);
    if (systemPropertyValue != null && !systemPropertyValue.isBlank()) {
      try {
        return Integer.parseInt(systemPropertyValue.trim());
      } catch (final NumberFormatException ignored) {
        // Fall through to default.
      }
    }
    return defaultValue;
  }

  private static @NotNull String getStringSetting(final @NotNull JsonObject config,
                                                  final @NotNull String key,
                                                  final @NotNull String defaultValue) {
    final Object raw = config.getValue(key);
    if (raw instanceof String value && !value.isBlank()) {
      return value.trim();
    }
    final String systemPropertyValue = System.getProperty(key);
    if (systemPropertyValue != null && !systemPropertyValue.isBlank()) {
      return systemPropertyValue.trim();
    }
    return defaultValue;
  }

  private static boolean getBooleanSetting(final JsonObject config, final String key, final boolean defaultValue) {
    final var override = System.getProperty(key);
    if (override != null && !override.isBlank()) {
      return Boolean.parseBoolean(override.trim());
    }
    final var raw = config.getValue(key);
    return raw == null ? defaultValue : Boolean.parseBoolean(raw.toString().trim());
  }

  private void configureServerState(final @NotNull JsonObject config, final int port) {
    final var dataDirectoryString = getStringSetting(config, "HICT_DATA_DIR", getStringSetting(config, "DATA_DIR", "."));
    final var dataDirectory = Path.of(dataDirectoryString).normalize().toAbsolutePath().normalize();
    final var processedDirectoryString = getStringSetting(
      config, "PROCESSED_DIR",
      dataDirectory.resolve("processed").toString()
    );
    final var processedDirectory = Path.of(processedDirectoryString).normalize().toAbsolutePath().normalize();
    System.setProperty("hict.worker.logDirectory", processedDirectory.resolve("worker_logs").toString());
    final var tileSize = getIntegerSetting(config, "TILE_SIZE", 256);
    final var minDSPool = getIntegerSetting(config, "MIN_DS_POOL", 4);
    final var maxDSPool = getIntegerSetting(config, "MAX_DS_POOL", 16);
    final var bindHost = getStringSetting(config, "HICT_BIND_HOST", "0.0.0.0");
    this.bindHost = bindHost;
    final int cores = Math.max(2, Runtime.getRuntime().availableProcessors());
    final int totalWorkersDefault = Math.max(10, cores * 2);
    final int totalWorkers = getIntegerSetting(config, "HICT_WORKERS_TOTAL_MAX", totalWorkersDefault);
    final int queueCapacity = getIntegerSetting(config, "HICT_WORKERS_QUEUE_CAPACITY", 32);
    final int keepAliveSeconds = getIntegerSetting(config, "HICT_WORKERS_KEEPALIVE_SECONDS", 30);
    final int defaultPoolMax = Math.max(2, Math.min(totalWorkers, cores));
    final var perPrioritySizing = new EnumMap<RequestTaskScheduler.RequestPriority, RequestTaskScheduler.PoolSizing>(
      RequestTaskScheduler.RequestPriority.class
    );
    perPrioritySizing.put(
      RequestTaskScheduler.RequestPriority.UI_UX,
      new RequestTaskScheduler.PoolSizing(
        getIntegerSetting(config, "HICT_WORKERS_UI_MIN", 4),
        getIntegerSetting(config, "HICT_WORKERS_UI_MAX", defaultPoolMax)
      )
    );
    perPrioritySizing.put(
      RequestTaskScheduler.RequestPriority.ASSEMBLY,
      new RequestTaskScheduler.PoolSizing(
        getIntegerSetting(config, "HICT_WORKERS_ASSEMBLY_MIN", 4),
        getIntegerSetting(config, "HICT_WORKERS_ASSEMBLY_MAX", defaultPoolMax)
      )
    );
    perPrioritySizing.put(
      RequestTaskScheduler.RequestPriority.TILE,
      new RequestTaskScheduler.PoolSizing(
        getIntegerSetting(config, "HICT_WORKERS_TILE_MIN", 8),
        getIntegerSetting(config, "HICT_WORKERS_TILE_MAX", defaultPoolMax)
      )
    );
    perPrioritySizing.put(
      RequestTaskScheduler.RequestPriority.TRACK,
      new RequestTaskScheduler.PoolSizing(
        getIntegerSetting(config, "HICT_WORKERS_TRACK_MIN", 4),
        getIntegerSetting(config, "HICT_WORKERS_TRACK_MAX", defaultPoolMax)
      )
    );
    perPrioritySizing.put(
      RequestTaskScheduler.RequestPriority.EXPORT,
      new RequestTaskScheduler.PoolSizing(
        getIntegerSetting(config, "HICT_WORKERS_EXPORT_MIN", 2),
        getIntegerSetting(config, "HICT_WORKERS_EXPORT_MAX", defaultPoolMax)
      )
    );

    log.info("Writing server configuration to local shared state");
    final @NotNull @NonNull LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
    map.put("dataDirectory", new ShareableWrappers.PathWrapper(dataDirectory));
    map.put("autosaveMinutes", getIntegerSetting(config, "HICT_AUTOSAVE_MINUTES", 5));
    map.put("autosaveKeep", getIntegerSetting(config, "HICT_AUTOSAVE_KEEP", 3));
    map.put("processedDirectory", new ShareableWrappers.PathWrapper(processedDirectory));
    map.put("tileSize", tileSize);
    map.put("VXPORT", port);
    map.put("HICT_PORT", port);
    map.put("HICT_BIND_HOST", bindHost);
    map.put("MIN_DS_POOL", minDSPool);
    map.put("MAX_DS_POOL", maxDSPool);
    this.requestTaskScheduler = new RequestTaskScheduler(
      vertx,
      new RequestTaskScheduler.SchedulerConfig(
        totalWorkers,
        queueCapacity,
        keepAliveSeconds,
        perPrioritySizing
      )
    );
    map.put(
      RequestTaskScheduler.LOCAL_MAP_KEY,
      new ShareableWrappers.RequestTaskSchedulerWrapper(this.requestTaskScheduler)
    );

    final var defaultVisualizationOptions = new SimpleVisualizationOptions(
      10.0,
      0.0,
      false,
      false,
      false,
      false,
      0.995d,
      new SimpleLinearGradient(
        32,
        new Color(255, 255, 255, 0),
        new Color(0, 96, 0, 255),
        0.0d,
        1.0d
      )
    );

    map.put(
      "visualizationOptions",
      new ShareableWrappers.SimpleVisualizationOptionsWrapper(defaultVisualizationOptions)
    );
    map.put(
      RenderPipelineConfig.LOCAL_MAP_KEY,
      new ShareableWrappers.RenderPipelineConfigWrapper(RenderPipelineConfig.disabled())
    );

    log.info("Using {} as data directory", dataDirectory);
    log.info("Using {} as processed directory", processedDirectory);
    log.info("Using tile size {}", tileSize);
  }

  private NormalizationHandlersHolder normalization;

  private @NotNull Router createRouter(final boolean serveWebUi) {
    final var router = Router.router(vertx);
    final var shutdownToken = System.getenv("HICT_LAUNCHER_SHUTDOWN_TOKEN");
    if (shutdownToken != null && !shutdownToken.isBlank()) {
      router.post("/shutdown").handler(ctx -> {
        final var remote = ctx.request().remoteAddress().hostAddress();
        final var supplied = ctx.request().getHeader("X-HiCT-Shutdown-Token");
        if (!launcherShutdownAuthorized(remote, shutdownToken, supplied)) {
          ctx.response().setStatusCode(403).end();
          return;
        }
        ctx.response().setStatusCode(202).end().onSuccess(ignored -> vertx.close());
      });
    }
    final var requestStatistics = new RequestStatistics();
    router.route().handler(CorsHandler.create()
      .allowedMethod(io.vertx.core.http.HttpMethod.GET)
      .allowedMethod(io.vertx.core.http.HttpMethod.POST)
      .allowedMethod(io.vertx.core.http.HttpMethod.OPTIONS)
      .allowedHeader("Access-Control-Request-Method")
      .allowedHeader("Access-Control-Allow-Credentials")
      .allowedHeader("Access-Control-Allow-Origin")
      .allowedHeader("Access-Control-Allow-Headers")
      .allowedHeader("Content-Type")
      .allowedHeader("X-HiCT-History-Session")
      .allowedHeader("X-HiCT-History-Revision")
      .exposedHeader("X-HiCT-History")
      .exposedHeader("X-HiCT-Cancelled")
      .exposedHeader("X-HiCT-Rows")
      .exposedHeader("X-HiCT-Tile-Statistics")
      .exposedHeader("X-HiCT-Tile-Ms")
      .exposedHeader("X-HiCT-Tile-Path")
      .exposedHeader("X-HiCT-Tile-Native-Bp")
      .exposedHeader("X-HiCT-Tile-Read-Cells")
      .exposedHeader("X-HiCT-Cols")
      .exposedHeader("X-HiCT-Signal-Mode")
      .exposedHeader("X-HiCT-Source")
      .exposedHeader("X-HiCT-Cell-Semantics")
      .exposedHeader("X-HiCT-Unit"));
    router.route().handler(ctx -> {
      requestStatistics.recordStarted(ctx.normalizedPath());
      ctx.addBodyEndHandler(ignored -> requestStatistics.recordFinished());
      ctx.next();
    });
    final var dataDirectory = ((ShareableWrappers.PathWrapper)
      vertx.sharedData().getLocalMap("hict_server").get("dataDirectory")).getPath();
    router.route().handler(BodyHandler.create()
      .setUploadsDirectory(dataDirectory.resolve(ConversionHandlersHolder.UPLOAD_DIRECTORY_NAME).toString())
      .setDeleteUploadedFilesOnEnd(true)
      .setBodyLimit(2L * 1024 * 1024 * 1024));

    vertx.exceptionHandler(event -> {
      log.error("An exception was caught at the top level", event);
      log.debug(event.getMessage());
    });

    getVertx().exceptionHandler(err -> log.error("An exception was caught at VertX top-level", err));

    final List<HandlersHolder> handlersHolders = new ArrayList<>();
    handlersHolders.add(new FSHandlersHolder(vertx));
    handlersHolders.add(new TileHandlersHolder(vertx));
    this.normalization = new NormalizationHandlersHolder(vertx);
    this.fileOperations = new FileOpHandlersHolder(vertx, this.normalization::cancelForMapChange,
      this.normalization::cancelForSecondaryChange);
    handlersHolders.add(this.fileOperations);
    handlersHolders.add(new ru.itmo.ctlab.hict.hict_server.handlers.conversion.DotplotResultsHandlers(vertx, this.fileOperations));
    handlersHolders.add(new ScaffoldingOpHandlersHolder(vertx));
    var history = new AssemblyHistoryHandlersHolder(vertx, requestTaskScheduler);
    handlersHolders.add(history);
    var shared = vertx.sharedData().<String, Object>getLocalMap("hict_server");
    this.autosave = new SessionAutosaveService(vertx, requestTaskScheduler, history, dataDirectory,
      (int) shared.get("autosaveMinutes"), (int) shared.get("autosaveKeep"));
    history.setAutosave(autosave);
    fileOperations.setAutosave(autosave);
    autosave.addHandlers(router);
    handlersHolders.add(new NameMappingHandlersHolder(vertx));
    final var conversions = new ConversionHandlersHolder(vertx);
    final var dotplots = new DotplotHandlersHolder(vertx);
    handlersHolders.add(conversions);
    handlersHolders.add(dotplots);
    this.sequenceAnalysis = new ru.itmo.ctlab.hict.hict_server.handlers.conversion.SequenceAnalysisHandlersHolder(vertx);
    handlersHolders.add(this.sequenceAnalysis);
    handlersHolders.add(new InfoHandlersHolder(vertx, requestStatistics));
    handlersHolders.add(new ApiDocsHandlersHolder());
    final var tracks = new TrackHandlersHolder(vertx);
    handlersHolders.add(tracks);
    handlersHolders.add(this.normalization);
    final var fastaOnly = new ru.itmo.ctlab.hict.hict_server.handlers.fastaonly.FastaOnlyHandlersHolder(vertx);
    final var examples = new ru.itmo.ctlab.hict.hict_server.handlers.examples.ExamplesHandlersHolder(vertx);
    handlersHolders.add(fastaOnly);
    handlersHolders.add(examples);
    this.backgroundJobs = new BackgroundJobsHandlersHolder(List.of(
      new BackgroundJobsHandlersHolder.Service(
        "conversion", conversions::backgroundJobs, conversions::cancelBackgroundJob, conversions::close),
      new BackgroundJobsHandlersHolder.Service(
        "legacy-dotplot", dotplots::backgroundJobs, dotplots::cancelBackgroundJob, dotplots::close),
      new BackgroundJobsHandlersHolder.Service(
        "sequence", sequenceAnalysis::backgroundJobs, sequenceAnalysis::cancelBackgroundJob, sequenceAnalysis::close),
      new BackgroundJobsHandlersHolder.Service(
        "track", tracks::backgroundJobs, tracks::cancelBackgroundJob, tracks::close),
      new BackgroundJobsHandlersHolder.Service(
        "coverage", normalization::backgroundJobs, normalization::cancelBackgroundJob, normalization::close),
      new BackgroundJobsHandlersHolder.Service(
        "fasta", fastaOnly::backgroundJobs, fastaOnly::cancelBackgroundJob, fastaOnly::close),
      new BackgroundJobsHandlersHolder.Service("worker",
        ru.itmo.ctlab.hict.hict_server.workers.WorkerJobs::snapshot,
        ru.itmo.ctlab.hict.hict_server.workers.WorkerJobs::cancel,
        ru.itmo.ctlab.hict.hict_server.workers.WorkerJobs::clear),
      new BackgroundJobsHandlersHolder.Service(
        "download", examples::backgroundJobs, examples::cancelBackgroundJob, examples::close)
    ));
    handlersHolders.add(this.backgroundJobs);
    handlersHolders.add(new ProcessedStorageHandlersHolder(vertx, requestTaskScheduler,
      () -> backgroundJobs.snapshot().stream().anyMatch(ru.itmo.ctlab.hict.hict_server.jobs.BackgroundJob::canCancel)));

    router.route().failureHandler(MainVerticle::respondFailure);

    log.info("Configuring router");
    handlersHolders.forEach(handlersHolder -> handlersHolder.addHandlersToRouter(router));
    if (serveWebUi) {
      WebUiRoutes.mount(router);
    }
    return router;
  }

  private Future<HttpServer> listen(final Router router, final int port, final boolean serveWebUi) {
    final var options = new HttpServerOptions().setCompressionSupported(true);
    return vertx.createHttpServer(options).requestHandler(router).listen(port, this.bindHost)
      .onSuccess(server -> log.info("HiCT listening on http://{}:{}/ ({})",
        this.bindHost, server.actualPort(), serveWebUi ? "API and WebUI" : "API"));
  }

  private void tryOpenBrowser(final int port) {
    try {
      if (!java.awt.Desktop.isDesktopSupported()
        || !java.awt.Desktop.getDesktop().isSupported(java.awt.Desktop.Action.BROWSE)) {
        log.info("Desktop browsing is not supported on this system, skipping automatic WebUI launch");
        return;
      }
      java.awt.Desktop.getDesktop().browse(java.net.URI.create("http://localhost:" + port + "/"));
    } catch (final Exception ex) {
      log.warn("Failed to open WebUI in the default browser", ex);
    }
  }

  static boolean launcherShutdownAuthorized(String remote, String expected, String supplied) {
    if (remote == null || expected == null || expected.isBlank() || supplied == null) return false;
    try {
      return java.net.InetAddress.getByName(remote).isLoopbackAddress()
        && java.security.MessageDigest.isEqual(
          expected.getBytes(java.nio.charset.StandardCharsets.UTF_8),
          supplied.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    } catch (java.net.UnknownHostException malformed) {
      return false;
    }
  }

  static void respondFailure(io.vertx.ext.web.RoutingContext ctx) {
    final var failure = ctx.failure();
    final int statusCode;
    if (failure instanceof io.vertx.ext.web.handler.HttpException http) {
      statusCode = http.getStatusCode();
    } else if (failure instanceof IllegalArgumentException || failure instanceof io.vertx.core.json.DecodeException) {
      statusCode = 400;
    } else if (failure instanceof NoOpenFileException || failure instanceof IllegalStateException && failure.getMessage() != null) {
      statusCode = 409;
    } else {
      statusCode = ctx.statusCode() >= 400 ? ctx.statusCode() : 500;
    }
    final String message;
    if (statusCode >= 500) {
      final var reference = java.util.UUID.randomUUID().toString().substring(0, 8);
      log.error("Request failed. Reference {} for {} {}", reference, ctx.request().method(), ctx.request().path(), failure);
      message = "Internal error. Reference " + reference;
    } else {
      message = failureMessage(failure);
      log.info("Request rejected: {} {} ({})", ctx.request().method(), ctx.request().path(), statusCode);
    }
    if (ctx.response().headWritten() || ctx.response().ended()) return;
    ctx.response()
      .putHeader("content-type", "application/json")
      .setStatusCode(statusCode)
      .end(Json.encode(Map.of("error", message)));
  }

  /** Vert.x keeps the user-facing explanation in payload, not getMessage() ("Conflict"). */
  public static String failureMessage(Throwable failure) {
    if (failure instanceof NameMappingHandlersHolder.DuplicateNameException duplicate) return duplicate.getMessage();
    if (failure instanceof NoOpenFileException) return "Open a map first";
    if (failure instanceof NumberFormatException) return "Invalid number in the request";
    if (failure instanceof io.vertx.core.json.DecodeException) return "Expected a JSON request object";
    final var message = failure instanceof io.vertx.ext.web.handler.HttpException http && http.getPayload() != null
      ? http.getPayload() : failure == null ? null : failure.getMessage();
    if (message == null || message.isBlank() ||
      JAVA_FAILURE_TEXT.matcher(message).find()) return "Request failed";
    return message;
  }

  private static final java.util.regex.Pattern JAVA_FAILURE_TEXT = java.util.regex.Pattern.compile(
    "java\\.|javax\\.|Exception|Cannot invoke|Cannot read field|ClassCast|IndexOutOfBounds|For input string|ru\\.itmo|io\\.vertx");
}
