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

package ru.itmo.ctlab.hict.hict_server.handlers.fileop;

import ch.systemsx.cisd.hdf5.HDF5Factory;

import ru.itmo.ctlab.hict.hict_server.dto.RequestJson;
import ru.itmo.ctlab.hict.hict_server.dto.response.fileop.SessionSnapshotDTO;

import ru.itmo.ctlab.hict.hict_server.NoOpenFileException;

import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;
import io.vertx.core.shareddata.LocalMap;
import io.vertx.ext.web.Router;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.ArrayUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import ru.itmo.ctlab.hict.hict_library.assembly.AGPProcessor;
import ru.itmo.ctlab.hict.hict_library.assembly.AGPInput;
import ru.itmo.ctlab.hict.hict_library.assembly.AssemblyLayoutConverter;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.Initializers;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.ChunkedFile;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.resolution.ResolutionDescriptor;
import ru.itmo.ctlab.hict.hict_library.domain.ContigDescriptor;
import ru.itmo.ctlab.hict.hict_library.domain.ContigHideType;
import ru.itmo.ctlab.hict.hict_library.domain.QueryLengthUnit;
import ru.itmo.ctlab.hict.hict_library.visualization.SimpleVisualizationOptions;
import ru.itmo.ctlab.hict.hict_library.visualization.colormap.gradient.MultiStopGradient;
import ru.itmo.ctlab.hict.hict_server.HandlersHolder;
import ru.itmo.ctlab.hict.hict_server.concurrent.RequestTaskScheduler;
import ru.itmo.ctlab.hict.hict_server.dto.request.fileop.AssemblyExportRequestDTO;
import ru.itmo.ctlab.hict.hict_server.dto.request.fileop.LoadAgpRequestDTO;
import ru.itmo.ctlab.hict.hict_server.dto.response.assembly.AgpCheckDTO;
import ru.itmo.ctlab.hict.hict_server.dto.response.assembly.AssemblyInfoDTO;
import ru.itmo.ctlab.hict.hict_server.dto.response.fasta.FastaLinkResponseDTO;
import ru.itmo.ctlab.hict.hict_server.dto.response.fileop.OpenFileResponseDTO;
import ru.itmo.ctlab.hict.hict_server.dto.response.fileop.SessionAvailabilityDTO;
import ru.itmo.ctlab.hict.hict_server.handlers.tiles.TileHandlersHolder;
import ru.itmo.ctlab.hict.hict_server.handlers.tiles.RenderPipelineConfig;
import ru.itmo.ctlab.hict.hict_server.handlers.util.TileStatisticHolder;
import ru.itmo.ctlab.hict.hict_server.tracks.Track1DManager;
import ru.itmo.ctlab.hict.hict_server.util.shareable.ShareableWrappers;

import java.io.IOException;
import java.io.InputStreamReader;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.web.handler.HttpException;
import ru.itmo.ctlab.hict.hict_server.sources.SourceRegistry;
import ru.itmo.ctlab.hict.hict_server.sources.SourceRegistry.Comparison;
import ru.itmo.ctlab.hict.hict_server.sources.SourceRegistry.ComparisonMode;
import ru.itmo.ctlab.hict.hict_server.sources.SourceRegistry.Half;
import ru.itmo.ctlab.hict.hict_server.sources.SourceRegistry.Kind;
import ru.itmo.ctlab.hict.hict_server.sources.SourceRegistry.SourceHandle;

import java.util.Arrays;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Objects;

@Slf4j
public class FileOpHandlersHolder extends HandlersHolder {
  private final Vertx vertx;
  private final Runnable cancelCoverage;
  private final Runnable cancelSecondaryCoverage;
  private SessionAutosaveService autosave;

  public void setAutosave(SessionAutosaveService service) { this.autosave = service; }

  public FileOpHandlersHolder(Vertx vertx) {
    this(vertx, () -> {}, () -> {});
  }

  public FileOpHandlersHolder(Vertx vertx, Runnable cancelCoverage, Runnable cancelSecondaryCoverage) {
    this.vertx = vertx;
    this.cancelCoverage = cancelCoverage;
    this.cancelSecondaryCoverage = cancelSecondaryCoverage;
  }

  private static final String PRIMARY_CHUNKED_FILE_KEY = "chunkedFile";
  private static final String SECONDARY_CHUNKED_FILE_KEY = "chunkedFileSecondary";
  private static final String OPENED_SECONDARY_FILENAME_KEY = "openedSecondaryFilename";
  private static final String SECONDARY_COMPATIBILITY_KEY = "secondarySourceCompatibility";
  private static final String SECONDARY_SEQUENCE_METADATA_KEY = "secondarySequenceMetadata";
  private static final String ASSEMBLY_SOURCE_KEY = "assemblyInfoSource";
  private static final String ASSEMBLY_SOURCE_PRIMARY = "PRIMARY";
  private static final String ASSEMBLY_SOURCE_SECONDARY = "SECONDARY";
  private static final String PRIMARY_FASTA_PATH_KEY = "linkedFastaPrimaryPath";
  private static final String PRIMARY_FASTA_FILENAME_KEY = "linkedFastaPrimaryFilename";
  private static final String SECONDARY_FASTA_PATH_KEY = "linkedFastaSecondaryPath";
  private static final String SECONDARY_FASTA_FILENAME_KEY = "linkedFastaSecondaryFilename";
  private record JsonRouteResult(int statusCode, @NotNull io.vertx.core.json.JsonObject payload) {}

  /** Capture metadata under the history guard, then perform large I/O on the export pool. */
  private static <T> void submitFrozenExport(io.vertx.ext.web.RoutingContext ctx,RequestTaskScheduler scheduler,
      RequestTaskScheduler.ThrowingSupplier<RequestTaskScheduler.ThrowingSupplier<T>> capture,
      java.util.function.Consumer<T> success,Runnable cancelled) {
    scheduler.submit(ctx,RequestTaskScheduler.RequestPriority.ASSEMBLY,null,capture,
      work -> scheduler.submit(ctx,RequestTaskScheduler.RequestPriority.EXPORT,RequestTaskScheduler.CancellationDomain.EXPORT,work,success,cancelled),cancelled);
  }
  private record FrozenFastaPart(ru.itmo.ctlab.hict.hict_library.assembly.FASTAProcessor processor,java.nio.file.Path path,
      ru.itmo.ctlab.hict.hict_library.assembly.AssemblySequenceLayout layout,long start,long end,String name) { }
  private static FrozenFastaPart fastaPart(ChunkedFile file,java.nio.file.Path path,long start,long end,String name) {
    var layout=ru.itmo.ctlab.hict.hict_library.assembly.AssemblySequenceLayout.capture(file,
      ru.itmo.ctlab.hict.hict_library.assembly.AssemblyExportSettings.gapLengthBp());
    if(start<0 || end<=start || end>layout.sequence().length())throw new IllegalArgumentException("Invalid sequence interval");
    return new FrozenFastaPart(file.getFastaProcessor(),path,layout,start,end,name);
  }

  @Override
  public void addHandlersToRouter(final @NotNull Router router) {
    addSourceRoutes(router);
    router.post("/open").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.ASSEMBLY,
        null,
        () -> {
          final var dataDirectoryWrapper = (ShareableWrappers.PathWrapper) vertx.sharedData().getLocalMap("hict_server").get("dataDirectory");
          if (dataDirectoryWrapper == null) {
            throw new RuntimeException("Data directory is not present in local map");
          }
          final var dataDirectory = dataDirectoryWrapper.getPath();

          final var requestJSON = RequestJson.requireObject(ctx);

          final @Nullable var filename = RequestJson.requireString(requestJSON, "filename");
          final @Nullable var fastaFilename = RequestJson.optionalString(requestJSON, "fastaFilename", null);

          log.debug("Got filename: {} and FASTA filename: {}", filename, fastaFilename);
          final var requestedFilename = filename.trim();
          final var dataRoot = dataDirectory.normalize().toAbsolutePath();
          final var requestedFilePath = dataRoot.resolve(requestedFilename).normalize().toAbsolutePath();
          if (!requestedFilePath.startsWith(dataRoot)) {
            throw new IllegalArgumentException("File path must stay inside the configured data directory: " + requestedFilename);
          }
          if (!Files.isRegularFile(requestedFilePath)) {
            throw new IllegalArgumentException("Path is not a regular HiCT file: " + requestedFilename);
          }
          if (!HDF5Factory.isHDF5File(requestedFilePath.toFile())) {
            throw new IllegalArgumentException("Select a HiCT HDF5 contact map");
          }
          final boolean verbose = Boolean.parseBoolean(System.getProperty("HICT_VERBOSE", "false"));
          if (verbose) {
            log.info("Opening file {}", requestedFilename);
          }

          final @NotNull @NonNull LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
          map.put("openProgress", new io.vertx.core.json.JsonObject()
            .put("stage", "starting")
            .put("progress", 0.0));

          final ChunkedFile chunkedFile;
          try {
            chunkedFile = Initializers.withProgressReporter((stage, progressValue) -> {
              map.put("openProgress", new io.vertx.core.json.JsonObject()
                .put("stage", stage)
                .put("progress", progressValue));
              if (verbose) {
                log.info(String.format("Open progress: %s (%.1f%%)", stage, progressValue * 100.0));
              }
            }, () -> new ChunkedFile(
              new ChunkedFile.ChunkedFileOptions(
                requestedFilePath,
                (int) map.getOrDefault("MIN_DS_POOL", 4),
                (int) map.getOrDefault("MAX_DS_POOL", 16)
              )
            ));
          } catch (RuntimeException failure) {
            map.put("openProgress", new io.vertx.core.json.JsonObject()
              .put("stage", "failed").put("progress", 0.0));
            throw failure;
          }
          // Prepare all fallible resources and the response before publishing anything.
          // The assembly scheduler serializes replacement and assembly mutations.
          final var workspace = new WorkspaceStateStore();
          final Track1DManager candidateTracks;
          final TileStatisticHolder candidateStatistics;
          final io.vertx.core.json.JsonObject response;
          final io.vertx.core.json.JsonObject exampleProvenance;
          try {
            response = io.vertx.core.json.JsonObject.mapFrom(generateOpenFileResponse(chunkedFile))
              .put("workspaceVersion", workspace.version());
            candidateStatistics = TileStatisticHolder.newDefaultStatisticHolder(chunkedFile.getResolutions().length);
            final var processedDirectoryWrapper = (ShareableWrappers.PathWrapper) map.get("processedDirectory");
            final var processedDirectory = processedDirectoryWrapper != null
              ? processedDirectoryWrapper.getPath()
              : dataDirectory.resolve("processed").normalize().toAbsolutePath();
            candidateTracks = new Track1DManager(dataDirectory, processedDirectory);
            exampleProvenance = ru.itmo.ctlab.hict.hict_server.examples.ExampleSourceProvenance.capture(
              dataDirectory, processedDirectory, requestedFilePath,
              new ru.itmo.ctlab.hict.hict_server.util.cache.FileFingerprintService());
          } catch (Exception failure) {
            closeChunkedFileWrapper(new ShareableWrappers.ChunkedFileWrapper(chunkedFile));
            map.put("openProgress", new io.vertx.core.json.JsonObject()
              .put("stage", "failed").put("progress", 0.0));
            throw failure;
          }
          final var replacement = new ShareableWrappers.ChunkedFileWrapper(chunkedFile, exampleProvenance);
          final var primaryLayer = sourceHandle(replacement, requestedFilename, Kind.of(chunkedFile),
            null, Half.FULL, null);
          final var registry = SourceRegistry.get(map);
          final var oldTracks = (ShareableWrappers.Track1DManagerWrapper) map.get("Track1DManager");
          synchronized (map) {
            cancelCoverage.run();
            replaceRegistry(registry, primaryLayer, null);
            map.put(PRIMARY_CHUNKED_FILE_KEY, replacement);
            map.put("Track1DManager", new ShareableWrappers.Track1DManagerWrapper(candidateTracks));
            map.put("openedFilename", requestedFilename);
            map.put("workspaceStateStore", workspace);
            map.put("TileStatisticHolder", candidateStatistics);
            map.remove(SECONDARY_CHUNKED_FILE_KEY);
            map.remove(OPENED_SECONDARY_FILENAME_KEY);
            map.remove(SECONDARY_COMPATIBILITY_KEY);
            map.remove(SECONDARY_SEQUENCE_METADATA_KEY);
            map.put(ASSEMBLY_SOURCE_KEY, ASSEMBLY_SOURCE_PRIMARY);
            map.remove("linkedFastaPath");
            map.remove("linkedFastaFilename");
            map.remove(PRIMARY_FASTA_PATH_KEY);
            map.remove(PRIMARY_FASTA_FILENAME_KEY);
            map.remove(SECONDARY_FASTA_PATH_KEY);
            map.remove(SECONDARY_FASTA_FILENAME_KEY);
            TileHandlersHolder.clearExpectedProfileCache(map);
            scheduler.bumpAssemblyGeneration();
          }
          // Cleanup failures must not report a failed replacement after publication.
          if (oldTracks != null) {
            try { oldTracks.getTrack1DManager().close(); }
            catch (Exception failure) { log.warn("Previous track resources could not be closed", failure); }
          }
          try { ru.itmo.ctlab.hict.hict_server.handlers.conversion.SequenceOverlayCleanup.collect(map); }
          catch (Exception failure) { log.warn("Superseded overlay cleanup deferred", failure); }

          map.put("openProgress", new io.vertx.core.json.JsonObject()
            .put("stage", "done")
            .put("progress", 1.0));
          return response;
        },
        response -> ctx.response()
          .putHeader("content-type", "application/json")
          .end(Json.encode(response))
      );
    });

    router.post("/open_progress").handler(ctx -> {
      final @NotNull @NonNull LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
      final var progressObj = map.get("openProgress");
      if (!(progressObj instanceof io.vertx.core.json.JsonObject)) {
        ctx.response()
          .putHeader("content-type", "application/json")
          .end(Json.encode(new io.vertx.core.json.JsonObject()
            .put("stage", "idle")
            .put("progress", 0.0)));
        return;
      }
      ctx.response()
        .putHeader("content-type", "application/json")
        .end(((io.vertx.core.json.JsonObject) progressObj).encode());
    });

    router.post("/secondary/status").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.UI_UX,
        null,
        () -> secondaryStatusJson(vertx.sharedData().getLocalMap("hict_server")),
        response -> ctx.response()
          .putHeader("content-type", "application/json")
          .end(response.encode())
      );
    });

    router.post("/secondary/open").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.ASSEMBLY,
        null,
        () -> {
          final var requestJson = RequestJson.requireObject(ctx);
          final var filename = RequestJson.requireString(requestJson, "filename");
          final var mismatchOption = requestJson.getValue("allowMismatch");
          if (mismatchOption != null && !(mismatchOption instanceof Boolean)) {
            throw new IllegalArgumentException("Missing or invalid field: allowMismatch");
          }
          final boolean allowMismatch = Boolean.TRUE.equals(mismatchOption);
          return openSecondarySource(filename, allowMismatch);
        },
        response -> ctx.response()
          .putHeader("content-type", "application/json")
          .end(response.encode())
      );
    });

    router.post("/secondary/close").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.ASSEMBLY,
        null,
        () -> {
          return closeSecondarySource();
        },
        response -> ctx.response()
          .putHeader("content-type", "application/json")
          .end(response.encode())
      );
    });

    router.post("/secondary/set_assembly_source").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.ASSEMBLY,
        null,
        () -> {
          final @NotNull @NonNull LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
          final var requestJson = ctx.body().asJsonObject();
          final var requestedSource = String.valueOf(requestJson.getString("assemblySource", ASSEMBLY_SOURCE_PRIMARY))
            .trim()
            .toUpperCase();
          final var primaryWrapper = (ShareableWrappers.ChunkedFileWrapper) map.get(PRIMARY_CHUNKED_FILE_KEY);
          if (primaryWrapper == null) {
            throw new IllegalStateException("Open primary Hi-C source first");
          }
          final var secondaryWrapper = (ShareableWrappers.ChunkedFileWrapper) map.get(SECONDARY_CHUNKED_FILE_KEY);
          final String normalizedSource;
          if (ASSEMBLY_SOURCE_SECONDARY.equals(requestedSource)) {
            if (secondaryWrapper == null) {
              throw new IllegalStateException("Secondary source is not attached");
            }
            normalizedSource = ASSEMBLY_SOURCE_SECONDARY;
          } else {
            normalizedSource = ASSEMBLY_SOURCE_PRIMARY;
          }
          synchronizeOverlayAssembly(map, normalizedSource);
          final var synchronizedCompatibility = refreshSecondaryCompatibility(map);
          map.put(ASSEMBLY_SOURCE_KEY, normalizedSource);
          TileHandlersHolder.clearExpectedProfileCache(map);
          final var schedulerWrapper = (ShareableWrappers.RequestTaskSchedulerWrapper) map.get(RequestTaskScheduler.LOCAL_MAP_KEY);
          if (schedulerWrapper != null) {
            schedulerWrapper.getRequestTaskScheduler().bumpAssemblyGeneration();
          }
          return new io.vertx.core.json.JsonObject()
            .put("assemblySource", normalizedSource)
            .put("assemblyInfo", io.vertx.core.json.JsonObject.mapFrom(AssemblyInfoDTO.generateFromChunkedFile(primaryWrapper.getChunkedFile())))
            .put("compatibility", synchronizedCompatibility != null ? synchronizedCompatibility.toJson() : null);
        },
        response -> ctx.response()
          .putHeader("content-type", "application/json")
          .end(response.encode())
      );
    });

    router.post("/workspace/state").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) return;
      scheduler.submit(ctx, RequestTaskScheduler.RequestPriority.ASSEMBLY, null, () -> {
        var shared = vertx.sharedData().getLocalMap("hict_server");
        var request = ctx.body().asJsonObject();
        var workspace = (WorkspaceStateStore)shared.get("workspaceStateStore");
        if (request == null || workspace == null ||
            !java.util.Objects.equals(request.getValue("filename"), shared.get("openedFilename")))
          throw new io.vertx.ext.web.handler.HttpException(409, "The active map has changed");
        if (!(request.getValue("expectedVersion") instanceof io.vertx.core.json.JsonObject expected) ||
            !(request.getValue("state") instanceof io.vertx.core.json.JsonObject state))
          throw new io.vertx.ext.web.handler.HttpException(400, "Invalid workspace state");
        return workspace.save(expected, state);
      }, result -> ctx.response().putHeader("content-type", "application/json").end(result.encode()));
    });

    router.post("/session/snapshot").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) return;
      scheduler.submit(ctx, RequestTaskScheduler.RequestPriority.ASSEMBLY, null, () -> {
        final LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
        final var primary = (ShareableWrappers.ChunkedFileWrapper) map.get(PRIMARY_CHUNKED_FILE_KEY);
        if (primary == null) throw new io.vertx.ext.web.handler.HttpException(404, "No open map to capture");
        final var secondary = (ShareableWrappers.ChunkedFileWrapper) map.get(SECONDARY_CHUNKED_FILE_KEY);
        final var request = ctx.body().asJsonObject();
        final var verifyValue = request == null ? Boolean.FALSE : request.getValue("verifyAssemblyRoundTrip", Boolean.FALSE);
        if (!(verifyValue instanceof Boolean)) throw new io.vertx.ext.web.handler.HttpException(400, "verifyAssemblyRoundTrip must be a boolean");
        final boolean verify = (Boolean) verifyValue;
        final var fingerprintValue = request == null ? Boolean.FALSE : request.getValue("fingerprintFiles", Boolean.FALSE);
        if (!(fingerprintValue instanceof Boolean)) throw new io.vertx.ext.web.handler.HttpException(400, "fingerprintFiles must be a boolean");
        final boolean fingerprintFiles = (Boolean) fingerprintValue;
        final var fullValue = request == null ? Boolean.FALSE : request.getValue("fullFingerprints", Boolean.FALSE);
        if (!(fullValue instanceof Boolean)) throw new io.vertx.ext.web.handler.HttpException(400, "fullFingerprints must be a boolean");
        final String fingerprintAlgorithm = (Boolean) fullValue ? SessionFileFingerprint.FULL : SessionFileFingerprint.QUICK;
        final var tracksValue = request == null ? Boolean.FALSE : request.getValue("verifyTrackDefinitions", Boolean.FALSE);
        if (!(tracksValue instanceof Boolean)) throw new io.vertx.ext.web.handler.HttpException(400, "verifyTrackDefinitions must be a boolean");
        final boolean verifyTracks = (Boolean) tracksValue;
        final var capture = captureSession(map, Long.MAX_VALUE);
        final var droppedNames = new java.util.ArrayList<String>();
        final var snapshot = capture.serialize(verify, fingerprintFiles, verifyTracks, fingerprintAlgorithm, droppedNames);
        if (verify && !(fingerprintFiles && verifyTracks)) {
          verifySessionAssembly(primary.getChunkedFile(), snapshot.primary());
          if (secondary != null) verifySessionAssembly(secondary.getChunkedFile(), snapshot.secondary());
        }
        if (verifyTracks) {
          final var definitions = capture.tracks();
          final var ids = definitions.stream().map(Track1DManager.TrackSummary::getTrackId).collect(java.util.stream.Collectors.toSet());
          ru.itmo.ctlab.hict.hict_server.handlers.tiles.SessionGraphValidator.validate(snapshot.renderPipeline(), ids);
          for (var definition : definitions) {
            if ("COOLER_WEIGHTS".equals(definition.getType()) && Track1DManager.isSecondaryWeightsSource(definition.getSourceFile()) && secondary == null)
              throw new IllegalArgumentException("Session weights track references missing secondary source");
          }
          if (!(verify && fingerprintFiles)) {
            final var dataDirectory = ((ShareableWrappers.PathWrapper) map.get("dataDirectory")).getPath();
            final var processed = (ShareableWrappers.PathWrapper) map.get("processedDirectory");
            try (var candidateTracks = new Track1DManager(dataDirectory, processed == null ? dataDirectory.resolve("processed") : processed.getPath())) {
              candidateTracks.restoreTrackDefinitions(definitions);
              final var restored = new io.vertx.core.json.JsonArray(candidateTracks.listTracks().stream().map(SessionSnapshotDTO::trackDefinition).toList());
              if (!restored.equals(snapshot.tracks())) throw new IllegalArgumentException("Session track definitions cannot be restored without changes");
            }
          }
        }
        if (verify) {
          for (int i = 0; i < capture.layers().size(); i++) {
            var source = capture.layers().get(i).source();
            if (source != null) {
              verifySessionAssembly(source.root().owner(), snapshot.layers().getJsonObject(i).getJsonObject("source"));
            }
          }
        }
        if (verify && fingerprintFiles && verifyTracks) {
          final var dataDirectory = ((ShareableWrappers.PathWrapper) map.get("dataDirectory")).getPath();
          final var processed = (ShareableWrappers.PathWrapper) map.get("processedDirectory");
          try (var candidate = SessionRestoreCandidate.prepare(dataDirectory,
              processed == null ? dataDirectory.resolve("processed") : processed.getPath(), io.vertx.core.json.JsonObject.mapFrom(snapshot))) {
            SessionAssemblyRestorer.verifyContactBinMapping(primary.getChunkedFile(), candidate.primary());
            if (secondary != null) SessionAssemblyRestorer.verifyContactBinMapping(secondary.getChunkedFile(), candidate.secondary());
          }
        }
        final var response = JsonObject.mapFrom(snapshot);
        if (!droppedNames.isEmpty()) response.put("nameOverrideWarning", SessionSnapshotDTO.nameOverrideWarning(droppedNames));
        return response;
      }, ctx::json);
    });

    router.post("/session/restore").handler(ctx -> {
      var document = RequestJson.requireObject(ctx);
      if (document.containsKey("autosaveFile")) {
        if (autosave == null) throw new HttpException(404, "Autosaved sessions are unavailable");
        var replacements = document.getJsonObject("replacements");
        autosave.read(ctx, RequestJson.requireString(document, "autosaveFile"),
          recovery -> restoreSession(ctx, relocateSessionFiles(recovery.document(), replacements), recovery.entry().edits()));
      } else {
        restoreSession(ctx, document, null);
      }
    });

    router.get("/session/availability").handler(ctx -> {
      final var map = vertx.sharedData().<String, Object>getLocalMap("hict_server");
      final boolean available = map.get(PRIMARY_CHUNKED_FILE_KEY) != null;
      final String filename = available ? (String) map.get("openedFilename") : null;
      ctx.response().putHeader("content-type", "application/json").end(
        Json.encode(new SessionAvailabilityDTO(available, filename)));
    });

    router.post("/attach").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.ASSEMBLY,
        null,
        () -> {
          final @NotNull @NonNull LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
          final var chunkedFileWrapper = ((ShareableWrappers.ChunkedFileWrapper) (map.get(PRIMARY_CHUNKED_FILE_KEY)));
          if (chunkedFileWrapper == null) {
            return new JsonRouteResult(
              404,
              new io.vertx.core.json.JsonObject().put("error", "No session to attach")
            );
          }
          final var chunkedFile = chunkedFileWrapper.getChunkedFile();
          final var filename = (String) map.getOrDefault("openedFilename", "");
          final var secondaryStatus = secondaryStatusJson(map);
          final var workspace = (WorkspaceStateStore)map.get("workspaceStateStore");
          return new JsonRouteResult(
            200,
            new io.vertx.core.json.JsonObject()
              .put("filename", filename)
              .put("fastaFilename", map.getOrDefault("linkedFastaFilename", map.getOrDefault(PRIMARY_FASTA_FILENAME_KEY, "")))
              .put("secondarySource", secondaryStatus)
              .mergeIn(workspace == null ? new io.vertx.core.json.JsonObject() : workspace.snapshot())
              .put("openFileResponse", generateOpenFileResponse(chunkedFile))
          );
        },
        response -> ctx.response()
          .setStatusCode(response.statusCode())
          .putHeader("content-type", "application/json")
          .end(response.payload().encode())
      );
    });

    router.post("/close").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.ASSEMBLY,
        null,
        () -> {
          var body = ctx.body().asJsonObject();
          var shared = vertx.sharedData().<String, Object>getLocalMap("hict_server");
          var name = shared.get("openedFilename");
          var result = closeSession();
          if (autosave != null && name instanceof String file && body != null
              && Boolean.TRUE.equals(body.getValue("discardAutosave"))) {
            return autosave.discard(file).thenApply(ignored -> result);
          }
          return java.util.concurrent.CompletableFuture.completedFuture(result);
        },
        response -> io.vertx.core.Future.fromCompletionStage(response, vertx.getOrCreateContext())
          .onSuccess(ctx::json).onFailure(ctx::fail)
      );
    });

    router.post("/link_fasta").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) return;
      final var request = RequestJson.requireObject(ctx);
      final var filename = RequestJson.requireString(request, "fastaFilename");
      final var mismatchOption = request.getValue("allowMismatch");
      if (mismatchOption != null && !(mismatchOption instanceof Boolean)) {
        throw new IllegalArgumentException("Missing or invalid field: allowMismatch");
      }
      final var source = RequestJson.optionalString(request, "source", ASSEMBLY_SOURCE_PRIMARY)
        .trim().toUpperCase(java.util.Locale.ROOT);
      if (!ASSEMBLY_SOURCE_PRIMARY.equals(source) && !ASSEMBLY_SOURCE_SECONDARY.equals(source)) {
        throw new IllegalArgumentException("FASTA source must be PRIMARY or SECONDARY");
      }
      final var map = vertx.sharedData().<String, Object>getLocalMap("hict_server");
      final var sourceKey = ASSEMBLY_SOURCE_SECONDARY.equals(source) ? SECONDARY_CHUNKED_FILE_KEY : PRIMARY_CHUNKED_FILE_KEY;
      record FastaCandidate(ChunkedFile file, Path path) {}
      record PreparedFasta(FastaLinkResponseDTO response, java.util.Map<String, String> aliases) {}
      scheduler.submit(ctx, RequestTaskScheduler.RequestPriority.ASSEMBLY, null, () -> {
        final var target = resolveChunkedFileWrapperBySource(map, source).getChunkedFile();
        final var data = ((ShareableWrappers.PathWrapper) map.get("dataDirectory")).getPath();
        final var path = data.resolve(filename).normalize().toAbsolutePath();
        if (!path.startsWith(data.toAbsolutePath().normalize())) {
          throw new IllegalArgumentException("FASTA path must stay inside the configured data directory");
        }
        if (!Files.isRegularFile(path)) {
          throw new IllegalArgumentException("FASTA file " + filename + " does not exist");
        }
        return new FastaCandidate(target, path);
      }, candidate -> scheduler.submit(ctx, RequestTaskScheduler.RequestPriority.EXPORT, null, () -> {
        final var processor = candidate.file().getFastaProcessor();
        final var report = processor.analyzeLinkCandidate(candidate.path());
        final boolean needsConfirmation = report.hasWarnings() && !Boolean.TRUE.equals(mismatchOption);
        final var aliases = !needsConfirmation && ASSEMBLY_SOURCE_PRIMARY.equals(source)
          ? java.util.Map.copyOf(processor.buildSourceNameAliases(candidate.path()))
          : java.util.Map.<String, String>of();
        return new PreparedFasta(FastaLinkResponseDTO.fromReport(report, !needsConfirmation, needsConfirmation), aliases);
      }, prepared -> scheduler.submit(ctx, RequestTaskScheduler.RequestPriority.ASSEMBLY, null, () -> {
        if (!(map.get(sourceKey) instanceof ShareableWrappers.ChunkedFileWrapper current) ||
          current.getChunkedFile() != candidate.file()) {
          throw new IllegalStateException("The open map changed while the FASTA was loading. Link it again.");
        }
        if (!prepared.response().linked()) return prepared.response();
        final var path = new ShareableWrappers.PathWrapper(candidate.path());
        if (ASSEMBLY_SOURCE_SECONDARY.equals(source)) {
          map.put(SECONDARY_FASTA_PATH_KEY, path);
          map.put(SECONDARY_FASTA_FILENAME_KEY, filename);
        } else {
          map.put("linkedFastaPath", path);
          map.put("linkedFastaFilename", filename);
          map.put(PRIMARY_FASTA_PATH_KEY, path);
          map.put(PRIMARY_FASTA_FILENAME_KEY, filename);
          if (map.get("Track1DManager") instanceof ShareableWrappers.Track1DManagerWrapper tracks) {
            tracks.getTrack1DManager().setLinkedFastaAliasesBySource(prepared.aliases());
          }
        }
        return prepared.response();
      }, response -> ctx.response().putHeader("content-type", "application/json").end(Json.encode(response)))));
    });

    router.post("/get_fasta_for_assembly").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      final var download = new TemporaryFastaDownload(ctx);
      submitFrozenExport(
        ctx, scheduler,
        () -> {
          final @NotNull @NonNull LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
          final var body = ctx.body().length() > 0 ? RequestJson.requireObject(ctx) : new JsonObject();
          final var request = AssemblyExportRequestDTO.fromJson(body, true,
            String.valueOf(map.getOrDefault(ASSEMBLY_SOURCE_KEY, ASSEMBLY_SOURCE_PRIMARY)));
          final var source = request.source().strip().toUpperCase(java.util.Locale.ROOT);
          final var chunkedFileWrapper = resolveChunkedFileWrapperBySource(map, source);
          final var fastaPathWrapper = resolveFastaPathWrapperBySource(map, source);
          if (fastaPathWrapper == null) {
            throw new IllegalStateException("Link a FASTA file before exporting FASTA");
          }
          log.info("Exporting assembly FASTA for {} from {}", source, fastaPathWrapper.getPath());
          final boolean preserveGaps = request.preserveImportedGaps();
          final var file = chunkedFileWrapper.getChunkedFile();
          final var processor = file.getFastaProcessor();
          final var fastaPath = fastaPathWrapper.getPath();
          if (request.useRenamedContigs()) {
            final var components = file.getAgpProcessor().exportLayout(preserveGaps, request.spacerLength(), true).componentSequences();
            return () -> download.write(output -> processor.writeAgpComponents(fastaPath, output, components));
          }
          final var records = List.copyOf(preserveGaps ? file.getAgpProcessor().getAssemblyAGPRecords()
            : file.getAgpProcessor().getAGPRecords(request.spacerLength()));
          return () -> download.write(output -> processor.writeAssemblyRecords(fastaPath, output, records, preserveGaps));
        },
        download::send,
        () -> {download.close();ctx.fail(new io.vertx.ext.web.handler.HttpException(409,"Assembly changed during export. Retry the export."));}
      );
    });

    router.post("/get_fasta_for_selection").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      if (ctx.body() == null || ctx.body().asJsonObject() == null) {
        ctx.fail(new IllegalArgumentException("Selection FASTA export requires a JSON request body"));
        return;
      }
      final var requestJSON = ctx.body().asJsonObject();
      final var fromBpX = requestJSON.getLong("fromBpX");
      final var fromBpY = requestJSON.getLong("fromBpY");
      final var toBpX = requestJSON.getLong("toBpX");
      final var toBpY = requestJSON.getLong("toBpY");
      if (fromBpX == null || fromBpY == null || toBpX == null || toBpY == null) {
        ctx.fail(new IllegalArgumentException("Selection coordinates must be provided"));
        return;
      }
      final var download = new TemporaryFastaDownload(ctx);
      submitFrozenExport(
        ctx, scheduler,
        () -> {
          final @NotNull @NonNull LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
          final var horizontalSource = String.valueOf(requestJSON.getString("horizontalSource", ASSEMBLY_SOURCE_PRIMARY))
            .trim()
            .toUpperCase();
          final var verticalSource = String.valueOf(
            requestJSON.getString("verticalSource", horizontalSource)
          ).trim().toUpperCase();
          final var explicitAxisSources =
            requestJSON.containsKey("horizontalSource") || requestJSON.containsKey("verticalSource");

          final var horizontalChunkedFileWrapper = resolveChunkedFileWrapperBySource(map, horizontalSource);
          final var horizontalFastaPathWrapper = resolveFastaPathWrapperBySource(map, horizontalSource);
          if (horizontalFastaPathWrapper == null) {
            throw new IllegalStateException("Link a FASTA file before exporting FASTA");
          }
          log.info(
            "Exporting selection FASTA: horizontal={} vertical={} x={}..{} y={}..{}",
            horizontalSource,
            verticalSource,
            fromBpX,
            toBpX,
            fromBpY,
            toBpY
          );
          final var pieces=new java.util.ArrayList<FrozenFastaPart>();
          if (!explicitAxisSources) {
            long start=Math.max(0L,Math.min(Math.min(fromBpX,fromBpY),Math.min(toBpX,toBpY)));
            long end=Math.max(Math.addExact(start,1),Math.max(Math.max(fromBpX,fromBpY),Math.max(toBpX,toBpY)));
            pieces.add(fastaPart(horizontalChunkedFileWrapper.getChunkedFile(),horizontalFastaPathWrapper.getPath(),start,end,String.format("selection_%d_%d",start,end)));
          } else {
            long xs=Math.min(fromBpX,toBpX),xe=Math.max(fromBpX,toBpX),ys=Math.min(fromBpY,toBpY),ye=Math.max(fromBpY,toBpY);
            if (Objects.equals(horizontalSource,verticalSource)&&xs==ys&&xe==ye) {
              pieces.add(fastaPart(horizontalChunkedFileWrapper.getChunkedFile(),horizontalFastaPathWrapper.getPath(),xs,xe,String.format("selection_%d_%d",xs,xe)));
            } else {
              final var verticalFile=resolveChunkedFileWrapperBySource(map,verticalSource);
              final var verticalFasta=resolveFastaPathWrapperBySource(map,verticalSource);
              if(verticalFasta==null)throw new IllegalStateException("Link a FASTA file for the vertical source before exporting FASTA");
              pieces.add(fastaPart(horizontalChunkedFileWrapper.getChunkedFile(),horizontalFastaPathWrapper.getPath(),xs,xe,String.format("selection_horizontal_%d_%d_%s",xs,xe,horizontalSource.toLowerCase())));
              pieces.add(fastaPart(verticalFile.getChunkedFile(),verticalFasta.getPath(),ys,ye,String.format("selection_vertical_%d_%d_%s",ys,ye,verticalSource.toLowerCase())));
            }
          }
          return () -> download.write(output -> { for (var piece:pieces) piece.processor().writeLayout(piece.path(),output,piece.layout(),piece.start(),piece.end(),piece.name()); });
        },
        download::send,
        () -> {download.close();ctx.fail(new io.vertx.ext.web.handler.HttpException(409,"Assembly changed during export. Retry the export."));}
      );
    });

    router.post("/get_agp_for_assembly").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      final var body = ctx.body().length() > 0 ? RequestJson.requireObject(ctx) : new JsonObject();
      final var request = AssemblyExportRequestDTO.fromJson(body, false, ASSEMBLY_SOURCE_PRIMARY);
      submitFrozenExport(
        ctx, scheduler,
        () -> {
          final @NotNull @NonNull LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
          final var chunkedFile = resolveActiveAssemblyChunkedFile(map);

          final var layout = chunkedFile.getAgpProcessor().exportLayout(request.preserveImportedGaps(),
            request.spacerLength(), request.useRenamedContigs());
          return () -> {
            final var buffer = Buffer.buffer();
            layout.header().forEach(comment -> buffer.appendString(comment + "\n"));
            layout.records().forEach(record -> buffer.appendString(record + "\n"));
            return buffer;
          };
        },
        buffer -> ctx.response().setChunked(true).putHeader("Content-Type", "text/plain").end(buffer),
        () -> ctx.fail(new io.vertx.ext.web.handler.HttpException(409,"Assembly changed during export. Retry the export."))
      );
    });

    router.post("/check_agp").handler(ctx -> loadAgp(ctx, true));
    router.post("/load_agp").handler(ctx -> loadAgp(ctx, false));

    router.post("/apply_juicebox_assembly").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.ASSEMBLY,
        null,
        () -> applyAssemblyLayoutFromRequest(ctx),
        response -> ctx.response().end(Json.encode(response))
      );
    });
  }

  private void loadAgp(io.vertx.ext.web.RoutingContext ctx, boolean checkOnly) {
    final var scheduler = getScheduler(ctx);
    if (scheduler == null) {
      return;
    }
    scheduler.submit(
      ctx,
      RequestTaskScheduler.RequestPriority.ASSEMBLY,
      null,
      () -> {
        final @NotNull @NonNull LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
        if (map.get("chunkedFile") == null) throw new NoOpenFileException("Open a map before checking or applying an AGP.");
        final var request = LoadAgpRequestDTO.fromJson(RequestJson.requireObject(ctx));
        final String requestedSource = request.source();
        final ShareableWrappers.ChunkedFileWrapper targetWrapper =
          resolveChunkedFileWrapperBySource(map, requestedSource);
        final var targetChunkedFile = targetWrapper.getChunkedFile();

        final var dataDirectoryWrapper = (ShareableWrappers.PathWrapper) map.get("dataDirectory");
        if (dataDirectoryWrapper == null) {
          throw new RuntimeException("Data directory is not present in local map");
        }
        final var dataDirectory = dataDirectoryWrapper.getPath();
        final var layout = readAgpInput(resolveAssemblyLayoutFile(dataDirectory, request.filename()));
        final var prepared = layout.input().prepare(targetChunkedFile);
        final var check = AgpCheckDTO.inspect(prepared.input(), targetChunkedFile, layout.sha256());
        final var response = new JsonObject().put("agpCheck", check);
        if (checkOnly) return new AgpLoadResult(200, response);
        if (request.checkedSha256() != null && !request.checkedSha256().equals(check.sha256())) {
          return new AgpLoadResult(409, response.put("error", "The AGP changed after it was checked. Open it again to review the current file."));
        }
        if (layout.input().hasErrors() && !request.skipProblemLines()) {
          final var first = layout.input().problems().stream().filter(AGPInput.Problem::isError).findFirst().orElseThrow();
          return new AgpLoadResult(400, response.put("error", first.summary()));
        }
        if (!check.canApply()) return new AgpLoadResult(400, response.put("error", check.applyError()));
        final var importReport = targetChunkedFile.importAGPRecords(prepared, request.missingComponentsPolicy());
        if (importReport.requiresChoice()) return new AgpLoadResult(200, response
          .put("requiresMissingComponentsChoice", true).put("importReport", JsonObject.mapFrom(importReport)));
        if (layout.convertedAgp() != null) {
          AGPProcessor.writeRecordsAsAgp(layout.input().records(), layout.convertedAgp());
        }
        final var activeAssemblySource = String.valueOf(map.getOrDefault(ASSEMBLY_SOURCE_KEY, ASSEMBLY_SOURCE_PRIMARY));
        if (requestedSource.equalsIgnoreCase(activeAssemblySource)) {
          synchronizeOverlayAssembly(map, requestedSource);
          refreshSecondaryCompatibility(map);
        }
        final var schedulerWrapper = (ShareableWrappers.RequestTaskSchedulerWrapper) map.get(RequestTaskScheduler.LOCAL_MAP_KEY);
        if (schedulerWrapper != null) {
          schedulerWrapper.getRequestTaskScheduler().bumpAssemblyGeneration();
        }
        final var previousStats = (TileStatisticHolder) map.get("TileStatisticHolder");
        final var updatedStats = TileStatisticHolder.resetRangesWithIncrementedVersion(
          previousStats, maxOpenResolutionCount(map, targetChunkedFile));
        map.put("TileStatisticHolder", updatedStats);
        TileHandlersHolder.clearExpectedProfileCache(map);
        final var trackManagerWrapper = (ShareableWrappers.Track1DManagerWrapper) map.get("Track1DManager");
        if (trackManagerWrapper != null) {
          trackManagerWrapper.getTrack1DManager().invalidateInMemoryCache();
        }
        // Retain the DTO lists until the one final HTTP serialization. mapFrom
        // recursively materializes the entire assembly as generic maps first.
        final var assembly = AssemblyInfoDTO.generateFromChunkedFile(targetChunkedFile);
        return new AgpLoadResult(200, response
          .put("contigDescriptors", assembly.contigDescriptors())
          .put("scaffoldDescriptors", assembly.scaffoldDescriptors())
          .put("version", updatedStats.versionCounter().get())
          .put("importReport", importReport)
          .put("warning", String.join(" ", importReport.warnings())));
      },
      response -> ctx.response().setStatusCode(response.status()).putHeader("Content-Type", "application/json")
        .end(Json.encode(response.body()))
    );
  }

  private record AgpLoadResult(int status, JsonObject body) {}

  private record AgpLayoutInput(AGPInput.Checked input, String sha256, Path convertedAgp) {}

  private static AgpLayoutInput readAgpInput(Path path) throws IOException, NoSuchAlgorithmException {
    final var digest = MessageDigest.getInstance("SHA-256");
    try (var reader = new InputStreamReader(new DigestInputStream(Files.newInputStream(path), digest), StandardCharsets.UTF_8.newDecoder())) {
      if (path.getFileName().toString().toLowerCase(java.util.Locale.ROOT).endsWith(".assembly")) {
        final var records = AssemblyLayoutConverter.parseJuiceboxAssembly(reader);
        return new AgpLayoutInput(new AGPInput.Checked(records.size(), records, List.of()),
          HexFormat.of().formatHex(digest.digest()), deriveAgpOutputPath(path));
      }
      final var input = AGPInput.read(reader);
      return new AgpLayoutInput(input, HexFormat.of().formatHex(digest.digest()), null);
    }
  }

  private void restoreSession(io.vertx.ext.web.RoutingContext ctx, JsonObject document, Integer recoveredEdits) {
    final var scheduler = getScheduler(ctx);
    if (scheduler == null) return;
    scheduler.submit(ctx, RequestTaskScheduler.RequestPriority.ASSEMBLY, null, () -> {
      final LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
      final var dataDirectory = ((ShareableWrappers.PathWrapper) map.get("dataDirectory")).getPath();
      final var processedWrapper = (ShareableWrappers.PathWrapper) map.get("processedDirectory");
      final var processed = processedWrapper == null ? dataDirectory.resolve("processed") : processedWrapper.getPath();
      final boolean portable = "hict-session".equals(document.getValue("format"));
      final var snapshot = portable ? document.getJsonObject("snapshot") : document;
      final var droppedNames = new java.util.ArrayList<String>();
      final SessionSnapshotDecoder.Decoded decoded;
      try {
        decoded = SessionSnapshotDecoder.decode(snapshot, portable ? droppedNames : null);
      } catch (IllegalArgumentException invalid) {
        throw new io.vertx.ext.web.handler.HttpException(400, invalid.getMessage());
      }
      var saved = decoded.snapshot();
      // Everything fallible happens in the candidate. A failure closes it and leaves the live session untouched.
      final SessionRestoreCandidate owned;
      final io.vertx.core.json.JsonObject openResponse;
      final SecondaryCompatibility compatibility;
      final TileStatisticHolder statistics;
      final List<SourceHandle> preparedLayers;
      try (var candidate = SessionRestoreCandidate.prepare(dataDirectory, processed, saved, decoded.tracks(),
          (int) map.getOrDefault("MIN_DS_POOL", 4), (int) map.getOrDefault("MAX_DS_POOL", 16))) {
        openResponse = io.vertx.core.json.JsonObject.mapFrom(generateOpenFileResponse(candidate.primary()));
        compatibility = candidate.secondary() == null ? null
          : analyzeSecondaryCompatibility(candidate.primary(), candidate.secondary());
        statistics = TileStatisticHolder.newDefaultStatisticHolder(candidate.primary().getResolutions().length);
        preparedLayers = prepareSessionLayers(candidate, saved);
        owned = candidate.detach();
      } catch (IllegalArgumentException invalid) {
        throw new io.vertx.ext.web.handler.HttpException(400, invalid.getMessage());
      } catch (java.nio.file.NoSuchFileException missing) {
        var root = dataDirectory.toAbsolutePath().normalize();
        var file = Path.of(missing.getFile()).toAbsolutePath().normalize();
        var resource = file.startsWith(root) ? root.relativize(file).toString().replace('\\', '/') : null;
        return new JsonObject().put("missingResource", resource)
          .put("error", "A file used by the session is missing: " + (resource == null ? file.getFileName() : resource));
      } catch (java.io.IOException changed) {
        // Identity mismatches name the file and the reason, for example a changed size.
        throw new io.vertx.ext.web.handler.HttpException(409, changed.getMessage());
      }
      final var workspace = WorkspaceStateStore.restored(saved.workspace() == null ? null : saved.workspace().getJsonObject("workspaceState"));
      final var primaryName = saved.primary().getString("filename");
      final var oldTracks = (ShareableWrappers.Track1DManagerWrapper) map.get("Track1DManager");
      final String primaryFasta = saved.primary().getString("fastaFilename", "");
      final String secondaryFasta = saved.secondary() == null ? "" : saved.secondary().getString("fastaFilename", "");
      final var primaryWrapper = preparedLayers.stream().filter(layer -> layer.file() == owned.primary())
        .findFirst().orElseThrow().wrapper();
      final var secondaryWrapper = owned.secondary() == null ? null
        : preparedLayers.stream().filter(layer -> layer.file() == owned.secondary()).findFirst().orElseThrow().wrapper();
      synchronized (map) {
        var registry = SourceRegistry.get(map);
        registry.clear();
        preparedLayers.forEach(registry::add);
        registry.setInitialAssembly(registry.find(owned.primary()));
        cancelCoverage.run();
        map.put(PRIMARY_CHUNKED_FILE_KEY, primaryWrapper);
        map.put("Track1DManager", new ShareableWrappers.Track1DManagerWrapper(owned.tracks()));
        map.put("openedFilename", primaryName);
        map.put("workspaceStateStore", workspace);
        if (recoveredEdits != null) {
          map.put("restoredUnsavedEdits", recoveredEdits);
          map.put("restoredSessionClient", document.getJsonObject("client", new JsonObject()));
        }
        map.put("TileStatisticHolder", statistics);
        map.put(RenderPipelineConfig.LOCAL_MAP_KEY, new ShareableWrappers.RenderPipelineConfigWrapper(owned.pipeline()));
        map.put("visualizationOptions", new ShareableWrappers.SimpleVisualizationOptionsWrapper(owned.visualization()));
        if (owned.secondary() != null) {
          map.put(SECONDARY_CHUNKED_FILE_KEY, secondaryWrapper);
          map.put(OPENED_SECONDARY_FILENAME_KEY, saved.secondary().getString("filename"));
          map.put(SECONDARY_COMPATIBILITY_KEY, compatibility.toJson());
        } else {
          map.remove(SECONDARY_CHUNKED_FILE_KEY);
          map.remove(OPENED_SECONDARY_FILENAME_KEY);
          map.remove(SECONDARY_COMPATIBILITY_KEY);
        }
        map.remove(SECONDARY_SEQUENCE_METADATA_KEY);
        map.put(ASSEMBLY_SOURCE_KEY, saved.assemblySource());
        map.remove("linkedFastaPath");
        map.remove("linkedFastaFilename");
        map.remove(PRIMARY_FASTA_PATH_KEY);
        map.remove(PRIMARY_FASTA_FILENAME_KEY);
        map.remove(SECONDARY_FASTA_PATH_KEY);
        map.remove(SECONDARY_FASTA_FILENAME_KEY);
        if (owned.primaryFasta() != null && !primaryFasta.isBlank()) {
          final var fastaPath = dataDirectory.resolve(primaryFasta).normalize().toAbsolutePath();
          map.put("linkedFastaPath", new ShareableWrappers.PathWrapper(fastaPath));
          map.put("linkedFastaFilename", primaryFasta);
          map.put(PRIMARY_FASTA_PATH_KEY, new ShareableWrappers.PathWrapper(fastaPath));
          map.put(PRIMARY_FASTA_FILENAME_KEY, primaryFasta);
        }
        if (owned.secondaryFasta() != null && !secondaryFasta.isBlank()) {
          map.put(SECONDARY_FASTA_PATH_KEY, new ShareableWrappers.PathWrapper(dataDirectory.resolve(secondaryFasta).normalize().toAbsolutePath()));
          map.put(SECONDARY_FASTA_FILENAME_KEY, secondaryFasta);
        }
        TileHandlersHolder.clearExpectedProfileCache(map);
        scheduler.bumpAssemblyGeneration();
      }
      // Cleanup failures must not report a failed restore after publication.
      if (oldTracks != null) {
        try { oldTracks.getTrack1DManager().close(); }
        catch (Exception failure) { log.warn("Previous track resources could not be closed", failure); }
      }
      try { ru.itmo.ctlab.hict.hict_server.handlers.conversion.SequenceOverlayCleanup.collect(map); }
      catch (Exception failure) { log.warn("Superseded overlay cleanup deferred", failure); }
      map.put("openProgress", new io.vertx.core.json.JsonObject().put("stage", "done").put("progress", 1.0));
      return new io.vertx.core.json.JsonObject()
        .put("filename", primaryName)
        .put("recoveredEdits", recoveredEdits)
        .put("fastaFilename", primaryFasta)
        .put("assemblySource", saved.assemblySource())
        .put("secondarySource", secondaryStatusJson(map))
        .mergeIn(workspace.snapshot())
        .put("openFileResponse", openResponse)
        .put("nameOverrideWarning", droppedNames.isEmpty() ? null : SessionSnapshotDTO.nameOverrideWarning(droppedNames))
        .put("visualizationOptions", saved.visualizationOptions().copy())
        .put("renderPipeline", saved.renderPipeline().copy())
        .put("tracks", saved.tracks().copy());
    }, result -> {
      if (result.containsKey("missingResource")) ctx.response().setStatusCode(409);
      ctx.json(result);
    });
  }

  private static JsonObject relocateSessionFiles(JsonObject document, JsonObject replacements) {
    if (replacements == null || replacements.isEmpty()) return document;
    var snapshot = document.getJsonObject("snapshot");
    replaceSourcePaths(snapshot.getJsonObject("primary"), replacements);
    replaceSourcePaths(snapshot.getJsonObject("secondary"), replacements);
    for (var layer : snapshot.getJsonArray("layers", new JsonArray())) {
      if (layer instanceof JsonObject definition) {
        replacePath(definition, "path", replacements);
        replaceSourcePaths(definition.getJsonObject("source"), replacements);
      }
    }
    for (var track : snapshot.getJsonArray("tracks", new JsonArray())) {
      if (track instanceof JsonObject definition && !"COOLER_WEIGHTS".equals(definition.getString("type"))) {
        replacePath(definition, "sourceFile", replacements);
      }
    }
    return document;
  }

  private static void replaceSourcePaths(JsonObject source, JsonObject replacements) {
    if (source == null) return;
    replacePath(source, "filename", replacements);
    replacePath(source, "fastaFilename", replacements);
  }

  private static void replacePath(JsonObject object, String field, JsonObject replacements) {
    var name = object.getString(field);
    if (name == null || name.isBlank()) return;
    var replacement = replacements.getValue(name.replace('\\', '/'));
    if (replacement instanceof String next && !next.isBlank()) object.put(field, next);
  }

  static SessionCapture captureSession(LocalMap<String, Object> map, long deadline) {
    var registry = SourceRegistry.get(map);
    var primary = (ShareableWrappers.ChunkedFileWrapper) map.get(PRIMARY_CHUNKED_FILE_KEY);
    if (primary == null) return null;
    var secondary = (ShareableWrappers.ChunkedFileWrapper) map.get(SECONDARY_CHUNKED_FILE_KEY);
    var pipeline = (ShareableWrappers.RenderPipelineConfigWrapper) map.get(RenderPipelineConfig.LOCAL_MAP_KEY);
    var trackManager = (ShareableWrappers.Track1DManagerWrapper) map.get("Track1DManager");
    var workspace = (WorkspaceStateStore) map.get("workspaceStateStore");
    var visualization = (ShareableWrappers.SimpleVisualizationOptionsWrapper) map.get("visualizationOptions");
    if (visualization == null) throw new IllegalStateException("Visualization options are unavailable");
    var assemblySource = String.valueOf(map.getOrDefault(ASSEMBLY_SOURCE_KEY, ASSEMBLY_SOURCE_PRIMARY));
    var active = assemblySource.equals(ASSEMBLY_SOURCE_SECONDARY) ? secondary : primary;
    var layers = new ArrayList<SessionCapture.Layer>();
    for (var layer : registry.ordered()) {
      if (System.nanoTime() >= deadline) return null;
      var value = layer.sessionDefinition(layer.wrapper() != null && layer.wrapper() == active).put("order", layers.size());
      SessionCapture.Source extra = null;
      if (layer.wrapper() == primary) value.put("slot", ASSEMBLY_SOURCE_PRIMARY);
      else if (layer.wrapper() != null && layer.wrapper() == secondary) value.put("slot", ASSEMBLY_SOURCE_SECONDARY);
      else if (layer.file() != null) extra = captureSource(layer.wrapper(), layer.path(), "", null, deadline);
      if (layer.file() != null && layer.wrapper() != secondary && layer.wrapper() != primary && extra == null) return null;
      layers.add(new SessionCapture.Layer(value, layer.visualization(), extra));
    }
    var primarySource = captureSource(primary, String.valueOf(map.get("openedFilename")),
      String.valueOf(map.getOrDefault(PRIMARY_FASTA_FILENAME_KEY, "")),
      resolveFastaPathWrapperBySource(map, ASSEMBLY_SOURCE_PRIMARY), deadline);
    var secondarySource = secondary == null ? null : captureSource(secondary,
      String.valueOf(map.getOrDefault(OPENED_SECONDARY_FILENAME_KEY, "")),
      String.valueOf(map.getOrDefault(SECONDARY_FASTA_FILENAME_KEY, "")),
      resolveFastaPathWrapperBySource(map, ASSEMBLY_SOURCE_SECONDARY), deadline);
    var tracks = trackManager == null ? List.<Track1DManager.TrackSummary>of()
      : trackManager.getTrack1DManager().tryCaptureDefinitions(deadline);
    if (primarySource == null || secondary != null && secondarySource == null || tracks == null || System.nanoTime() >= deadline)
      return null;
    return new SessionCapture(primarySource, secondarySource, assemblySource,
      pipeline == null ? RenderPipelineConfig.disabled() : pipeline.getRenderPipelineConfig(),
      List.copyOf(layers), tracks, workspace == null ? new JsonObject() : workspace.captureForSession(),
      visualization.getSimpleVisualizationOptions(),
      ((ShareableWrappers.PathWrapper) map.get("dataDirectory")).getPath().toAbsolutePath().normalize());
  }

  private static SessionCapture.Source captureSource(ShareableWrappers.ChunkedFileWrapper source, String filename,
      String fastaFilename, ShareableWrappers.PathWrapper fasta, long deadline) {
    var root = deadline == Long.MAX_VALUE ? source.getChunkedFile().snapshotAssembly()
      : source.getChunkedFile().trySnapshotAssembly();
    return root == null ? null : new SessionCapture.Source(root, filename, fastaFilename,
      fasta == null ? null : fasta.getPath(), source.getExampleProvenance());
  }

  private static List<SourceHandle> prepareSessionLayers(SessionRestoreCandidate candidate,
      ru.itmo.ctlab.hict.hict_server.dto.response.fileop.SessionSnapshotDTO saved) {
    var result = new java.util.ArrayList<SourceHandle>();
    for (int i = 0; i < saved.layers().size(); i++) {
      var layer = saved.layers().getJsonObject(i);
      var id = layer.getString("id");
      var kind = Kind.valueOf(layer.getString("kind"));
      var half = Half.valueOf(layer.getString("half"));
      var name = layer.getString("displayName");
      var path = layer.getString("path");
      final SourceHandle handle;
      if (kind == Kind.COMPARISON) {
        var comparison = layer.getJsonObject("comparison");
        handle = new SourceHandle(id, kind, null, name, half, null, null,
          new Comparison(comparison.getString("a"), comparison.getString("b"), ComparisonMode.valueOf(comparison.getString("mode"))));
      } else {
        var slot = layer.getString("slot", "");
        var file = switch (slot) {
          case ASSEMBLY_SOURCE_PRIMARY -> candidate.primary();
          case ASSEMBLY_SOURCE_SECONDARY -> candidate.secondary();
          default -> candidate.layerFile(id);
        };
        var source = switch (slot) {
          case ASSEMBLY_SOURCE_PRIMARY -> saved.primary();
          case ASSEMBLY_SOURCE_SECONDARY -> saved.secondary();
          default -> layer.getJsonObject("source");
        };
        var wrapper = new ShareableWrappers.ChunkedFileWrapper(file, source.getJsonObject("exampleProvenance"));
        var compatibility = file == candidate.primary() ? null
          : analyzeSecondaryCompatibility(candidate.primary(), file).toJson();
        handle = new SourceHandle(id, Kind.of(file), path, name, half, wrapper, compatibility, null);
      }
      if (layer.getJsonObject("visualizationOptions") != null) {
        handle.setVisualization(SessionVisualizationCodec.decode(layer.getJsonObject("visualizationOptions")));
      }
      handle.bindResultSet(layer.getString("resultSetId"));
      result.add(handle);
    }
    return List.copyOf(result);
  }

  private void addSourceRoutes(Router router) {
    sourceRoute(router, "/sources/list", (map, registry, body) -> {
      registry.require("PRIMARY");
      final var wrapper = (ShareableWrappers.RenderPipelineConfigWrapper) map.get(RenderPipelineConfig.LOCAL_MAP_KEY);
      final var config = wrapper == null ? RenderPipelineConfig.disabled() : wrapper.getRenderPipelineConfig();
      return new JsonObject().put("sources", new JsonArray(registry.ordered().stream().map(layer ->
        registry.describe(layer).put("pipelineMode", config.hasCustomLayerOutput(layer.id()) ? "CUSTOM" : "STANDARD")
      ).toList()));
    });
    sourceRoute(router, "/sources/attach", (map, registry, body) -> {
      registry.require("PRIMARY");
      registry.requireRoom();
      var path = RequestJson.requireString(body, "path");
      var name = optionalSourceName(body);
      var half = body.containsKey("half") ? Half.parse(body.getValue("half")) : Half.FULL;
      var source = prepareLayer(map, registry.assembly(), path, name, half, SourceRegistry.newId());
      synchronized (map) {
        registry.add(source);
        updateSecondaryAlias(map, registry);
      }
      return registry.describe(source);
    });
    sourceRoute(router, "/sources/attach_comparison", (map, registry, body) -> {
      registry.require("PRIMARY");
      registry.requireRoom();
      var a = registry.require(RequestJson.requireString(body, "a"));
      var b = registry.require(RequestJson.requireString(body, "b"));
      if (a.kind() != Kind.HIC || b.kind() != Kind.HIC) {
        throw new HttpException(400, "Choose two Hi-C maps to compare.");
      }
      final ComparisonMode mode;
      try {
        mode = ComparisonMode.valueOf(RequestJson.requireString(body, "mode").toUpperCase(java.util.Locale.ROOT));
      } catch (IllegalArgumentException invalid) {
        throw new HttpException(400, "Comparison mode must be LOG_RATIO or DIFFERENCE.");
      }
      if (!analyzeSecondaryCompatibility(a.file(), b.file()).sharedReference()
          || !analyzeSecondaryCompatibility(registry.assembly().file(), a.file()).sharedReference()) {
        throw new HttpException(409, "Comparison requires maps with matching reference intervals.");
      }
      var source = new SourceHandle(SourceRegistry.newId(), Kind.COMPARISON, null,
        a.describe(false).getString("displayName") + " vs " + b.describe(false).getString("displayName"),
        Half.FULL, null, null, new Comparison(a.id(), b.id(), mode));
      registry.add(source);
      return registry.describe(source);
    });
    sourceRoute(router, "/sources/detach", (map, registry, body) -> {
      var source = registry.require(RequestJson.requireString(body, "id"));
      synchronized (map) {
        if (source == registry.secondary() && source != registry.assembly()) cancelSecondaryCoverage.run();
        registry.detach(source);
        updateSecondaryAlias(map, registry);
      }
      try { ru.itmo.ctlab.hict.hict_server.handlers.conversion.SequenceOverlayCleanup.collect(map); }
      catch (java.io.IOException failure) { log.warn("Superseded overlay cleanup deferred", failure); }
      return describeSources(registry);
    });
    sourceRoute(router, "/sources/update", (map, registry, body) -> {
      var source = registry.require(RequestJson.requireString(body, "id"));
      var name = optionalSourceName(body);
      var half = body.containsKey("half") ? Half.parse(body.getValue("half")) : null;
      source.update(name, half);
      return registry.describe(source);
    });
    sourceRoute(router, "/sources/set_assembly", (map, registry, body) -> {
      var source = registry.require(RequestJson.requireString(body, "id"));
      if (source != registry.assembly()) switchAssemblyLayer(map, registry, source);
      return describeSources(registry)
        .put("assemblyInfo", JsonObject.mapFrom(AssemblyInfoDTO.generateFromChunkedFile(source.file())));
    });
  }

  @FunctionalInterface
  private interface SourceAction {
    JsonObject apply(LocalMap<String, Object> map, SourceRegistry registry, JsonObject body) throws Exception;
  }

  private void sourceRoute(Router router, String path, SourceAction action) {
    router.post(path).handler(ctx -> {
      var scheduler = getScheduler(ctx);
      if (scheduler == null) return;
      var body = RequestJson.requireObject(ctx);
      var map = vertx.sharedData().<String, Object>getLocalMap("hict_server");
      scheduler.submit(ctx, RequestTaskScheduler.RequestPriority.ASSEMBLY, null,
        () -> action.apply(map, SourceRegistry.get(map), body),
        result -> ctx.response().putHeader("content-type", "application/json").end(result.encode()));
    });
  }

  private static JsonObject describeSources(SourceRegistry registry) {
    return new JsonObject().put("sources", new JsonArray(registry.ordered().stream().map(registry::describe).toList()));
  }

  private static String optionalSourceName(JsonObject body) {
    if (!body.containsKey("displayName")) return null;
    var name = RequestJson.requireString(body, "displayName").strip();
    if (name.isEmpty() || name.length() > 256) {
      throw new HttpException(400, "Layer name must contain between 1 and 256 characters.");
    }
    return name;
  }

  private static SourceHandle sourceHandle(ShareableWrappers.ChunkedFileWrapper wrapper,
                                           String path, Kind kind, String name, Half half, JsonObject compatibility) {
    return new SourceHandle(SourceRegistry.newId(), kind, path,
      name == null ? Path.of(path).getFileName().toString() : name, half, wrapper, compatibility, null);
  }

  private static SourceHandle prepareLayer(LocalMap<String, Object> map, SourceHandle assembly, String name,
                                           String displayName, Half half, String id) throws Exception {
    final var directory = ((ShareableWrappers.PathWrapper) map.get("dataDirectory")).getPath().toRealPath();
    final var path = directory.resolve(name).normalize();
    if (!path.startsWith(directory)) throw new HttpException(400, "Layer file must be inside DATA_DIR.");
    if (!Files.isRegularFile(path)) throw new HttpException(404, "Layer file was not found.");
    final var real = path.toRealPath();
    // As with /open, a symlink deliberately placed under DATA_DIR may point to a map elsewhere.
    if (!HDF5Factory.isHDF5File(real.toFile())) throw new HttpException(400, "Select a HiCT HDF5 file.");
    final ChunkedFile file;
    try {
      file = new ChunkedFile(new ChunkedFile.ChunkedFileOptions(real,
        (int) map.getOrDefault("MIN_DS_POOL", 4), (int) map.getOrDefault("MAX_DS_POOL", 16)));
    } catch (RuntimeException invalid) {
      throw new HttpException(400, "The selected file could not be opened as a HiCT map or dotplot.");
    }
    boolean ready = false;
    try {
      var compatibility = analyzeSecondaryCompatibility(assembly.file(), file);
      if (compatibility.sharedReference()) {
        synchronizeOverlayAssembly(assembly.file(), file, ASSEMBLY_SOURCE_PRIMARY);
        compatibility = analyzeSecondaryCompatibility(assembly.file(), file);
      }
      var processed = (ShareableWrappers.PathWrapper) map.get("processedDirectory");
      var exampleProvenance = ru.itmo.ctlab.hict.hict_server.examples.ExampleSourceProvenance.capture(
        directory, processed == null ? directory.resolve("processed") : processed.getPath(), real,
        new ru.itmo.ctlab.hict.hict_server.util.cache.FileFingerprintService());
      var layer = new SourceHandle(id, Kind.of(file), directory.relativize(path).toString().replace('\\', '/'),
        displayName == null ? path.getFileName().toString() : displayName, half,
        new ShareableWrappers.ChunkedFileWrapper(file, exampleProvenance), compatibility.toJson(), null);
      ready = true;
      return layer;
    } finally {
      if (!ready) closeChunkedFileWrapper(new ShareableWrappers.ChunkedFileWrapper(file));
    }
  }

  /** Publish a complete result on the assembly scheduler, keeping its existing view and position. */
  public JsonObject attachDotplotLayer(String path, String name, String setId, Half initialHalf,
                                       SourceHandle previous, Kind kind, double identityFloor) throws Exception {
    var map = vertx.sharedData().<String, Object>getLocalMap("hict_server");
    var registry = SourceRegistry.get(map);
    if (previous == null) registry.requireRoom();
    if (previous != null && path.equals(previous.path())) {
      previous.bindResultSet(setId);
      return registry.describe(previous);
    }
    var layer = prepareLayer(map, registry.assembly(), path,
      previous == null ? name : registry.describe(previous).getString("displayName"),
      previous == null ? initialHalf : previous.half(), previous == null ? SourceRegistry.newId() : previous.id());
    if (layer.kind() != kind || !layer.sharesReference()) {
      closeChunkedFileWrapper(layer.wrapper());
      throw new HttpException(409, "This dotplot file belongs to a different map.");
    }
    layer.bindResultSet(setId);
    if (previous == null && kind == Kind.MODDOTPLOT) {
      var floor = Double.isFinite(identityFloor) ? Math.clamp(identityFloor, 0, 99.99) : 80;
      var color = MultiStopGradient.blueYellowRed(floor);
      layer.setVisualization(new SimpleVisualizationOptions(0, 0, false, false, false, color));
    }
    synchronized (map) {
      if (previous == null) registry.add(layer);
      else {
        previous.bindResultSet(setId);
        registry.replaceDotplot(previous, layer);
      }
      updateSecondaryAlias(map, registry);
    }
    return registry.describe(layer);
  }

  public void detachDotplotLayers(List<SourceHandle> layers) {
    var map = vertx.sharedData().<String, Object>getLocalMap("hict_server");
    var registry = SourceRegistry.get(map);
    synchronized (map) {
      layers.forEach(registry::detach);
      updateSecondaryAlias(map, registry);
    }
  }

  private static void replaceRegistry(SourceRegistry registry, SourceHandle primary, SourceHandle secondary) {
    registry.clear();
    registry.add(primary);
    registry.setInitialAssembly(primary);
    if (secondary != null) registry.add(secondary);
  }

  private void updateSecondaryAlias(LocalMap<String, Object> map, SourceRegistry registry) {
    var secondary = registry.secondary();
    synchronized (map) {
      var before = map.get(SECONDARY_CHUNKED_FILE_KEY);
      var after = secondary == null ? null : secondary.wrapper();
      if (before == after) return;
      cancelSecondaryCoverage.run();
      map.remove(SECONDARY_FASTA_PATH_KEY);
      map.remove(SECONDARY_FASTA_FILENAME_KEY);
      map.remove(SECONDARY_SEQUENCE_METADATA_KEY);
      if (after == null) {
        map.remove(SECONDARY_CHUNKED_FILE_KEY);
        map.remove(OPENED_SECONDARY_FILENAME_KEY);
        map.remove(SECONDARY_COMPATIBILITY_KEY);
      } else {
        map.put(SECONDARY_CHUNKED_FILE_KEY, after);
        map.put(OPENED_SECONDARY_FILENAME_KEY, secondary.path());
        refreshSecondaryCompatibility(map);
        if (ru.itmo.ctlab.hict.hict_library.assembly.SequenceOverlayCompatibility.isGenerated(secondary.file())) {
          map.put(SECONDARY_SEQUENCE_METADATA_KEY, readSequenceMetadata(secondary.file()));
        }
      }
      if (ASSEMBLY_SOURCE_SECONDARY.equals(map.get(ASSEMBLY_SOURCE_KEY))) {
        map.put(ASSEMBLY_SOURCE_KEY, ASSEMBLY_SOURCE_PRIMARY);
      }
      TileHandlersHolder.clearExpectedProfileCache(map);
    }
  }

  private void switchAssemblyLayer(LocalMap<String, Object> map, SourceRegistry registry, SourceHandle source) {
    if (source.kind() != Kind.HIC) throw new HttpException(409, "Choose a Hi-C map as the assembly layer.");
    var previous = registry.assembly();
    var states = registry.ordered().stream().filter(layer -> layer.file() != null)
      .map(layer -> layer.file().snapshotAssembly()).toList();
    try {
      synchronizeFollowingLayers(registry, source);
    } catch (RuntimeException failure) {
      states.forEach(state -> state.owner().restoreAssembly(state));
      throw failure;
    }
    synchronized (map) {
      cancelCoverage.run();
      registry.setAssembly(source);
      map.put(PRIMARY_CHUNKED_FILE_KEY, source.wrapper());
      map.put("openedFilename", source.path());
      map.put(ASSEMBLY_SOURCE_KEY, ASSEMBLY_SOURCE_PRIMARY);
      var oldFastaPath = map.remove(PRIMARY_FASTA_PATH_KEY);
      var oldFastaName = map.remove(PRIMARY_FASTA_FILENAME_KEY);
      map.remove("linkedFastaPath");
      map.remove("linkedFastaFilename");
      var nextFastaPath = source.wrapper() == map.get(SECONDARY_CHUNKED_FILE_KEY)
        ? map.get(SECONDARY_FASTA_PATH_KEY) : null;
      var nextFastaName = source.wrapper() == map.get(SECONDARY_CHUNKED_FILE_KEY)
        ? map.get(SECONDARY_FASTA_FILENAME_KEY) : null;
      if (nextFastaPath != null && nextFastaName != null) {
        map.put("linkedFastaPath", nextFastaPath);
        map.put("linkedFastaFilename", nextFastaName);
        map.put(PRIMARY_FASTA_PATH_KEY, nextFastaPath);
        map.put(PRIMARY_FASTA_FILENAME_KEY, nextFastaName);
      }
      updateSecondaryAlias(map, registry);
      if (registry.secondary() == previous && oldFastaPath != null && oldFastaName != null) {
        map.put(SECONDARY_FASTA_PATH_KEY, oldFastaPath);
        map.put(SECONDARY_FASTA_FILENAME_KEY, oldFastaName);
      }
      var stats = (TileStatisticHolder) map.get("TileStatisticHolder");
      map.put("TileStatisticHolder", TileStatisticHolder.resetRangesWithIncrementedVersion(stats,
        maxOpenResolutionCount(map, source.file())));
      if (map.get("Track1DManager") instanceof ShareableWrappers.Track1DManagerWrapper tracks) {
        tracks.getTrack1DManager().invalidateInMemoryCache();
      }
      var scheduler = (ShareableWrappers.RequestTaskSchedulerWrapper) map.get(RequestTaskScheduler.LOCAL_MAP_KEY);
      if (scheduler != null) scheduler.getRequestTaskScheduler().bumpAssemblyGeneration();
    }
  }

  private static void synchronizeFollowingLayers(SourceRegistry registry, SourceHandle source) {
    for (var layer : registry.ordered()) {
      if (layer == source || layer.file() == null) continue;
      var compatibility = analyzeSecondaryCompatibility(source.file(), layer.file());
      if (compatibility.sharedReference()) {
        synchronizeOverlayAssembly(source.file(), layer.file(), ASSEMBLY_SOURCE_PRIMARY);
        compatibility = analyzeSecondaryCompatibility(source.file(), layer.file());
      }
      layer.setCompatibility(compatibility.toJson());
    }
  }

  /** Release the published map and its linked sequence indexes on close or server shutdown. */
  public io.vertx.core.json.JsonObject closeSession() {
    final @NotNull @NonNull LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
    final var schedulerWrapper = (ShareableWrappers.RequestTaskSchedulerWrapper) map.get(RequestTaskScheduler.LOCAL_MAP_KEY);
    final ShareableWrappers.Track1DManagerWrapper tracks;
    synchronized (map) {
      cancelCoverage.run();
      SourceRegistry.get(map).clear();
      map.remove(PRIMARY_CHUNKED_FILE_KEY);
      map.remove(SECONDARY_CHUNKED_FILE_KEY);
      tracks = (ShareableWrappers.Track1DManagerWrapper) map.remove("Track1DManager");
      map.remove(OPENED_SECONDARY_FILENAME_KEY);
      map.remove(SECONDARY_COMPATIBILITY_KEY);
      map.remove(SECONDARY_SEQUENCE_METADATA_KEY);
      map.put(ASSEMBLY_SOURCE_KEY, ASSEMBLY_SOURCE_PRIMARY);
      map.remove("TileStatisticHolder");
      map.remove("openedFilename");
      map.remove("workspaceStateStore");
      map.remove("linkedFastaPath");
      map.remove("linkedFastaFilename");
      map.remove(PRIMARY_FASTA_PATH_KEY);
      map.remove(PRIMARY_FASTA_FILENAME_KEY);
      map.remove(SECONDARY_FASTA_PATH_KEY);
      map.remove(SECONDARY_FASTA_FILENAME_KEY);
      TileHandlersHolder.clearExpectedProfileCache(map);
      if (schedulerWrapper != null) schedulerWrapper.getRequestTaskScheduler().bumpAssemblyGeneration();
    }
    if (tracks != null) {
      tracks.getTrack1DManager().setLinkedFastaAliasesBySource(java.util.Map.of());
      tracks.getTrack1DManager().close();
    }
    return new io.vertx.core.json.JsonObject().put("status", "closed");
  }

  private static void closeChunkedFileWrapper(final ShareableWrappers.ChunkedFileWrapper wrapper) {
    if (wrapper == null) {
      return;
    }
    try {
      wrapper.getChunkedFile().close();
    } catch (final Exception ignored) {
      // no-op
    }
  }

  private static @NotNull ShareableWrappers.ChunkedFileWrapper resolveChunkedFileWrapperBySource(final @NotNull LocalMap<String, Object> map,
                                                                                                  final @NotNull String source) {
    final ShareableWrappers.ChunkedFileWrapper wrapper;
    if (ASSEMBLY_SOURCE_SECONDARY.equalsIgnoreCase(source)) {
      wrapper = (ShareableWrappers.ChunkedFileWrapper) map.get(SECONDARY_CHUNKED_FILE_KEY);
      if (wrapper == null) {
        throw new IllegalStateException("Secondary source is not attached");
      }
    } else {
      wrapper = (ShareableWrappers.ChunkedFileWrapper) map.get(PRIMARY_CHUNKED_FILE_KEY);
      if (wrapper == null) {
        throw new NoOpenFileException("Open a Hi-C file before using FASTA/AGP operations");
      }
    }
    return wrapper;
  }

  public static @NotNull ChunkedFile resolveActiveAssemblyChunkedFile(final @NotNull LocalMap<String, Object> map) {
    final var activeAssemblySource = String.valueOf(map.getOrDefault(ASSEMBLY_SOURCE_KEY, ASSEMBLY_SOURCE_PRIMARY));
    return resolveChunkedFileWrapperBySource(map, activeAssemblySource).getChunkedFile();
  }

  public static void synchronizeOverlayAssemblyForSharedState(final @NotNull LocalMap<String, Object> map) {
    final var activeAssemblySource = String.valueOf(map.getOrDefault(ASSEMBLY_SOURCE_KEY, ASSEMBLY_SOURCE_PRIMARY));
    synchronizeOverlayAssembly(map, activeAssemblySource);
    refreshSecondaryCompatibility(map);
  }

  private @NotNull AssemblyInfoDTO applyAssemblyLayoutFromRequest(final @NotNull io.vertx.ext.web.RoutingContext ctx) {
    final @NotNull @NonNull LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
    final var chunkedFileWrapper = ((ShareableWrappers.ChunkedFileWrapper) (map.get("chunkedFile")));
    if (chunkedFileWrapper == null) {
      throw new NoOpenFileException("Chunked file is not present in the local map, maybe the file is not yet opened?");
    }
    final var chunkedFile = chunkedFileWrapper.getChunkedFile();

    final var requestJSON = ctx.body().asJsonObject();
    final var assemblyFilename = Objects.requireNonNull(
      requestJSON.getString("assemblyFilename", requestJSON.getString("agpFilename")),
      "Assembly filename must be provided"
    );
    final var requestedSource = String.valueOf(requestJSON.getString("source", ASSEMBLY_SOURCE_PRIMARY))
      .trim()
      .toUpperCase();
    final var fastaFilename = requestJSON.getString("fastaFilename");
    final var dataDirectoryWrapper = (ShareableWrappers.PathWrapper) map.get("dataDirectory");
    if (dataDirectoryWrapper == null) {
      throw new RuntimeException("Data directory is not present in local map");
    }
    final var dataDirectory = dataDirectoryWrapper.getPath();

    final var layoutFile = resolveAssemblyLayoutFile(dataDirectory, assemblyFilename);
    final var agpFile = materializeAgpLayoutFile(layoutFile);
    final var targetWrapper = resolveChunkedFileWrapperBySource(map, requestedSource);
    final var targetChunkedFile = targetWrapper.getChunkedFile();
    if (fastaFilename == null || fastaFilename.isBlank()) {
      log.warn("Applying Juicebox assembly {} without original FASTA; contig matching will be best-effort", assemblyFilename);
    } else {
      final Path fastaPath = dataDirectory.resolve(fastaFilename).normalize().toAbsolutePath();
      if (!fastaPath.startsWith(dataDirectory)) {
        throw new IllegalArgumentException("FASTA path " + fastaFilename + " is outside DATA_DIR");
      }
      if (!Files.isRegularFile(fastaPath)) {
        throw new IllegalArgumentException("FASTA file " + fastaFilename + " does not exist");
      }

      log.info("Linking FASTA {} before applying Juicebox assembly {}", fastaPath, assemblyFilename);
      final var report = targetChunkedFile.getFastaProcessor().analyzeLinkCandidate(fastaPath);
      final var normalizedSource = requestedSource.equalsIgnoreCase(ASSEMBLY_SOURCE_SECONDARY)
        ? ASSEMBLY_SOURCE_SECONDARY
        : ASSEMBLY_SOURCE_PRIMARY;
      if (ASSEMBLY_SOURCE_SECONDARY.equals(normalizedSource)) {
        map.put(SECONDARY_FASTA_PATH_KEY, new ShareableWrappers.PathWrapper(fastaPath));
        map.put(SECONDARY_FASTA_FILENAME_KEY, fastaFilename);
      } else {
        map.put("linkedFastaPath", new ShareableWrappers.PathWrapper(fastaPath));
        map.put("linkedFastaFilename", fastaFilename);
        map.put(PRIMARY_FASTA_PATH_KEY, new ShareableWrappers.PathWrapper(fastaPath));
        map.put(PRIMARY_FASTA_FILENAME_KEY, fastaFilename);
        final var trackManagerWrapper = (ShareableWrappers.Track1DManagerWrapper) map.get("Track1DManager");
        if (trackManagerWrapper != null) {
          trackManagerWrapper.getTrack1DManager().setLinkedFastaAliasesBySource(
            targetChunkedFile.getFastaProcessor().buildSourceNameAliases(fastaPath)
          );
        }
      }
      log.info("Linked FASTA {} for Juicebox assembly apply warnings={} mismatches={}", fastaPath, report.warnings().size(), report.mismatches().size());
    }
    try (final var reader = Files.newBufferedReader(agpFile, StandardCharsets.UTF_8)) {
      targetChunkedFile.importAGP(reader);
    } catch (IOException | NoSuchFieldException e) {
      throw new RuntimeException(e);
    }
    if (requestedSource.equalsIgnoreCase(String.valueOf(map.getOrDefault(ASSEMBLY_SOURCE_KEY, ASSEMBLY_SOURCE_PRIMARY)))) {
      synchronizeOverlayAssembly(map, requestedSource);
      refreshSecondaryCompatibility(map);
    }
    final var schedulerWrapper = (ShareableWrappers.RequestTaskSchedulerWrapper) map.get(RequestTaskScheduler.LOCAL_MAP_KEY);
    if (schedulerWrapper != null) {
      schedulerWrapper.getRequestTaskScheduler().bumpAssemblyGeneration();
    }
    TileHandlersHolder.clearExpectedProfileCache(map);
    final var trackManagerWrapper = (ShareableWrappers.Track1DManagerWrapper) map.get("Track1DManager");
    if (trackManagerWrapper != null) {
      trackManagerWrapper.getTrack1DManager().invalidateInMemoryCache();
    }
    return AssemblyInfoDTO.generateFromChunkedFile(targetChunkedFile);
  }

  private static int maxOpenResolutionCount(LocalMap<String, Object> map, ChunkedFile fallback) {
    int count = fallback.getResolutions().length;
    for (var key : java.util.List.of(PRIMARY_CHUNKED_FILE_KEY, SECONDARY_CHUNKED_FILE_KEY)) {
      if (map.get(key) instanceof ShareableWrappers.ChunkedFileWrapper source) {
        count = Math.max(count, source.getChunkedFile().getResolutions().length);
      }
    }
    return count;
  }

  private static @NotNull Path resolveAssemblyLayoutFile(final @NotNull Path dataDirectory,
                                                         final @NotNull String filename) {
    final var lowerFilename = filename.toLowerCase(java.util.Locale.ROOT);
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

  private static @NotNull Path materializeAgpLayoutFile(final @NotNull Path sourceLayoutFile) {
    final var lowerFilename = sourceLayoutFile.getFileName().toString().toLowerCase(java.util.Locale.ROOT);
    if (!lowerFilename.endsWith(".assembly")) {
      return sourceLayoutFile;
    }
    final var outputPath = deriveAgpOutputPath(sourceLayoutFile);
    try {
      AssemblyLayoutConverter.convertToAgp(sourceLayoutFile, outputPath);
    } catch (IOException | NoSuchFieldException e) {
      throw new RuntimeException("Failed to convert Juicebox assembly to AGP: " + sourceLayoutFile.getFileName(), e);
    }
    return outputPath;
  }

  private static @NotNull Path deriveAgpOutputPath(final @NotNull Path sourcePath) {
    final var filename = sourcePath.getFileName().toString();
    final var lowerFilename = filename.toLowerCase(java.util.Locale.ROOT);
    if (lowerFilename.endsWith(".assembly")) {
      return sourcePath.resolveSibling(filename.substring(0, filename.length() - ".assembly".length()) + ".agp");
    }
    if (lowerFilename.endsWith(".agp")) {
      return sourcePath;
    }
    return sourcePath.resolveSibling(filename + ".agp");
  }

  private static void synchronizeOverlayAssembly(final @NotNull LocalMap<String, Object> map,
                                                 final @NotNull String assemblySource) {
    final var primaryWrapper = (ShareableWrappers.ChunkedFileWrapper) map.get(PRIMARY_CHUNKED_FILE_KEY);
    final var secondaryWrapper = (ShareableWrappers.ChunkedFileWrapper) map.get(SECONDARY_CHUNKED_FILE_KEY);
    if (primaryWrapper != null && secondaryWrapper != null) {
      synchronizeOverlayAssembly(primaryWrapper.getChunkedFile(), secondaryWrapper.getChunkedFile(), assemblySource);
    }
    var registry = SourceRegistry.get(map);
    var wrapper = ASSEMBLY_SOURCE_SECONDARY.equalsIgnoreCase(assemblySource) ? secondaryWrapper : primaryWrapper;
    var active = wrapper == null ? null : registry.find(wrapper.getChunkedFile());
    if (active == null) return;
    for (var layer : registry.ordered()) {
      if (layer == active || layer.file() == null) continue;
      var compatibility = analyzeSecondaryCompatibility(active.file(), layer.file());
      if (compatibility.sharedReference() && layer.wrapper() != primaryWrapper && layer.wrapper() != secondaryWrapper) {
        synchronizeOverlayAssembly(active.file(), layer.file(), ASSEMBLY_SOURCE_PRIMARY);
        compatibility = analyzeSecondaryCompatibility(active.file(), layer.file());
      }
      layer.setCompatibility(compatibility.toJson());
    }
    registry.invalidateAll();
  }

  private static void synchronizeOverlayAssembly(final ChunkedFile primary,
                                                  final ChunkedFile secondary,
                                                  final String assemblySource) {
    final var source = ASSEMBLY_SOURCE_SECONDARY.equalsIgnoreCase(assemblySource) ? secondary : primary;
    final var target = ASSEMBLY_SOURCE_SECONDARY.equalsIgnoreCase(assemblySource) ? primary : secondary;

    final var targetBefore = target.snapshotAssembly();
    try {
      if (source.getContigTree().getRoot() == null) {
        final long length = target.getContigTree().getLengthInUnits(QueryLengthUnit.BASE_PAIRS,
          ResolutionDescriptor.fromResolutionOrder(0));
        if (length > 0) target.scaffoldingOperations().moveRegionToDebris(0, length,
          ResolutionDescriptor.fromResolutionOrder(0), QueryLengthUnit.BASE_PAIRS);
        return;
      }
      final var targetAgp = buildTargetAgpForOverlay(source, target);
      if (targetAgp.isBlank()) {
        log.warn("Skipping overlay assembly synchronization because no visible active-source contigs can be resolved in the other source");
        return;
      }
      try (final var reader = new StringReader(targetAgp)) {
        if (source.getAssemblyInfo().contigs().stream().anyMatch(t -> t.descriptor().isSharedBinSlice()))
          target.importAGPWithSharedBins(reader);
        else target.importAGP(reader);
      }
      synchronizeTargetVisibilityFromSource(source, target);
      log.info("Synchronized {} assembly layout into {} source for overlay rendering",
        ASSEMBLY_SOURCE_SECONDARY.equalsIgnoreCase(assemblySource) ? ASSEMBLY_SOURCE_SECONDARY : ASSEMBLY_SOURCE_PRIMARY,
        ASSEMBLY_SOURCE_SECONDARY.equalsIgnoreCase(assemblySource) ? ASSEMBLY_SOURCE_PRIMARY : ASSEMBLY_SOURCE_SECONDARY
      );
    } catch (final Exception ex) {
      target.restoreAssembly(targetBefore);
      throw new IllegalArgumentException("Cannot synchronize the selected assembly with the other source; the previous layout was retained", ex);
    }
  }

  private static @NotNull String buildTargetAgpForOverlay(final @NotNull ChunkedFile source,
                                                          final @NotNull ChunkedFile target) {
    final var recordsByScaffold = new LinkedHashMap<String, List<AGPProcessor.ContigAGPRecord>>();
    int skippedVisibleRecords = 0;

    for (final var record : source.getAgpProcessor().getAssemblyAGPRecords()) {
      if (!(record instanceof AGPProcessor.ContigAGPRecord sourceRecord)) {
        continue;
      }
      final var sourceDescriptor = resolveContigDescriptor(source, sourceRecord.getContigName());
      if (sourceDescriptor == null) {
        ++skippedVisibleRecords;
        log.warn("Skipping overlay AGP record for unresolved active-source contig {}", sourceRecord.getContigName());
        continue;
      }
      final var targetDescriptor = resolveEquivalentContigDescriptor(source, target, sourceDescriptor);
      if (targetDescriptor == null) {
        if (isContigShownAtAnyMatrixResolution(sourceDescriptor)) {
          ++skippedVisibleRecords;
          log.warn("Skipping visible active-source contig {} while synchronizing overlay assembly; it is absent in the other source",
            source.getContigDisplayName(sourceDescriptor.getContigId()));
        }
        continue;
      }

      final long componentStart = sourceRecord.getIntraContigStartBpIncl();
      final long componentEnd = sourceRecord.getIntraContigEndBpIncl();
      final long targetStart = targetDescriptor.getOffsetInSourceFASTA() + 1L;
      final long targetEnd = targetDescriptor.getOffsetInSourceFASTA() + targetDescriptor.getLengthBp();
      if (componentStart < targetStart || componentEnd > targetEnd) {
        ++skippedVisibleRecords;
        log.warn(
          "Skipping active-source contig {} while synchronizing overlay assembly; source interval {}-{} is outside target interval {}-{}",
          source.getContigDisplayName(sourceDescriptor.getContigId()),
          componentStart, componentEnd, targetStart, targetEnd
        );
        continue;
      }

      recordsByScaffold.computeIfAbsent(sourceRecord.getScaffoldName(), ignored -> new ArrayList<>()).add(
        new AGPProcessor.ContigAGPRecord(
          sourceRecord.getScaffoldName(),
          0L,
          0L,
          0,
          target.getContigDisplayName(targetDescriptor.getContigId()),
          componentStart,
          componentEnd,
          sourceRecord.getContigOrientation()
        )
      );
    }

    final var synchronizedAgp = new StringBuilder();
    recordsByScaffold.forEach((scaffoldName, contigRecords) -> {
      long positionBp = 1L;
      int partNumber = 1;
      for (final var record : contigRecords) {
        final var componentLength = record.getIntraContigEndBpIncl() - record.getIntraContigStartBpIncl() + 1L;
        synchronizedAgp.append(new AGPProcessor.ContigAGPRecord(
          scaffoldName,
          positionBp,
          positionBp + componentLength - 1L,
          partNumber,
          record.getContigName(),
          record.getIntraContigStartBpIncl(),
          record.getIntraContigEndBpIncl(),
          record.getContigOrientation()
        )).append(System.lineSeparator());
        positionBp += componentLength;
        ++partNumber;
      }
    });

    if (skippedVisibleRecords > 0) {
      log.warn("Overlay assembly synchronization skipped {} visible active-source contig record(s); common contigs remain synchronized", skippedVisibleRecords);
    }
    return synchronizedAgp.toString();
  }

  private static @Nullable ContigDescriptor resolveContigDescriptor(final @NotNull ChunkedFile source,
                                                                    final @NotNull String contigName) {
    try {
      return source.resolveContigDescriptorByName(contigName);
    } catch (final IllegalArgumentException ignored) {
      return null;
    }
  }

  private static @Nullable ContigDescriptor resolveEquivalentContigDescriptor(final @NotNull ChunkedFile source,
                                                                             final @NotNull ChunkedFile target,
                                                                             final @NotNull ContigDescriptor sourceDescriptor) {
    final var candidateNames = List.of(
      source.getContigDisplayName(sourceDescriptor.getContigId()),
      source.getContigOriginalName(sourceDescriptor.getContigId()),
      sourceDescriptor.getContigName(),
      sourceDescriptor.getContigNameInSourceFASTA()
    );
    for (final var candidateName : candidateNames) {
      try {
        return target.resolveContigDescriptorByName(candidateName);
      } catch (final IllegalArgumentException ignored) {
        // Try the next stable name alias.
      }
    }
    return null;
  }

  private static boolean isContigShownAtAnyMatrixResolution(final @NotNull ContigDescriptor descriptor) {
    final var presenceAtResolution = descriptor.getPresenceAtResolution();
    for (int order = 1; order < presenceAtResolution.size(); order++) {
      if (presenceAtResolution.get(order) == ContigHideType.SHOWN) {
        return true;
      }
    }
    return false;
  }

  private static void synchronizeTargetVisibilityFromSource(final @NotNull ChunkedFile source,
                                                            final @NotNull ChunkedFile target) {
    final var sourceResolutions = source.getResolutions();
    final var targetResolutions = target.getResolutions();
    if (sourceResolutions.length <= 1 || targetResolutions.length <= 1) {
      return;
    }

    // Split pieces share a source name. Match active intervals, not aliases in
    // the descriptor registry (which also retains history and original pieces).
    record SourceInterval(String name, long start, long length) {}
    final var sourceDescriptors = new HashMap<SourceInterval, ContigDescriptor>();
    for (var tuple : source.getAssemblyInfo().contigs()) {
      final var descriptor = tuple.descriptor();
      final var equivalent = resolveEquivalentContigDescriptor(source, target, descriptor);
      if (equivalent != null) sourceDescriptors.put(new SourceInterval(
        equivalent.getContigNameInSourceFASTA(), descriptor.getOffsetInSourceFASTA(), descriptor.getLengthBp()), descriptor);
    }

    target.getContigTree().mapDescriptors(targetDescriptor -> {
      final var contigId = targetDescriptor.getContigId();
      final var visibility = new ArrayList<>(targetDescriptor.getPresenceAtResolution());
      final var sourceDescriptor = sourceDescriptors.get(new SourceInterval(
        targetDescriptor.getContigNameInSourceFASTA(), targetDescriptor.getOffsetInSourceFASTA(), targetDescriptor.getLengthBp()));
      if (sourceDescriptor == null) {
        for (int targetOrder = 1; targetOrder < targetResolutions.length && targetOrder < targetDescriptor.getPresenceAtResolution().size(); targetOrder++) {
          visibility.set(targetOrder, ContigHideType.HIDDEN);
        }
      } else {
      for (int targetOrder = 1; targetOrder < targetResolutions.length; targetOrder++) {
        if (targetOrder >= targetDescriptor.getPresenceAtResolution().size()) {
          continue;
        }
        final var sourceOrder = exactResolutionOrder(sourceResolutions, targetResolutions[targetOrder]);
        final var presence = sourceOrder > 0 && sourceOrder < sourceDescriptor.getPresenceAtResolution().size()
          ? sourceDescriptor.getPresenceAtResolution().get(sourceOrder)
          : inferVisibilityForResolution(targetDescriptor, targetResolutions[targetOrder], targetOrder);
        visibility.set(targetOrder, presence);
      }
      }
      if (visibility.equals(targetDescriptor.getPresenceAtResolution())) return targetDescriptor;
      return new ContigDescriptor(contigId, targetDescriptor.getContigName(), targetDescriptor.getLengthBp(),
        java.util.Arrays.stream(targetDescriptor.getLengthBinsAtResolution()).skip(1).boxed().toList(),
        visibility.subList(1, visibility.size()),
        targetDescriptor.getAtus().subList(1, targetDescriptor.getAtus().size()),
        targetDescriptor.getContigNameInSourceFASTA(), targetDescriptor.getOffsetInSourceFASTA(), targetDescriptor.isSharedBinSlice());
    });
  }

  private static int exactResolutionOrder(final long @NotNull [] resolutions, final long targetResolution) {
    for (int order = 1; order < resolutions.length; order++) {
      if (resolutions[order] == targetResolution) {
        return order;
      }
    }
    return -1;
  }

  private static @NotNull ContigHideType inferVisibilityForResolution(final @NotNull ContigDescriptor descriptor,
                                                                      final long resolution,
                                                                      final int resolutionOrder) {
    final long[] lengthBinsAtResolution = descriptor.getLengthBinsAtResolution();
    final long lengthBins;
    if (resolutionOrder >= 0 && resolutionOrder < lengthBinsAtResolution.length) {
      lengthBins = lengthBinsAtResolution[resolutionOrder];
    } else if (descriptor.getLengthBp() <= 0L || resolution <= 0L) {
      lengthBins = 0L;
    } else {
      lengthBins = Math.max(1L, (descriptor.getLengthBp() + resolution - 1L) / resolution);
    }
    return lengthBins > 0L && (descriptor.isSharedBinSlice() || descriptor.getLengthBp() >= resolution)
      ? ContigHideType.SHOWN
      : ContigHideType.HIDDEN;
  }

  private static ShareableWrappers.PathWrapper resolveFastaPathWrapperBySource(final @NotNull LocalMap<String, Object> map,
                                                                               final @NotNull String source) {
    if (ASSEMBLY_SOURCE_SECONDARY.equalsIgnoreCase(source)) {
      return (ShareableWrappers.PathWrapper) map.get(SECONDARY_FASTA_PATH_KEY);
    }
    final var legacy = (ShareableWrappers.PathWrapper) map.get("linkedFastaPath");
    if (legacy != null) {
      return legacy;
    }
    return (ShareableWrappers.PathWrapper) map.get(PRIMARY_FASTA_PATH_KEY);
  }

  private static @NotNull SecondaryCompatibility analyzeSecondaryCompatibility(final @NotNull ChunkedFile primary,
                                                                               final @NotNull ChunkedFile secondary) {
    final var primaryResolutions = responseResolutions(primary);
    final var secondaryResolutions = responseResolutions(secondary);
    final var primaryMatrixSizeBins = responseMatrixSizeBins(primary);
    final var secondaryMatrixSizeBins = responseMatrixSizeBins(secondary);
    return new SecondaryCompatibility(
      Arrays.equals(primaryResolutions, secondaryResolutions),
      SecondaryResolutionCompatibility.matchingSharedLevels(primaryResolutions, primaryMatrixSizeBins,
        secondaryResolutions, secondaryMatrixSizeBins),
      referenceIntervals(primary).equals(referenceIntervals(secondary)),
      primaryResolutions,
      secondaryResolutions,
      primaryMatrixSizeBins,
      secondaryMatrixSizeBins
    );
  }

  private record ReferenceInterval(String name, long start, long length) { }

  private static java.util.Set<ReferenceInterval> referenceIntervals(ChunkedFile file) {
    return file.getOriginalDescriptors().values().stream().map(descriptor ->
      new ReferenceInterval(descriptor.getContigNameInSourceFASTA(),
        descriptor.getOffsetInSourceFASTA(), descriptor.getLengthBp()))
      .collect(java.util.stream.Collectors.toUnmodifiableSet());
  }

  public static @Nullable SecondaryCompatibility refreshSecondaryCompatibility(final @NotNull LocalMap<String, Object> map) {
    final var primaryWrapper = (ShareableWrappers.ChunkedFileWrapper) map.get(PRIMARY_CHUNKED_FILE_KEY);
    final var secondaryWrapper = (ShareableWrappers.ChunkedFileWrapper) map.get(SECONDARY_CHUNKED_FILE_KEY);
    if (primaryWrapper == null || secondaryWrapper == null) {
      map.remove(SECONDARY_COMPATIBILITY_KEY);
      return null;
    }
    final var compatibility = analyzeSecondaryCompatibility(primaryWrapper.getChunkedFile(), secondaryWrapper.getChunkedFile());
    map.put(SECONDARY_COMPATIBILITY_KEY, compatibility.toJson());
    return compatibility;
  }

  private static void verifySessionAssembly(ChunkedFile source, io.vertx.core.json.JsonObject saved) throws Exception {
    try (var candidate = new ChunkedFile(new ChunkedFile.ChunkedFileOptions(source.getHdfFilePath(), 1, 2))) {
      SessionAssemblyRestorer.restore(candidate, saved);
      SessionAssemblyRestorer.verifyContactBinMapping(source, candidate);
    }
  }

  /** Caller runs on the assembly scheduler. */
  public io.vertx.core.json.JsonObject openSecondarySource(String filename, boolean allowMismatch) throws Exception {
    final @NotNull @NonNull LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
    final var primaryWrapper = (ShareableWrappers.ChunkedFileWrapper) map.get(PRIMARY_CHUNKED_FILE_KEY);
    if (primaryWrapper == null) {
      throw new IllegalStateException("Open primary Hi-C source before attaching secondary source");
    }
    final var dataDirectoryWrapper = (ShareableWrappers.PathWrapper) map.get("dataDirectory");
    if (dataDirectoryWrapper == null) {
      throw new RuntimeException("Data directory is not present in local map");
    }
    final var dataDirectory = dataDirectoryWrapper.getPath();
    final var filePath = dataDirectory.resolve(filename).normalize().toAbsolutePath();
    if (!filePath.startsWith(dataDirectory)) {
      throw new IllegalArgumentException("Secondary source path " + filename + " is outside DATA_DIR");
    }
    if (!Files.exists(filePath) || !Files.isRegularFile(filePath)) {
      throw new IllegalArgumentException("Secondary source file " + filename + " does not exist");
    }
    if (!HDF5Factory.isHDF5File(filePath.toFile())) {
      throw new IllegalArgumentException("Select a HiCT HDF5 contact map");
    }
    final var secondaryChunkedFile = new ChunkedFile(
      new ChunkedFile.ChunkedFileOptions(
        filePath,
        (int) map.getOrDefault("MIN_DS_POOL", 4),
        (int) map.getOrDefault("MAX_DS_POOL", 16)
      )
    );
    final SecondaryCompatibility compatibility;
    final boolean generatedOverlay;
    final io.vertx.core.json.JsonObject sequenceMetadata;
    try {
      generatedOverlay = ru.itmo.ctlab.hict.hict_library.assembly.SequenceOverlayCompatibility.isGenerated(secondaryChunkedFile);
      sequenceMetadata = generatedOverlay ? readSequenceMetadata(secondaryChunkedFile) : null;
      if (generatedOverlay) {
        final var source = primaryWrapper.getChunkedFile();
        ru.itmo.ctlab.hict.hict_library.assembly.SequenceOverlayCompatibility.requireCompatible(source, secondaryChunkedFile);
        // Prepare the candidate completely before closing or replacing an existing source.
        synchronizeOverlayAssembly(source, secondaryChunkedFile, ASSEMBLY_SOURCE_PRIMARY);
      }
      compatibility = analyzeSecondaryCompatibility(primaryWrapper.getChunkedFile(), secondaryChunkedFile);
      if (generatedOverlay && !compatibility.sameMatrixSizes()) {
        throw new IllegalArgumentException("The generated overlay cannot be aligned with the current assembly at its calculated resolutions. The existing overlay was retained. Recompute it for the current map.");
      }
    } catch (final Exception ex) {
      try {
        secondaryChunkedFile.close();
      } catch (final Exception ignored) {
        // no-op
      }
      if (ex instanceof IllegalArgumentException) {
        throw new io.vertx.ext.web.handler.HttpException(400, ex.getMessage());
      }
      throw ex;
    }
    // Generated overlays intentionally contain only requested resolutions.
    // Their source contigs/ATUs and synchronized dimensions were verified
    // above. An unrelated map still requires explicit confirmation.
    if ((!compatibility.sharedReference() || !compatibility.sameMatrixSizes()) && !allowMismatch && !generatedOverlay) {
      try {
        secondaryChunkedFile.close();
      } catch (final Exception ignored) {
        // no-op
      }
      final var currentStatus = secondaryStatusJson(map);
      return currentStatus
        .put("requiresConfirmation", true)
        .put("requestedFilename", filename)
        .put("compatibility", compatibility.toJson())
        .put("warnings", compatibility.warningsAsJsonArray());
    }
    final var assemblySource = String.valueOf(map.getOrDefault(ASSEMBLY_SOURCE_KEY, ASSEMBLY_SOURCE_PRIMARY));
    final var primary = primaryWrapper.getChunkedFile();
    final var primaryBefore = primary.snapshotAssembly();
    final SecondaryCompatibility synchronizedCompatibility;
    final io.vertx.core.json.JsonObject response;
    try {
      if (!generatedOverlay) {
        synchronizeOverlayAssembly(primary, secondaryChunkedFile, assemblySource);
      }
      synchronizedCompatibility = analyzeSecondaryCompatibility(primary, secondaryChunkedFile);
      response = new io.vertx.core.json.JsonObject()
        .put("attached", true).put("filename", filename).put("assemblySource", assemblySource)
        .put("assemblyInfo", io.vertx.core.json.JsonObject.mapFrom(
          AssemblyInfoDTO.generateFromChunkedFile(primary)))
        .put("capabilities", io.vertx.core.json.JsonObject.mapFrom(
          ru.itmo.ctlab.hict.hict_server.dto.response.fileop.SourceCapabilitiesDTO.fromFile(secondaryChunkedFile)))
        .put("requiresConfirmation", false)
        .put("compatibility", synchronizedCompatibility.toJson())
        .put("warnings", synchronizedCompatibility.warningsAsJsonArray());
      if (sequenceMetadata != null) response.put("sequenceAnalysis", sequenceMetadata.copy());
    } catch (Exception failure) {
      // With SECONDARY as assembly source, preparation can change primary's
      // layout. Restore it before returning an error and keep the old source live.
      primary.restoreAssembly(primaryBefore);
      closeChunkedFileWrapper(new ShareableWrappers.ChunkedFileWrapper(secondaryChunkedFile));
      throw failure;
    }
    final var registry = SourceRegistry.get(map);
    final var processed = (ShareableWrappers.PathWrapper) map.get("processedDirectory");
    final var exampleProvenance = ru.itmo.ctlab.hict.hict_server.examples.ExampleSourceProvenance.capture(
      dataDirectory, processed == null ? dataDirectory.resolve("processed") : processed.getPath(), filePath,
      new ru.itmo.ctlab.hict.hict_server.util.cache.FileFingerprintService());
    synchronized (map) {
      cancelSecondaryCoverage.run();
      var wrapper = new ShareableWrappers.ChunkedFileWrapper(secondaryChunkedFile, exampleProvenance);
      registry.replaceSecondary(sourceHandle(wrapper, filename, Kind.of(secondaryChunkedFile),
        null, Half.FULL, synchronizedCompatibility.toJson()));
      map.put(SECONDARY_CHUNKED_FILE_KEY, wrapper);
    }
    map.put(OPENED_SECONDARY_FILENAME_KEY, filename);
    map.put(SECONDARY_COMPATIBILITY_KEY, synchronizedCompatibility.toJson());
    if (sequenceMetadata != null) map.put(SECONDARY_SEQUENCE_METADATA_KEY, sequenceMetadata);
    else map.remove(SECONDARY_SEQUENCE_METADATA_KEY);
    map.putIfAbsent(ASSEMBLY_SOURCE_KEY, ASSEMBLY_SOURCE_PRIMARY);
    map.remove(SECONDARY_FASTA_PATH_KEY);
    map.remove(SECONDARY_FASTA_FILENAME_KEY);
    try { ru.itmo.ctlab.hict.hict_server.handlers.conversion.SequenceOverlayCleanup.collect(map); }
    catch (Exception failure) { log.warn("Superseded overlay cleanup deferred", failure); }
    TileHandlersHolder.clearExpectedProfileCache(map);
    final var schedulerWrapper = (ShareableWrappers.RequestTaskSchedulerWrapper) map.get(RequestTaskScheduler.LOCAL_MAP_KEY);
    if (schedulerWrapper != null) {
      schedulerWrapper.getRequestTaskScheduler().bumpGeneration(RequestTaskScheduler.CancellationDomain.TILE);
    }
    return response;
  }

  /** Caller runs on the assembly scheduler. */
  public io.vertx.core.json.JsonObject closeSecondarySource() {
    final @NotNull @NonNull LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
    final var registry = SourceRegistry.get(map);
    synchronized (map) {
      var secondary = registry.secondary();
      if (secondary != null) {
        cancelSecondaryCoverage.run();
        registry.detach(secondary);
        updateSecondaryAlias(map, registry);
      }
    }
    try { ru.itmo.ctlab.hict.hict_server.handlers.conversion.SequenceOverlayCleanup.collect(map); }
    catch (java.io.IOException e) { log.warn("Superseded overlay cleanup deferred: {}", e.getMessage()); }
    TileHandlersHolder.clearExpectedProfileCache(map);
    if (ASSEMBLY_SOURCE_SECONDARY.equalsIgnoreCase(String.valueOf(map.getOrDefault(ASSEMBLY_SOURCE_KEY, ASSEMBLY_SOURCE_PRIMARY)))) {
      map.put(ASSEMBLY_SOURCE_KEY, ASSEMBLY_SOURCE_PRIMARY);
    }
    final var schedulerWrapper = (ShareableWrappers.RequestTaskSchedulerWrapper) map.get(RequestTaskScheduler.LOCAL_MAP_KEY);
    if (schedulerWrapper != null) {
      schedulerWrapper.getRequestTaskScheduler().bumpGeneration(RequestTaskScheduler.CancellationDomain.TILE);
    }
    return secondaryStatusJson(map);
  }

  private io.vertx.core.json.JsonObject secondaryStatusJson(final @NotNull LocalMap<String, Object> map) {
    final var attached = map.get(SECONDARY_CHUNKED_FILE_KEY) instanceof ShareableWrappers.ChunkedFileWrapper;
    final var assemblySource = String.valueOf(map.getOrDefault(ASSEMBLY_SOURCE_KEY, ASSEMBLY_SOURCE_PRIMARY));
    final var filename = String.valueOf(map.getOrDefault(OPENED_SECONDARY_FILENAME_KEY, ""));
    final var status = new io.vertx.core.json.JsonObject()
      .put("attached", attached)
      .put("filename", attached ? filename : "")
      .put("assemblySource", assemblySource);
    final var compatibility = map.get(SECONDARY_COMPATIBILITY_KEY);
    if (attached && compatibility instanceof io.vertx.core.json.JsonObject compatibilityJson) {
      status.put("compatibility", compatibilityJson.copy());
    }
    if (attached && map.get(SECONDARY_SEQUENCE_METADATA_KEY) instanceof io.vertx.core.json.JsonObject metadata) {
      status.put("sequenceAnalysis", metadata.copy());
    }
    if (attached && map.get(SECONDARY_CHUNKED_FILE_KEY) instanceof ShareableWrappers.ChunkedFileWrapper wrapper) {
      status.put("capabilities", ru.itmo.ctlab.hict.hict_server.dto.response.fileop.SourceCapabilitiesDTO.fromFile(wrapper.getChunkedFile()));
    }
    return status;
  }

  private static io.vertx.core.json.JsonObject readSequenceMetadata(ChunkedFile file) {
    try (var reader = ch.systemsx.cisd.hdf5.HDF5Factory.openForReading(file.getHdfFilePath().toFile())) {
      var compatibility = new io.vertx.core.json.JsonObject(reader.string().getAttr("/sequence_analysis", "compatibility"));
      var settings = compatibility.getJsonObject("settings", new io.vertx.core.json.JsonObject());
      var parameters = settings.getJsonObject("parameters", new io.vertx.core.json.JsonObject());
      return new io.vertx.core.json.JsonObject().put("kind", settings.getString("kind", "moddotplot"))
        .put("scoreUnit", compatibility.getString("unit"))
        .put("scoreScale", compatibility.getDouble("scale", 1.0))
        .put("minimumIdentity", parameters.getDouble("identity", 80.0));
    }
  }

  private record SecondaryCompatibility(boolean sameResolutions,
                                        boolean sameMatrixSizes,
                                        boolean sharedReference,
                                        long[] primaryResolutions,
                                        long[] secondaryResolutions,
                                        long[] primaryMatrixSizeBins,
                                        long[] secondaryMatrixSizeBins) {
    private boolean exactMatch() {
      return sharedReference && sameResolutions && sameMatrixSizes;
    }

    private io.vertx.core.json.JsonArray warningsAsJsonArray() {
      final var warnings = new io.vertx.core.json.JsonArray();
      if (!sameResolutions) {
        warnings.add("Primary and secondary sources expose different resolution sets.");
      }
      if (!sameMatrixSizes) {
        warnings.add("Primary and secondary sources have different matrix sizes. Smaller source will be padded with background.");
      }
      if (!sharedReference) {
        warnings.add("The sources have different reference intervals. Some positions cannot be compared directly.");
      }
      return warnings;
    }

    private io.vertx.core.json.JsonObject toJson() {
      final var mismatchedOrders = new io.vertx.core.json.JsonArray();
      // Orders describe the secondary source; compare like resolutions, never array positions.
      for (int secondaryOrder = 0; secondaryOrder < secondaryResolutions.length; secondaryOrder++) {
        boolean matches = false;
        for (int primaryOrder = 0; primaryOrder < primaryResolutions.length; primaryOrder++) {
          if (primaryResolutions[primaryOrder] == secondaryResolutions[secondaryOrder]
            && primaryMatrixSizeBins[primaryOrder] == secondaryMatrixSizeBins[secondaryOrder]) {
            matches = true; break;
          }
        }
        if (!matches) mismatchedOrders.add(secondaryOrder);
      }
      final var primaryMaxBins = Arrays.stream(primaryMatrixSizeBins).max().orElse(0L);
      final var secondaryMaxBins = Arrays.stream(secondaryMatrixSizeBins).max().orElse(0L);
      return new io.vertx.core.json.JsonObject()
        .put("sameResolutions", sameResolutions)
        .put("sameMatrixSizes", sameMatrixSizes)
        .put("sharedReference", sharedReference)
        .put("exactMatch", exactMatch())
        .put("primaryMaxBins", primaryMaxBins)
        .put("secondaryMaxBins", secondaryMaxBins)
        .put("primaryResolutions", Arrays.stream(primaryResolutions).boxed().toList())
        .put("secondaryResolutions", Arrays.stream(secondaryResolutions).boxed().toList())
        .put("primaryPixelResolutions", Arrays.stream(primaryResolutions).mapToDouble(value -> (double) value).boxed().toList())
        .put("secondaryPixelResolutions", Arrays.stream(secondaryResolutions).mapToDouble(value -> (double) value).boxed().toList())
        .put("primaryBinsByResolution", Arrays.stream(primaryMatrixSizeBins).boxed().toList())
        .put("secondaryBinsByResolution", Arrays.stream(secondaryMatrixSizeBins).boxed().toList())
        .put("mismatchedResolutionOrders", mismatchedOrders);
    }
  }

  private static long @NotNull [] responseResolutions(final @NotNull ChunkedFile chunkedFile) {
    final var resolutionsWithoutZero = Arrays.stream(chunkedFile.getResolutions()).skip(1L).toArray();
    ArrayUtils.reverse(resolutionsWithoutZero);
    return resolutionsWithoutZero;
  }

  private static long @NotNull [] responseMatrixSizeBins(final @NotNull ChunkedFile chunkedFile) {
    final var resolutions = chunkedFile.getResolutions();
    final var visibleMatrixSizeBins = new long[Math.max(0, resolutions.length - 1)];
    for (int order = 1; order < resolutions.length; order++) {
      visibleMatrixSizeBins[order - 1] = chunkedFile.getContigTree().getLengthInUnits(
        QueryLengthUnit.PIXELS,
        ResolutionDescriptor.fromResolutionOrder(order)
      );
    }
    ArrayUtils.reverse(visibleMatrixSizeBins);
    return visibleMatrixSizeBins;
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

  private @NotNull OpenFileResponseDTO generateOpenFileResponse(final @NotNull ChunkedFile chunkedFile) {
    final var resolutionsWithoutZero = responseResolutions(chunkedFile);
    final var matrixSizeBins = responseMatrixSizeBins(chunkedFile);
    final long minResolution = Arrays.stream(resolutionsWithoutZero).min().orElse(1L);
//    Arrays.stream(chunkedFile.getMatrixSizeBins()).forEachOrdered(i -> log.debug("New resolutrion matrix size bins: " + i));
    return new OpenFileResponseDTO(
      "Opened",
      (String) vertx.sharedData().getLocalMap("hict_server").getOrDefault("transport_dtype", "uint8"),
      Arrays.stream(resolutionsWithoutZero).boxed().toList(),
      Arrays.stream(resolutionsWithoutZero).mapToDouble(r -> (double) r / minResolution).boxed().toList(),
      chunkedFile.getDenseBlockSize(),
      AssemblyInfoDTO.generateFromChunkedFile(chunkedFile),
      Arrays.stream(matrixSizeBins).mapToInt(l -> (int) l).boxed().toList(),
      chunkedFile.isUsableCoolerWeights(),
      ru.itmo.ctlab.hict.hict_server.dto.response.fileop.SourceCapabilitiesDTO.fromFile(chunkedFile)
    );
  }
}
