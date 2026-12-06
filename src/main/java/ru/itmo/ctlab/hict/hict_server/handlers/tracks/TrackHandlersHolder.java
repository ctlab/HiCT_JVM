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

package ru.itmo.ctlab.hict.hict_server.handlers.tracks;

import ru.itmo.ctlab.hict.hict_server.NoOpenFileException;

import ru.itmo.ctlab.hict.hict_server.jobs.BackgroundJob;

import io.vertx.core.Vertx;
import io.vertx.core.json.Json;
import io.vertx.core.shareddata.LocalMap;
import io.vertx.ext.web.Router;
import ru.itmo.ctlab.hict.hict_server.dto.RequestJson;
import lombok.NonNull;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.ChunkedFile;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.NormalizationWeights;
import ru.itmo.ctlab.hict.hict_library.domain.QueryLengthUnit;
import ru.itmo.ctlab.hict.hict_server.HandlersHolder;
import ru.itmo.ctlab.hict.hict_server.concurrent.RequestTaskScheduler;
import ru.itmo.ctlab.hict.hict_server.tracks.Track1DManager;
import ru.itmo.ctlab.hict.hict_server.util.shareable.ShareableWrappers;

import java.util.List;
import java.util.Map;

public class TrackHandlersHolder extends HandlersHolder {
  private final Vertx vertx;

  public TrackHandlersHolder(final Vertx vertx) {
    this.vertx = vertx;
  }

  public java.util.List<BackgroundJob> backgroundJobs() {
    final var wrapper = (ShareableWrappers.Track1DManagerWrapper) vertx.sharedData()
      .getLocalMap("hict_server").get("Track1DManager");
    return wrapper == null ? java.util.List.of() : wrapper.getTrack1DManager().backgroundJobs();
  }

  public boolean cancelBackgroundJob(String id) {
    final var wrapper = (ShareableWrappers.Track1DManagerWrapper) vertx.sharedData()
      .getLocalMap("hict_server").get("Track1DManager");
    return wrapper != null && wrapper.getTrack1DManager().cancelBackgroundJob(id);
  }

  public void close() {
    final var wrapper = (ShareableWrappers.Track1DManagerWrapper) vertx.sharedData()
      .getLocalMap("hict_server").get("Track1DManager");
    if (wrapper != null) wrapper.getTrack1DManager().close();
  }

  @Override
  public void addHandlersToRouter(final @NotNull Router router) {
    router.post("/tracks/list_files").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      final var manager = getTrackManager(ctx);
      if (manager == null) {
        return;
      }
      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.UI_UX,
        null,
        manager::listTrackFiles,
        files -> ctx.response().putHeader("content-type", "application/json").end(Json.encode(files))
      );
    });

    router.post("/tracks/open").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) return;
      final var request = RequestJson.requireObject(ctx);
      final var filename = RequestJson.requireString(request, "filename");
      final boolean checkCompatibility = request.getBoolean("checkCompatibility", false);
      final var name = RequestJson.optionalString(request, "name", null);
      final var color = RequestJson.optionalString(request, "color", null);
      final var map = vertx.sharedData().<String, Object>getLocalMap("hict_server");
      record OpenTrackContext(ChunkedFile file, Track1DManager manager) {}
      final var candidate = new java.util.concurrent.atomic.AtomicReference<Track1DManager.PreparedTrack>();
      final var ended = new java.util.concurrent.atomic.AtomicBoolean();
      ctx.addEndHandler(ignored -> {
        ended.set(true);
        final var pending = candidate.getAndSet(null);
        if (pending != null) pending.close();
      });
      scheduler.submit(ctx, RequestTaskScheduler.RequestPriority.ASSEMBLY, null, () -> {
        if (!(map.get("chunkedFile") instanceof ShareableWrappers.ChunkedFileWrapper file) ||
          !(map.get("Track1DManager") instanceof ShareableWrappers.Track1DManagerWrapper tracks)) {
          throw new NoOpenFileException("Open a map before adding tracks");
        }
        return new OpenTrackContext(file.getChunkedFile(), tracks.getTrack1DManager());
      }, captured -> scheduler.submit(ctx, RequestTaskScheduler.RequestPriority.TRACK,
        RequestTaskScheduler.CancellationDomain.TRACK_OPEN, () -> {
        final var prepared = captured.manager().prepareTrack(filename, name, color);
        candidate.set(prepared);
        if (ended.get()) {
          prepared.close();
          throw new java.util.concurrent.CancellationException("Track request closed");
        }
        return prepared;
      }, prepared -> scheduler.submit(ctx, RequestTaskScheduler.RequestPriority.ASSEMBLY, null, () -> {
        try (prepared) {
          if (!(map.get("chunkedFile") instanceof ShareableWrappers.ChunkedFileWrapper file) ||
            file.getChunkedFile() != captured.file() ||
            !(map.get("Track1DManager") instanceof ShareableWrappers.Track1DManagerWrapper tracks) ||
            tracks.getTrack1DManager() != captured.manager()) {
            throw new IllegalStateException("The open map changed while the track was loading. Add it again.");
          }
          if (ended.get() || ctx.response().closed()) {
            throw new java.util.concurrent.CancellationException("Track request closed");
          }
          if (checkCompatibility) captured.manager().checkPreparedTrack(captured.file(), prepared);
          if (ended.get() || ctx.response().closed()) {
            throw new java.util.concurrent.CancellationException("Track request closed");
          }
          final var summary = captured.manager().registerTrack(prepared);
          captured.manager().startPrecompute(captured.file(), summary.getTrackId(), false);
          return summary;
        }
      }, summary -> ctx.response().putHeader("content-type", "application/json").end(Json.encode(summary))),
        () -> ctx.fail(new io.vertx.ext.web.handler.HttpException(409, "Track opening was cancelled"))));
    });

    router.post("/tracks/open_cooler_weights").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      final var manager = getTrackManager(ctx);
      if (manager == null) {
        return;
      }
      final var request = ctx.body() == null ? null : ctx.body().asJsonObject();
      final @NotNull @NonNull LocalMap<String, Object> map = this.vertx.sharedData().getLocalMap("hict_server");
      final var source = request == null ? "PRIMARY" : normalizeSource(request.getString("source"));
      final var requestedMode = request == null ? null : request.getString("mode");
      final var mode = requestedMode == null ? null : NormalizationWeights.Mode.valueOf(requestedMode);
      final var primaryChunkedFile = extractChunkedFile(map, ctx);
      if (primaryChunkedFile == null) {
        return;
      }
      final var secondaryChunkedFile = extractSecondaryChunkedFile(map);
      if ("SECONDARY".equals(source) && secondaryChunkedFile == null) {
        ctx.fail(new IllegalStateException("Secondary source is not attached"));
        return;
      }
      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.ASSEMBLY,
        null,
        () -> {
          final var weightFile = "SECONDARY".equals(source) ? secondaryChunkedFile : primaryChunkedFile;
          if (mode == NormalizationWeights.Mode.SQRT_COVERAGE && weightFile.getNormalizationWeights().prepared() == null) {
            throw new IllegalArgumentException("Prepare square-root coverage for this map first.");
          }
          final var summary = manager.openCoolerWeightsTrack(
            request == null ? null : request.getString("name"),
            request == null ? null : request.getString("color"),
            source,
            mode
          );
          manager.startPrecompute(primaryChunkedFile, secondaryChunkedFile, summary.getTrackId(), false);
          return summary;
        },
        summary -> ctx.response()
          .putHeader("content-type", "application/json")
          .end(Json.encode(summary))
      );
    });

    router.post("/tracks/probe").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      final var request = ctx.body().asJsonObject();
      final var filename = request.getString("filename");
      if (filename == null || filename.isBlank()) {
        ctx.fail(new IllegalArgumentException("Track filename is required"));
        return;
      }
      final var manager = getTrackManager(ctx);
      if (manager == null) {
        return;
      }
      final @NotNull @NonNull LocalMap<String, Object> map = this.vertx.sharedData().getLocalMap("hict_server");
      final var chunkedFile = extractChunkedFile(map, ctx);
      if (chunkedFile == null) {
        return;
      }
      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.TRACK,
        null,
        () -> manager.probeTrackCompatibility(chunkedFile, filename),
        report -> ctx.response()
          .putHeader("content-type", "application/json")
          .end(Json.encode(report))
      );
    });

    router.post("/tracks/list").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      final var manager = getTrackManager(ctx);
      if (manager == null) {
        return;
      }
      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.UI_UX,
        null,
        manager::listTracks,
        tracks -> ctx.response().putHeader("content-type", "application/json").end(Json.encode(tracks))
      );
    });

    router.post("/tracks/update").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      final var request = ctx.body().asJsonObject();
      final var trackId = request.getString("trackId");
      if (trackId == null || trackId.isBlank()) {
        ctx.fail(new IllegalArgumentException("trackId is required"));
        return;
      }
      final var manager = getTrackManager(ctx);
      if (manager == null) {
        return;
      }
      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.ASSEMBLY,
        null,
        () -> manager.updateTrack(
          trackId,
          request.containsKey("visible") ? request.getBoolean("visible") : null,
          request.getString("color"),
          request.getString("name"),
          request.getString("renderMode"),
          request.getString("aggregationMode"),
          request.containsKey("logScale") ? request.getBoolean("logScale") : null,
          request.containsKey("rangeAuto") ? request.getBoolean("rangeAuto") : null,
          request.containsKey("rangeMin") ? request.getDouble("rangeMin") : null,
          request.containsKey("rangeMax") ? request.getDouble("rangeMax") : null
        ),
        updated -> ctx.response()
          .putHeader("content-type", "application/json")
          .end(Json.encode(updated))
      );
    });

    router.post("/tracks/remove").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      final var request = ctx.body().asJsonObject();
      final var trackId = request.getString("trackId");
      if (trackId == null || trackId.isBlank()) {
        ctx.fail(new IllegalArgumentException("trackId is required"));
        return;
      }
      final var manager = getTrackManager(ctx);
      if (manager == null) {
        return;
      }
      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.ASSEMBLY,
        null,
        () -> {
          final String action = request.getString("action", "remove");
          return switch (action) {
            case "remove", "remove_with_undo" -> {
              manager.removeTrack(trackId, "remove_with_undo".equals(action));
              yield Map.of("status", "removed", "trackId", trackId);
            }
            case "undo_remove" -> {
              manager.undoRemoveTrack(trackId);
              yield Map.of("status", "restored", "trackId", trackId);
            }
            default -> throw new IllegalArgumentException("Unknown track removal action");
          };
        },
        response -> ctx.response()
          .putHeader("content-type", "application/json")
          .end(Json.encode(response))
      );
    });

    router.post("/tracks/reorder").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      final var request = ctx.body().asJsonObject();
      final var trackId = request.getString("trackId");
      if (trackId == null || trackId.isBlank()) {
        ctx.fail(new IllegalArgumentException("trackId is required"));
        return;
      }
      if (!request.containsKey("targetIndex")) {
        ctx.fail(new IllegalArgumentException("targetIndex is required"));
        return;
      }
      final var targetIndex = request.getInteger("targetIndex", 0);
      final var manager = getTrackManager(ctx);
      if (manager == null) {
        return;
      }
      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.ASSEMBLY,
        null,
        () -> manager.reorderTrack(trackId, targetIndex),
        tracks -> ctx.response()
          .putHeader("content-type", "application/json")
          .end(Json.encode(tracks))
      );
    });

    router.post("/tracks/precompute/status").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      final var manager = getTrackManager(ctx);
      if (manager == null) {
        return;
      }
      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.UI_UX,
        null,
        manager::getPrecomputeStatus,
        status -> ctx.response()
          .putHeader("content-type", "application/json")
          .end(Json.encode(status))
      );
    });

    router.post("/tracks/precompute/probe").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      final var request = ctx.body() == null ? null : ctx.body().asJsonObject();
      final var filename = request == null ? null : request.getString("filename");
      if (filename == null || filename.isBlank()) {
        ctx.fail(new IllegalArgumentException("filename is required"));
        return;
      }
      final var manager = getTrackManager(ctx);
      if (manager == null) {
        return;
      }
      final @NotNull @NonNull LocalMap<String, Object> map = this.vertx.sharedData().getLocalMap("hict_server");
      final var chunkedFile = extractChunkedFile(map, ctx);
      if (chunkedFile == null) {
        return;
      }
      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.UI_UX,
        null,
        () -> manager.probePrecomputeCache(chunkedFile, filename),
        response -> ctx.response()
          .putHeader("content-type", "application/json")
          .end(Json.encode(response))
      );
    });

    router.post("/tracks/precompute/start").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      final var request = ctx.body().asJsonObject();
      final var manager = getTrackManager(ctx);
      if (manager == null) {
        return;
      }
      final @NotNull @NonNull LocalMap<String, Object> map = this.vertx.sharedData().getLocalMap("hict_server");
      final var chunkedFile = extractChunkedFile(map, ctx);
      if (chunkedFile == null) {
        return;
      }
      final var secondaryChunkedFile = extractSecondaryChunkedFile(map);
      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.TRACK,
        RequestTaskScheduler.CancellationDomain.TRACK,
        () -> manager.startPrecompute(
          chunkedFile,
          secondaryChunkedFile,
          request.getString("trackId"),
          request.getBoolean("force", false)
        ),
        status -> ctx.response()
          .putHeader("content-type", "application/json")
          .end(Json.encode(status)),
        () -> ctx.response()
          .putHeader("content-type", "application/json")
          .end(Json.encode(Map.of("status", "cancelled")))
      );
    });

    router.post("/tracks/query_1d").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      final var request = RequestJson.requireObject(ctx);
      final var widthPx = request.getValue("widthPx") == null ? 512 : RequestJson.requireInt(request, "widthPx");
      if (widthPx < 1 || widthPx > 16384) {
        throw new IllegalArgumentException("Track width must be between 1 and 16384 pixels");
      }
      final var bpResolution = request.getValue("bpResolution") == null ? 1L : RequestJson.requireLong(request, "bpResolution");

      final @NotNull @NonNull LocalMap<String, Object> map = this.vertx.sharedData().getLocalMap("hict_server");
      final var manager = getTrackManager(ctx);
      if (manager == null) {
        return;
      }
      final var chunkedFile = extractChunkedFile(map, ctx);
      if (chunkedFile == null) {
        return;
      }
      final var secondaryChunkedFile = extractSecondaryChunkedFile(map);
      final var resolvedUnits = resolveUnits(request);
      final Boolean sequenceGrid = sequenceGrid(ctx,request,resolvedUnits);
      if (sequenceGrid == null) return;
      final var start = resolveStart(request, resolvedUnits);
      final var end = resolveEnd(request, resolvedUnits, start + 1L);

      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.TRACK,
        RequestTaskScheduler.CancellationDomain.TRACK,
        () -> sequenceGrid ? manager.querySequenceTracks(chunkedFile,secondaryChunkedFile,start,end,widthPx,bpResolution)
          : manager.queryVisibleTracks(chunkedFile, secondaryChunkedFile, start, end, widthPx, bpResolution, resolvedUnits),
        result -> ctx.response()
          .putHeader("content-type", "application/json")
          .end(Json.encode(result)),
        () -> ctx.response()
          .putHeader("content-type", "application/json")
          .end(Json.encode(new Track1DManager.QueryResult(
            0L,
            0L,
            start,
            Math.max(start + 1L, end),
            widthPx,
            bpResolution,
            List.of()
          )))
      );
    });

    router.post("/tracks/search_features").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      final var request = ctx.body().asJsonObject();
      final var query = request.getString("query", request.getString("q", ""));
      final var limit = request.getInteger("limit", 50);
      final var offset = request.getInteger("offset", 0);
      final var trackId = request.getString("trackId");
      final var manager = getTrackManager(ctx);
      if (manager == null) {
        return;
      }
      final @NotNull @NonNull LocalMap<String, Object> map = this.vertx.sharedData().getLocalMap("hict_server");
      final var chunkedFile = extractChunkedFile(map, ctx);
      if (chunkedFile == null) {
        return;
      }
      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.TRACK,
        RequestTaskScheduler.CancellationDomain.TRACK,
        () -> manager.searchFeatures(chunkedFile, query, limit, offset, trackId),
        result -> ctx.response()
          .putHeader("content-type", "application/json")
          .end(Json.encode(result)),
        () -> ctx.response()
          .putHeader("content-type", "application/json")
          .end(Json.encode(new Track1DManager.FeatureSearchResponse(
            query == null ? "" : query.trim(),
            Math.max(1, limit),
            Math.max(0, offset),
            false,
            List.of()
          )))
      );
    });

    router.post("/tracks/feature_context").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      final var request = ctx.body().asJsonObject();
      final var widthPx = request.getInteger("widthPx", 1024);
      final var bpResolution = request.getLong("bpResolution", 1L);
      final var marginScreens = request.getDouble("marginScreens", 1.0d);
      final var manager = getTrackManager(ctx);
      if (manager == null) {
        return;
      }
      final @NotNull @NonNull LocalMap<String, Object> map = this.vertx.sharedData().getLocalMap("hict_server");
      final var chunkedFile = extractChunkedFile(map, ctx);
      if (chunkedFile == null) {
        return;
      }
      final var resolvedUnits = resolveUnits(request);
      final Boolean sequenceGrid = sequenceGrid(ctx,request,resolvedUnits);
      if (sequenceGrid == null) return;
      final var start = resolveStart(request, resolvedUnits);
      final var end = resolveEnd(request, resolvedUnits, start + 1L);
      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.TRACK,
        RequestTaskScheduler.CancellationDomain.TRACK,
        () -> {
          if (sequenceGrid) return manager.querySequenceFeatureContext(chunkedFile,extractSecondaryChunkedFile(map),
            start,end,widthPx,bpResolution,marginScreens);
          final var initialQuery = manager.queryVisibleTracks(
            chunkedFile,
            start,
            end,
            Math.max(2, widthPx),
            bpResolution,
            resolvedUnits
          );
          return manager.queryFeatureContext(
            chunkedFile,
            initialQuery.getStartBp(),
            initialQuery.getEndBp(),
            widthPx,
            bpResolution,
            marginScreens
          );
        },
        result -> ctx.response()
          .putHeader("content-type", "application/json")
          .end(Json.encode(result)),
        () -> ctx.response()
          .putHeader("content-type", "application/json")
          .end(Json.encode(new Track1DManager.FeatureContextResponse(
            0L,
            1L,
            0L,
            1L,
            marginScreens,
            Math.max(1, widthPx),
            bpResolution,
            new Track1DManager.QueryResult(
              0L,
              1L,
              0L,
              1L,
              Math.max(1, widthPx),
              bpResolution,
              List.of()
            )
          )))
      );
    });
  }

  private static @Nullable Boolean sequenceGrid(io.vertx.ext.web.RoutingContext ctx,io.vertx.core.json.JsonObject request,QueryLengthUnit units) {
    if (request.containsKey("sequenceScale") && !(request.getValue("sequenceScale") instanceof Boolean)) {
      ctx.response().setStatusCode(400).putHeader("content-type","application/json").end(new io.vertx.core.json.JsonObject().put("error","sequenceScale must be a boolean").encode());
      return null;
    }
    boolean enabled = request.getBoolean("sequenceScale",false);
    if (enabled && units != QueryLengthUnit.BASE_PAIRS) {
      ctx.response().setStatusCode(400).putHeader("content-type","application/json").end(new io.vertx.core.json.JsonObject().put("error","Sequence track queries require BP units").encode());
      return null;
    }
    return enabled;
  }

  private static @NotNull QueryLengthUnit resolveUnits(final @NotNull io.vertx.core.json.JsonObject request) {
    final var declared = request.getString("unit", request.getString("units"));
    if (declared != null && !declared.isBlank()) {
      return parseUnits(declared);
    }
    if (request.containsKey("startPx") || request.containsKey("endPx")) {
      return QueryLengthUnit.PIXELS;
    }
    if (request.containsKey("startBin") || request.containsKey("endBin")) {
      return QueryLengthUnit.BINS;
    }
    if (request.containsKey("startBP") || request.containsKey("endBP")) {
      return QueryLengthUnit.BASE_PAIRS;
    }
    return QueryLengthUnit.PIXELS;
  }

  private static long resolveStart(final @NotNull io.vertx.core.json.JsonObject request,
                                   final @NotNull QueryLengthUnit units) {
    return switch (units) {
      case PIXELS -> request.getLong("startPx", request.getLong("start", 0L));
      case BINS -> request.getLong("startBin", request.getLong("start", 0L));
      case BASE_PAIRS -> request.getLong("startBP", request.getLong("start", 0L));
    };
  }

  private static long resolveEnd(final @NotNull io.vertx.core.json.JsonObject request,
                                 final @NotNull QueryLengthUnit units,
                                 final long fallback) {
    return switch (units) {
      case PIXELS -> request.getLong("endPx", request.getLong("end", fallback));
      case BINS -> request.getLong("endBin", request.getLong("end", fallback));
      case BASE_PAIRS -> request.getLong("endBP", request.getLong("end", fallback));
    };
  }

  private static @NotNull QueryLengthUnit parseUnits(final @NotNull String rawValue) {
    final var normalized = rawValue.trim().toUpperCase();
    return switch (normalized) {
      case "PIXEL", "PIXELS", "PX" -> QueryLengthUnit.PIXELS;
      case "BIN", "BINS" -> QueryLengthUnit.BINS;
      case "BP", "BASE_PAIRS", "BASEPAIR", "BASEPAIRS" -> QueryLengthUnit.BASE_PAIRS;
      default -> throw new IllegalArgumentException(
        "Unsupported query unit '" + rawValue + "'. Use one of: PIXELS, BINS, BP."
      );
    };
  }

  private Track1DManager getTrackManager(final @NotNull io.vertx.ext.web.RoutingContext ctx) {
    final @NotNull @NonNull LocalMap<String, Object> map = this.vertx.sharedData().getLocalMap("hict_server");
    final var managerWrapper = (ShareableWrappers.Track1DManagerWrapper) map.get("Track1DManager");
    if (managerWrapper == null) {
      ctx.fail(new IllegalStateException("Track manager is not initialized. Open a HiCT file first."));
      return null;
    }
    return managerWrapper.getTrack1DManager();
  }

  private RequestTaskScheduler getScheduler(final @NotNull io.vertx.ext.web.RoutingContext ctx) {
    final @NotNull @NonNull LocalMap<String, Object> map = this.vertx.sharedData().getLocalMap("hict_server");
    final var wrapper = (ShareableWrappers.RequestTaskSchedulerWrapper) map.get(RequestTaskScheduler.LOCAL_MAP_KEY);
    if (wrapper == null) {
      ctx.fail(new IllegalStateException("Request scheduler is not initialized"));
      return null;
    }
    return wrapper.getRequestTaskScheduler();
  }

  private ChunkedFile extractChunkedFile(final @NotNull LocalMap<String, Object> map, final @NotNull io.vertx.ext.web.RoutingContext ctx) {
    final var chunkedFileWrapper = ((ShareableWrappers.ChunkedFileWrapper) (map.get("chunkedFile")));
    if (chunkedFileWrapper == null) {
      ctx.fail(new NoOpenFileException("Chunked file is not present in the local map, maybe the file is not yet opened?"));
      return null;
    }
    return chunkedFileWrapper.getChunkedFile();
  }

  private ChunkedFile extractChunkedFile(final @NotNull LocalMap<String, Object> map,
                                         final @NotNull io.vertx.ext.web.RoutingContext ctx,
                                         final @NotNull String source) {
    if ("SECONDARY".equals(source)) {
      final var secondaryWrapper = ((ShareableWrappers.ChunkedFileWrapper) (map.get("chunkedFileSecondary")));
      if (secondaryWrapper == null) {
        ctx.fail(new IllegalStateException("Secondary source is not attached"));
        return null;
      }
      return secondaryWrapper.getChunkedFile();
    }
    return extractChunkedFile(map, ctx);
  }

  private ChunkedFile extractSecondaryChunkedFile(final @NotNull LocalMap<String, Object> map) {
    final var secondaryWrapper = ((ShareableWrappers.ChunkedFileWrapper) (map.get("chunkedFileSecondary")));
    return secondaryWrapper == null ? null : secondaryWrapper.getChunkedFile();
  }

  private static @NotNull String normalizeSource(final String rawSource) {
    return rawSource != null && "SECONDARY".equalsIgnoreCase(rawSource.trim())
      ? "SECONDARY"
      : "PRIMARY";
  }
}
