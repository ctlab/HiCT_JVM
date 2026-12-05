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

package ru.itmo.ctlab.hict.hict_server.handlers.tiles;

import ru.itmo.ctlab.hict.hict_server.NoOpenFileException;

import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;
import io.vertx.core.shareddata.LocalMap;
import io.vertx.ext.web.Router;
import ru.itmo.ctlab.hict.hict_server.dto.RequestJson;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import ru.itmo.ctlab.hict.hict_library.assembly.AssemblyBinGrid;
import ru.itmo.ctlab.hict.hict_library.assembly.ProjectedMatrix;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.ChunkedFile;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.MatrixQueries;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.MatrixQueries.DoubleMatrix;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.MatrixQueries.MatrixWithWeights;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.SourceMetadata;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.ResolutionSelection;
import ru.itmo.ctlab.hict.hict_library.domain.QueryLengthUnit;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.resolution.ResolutionDescriptor;
import ru.itmo.ctlab.hict.hict_library.visualization.CoolerWeightsNaNPolicy;
import ru.itmo.ctlab.hict.hict_library.visualization.DistanceExpectedNormalizer;
import ru.itmo.ctlab.hict.hict_library.visualization.SequenceGridProjector;
import ru.itmo.ctlab.hict.hict_library.visualization.SignalDisplayMode;
import ru.itmo.ctlab.hict.hict_library.visualization.SimpleVisualizationOptions;
import ru.itmo.ctlab.hict.hict_library.visualization.colormap.gradient.SimpleLinearGradient;
import ru.itmo.ctlab.hict.hict_library.visualization.colormap.gradient.MultiStopGradient;
import ru.itmo.ctlab.hict.hict_library.visualization.TileVisualizationProcessor;
import ru.itmo.ctlab.hict.hict_server.HandlersHolder;
import ru.itmo.ctlab.hict.hict_server.concurrent.RequestTaskScheduler;
import ru.itmo.ctlab.hict.hict_server.dto.symmetric.visualization.VisualizationOptionsDTO;
import ru.itmo.ctlab.hict.hict_server.handlers.util.TileStatisticHolder;
import ru.itmo.ctlab.hict.hict_server.tracks.Track1DManager;
import ru.itmo.ctlab.hict.hict_server.util.shareable.ShareableWrappers;

import javax.imageio.ImageIO;
import ru.itmo.ctlab.hict.hict_server.sources.SourceRegistry;
import ru.itmo.ctlab.hict.hict_server.sources.SourceRegistry.Half;
import ru.itmo.ctlab.hict.hict_server.sources.SourceRegistry.ComparisonMode;
import ru.itmo.ctlab.hict.hict_server.sources.SourceRegistry.SourceHandle;

import java.awt.*;
import java.awt.image.BufferedImage;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.Collections;
import java.util.DoubleSummaryStatistics;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.WeakHashMap;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

@Slf4j
public class TileHandlersHolder extends HandlersHolder {
  private final Vertx vertx;
  private final Runnable afterLayerTileAcquired;
  private final RenderCaptureRegistry renderCaptures = new RenderCaptureRegistry();
  private final Map<SourceHandle, LinkedHashMap<LayerTileKey, TileResponsePayload>> layerTileCache = new WeakHashMap<>();
  private static final int LAYER_CACHE_ENTRIES = 16;
  private static final int LAYER_CACHE_MAX_PNG_BYTES = 160 * 1024;

  private record LayerTileKey(long sourceVersion, long tileGeneration, Half half, String query) {}

  public TileHandlersHolder(Vertx vertx) {
    this(vertx, testTileDelay());
  }

  public TileHandlersHolder(Vertx vertx, Runnable afterLayerTileAcquired) {
    this.vertx = vertx;
    this.afterLayerTileAcquired = afterLayerTileAcquired;
  }

  private static Runnable testTileDelay() {
    var configured = System.getenv("HICT_TEST_TILE_DELAY_MS");
    if (configured == null) return () -> {};
    var delay = Math.clamp(Long.parseLong(configured), 0, 1000);
    return () -> {
      try {
        Thread.sleep(delay);
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw new java.util.concurrent.CancellationException("Tile interrupted");
      }
    };
  }
  private final java.util.concurrent.Semaphore captureFitting = new java.util.concurrent.Semaphore(1);
  private final String statisticsInstance = java.util.UUID.randomUUID().toString();
  private record StatisticsExpectedProfile(String revision, long bpResolution,
                                           DistanceExpectedNormalizer.DiagonalProfile profile) { }
  // One immutable scan profile, separate from the viewport renderer's profile.
  private volatile StatisticsExpectedProfile statisticsExpectedProfile;
  private final Map<ChunkedFile, ProjectionGridCache> projectionGrids = new WeakHashMap<>();
  public static final String EXPECTED_PROFILE_LOCAL_MAP_KEY = "ViewportExpectedProfile";
  private static final String EXPECTED_PROFILE_BINS_KEY = "ViewportExpectedProfileBins";
  private static final byte[] TRANSPARENT_PNG_BYTES = createTransparentPng();
  private static final String TRANSPARENT_PNG_BASE64 = Base64.getEncoder().encodeToString(TRANSPARENT_PNG_BYTES);
  private static final int MAX_MATRIX_QUERY_ELEMENTS = Integer.getInteger("HICT_MATRIX_QUERY_MAX_ELEMENTS", 16_777_216);
  private static final int MAX_TILE_EDGE = 1024;
  private static final int MAX_CAPTURE_AXIS_BINS = 65_536;
  private static final int MAX_PROJECTION_GRIDS_PER_SOURCE = 8;

  private record ProjectionGridKey(int order, boolean visibleOnly) { }
  private record ProjectionGridCache(Object root, Map<ProjectionGridKey, AssemblyBinGrid> levels) { }

  public static void clearExpectedProfileCache(final @NotNull LocalMap<String, Object> map) {
    map.remove(EXPECTED_PROFILE_LOCAL_MAP_KEY);
    map.remove(EXPECTED_PROFILE_BINS_KEY);
  }

  private static RenderPipelineConfig currentPipeline(LocalMap<String, Object> map) {
    final var wrapper = (ShareableWrappers.RenderPipelineConfigWrapper) map.get(RenderPipelineConfig.LOCAL_MAP_KEY);
    return wrapper == null ? RenderPipelineConfig.disabled() : wrapper.getRenderPipelineConfig();
  }

  private static void invalidatePipelineVisualization(SourceRegistry registry, RenderPipelineConfig previous,
                                                       RenderPipelineConfig updated) {
    final var sharedSignalChanged = !updated.hasSameSignal(previous);
    for (var layer : registry.ordered()) {
      final var before = previous.customLayerOutput(layer.id());
      final var after = updated.customLayerOutput(layer.id());
      final boolean signalChanged = before == null && after == null ? sharedSignalChanged
        : before == null || after == null || !after.hasSameSignal(before);
      layer.invalidateVisualization(signalChanged);
    }
  }

  private static JsonObject describePipeline(RenderPipelineConfig config, LocalMap<String, Object> map) {
    return config.toJson(SourceRegistry.get(map).ordered().stream().map(SourceHandle::id).toList());
  }

  private static void validatePipelineResources(RenderPipelineConfig pipeline, LocalMap<String, Object> map) {
    if (!pipeline.enabled()) return;
    if (map.get("chunkedFileSecondary") == null && requiresSecondary(pipeline.toJson())) {
      throw new io.vertx.ext.web.handler.HttpException(409, "Attach the secondary source before applying this rendering graph preset");
    }
    var wrapper = (ShareableWrappers.Track1DManagerWrapper) map.get("Track1DManager");
    var ids = wrapper == null ? java.util.Set.<String>of()
      : wrapper.getTrack1DManager().listTracks().stream().map(Track1DManager.TrackSummary::getTrackId)
        .collect(java.util.stream.Collectors.toSet());
    for (var binding : pipeline.requiredTrackBindings()) {
      var id = binding.trackId();
      if (!id.equalsIgnoreCase(RenderPipelineConfig.BUILTIN_COOLER_WEIGHTS_TRACK_ID)
          && !id.equalsIgnoreCase("__builtin_cooler_weights") && !ids.contains(id)) {
        throw new io.vertx.ext.web.handler.HttpException(409, "Restore the required track before applying this rendering graph preset: " + id);
      }
    }
  }

  private static boolean requiresSecondary(JsonObject expression) {
    if ("source".equalsIgnoreCase(expression.getString("type"))
        && "SECONDARY".equalsIgnoreCase(expression.getString("source"))) return true;
    for (var value : expression.getMap().values()) {
      if (value instanceof JsonObject child && requiresSecondary(child)) return true;
    }
    return false;
  }

  @Override
  public void addHandlersToRouter(final @NotNull Router router) {
    router.post("/set_visualization_options").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      final var requestJSON = RequestJson.requireObject(ctx);

      final VisualizationOptionsDTO request;
      final boolean preserveRenderPipeline;
      final JsonObject requestedPipeline;
      try {
        request = VisualizationOptionsDTO.fromJSONObject(requestJSON);
        preserveRenderPipeline = requestJSON.getBoolean("preserveRenderPipeline", false);
        requestedPipeline = requestJSON.getJsonObject("renderPipeline");
      } catch (ClassCastException | NullPointerException invalid) {
        throw new IllegalArgumentException("Missing or invalid visualization options");
      }
      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.ASSEMBLY,
        null,
        () -> {
          final @NotNull @NonNull LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
          log.debug("Got map");
          final var optionsEntity = request.toEntity();
          final var sourceId = ctx.request().getParam("source");
          if (sourceId != null) {
            final var registry = SourceRegistry.get(map);
            final var layer = registry.require(sourceId);
            final var previous = visualizationForLayer(map, layer);
            layer.setVisualization(optionsEntity);
            if (comparisonInputChanged(previous, optionsEntity)) registry.invalidateComparisonsUsing(layer);
            return VisualizationOptionsDTO.fromEntity(optionsEntity,
              layer.file() != null ? layer.file() : registry.assembly().file());
          }
          final var chunkedFileWrapper = ((ShareableWrappers.ChunkedFileWrapper) map.get("chunkedFile"));
          final var stats = (TileStatisticHolder) map.get("TileStatisticHolder");
          if (chunkedFileWrapper == null || stats == null) {
            throw new IllegalStateException("A map must be open before applying visualization options");
          }
          final var chunkedFile = chunkedFileWrapper.getChunkedFile();
          final var previousPipeline = currentPipeline(map);
          final var explicitPipeline = requestedPipeline == null ? null : RenderPipelineConfig.fromJson(requestedPipeline)
            .keepLayerOutputs(previousPipeline);
          if (explicitPipeline != null) validatePipelineResources(explicitPipeline, map);
          map.put("visualizationOptions", new ShareableWrappers.SimpleVisualizationOptionsWrapper(optionsEntity));
          if (optionsEntity.getSignalDisplayMode() == SignalDisplayMode.OBSERVED) {
            clearExpectedProfileCache(map);
          }
          if (explicitPipeline != null) {
            map.put(RenderPipelineConfig.LOCAL_MAP_KEY, new ShareableWrappers.RenderPipelineConfigWrapper(explicitPipeline));
          } else if (!preserveRenderPipeline) {
            final var syncedPipeline = RenderPipelineConfig.fromVisualizationOptions(
              optionsEntity,
              previousPipeline.enabled(),
              previousPipeline.swapUpperLower()
            ).keepLayerOutputs(previousPipeline);
            map.put(
              RenderPipelineConfig.LOCAL_MAP_KEY,
              new ShareableWrappers.RenderPipelineConfigWrapper(syncedPipeline)
            );
          }
          map.put("TileStatisticHolder", TileStatisticHolder.resetRangesKeepingVersion(stats, chunkedFile.getResolutions().length));
          final var registry = SourceRegistry.get(map);
          if (explicitPipeline == null) registry.ordered().forEach(SourceRegistry.SourceHandle::invalidateStyle);
          else invalidatePipelineVisualization(registry, previousPipeline, explicitPipeline);
          scheduler.bumpGeneration(RequestTaskScheduler.CancellationDomain.TILE);
          final var visualizationOptionsWrapper = ((ShareableWrappers.SimpleVisualizationOptionsWrapper) (map.get("visualizationOptions")));
          if (visualizationOptionsWrapper == null) {
            throw new NoOpenFileException("Visualization options are not present in the local map, maybe the file is not yet opened?");
          }
          final var options = visualizationOptionsWrapper.getSimpleVisualizationOptions();
          return VisualizationOptionsDTO.fromEntity(options, chunkedFile);
        },
        responseDto -> ctx.response()
          .putHeader("content-type", "application/json")
          .setStatusCode(200)
          .end(Json.encode(responseDto))
      );
    });

    router.post("/get_visualization_options").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.UI_UX,
        null,
        () -> {
          final @NotNull @NonNull LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
          log.debug("Got map");
          final var sourceId = ctx.request().getParam("source");
          if (sourceId != null) {
            final var registry = SourceRegistry.get(map);
            final var layer = registry.require(sourceId);
            return VisualizationOptionsDTO.fromEntity(visualizationForLayer(map, layer),
              layer.file() != null ? layer.file() : registry.assembly().file());
          }
          final var chunkedFileWrapper = ((ShareableWrappers.ChunkedFileWrapper) (map.get("chunkedFile")));
          if (chunkedFileWrapper == null) {
            throw new NoOpenFileException("Chunked file is not present in the local map, maybe the file is not yet opened?");
          }
          final var chunkedFile = chunkedFileWrapper.getChunkedFile();
          log.debug("Got ChunkedFile from map");
          final var visualizationOptionsWrapper = ((ShareableWrappers.SimpleVisualizationOptionsWrapper) (map.get("visualizationOptions")));
          if (visualizationOptionsWrapper == null) {
            throw new NoOpenFileException("Visualization options are not present in the local map, maybe the file is not yet opened?");
          }
          final var options = visualizationOptionsWrapper.getSimpleVisualizationOptions();
          return VisualizationOptionsDTO.fromEntity(options, chunkedFile);
        },
        responseDto -> ctx.response()
          .putHeader("content-type", "application/json")
          .setStatusCode(200)
          .end(Json.encode(responseDto))
      );
    });

    router.post("/visualization/expected_profile").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      final @NotNull var requestJSON = ctx.body().asJsonObject();
      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.UI_UX,
        null,
        () -> {
          final @NotNull @NonNull LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
          final var stamp = captureStamp(map, scheduler);
          final var chunkedFileWrapper = (ShareableWrappers.ChunkedFileWrapper) stamp.primary();
          if (chunkedFileWrapper == null) {
            throw new NoOpenFileException("Chunked file is not present in the local map, maybe the file is not yet opened?");
          }
          final var visualizationOptionsWrapper =
            (ShareableWrappers.SimpleVisualizationOptionsWrapper) stamp.visualization();
          if (visualizationOptionsWrapper == null) {
            throw new NoOpenFileException("Visualization options are not present in the local map, maybe the file is not yet opened?");
          }
          final var options = visualizationOptionsWrapper.getSimpleVisualizationOptions();
          if (options.getSignalDisplayMode() == SignalDisplayMode.OBSERVED) {
            synchronized (map) {
              requireSameStamp(stamp, captureStamp(map, scheduler));
              clearExpectedProfileCache(map);
            }
            return new JsonObject().put("status", "cleared");
          }

          final var fit = fitExpectedProfile(map, chunkedFileWrapper.getChunkedFile(), options, requestJSON, false);
          synchronized (map) {
            requireSameStamp(stamp, captureStamp(map, scheduler));
            final var key = requestJSON.getString("unit", "PIXELS").equals("PIXELS")
              ? EXPECTED_PROFILE_LOCAL_MAP_KEY : EXPECTED_PROFILE_BINS_KEY;
            if (fit.profile() == null) map.remove(key);
            else map.put(key, new ShareableWrappers.DiagonalExpectedProfileWrapper(fit.profile()));
          }
          return fit.metadata();
        },
        response -> ctx.response()
          .putHeader("content-type", "application/json")
          .setStatusCode(200)
          .end(response.encode())
      );
    });

    router.post("/visualization/captures").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) return;
      final var request = ctx.body().asJsonObject();
      scheduler.submit(ctx, RequestTaskScheduler.RequestPriority.UI_UX, null, () -> {
        if (!captureFitting.tryAcquire()) throw new io.vertx.ext.web.handler.HttpException(429, "Another figure is being fitted. Retry when it finishes.");
        try {
          final LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
          final var stamp = captureStamp(map, scheduler);
          if (!(stamp.primary() instanceof ShareableWrappers.ChunkedFileWrapper primary)
              || !(stamp.visualization() instanceof ShareableWrappers.SimpleVisualizationOptionsWrapper visualization))
            throw new io.vertx.ext.web.handler.HttpException(409, "Open a map before capturing a figure");
          final var options = visualization.getSimpleVisualizationOptions();
          final var expected = options.getSignalDisplayMode() != SignalDisplayMode.OBSERVED;
          final var fit = expected ? fitExpectedProfile(map, primary.getChunkedFile(), options, request, true) : null;
          if (expected && fit.profile() == null) throw new io.vertx.ext.web.handler.HttpException(409, "The figure does not intersect the map");
          requireSameStamp(stamp, captureStamp(map, scheduler));
          final var secondary = stamp.secondary() instanceof ShareableWrappers.ChunkedFileWrapper wrapper ? wrapper.getChunkedFile() : null;
          final var metadata = new JsonObject().put("schemaVersion", 1).put("signalDisplayMode", options.getSignalDisplayMode().name())
            .put("diagonalMask", JsonObject.mapFrom(options.getDiagonalMask()))
            .put("expectedProfile", expected ? RenderCaptureRegistry.profileMetadata(fit.profile(), request.getLong("bpResolution"),
              request.getString("unit", "PIXELS").equals("PIXELS")) : null)
            .put("primaryNormalization", normalizationMetadata(primary.getChunkedFile(), options.isApplyCoolerWeights()))
            .put("secondaryNormalization", normalizationMetadata(secondary, options.isApplyCoolerWeights()));
          final var capture = renderCaptures.register(stamp, expected ? fit.profile() : null, metadata);
          return capture.metadata().put("id", capture.id());
        } finally { captureFitting.release(); }
      }, result -> ctx.json(result));
    });
    router.post("/visualization/captures/:id/validate").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) return;
      final LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
      ctx.json(renderCaptures.require(ctx.pathParam("id"), captureStamp(map, scheduler)).metadata());
    });
    router.post("/visualization/captures/:id/release").handler(ctx -> {
      renderCaptures.release(ctx.pathParam("id"));
      ctx.json(new JsonObject().put("status", "released"));
    });

    router.post("/render_pipeline/get").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.UI_UX,
        null,
        () -> {
          final @NotNull @NonNull LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
          final var pipeline = currentPipeline(map);
          return "true".equals(ctx.request().getParam("layers")) ? describePipeline(pipeline, map) : pipeline.toJson();
        },
        response -> ctx.response()
          .putHeader("content-type", "application/json")
          .setStatusCode(200)
          .end(response.encode())
      );
    });

    router.post("/render_pipeline/set").handler(ctx -> {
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
          final var requestBody = RequestJson.requireObject(ctx);
          final var previous = currentPipeline(map);
          if (requestBody.containsKey("layerOutput")) {
            final var output = requestBody.getJsonObject("layerOutput");
            if (output == null || output.getString("id") == null)
              throw new IllegalArgumentException("Select a layer output");
            final var registry = SourceRegistry.get(map);
            final var layer = registry.require(output.getString("id"));
            final var updated = previous.withLayerOutput(layer.id(), output);
            final var renderer = updated.customLayerOutput(layer.id());
            if (renderer != null) validatePipelineResources(renderer, map);
            map.put(RenderPipelineConfig.LOCAL_MAP_KEY, new ShareableWrappers.RenderPipelineConfigWrapper(updated));
            final var oldRenderer = previous.customLayerOutput(layer.id());
            final boolean signalChanged = renderer == null ? oldRenderer != null
              : oldRenderer == null || !renderer.hasSameSignal(oldRenderer);
            layer.invalidateVisualization(signalChanged);
            if (signalChanged) scheduler.bumpGeneration(RequestTaskScheduler.CancellationDomain.TILE);
            registry.invalidateComparisonsUsing(layer);
            return describePipeline(updated, map);
          }
          if (java.util.Collections.disjoint(requestBody.fieldNames(),
            java.util.Set.of("enabled", "swapUpperLower", "upperExpression", "lowerExpression", "upper", "lower", "layerOutputs"))) {
            throw new IllegalArgumentException("Provide rendering pipeline options");
          }
          final RenderPipelineConfig config;
          try {
            final var parsed = RenderPipelineConfig.fromJson(requestBody);
            if (requestBody.containsKey("layerOutputs")) {
              final var registry = SourceRegistry.get(map);
              for (var id : requestBody.getJsonObject("layerOutputs").fieldNames()) {
                final var layer = registry.require(id);
                final var renderer = parsed.customLayerOutput(id);
                if (renderer != null) validatePipelineResources(renderer, map);
              }
              config = parsed;
            } else {
              config = parsed.keepLayerOutputs(previous);
            }
          } catch (ClassCastException invalid) {
            throw new IllegalArgumentException("Invalid rendering pipeline options");
          }
          map.put(
            RenderPipelineConfig.LOCAL_MAP_KEY,
            new ShareableWrappers.RenderPipelineConfigWrapper(config)
          );
          final var chunkedFileWrapper = ((ShareableWrappers.ChunkedFileWrapper) (map.get("chunkedFile")));
          final var stats = (TileStatisticHolder) map.get("TileStatisticHolder");
          if (chunkedFileWrapper != null && stats != null) {
            map.put(
              "TileStatisticHolder",
              TileStatisticHolder.resetRangesWithIncrementedVersion(
                stats,
                chunkedFileWrapper.getChunkedFile().getResolutions().length
              )
            );
          }
          invalidatePipelineVisualization(SourceRegistry.get(map), previous, config);
          scheduler.bumpGeneration(RequestTaskScheduler.CancellationDomain.TILE);
          return requestBody.containsKey("layerOutputs") ? describePipeline(config, map) : config.toJson();
        },
        response -> ctx.response()
          .putHeader("content-type", "application/json")
          .setStatusCode(200)
          .end(response.encode())
      );
    });

    router.post("/render_pipeline/reset").handler(ctx -> {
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
          final var previous = currentPipeline(map);
          final var config = RenderPipelineConfig.disabled().keepLayerOutputs(previous);
          map.put(
            RenderPipelineConfig.LOCAL_MAP_KEY,
            new ShareableWrappers.RenderPipelineConfigWrapper(config)
          );
          final var chunkedFileWrapper = ((ShareableWrappers.ChunkedFileWrapper) (map.get("chunkedFile")));
          final var stats = (TileStatisticHolder) map.get("TileStatisticHolder");
          if (chunkedFileWrapper != null && stats != null) {
            map.put(
              "TileStatisticHolder",
              TileStatisticHolder.resetRangesWithIncrementedVersion(
                stats,
                chunkedFileWrapper.getChunkedFile().getResolutions().length
              )
            );
          }
          invalidatePipelineVisualization(SourceRegistry.get(map), previous, config);
          scheduler.bumpGeneration(RequestTaskScheduler.CancellationDomain.TILE);
          return config.toJson();
        },
        response -> ctx.response()
          .putHeader("content-type", "application/json")
          .setStatusCode(200)
          .end(response.encode())
      );
    });

    router.post("/tiles/reload").handler(ctx -> {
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
          final var chunkedFileWrapper = ((ShareableWrappers.ChunkedFileWrapper) (map.get("chunkedFile")));
          if (chunkedFileWrapper == null) {
            throw new NoOpenFileException("Chunked file is not present in the local map, maybe the file is not yet opened?");
          }
          final var chunkedFile = chunkedFileWrapper.getChunkedFile();
          final var stats = (TileStatisticHolder) map.get("TileStatisticHolder");
          if (stats == null) {
            throw new NoOpenFileException("Tile statistics is not present in the local map, maybe the file is not yet opened?");
          }
          final var newStats = TileStatisticHolder.resetRangesWithIncrementedVersion(stats, chunkedFile.getResolutions().length);
          map.put("TileStatisticHolder", newStats);
          scheduler.bumpGeneration(RequestTaskScheduler.CancellationDomain.TILE);
          scheduler.bumpGeneration(RequestTaskScheduler.CancellationDomain.TRACK);
          final var trackManagerWrapper = (ShareableWrappers.Track1DManagerWrapper) map.get("Track1DManager");
          if (trackManagerWrapper != null) {
            trackManagerWrapper.getTrack1DManager().invalidateInMemoryCache();
          }
          return Map.of("version", newStats.versionCounter().get());
        },
        result -> ctx.response()
          .putHeader("content-type", "application/json")
          .setStatusCode(200)
          .end(Json.encode(result))
      );
    });

    router.get("/get_tile").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      final var format = TileFormat.valueOf(ctx.request().getParam("format", "JSON_PNG_WITH_RANGES"));
      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.TILE,
        RequestTaskScheduler.CancellationDomain.TILE,
        () -> computeTileResponse(ctx),
        response -> {
          if (response == null || !layerTileIsCurrent(response)) {
            respondCancelledTile(ctx, format);
            return;
          }
          ctx.response().putHeader("content-type", response.contentType());
          response.headers().forEach(ctx.response()::putHeader);
          if (response.jsonBody() != null) {
            ctx.response().end(response.jsonBody());
          } else {
            ctx.response().putHeader("Content-Encoding", "identity").end(response.binaryBody());
          }
        },
        () -> respondCancelledTile(ctx, format)
      );
    });

    router.post("/matrix/statistics").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) return;
      final var request = ctx.body().asJsonObject();
      scheduler.submit(ctx, RequestTaskScheduler.RequestPriority.EXPORT,
        RequestTaskScheduler.CancellationDomain.TILE, () -> {
          final var revision = statisticsInstance + ":" + scheduler.currentGeneration(RequestTaskScheduler.CancellationDomain.TILE);
          if (request.containsKey("revision") && !revision.equals(request.getString("revision")))
            throw new java.util.concurrent.CancellationException("Signal statistics are obsolete");
          final LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
          final var wrapper = (ShareableWrappers.ChunkedFileWrapper) map.get("chunkedFile");
          if (wrapper == null) throw new IllegalStateException("Open a contact map first");
          final var file = wrapper.getChunkedFile();
          final var bpResolution = request.getLong("bpResolution");
          if (bpResolution == null || !file.getResolutionToIndex().containsKey(bpResolution))
            throw new IllegalArgumentException("Resolution is not available in the open map");
          if (isSequenceOnly(file)) {
            return new JsonObject().put("revision", revision).put("size", 0).put("count", 0);
          }
          final var size = file.getContigTree().getLengthInUnits(QueryLengthUnit.PIXELS,
            ResolutionDescriptor.fromBpResolution(bpResolution, file));
          final var result = new JsonObject().put("revision", revision).put("size", size);
          final var signalMode = request.getString("signalMode", "PIPELINE_SIGNAL");
          if (!signalMode.equals("PIPELINE_SIGNAL") && !signalMode.equals("TRADITIONAL_NORMALIZED"))
            throw new io.vertx.ext.web.handler.HttpException(400, "Statistics signalMode must be PIPELINE_SIGNAL or TRADITIONAL_NORMALIZED");
          if (signalMode.equals("TRADITIONAL_NORMALIZED") && request.containsKey("expression"))
            throw new io.vertx.ext.web.handler.HttpException(400, "Traditional statistics do not accept a pipeline expression");
          result.put("signalMode", signalMode);
          if (!request.getBoolean("metadataOnly", false)) {
            final long row = request.getLong("startRowPx", 0L);
            final long col = request.getLong("startColPx", 0L);
            if (row < 0 || col < 0 || row >= size || col >= size)
              throw new IllegalArgumentException("Statistics block is outside the map");
            // Fixed blocks bound memory and cancellation latency, including for very fine maps.
            final var query = request.copy().put("unit", "PIXELS").put("source", "PRIMARY")
              .put("signalMode", signalMode).put("endRowPx", Math.min(size, row + 512))
              .put("endColPx", Math.min(size, col + 512));
            final var options = ((ShareableWrappers.SimpleVisualizationOptionsWrapper) map.get("visualizationOptions"))
              .getSimpleVisualizationOptions();
            final var expected = signalMode.equals("TRADITIONAL_NORMALIZED") && options.getSignalDisplayMode() != SignalDisplayMode.OBSERVED
              ? wholeMapStatisticsExpectedProfile(file, options, bpResolution, size, revision, scheduler) : null;
            result.mergeIn(new JsonObject(computeMatrixQueryResponse(query, true, expected).jsonBody()));
            if (expected != null) result.put("expectedProfileScope", "WHOLE_MAP");
          }
          if (!revision.equals(statisticsInstance + ":" + scheduler.currentGeneration(RequestTaskScheduler.CancellationDomain.TILE)))
            throw new java.util.concurrent.CancellationException("Signal statistics are obsolete");
          return result;
        }, result -> ctx.response().putHeader("content-type", "application/json").end(result.encode()),
        () -> ctx.response().setStatusCode(409).putHeader("content-type", "application/json")
          .end(new JsonObject().put("error", "Map or rendering state changed; restart statistics scan").encode()));
    });

    router.post("/matrix/weight-coverage").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) return;
      final var bounds = RequestJson.requireObject(ctx).mapTo(WeightCoverageRequest.class);
      scheduler.submit(ctx, RequestTaskScheduler.RequestPriority.TILE,
        RequestTaskScheduler.CancellationDomain.TILE, () -> weightCoverage(bounds),
        result -> {
          if (result == null) ctx.response().setStatusCode(204).end();
          else ctx.json(result);
        }, () -> ctx.response().setStatusCode(204).end());
    });

    router.post("/matrix/query").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      final var requestJson = ctx.body() != null && ctx.body().asJsonObject() != null
        ? ctx.body().asJsonObject()
        : new JsonObject();
      final var format = MatrixResponseFormat.fromRaw(requestJson.getString("format", MatrixResponseFormat.BINARY_FLOAT32.name()));
      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.TILE,
        RequestTaskScheduler.CancellationDomain.TILE,
        () -> computeMatrixQueryResponse(requestJson),
        response -> {
          final var httpResponse = ctx.response().putHeader("content-type", response.contentType());
          response.headers().forEach(httpResponse::putHeader);
          if (response.jsonBody() != null) {
            httpResponse.end(response.jsonBody());
          } else {
            httpResponse.end(response.binaryBody());
          }
        },
        () -> respondCancelledMatrixQuery(ctx, format)
      );
    });
  }

  private record WeightCoverageRequest(String source, long bpResolution, long rowStartBp, long rowEndBp,
                                       long columnStartBp, long columnEndBp, boolean maskMissing) { }

  private record WeightCoverage(long bins, long maskedBins) { }

  private WeightCoverage weightCoverage(WeightCoverageRequest bounds) {
    final LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
    final var registry = SourceRegistry.get(map);
    try (var lease = registry.acquire(bounds.source())) {
      final var source = lease.source();
      if (source.kind() != SourceRegistry.Kind.HIC) return null;
      final var file = source.file();
      final var resolution = ResolutionDescriptor.fromBpResolution(bounds.bpResolution(), file);
      final var row = axisWeightCoverage(file, resolution, bounds.rowStartBp(), bounds.rowEndBp(), bounds.maskMissing());
      final var column = bounds.columnStartBp() == bounds.rowStartBp() && bounds.columnEndBp() == bounds.rowEndBp()
        ? row : axisWeightCoverage(file, resolution, bounds.columnStartBp(), bounds.columnEndBp(), bounds.maskMissing());
      lease.requireCurrent();
      return new WeightCoverage(row.bins() + column.bins(), row.maskedBins() + column.maskedBins());
    }
  }

  private static WeightCoverage axisWeightCoverage(ChunkedFile file, ResolutionDescriptor resolution,
      long startBp, long endBp, boolean maskMissing) {
    if (startBp < 0 || endBp <= startBp) throw new IllegalArgumentException("Invalid weight coverage bounds");
    final long totalBp = file.getContigTree().getLengthInUnits(QueryLengthUnit.BASE_PAIRS, resolution);
    if (startBp >= totalBp) return new WeightCoverage(0, 0);
    final long start = convertToPixels(file, resolution, QueryLengthUnit.BASE_PAIRS, startBp);
    final long end = file.bpRangeEndToPixels(Math.min(totalBp, endBp), resolution);
    final var atus = file.matrixQueries().getATUsForRange(resolution, start, end, true);
    long bins = 0, masked = 0;
    for (final var atu : atus) {
      if (Thread.currentThread().isInterrupted()) throw new java.util.concurrent.CancellationException();
      final var weights = atu.getStripeDescriptor().bin_weights();
      for (int i = atu.getStartIndexInStripeIncl(); i < atu.getEndIndexInStripeExcl(); i++) {
        final double weight = weights[i];
        if (weight == 0 || (maskMissing && !Double.isFinite(weight))) masked++;
        bins++;
      }
    }
    return new WeightCoverage(bins, masked);
  }

  private record ExpectedFit(DistanceExpectedNormalizer.DiagonalProfile profile, JsonObject metadata) { }

  private ExpectedFit fitExpectedProfile(LocalMap<String, Object> map, ChunkedFile chunkedFile,
    ru.itmo.ctlab.hict.hict_library.visualization.SimpleVisualizationOptions options,
    JsonObject requestJSON, boolean bounded) {
    final var bpResolution = requestJSON.getLong("bpResolution");
    if (bpResolution == null || bpResolution <= 0L) {
      throw new IllegalArgumentException("Field 'bpResolution' must be a positive integer");
    }
    final var startRowPx = requestJSON.getLong("startRowPx");
    final var endRowPx = requestJSON.getLong("endRowPx");
    final var startColPx = requestJSON.getLong("startColPx");
    final var endColPx = requestJSON.getLong("endColPx");
    if (startRowPx == null || endRowPx == null || startColPx == null || endColPx == null) {
      throw new IllegalArgumentException("Viewport expected profile request must include start/end pixel coordinates");
    }
    if (endRowPx <= startRowPx || endColPx <= startColPx) {
      throw new IllegalArgumentException("Viewport expected profile bounds must define a positive area");
    }

    final var unit = requestJSON.getString("unit", "PIXELS");
    if (!unit.equals("PIXELS") && !unit.equals("BINS")) throw new IllegalArgumentException("Expected profile unit must be PIXELS or BINS");
    final boolean visibleOnly = unit.equals("PIXELS");
    final var resolutionOrder = chunkedFile.getResolutionToIndex().get(bpResolution);
    if (resolutionOrder == null) {
      throw new IllegalArgumentException("Requested bpResolution is not present in opened file: " + bpResolution);
    }
    final var resolutionDescriptor = ResolutionDescriptor.fromResolutionOrder(resolutionOrder);
    final var totalAssemblyLength = chunkedFile.getContigTree().getLengthInUnits(
      visibleOnly ? QueryLengthUnit.PIXELS : QueryLengthUnit.BINS,
      resolutionDescriptor
    );
    final long clampedStartRowPx = Math.max(0L, Math.min(startRowPx, totalAssemblyLength));
    final long clampedEndRowPx = Math.max(
      clampedStartRowPx,
      Math.min(endRowPx, totalAssemblyLength)
    );
    final long clampedStartColPx = Math.max(0L, Math.min(startColPx, totalAssemblyLength));
    final long clampedEndColPx = Math.max(
      clampedStartColPx,
      Math.min(endColPx, totalAssemblyLength)
    );
    if (clampedEndRowPx <= clampedStartRowPx || clampedEndColPx <= clampedStartColPx) {
      return new ExpectedFit(null, new JsonObject().put("status", "empty"));
    }

    if (bounded) validateCaptureFitWindow(clampedEndRowPx - clampedStartRowPx, clampedEndColPx - clampedStartColPx);
    final var expectedDomains = buildExpectedDomains(
      chunkedFile,
      resolutionDescriptor,
      clampedStartRowPx,
      clampedEndRowPx,
      clampedStartColPx,
      clampedEndColPx, visibleOnly
    );
    final var chunkSize = Math.max(
      32,
      ((Number) map.getOrDefault("tileSize", 256)).intValue()
    );
    final var accumulator = DistanceExpectedNormalizer.newSegmentedAccumulator(
      resolutionOrder,
      clampedStartRowPx,
      clampedEndRowPx,
      clampedStartColPx,
      clampedEndColPx,
      expectedDomains
    );
    final var sampleWeights = expectedSampleWeights(chunkedFile, resolutionDescriptor,
      clampedStartRowPx, clampedEndRowPx, clampedStartColPx, clampedEndColPx, visibleOnly);
    for (long chunkStartRowPx = clampedStartRowPx; chunkStartRowPx < clampedEndRowPx; chunkStartRowPx += chunkSize) {
      if (Thread.currentThread().isInterrupted()) throw new java.util.concurrent.CancellationException("Figure fitting cancelled");
      final var chunkEndRowPx = Math.min(clampedEndRowPx, chunkStartRowPx + chunkSize);
      for (long chunkStartColPx = clampedStartColPx; chunkStartColPx < clampedEndColPx; chunkStartColPx += chunkSize) {
        final var chunkEndColPx = Math.min(clampedEndColPx, chunkStartColPx + chunkSize);
        final var matrixWithWeights = chunkedFile.matrixQueries().getSubmatrix(
          resolutionDescriptor,
          chunkStartRowPx,
          chunkStartColPx,
          chunkEndRowPx,
          chunkEndColPx,
          visibleOnly
        );
        final var baseSignal = chunkedFile.tileVisualizationProcessor().prepareSignalMatrix(
          matrixWithWeights,
          options
        );
        accumulator.addSignal(
          baseSignal,
          matrixWithWeights.startRowIncl(),
          matrixWithWeights.startColIncl(),
          sampleWeights
        );
      }
    }
    final var profile = accumulator.toProfile();
    return new ExpectedFit(profile, new JsonObject()
      .put("status", "ok")
      .put("resolutionOrder", resolutionOrder)
      .put("startRowPx", clampedStartRowPx)
      .put("endRowPx", clampedEndRowPx)
      .put("startColPx", clampedStartColPx)
      .put("endColPx", clampedEndColPx)
      .put("unit", unit)
      .put("sampleSemantics", "UNIQUE_UNORDERED_SOURCE_PAIR_MASS")
      .put("distanceSemantics", "DISPLAY_BIN_DISTANCE")
      .put("sharedReferenceWeighting", sampleWeights != null)
      .put("domainCount", expectedDomains.length)
      .put("minDiagonal", profile.minDiagonal())
      .put("diagonalCount", profile.means().length));
  }

  private static RenderCaptureRegistry.Stamp captureStamp(LocalMap<String, Object> map, RequestTaskScheduler scheduler) {
    synchronized (map) {
      return new RenderCaptureRegistry.Stamp(map.get("chunkedFile"), map.get("chunkedFileSecondary"),
        map.get("visualizationOptions"), map.get(RenderPipelineConfig.LOCAL_MAP_KEY),
        scheduler.currentGeneration(RequestTaskScheduler.CancellationDomain.TILE),
        scheduler.currentGeneration(RequestTaskScheduler.CancellationDomain.TRACK));
    }
  }

  /** Bound diagonal/provenance arrays as well as cell work, including very thin rectangles. */
  static void validateCaptureFitWindow(long rows, long cols) {
    if (rows < 1 || cols < 1) throw new IllegalArgumentException("A positive fitting window is required");
    if (rows > MAX_CAPTURE_AXIS_BINS || cols > MAX_CAPTURE_AXIS_BINS || rows > MAX_MATRIX_QUERY_ELEMENTS / cols)
      throw new io.vertx.ext.web.handler.HttpException(413,
        "The Expected fitting window is too large for figure capture. Choose a coarser view.");
  }

  private static void requireSameStamp(RenderCaptureRegistry.Stamp before, RenderCaptureRegistry.Stamp after) {
    if (!before.matches(after)) {
      before.logChanges("preparation", after);
      throw new io.vertx.ext.web.handler.HttpException(409,
        "The assembly, normalization, tracks or rendering changed during figure capture. Capture the figure again.");
    }
  }

  private static JsonObject normalizationMetadata(ChunkedFile file, boolean applied) {
    if (file == null) return null;
    var weights = file.getNormalizationWeights().snapshot();
    return new JsonObject().put("applyCoolerWeightsOption", applied).put("mode", weights.mode().name())
      .put("algorithmVersion", weights.usesCoverage() ? weights.prepared().algorithmVersion() : null);
  }

  private static <T> T parseTileNumber(io.vertx.ext.web.RoutingContext ctx, String name, String fallback,
                                       java.util.function.Function<String, T> parser) {
    try {
      return parser.apply(ctx.request().getParam(name, fallback));
    } catch (NumberFormatException invalid) {
      throw new IllegalArgumentException("Invalid number in " + name);
    }
  }

  private TileResponsePayload computeTileResponse(final @NotNull io.vertx.ext.web.RoutingContext ctx) {
    final LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
    final var id = ctx.request().getParam("renderCapture");
    final var capture = id == null ? null : renderCaptures.require(id, captureStamp(map, getScheduler(ctx)));
    final var measurement = new TileMeasurement();
    final long started = System.nanoTime();
    final var response = MatrixQueries.observeReads(measurement::addReadCells,
      () -> computeTileResponse(ctx, capture, measurement));
    if (response == null) return null;
    if (capture != null) renderCaptures.validate(capture, captureStamp(map, getScheduler(ctx)));
    final double elapsedMs = (System.nanoTime() - started) / 1_000_000.0;
    final var headers = new HashMap<>(response.headers());
    headers.put("x-hict-tile-ms", Double.toString(elapsedMs));
    headers.put("x-hict-tile-read-cells", Long.toString(measurement.readCells));
    log.debug("Tile source={} row={} col={} path={} nativeBp={} readCells={} ms={}",
      ctx.request().getParam("source"), ctx.request().getParam("row"), ctx.request().getParam("col"),
      headers.get("x-hict-tile-path"), headers.get("x-hict-tile-native-bp"), measurement.readCells, elapsedMs);
    return new TileResponsePayload(response.contentType(), response.jsonBody(), response.binaryBody(), Map.copyOf(headers));
  }

  private TileResponsePayload computeTileResponse(final @NotNull io.vertx.ext.web.RoutingContext ctx,
    RenderCaptureRegistry.Capture capture, TileMeasurement measurement) {
    final LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
    final var registry = SourceRegistry.get(map);
    final var sourceId = ctx.request().getParam("source");
    final var half = ctx.request().getParam("half");
    if (half != null) Half.parse(half);
    if (sourceId == null || sourceId.isBlank()) {
      final SourceRegistry.Lease primary;
      final SourceRegistry.Lease secondary;
      synchronized (map) {
        primary = registry.assembly() == null ? null : registry.acquire("PRIMARY");
        secondary = registry.secondary() == null ? null : registry.acquire("SECONDARY");
      }
      try (primary; secondary) {
        final var tile = measurement.describe(renderTile(ctx, capture, null,
          half == null ? Half.FULL : Half.parse(half), measurement));
        if (primary != null) primary.requireCurrent();
        if (secondary != null) secondary.requireCurrent();
        return tile;
      }
    }
    if ("SECONDARY".equalsIgnoreCase(sourceId) && registry.assembly() != null && registry.secondary() == null) {
      return null;
    }
    try (var lease = registry.acquire(sourceId)) {
      afterLayerTileAcquired.run();
      var source = lease.source();
      var defaultHalf = half == null ? lease.half() : null;
      var placement = defaultHalf == null ? Half.parse(half) : defaultHalf;
      var format = TileFormat.valueOf(ctx.request().getParam("format", "JSON_PNG_WITH_RANGES"));
      var key = new LayerTileKey(lease.version(),
        getScheduler(ctx).currentGeneration(RequestTaskScheduler.CancellationDomain.TILE), placement, ctx.request().query());
      boolean cacheable = capture == null && format != TileFormat.JSON_PNG_WITH_RANGES;
      var response = cacheable ? readLayerTile(source, key) : null;
      if (response == null) {
        response = measurement.describe(renderTile(ctx, capture, source, placement, measurement));
      }
      lease.requireCurrent(defaultHalf);
      if (response == null) return null;
      if (cacheable && response.binaryBody() != null && response.binaryBody().length() <= LAYER_CACHE_MAX_PNG_BYTES) {
        cacheLayerTile(source, key, response);
      }
      var headers = new HashMap<>(response.headers());
      headers.put("x-hict-source-id", source.id());
      headers.put("x-hict-source-version", Long.toString(lease.version()));
      if (defaultHalf != null) headers.put("x-hict-source-default-half", defaultHalf.name());
      return new TileResponsePayload(response.contentType(), response.jsonBody(), response.binaryBody(), Map.copyOf(headers));
    }
  }

  private TileResponsePayload readLayerTile(SourceHandle source, LayerTileKey key) {
    synchronized (layerTileCache) {
      var tiles = layerTileCache.get(source);
      return tiles == null ? null : tiles.get(key);
    }
  }

  private void cacheLayerTile(SourceHandle source, LayerTileKey key, TileResponsePayload response) {
    synchronized (layerTileCache) {
      var tiles = layerTileCache.computeIfAbsent(source, ignored -> new LinkedHashMap<>(LAYER_CACHE_ENTRIES, 0.75f, true));
      tiles.put(key, response);
      while (tiles.size() > LAYER_CACHE_ENTRIES) tiles.pollFirstEntry();
    }
  }

  private boolean layerTileIsCurrent(TileResponsePayload response) {
    var source = response.headers().get("x-hict-source-id");
    if (source == null) return true;
    var map = vertx.sharedData().<String, Object>getLocalMap("hict_server");
    var defaultHalf = response.headers().get("x-hict-source-default-half");
    return SourceRegistry.get(map).isCurrent(source, Long.parseLong(response.headers().get("x-hict-source-version")),
      defaultHalf == null ? null : Half.parse(defaultHalf));
  }

  private TileResponsePayload renderTile(final @NotNull io.vertx.ext.web.RoutingContext ctx,
    RenderCaptureRegistry.Capture capture, SourceHandle layer, Half half, TileMeasurement measurement) {
    final var row = parseTileNumber(ctx, "row", "0", Long::parseLong);
    final var col = parseTileNumber(ctx, "col", "0", Long::parseLong);
    final var requestedVersion = parseTileNumber(ctx, "version", "0", Long::parseLong);
    final int tileHeight;
    final int tileWidth;
    final var format = TileFormat.valueOf(ctx.request().getParam("format", "JSON_PNG_WITH_RANGES"));
    if (format == TileFormat.PNG_BY_PIXELS) {
      tileHeight = tileEdge(ctx.request().getParam("rows", "0"), "rows");
      tileWidth = tileEdge(ctx.request().getParam("cols", "0"), "cols");
    } else {
      tileHeight = tileEdge(ctx.request().getParam("tile_size", "256"), "tile_size");
      tileWidth = tileHeight;
    }
    final long startRowPx, startColPx, endRowPx, endColPx;
    try {
      startRowPx = format == TileFormat.PNG_BY_PIXELS ? row : Math.multiplyExact(row, tileHeight);
      startColPx = format == TileFormat.PNG_BY_PIXELS ? col : Math.multiplyExact(col, tileWidth);
      endRowPx = Math.addExact(startRowPx, tileHeight);
      endColPx = Math.addExact(startColPx, tileWidth);
    } catch (ArithmeticException overflow) {
      throw new io.vertx.ext.web.handler.HttpException(400, "Tile coordinates are outside the supported range");
    }

    final @NotNull @NonNull LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
    final ChunkedFile chunkedFile;
    final ChunkedFile secondaryChunkedFile;
    final ru.itmo.ctlab.hict.hict_library.visualization.SimpleVisualizationOptions options;
    final RenderPipelineConfig renderPipelineConfig;
    final boolean customLayerOutput;
    final TileStatisticHolder stats;
    final Track1DManager track1DManager;
    synchronized (map) {
      final var primary = (ShareableWrappers.ChunkedFileWrapper) map.get("chunkedFile");
      if (primary == null) {
        throw new io.vertx.ext.web.handler.HttpException(409, "Open a map before requesting tiles");
      }
      chunkedFile = primary.getChunkedFile();
      final var secondary = (ShareableWrappers.ChunkedFileWrapper) map.get("chunkedFileSecondary");
      secondaryChunkedFile = secondary != null ? secondary.getChunkedFile() : null;
      final var visualization = (ShareableWrappers.SimpleVisualizationOptionsWrapper) map.get("visualizationOptions");
      stats = (TileStatisticHolder) map.get("TileStatisticHolder");
      if (visualization == null || stats == null) {
        throw new IllegalStateException("The open map has no visualization state");
      }
      final var sourceParameter = ctx.request().getParam("source");
      final boolean namedLayer = layer != null && sourceParameter != null && !isLegacyAlias(sourceParameter);
      final boolean usesOwnRendering = layer != null && (layer.visualization() != null || namedLayer);
      options = usesOwnRendering ? visualizationForLayer(map, layer) : visualization.getSimpleVisualizationOptions();
      final var pipeline = currentPipeline(map);
      final var ownPipeline = layer == null || isLegacyAlias(ctx.request().getParam("source"))
        ? null : pipeline.customLayerOutput(layer.id());
      customLayerOutput = ownPipeline != null;
      renderPipelineConfig = customLayerOutput ? ownPipeline
        : usesOwnRendering ? RenderPipelineConfig.disabled() : pipeline;
      final var tracks = (ShareableWrappers.Track1DManagerWrapper) map.get("Track1DManager");
      track1DManager = tracks != null ? tracks.getTrack1DManager() : null;
    }
    final var requestedSourceParam = ctx.request().getParam("source");
    final var sourceSpecificRequest = layer != null;
    final var requestedSource = layer != null && layer.file() != chunkedFile ? "SECONDARY" : "PRIMARY";
    final var renderSource = customLayerOutput ? "PRIMARY" : requestedSource;
    final var requestedChunkedFile = layer != null && layer.file() != null ? layer.file() : chunkedFile;
    final var resolutionLookupChunkedFile = requestedChunkedFile;

    final var requestedBpResolutionParam = ctx.request().getParam("bpResolution");
    final int level;
    if (requestedBpResolutionParam != null) {
      final var requestedBpResolution = parseTileNumber(ctx, "bpResolution", "0", Long::parseLong);
      final var resolutionOrder = resolutionLookupChunkedFile.getResolutionToIndex().get(requestedBpResolution);
      if (requestedBpResolution <= 0 || resolutionOrder == null) {
        throw new IllegalArgumentException("Requested bpResolution is not present in opened file: " + requestedBpResolution);
      }
      level = resolutionOrder;
    } else {
      final int legacyLevel = parseTileNumber(ctx, "level", "0", Integer::parseInt);
      final int count = resolutionLookupChunkedFile.getResolutions().length - 1;
      if (legacyLevel < 1 || legacyLevel > count) {
        throw new IllegalArgumentException("Tile level must be between 1 and " + count);
      }
      level = count + 1 - legacyLevel;
    }

    var currentVersion = stats.versionCounter().get();
    long version = layer != null && !isLegacyAlias(requestedSourceParam) ? currentVersion : requestedVersion;
    if (version < currentVersion) {
      version = currentVersion;
    }
    do {
      currentVersion = stats.versionCounter().get();
    } while ((currentVersion < version) && !stats.versionCounter().compareAndSet(currentVersion, version));

    final var resolutionDescriptor = ResolutionDescriptor.fromResolutionOrder(level);
    measurement.nativeBp = resolutionLookupChunkedFile.getResolutions()[level];
    if (layer != null && layer.comparison() != null) {
      measurement.path = "projected";
      return comparisonTile(map, layer, chunkedFile, resolutionDescriptor, visualizationForLayer(map, layer), half, format, stats,
        startRowPx, endRowPx, startColPx, endColPx, tileWidth, tileHeight,
        customLayerOutput ? renderPipelineConfig : null,
        statisticsInstance + ":" + getScheduler(ctx).currentGeneration(RequestTaskScheduler.CancellationDomain.TILE));
    }
    final String sequenceScale = ctx.request().getParam("sequenceScale");
    if (sequenceScale != null && !sequenceScale.equalsIgnoreCase("true") && !sequenceScale.equalsIgnoreCase("false"))
      throw new io.vertx.ext.web.handler.HttpException(400, "sequenceScale must be true or false");
    if ("true".equalsIgnoreCase(sequenceScale)) {
      if (!sourceSpecificRequest || ctx.request().getParam("gridBpResolution") != null
          || ctx.request().getParam("gridSampleFactor") != null)
        throw new io.vertx.ext.web.handler.HttpException(400, "Sequence-scale tiles require an explicit source and cannot use another projection grid");
      measurement.path = "sequence-bp";
      return sequenceScaleTile(map, requestedChunkedFile, renderSource, resolutionDescriptor,
        startRowPx, endRowPx, startColPx, endColPx, options, renderPipelineConfig, track1DManager, format, stats,
        chunkedFile, capture, half, !isLegacyAlias(requestedSourceParam), customLayerOutput,
        requestedChunkedFile != chunkedFile,
        isLegacyAlias(requestedSourceParam) ? null : layer.id(),
        statisticsInstance + ":" + getScheduler(ctx).currentGeneration(RequestTaskScheduler.CancellationDomain.TILE));
    }

    if (isSequenceOnly(requestedChunkedFile)
      && (sourceSpecificRequest || secondaryChunkedFile == null || isSequenceOnly(secondaryChunkedFile))) {
      return encodeTileImage(new BufferedImage(tileWidth, tileHeight, BufferedImage.TYPE_INT_ARGB),
        format, stats, chunkedFile);
    }

    if (sourceSpecificRequest) {
      final var tileSignals = new TileSignalStatistics();
      final var tileRevision = statisticsInstance + ":" + getScheduler(ctx).currentGeneration(RequestTaskScheduler.CancellationDomain.TILE);
      final var selectedBpResolution = requestedChunkedFile.getResolutions()[level];
      final var gridParam = ctx.request().getParam("gridBpResolution");
      if (gridParam != null && (!"SECONDARY".equals(requestedSource)
        || (!layer.sharesReference() && !(layer.file() == secondaryChunkedFile
          && map.get("secondarySourceCompatibility") instanceof JsonObject compatibility
          && compatibility.getBoolean("sharedReference", false))))) {
        throw new IllegalArgumentException("Primary-grid projection requires matching reference intervals");
      }
      if (gridParam != null) measurement.path = "projected";
      final var gridFile = gridParam != null ? chunkedFile : requestedChunkedFile;
      final Integer gridOrder = gridParam != null
        ? gridFile.getResolutionToIndex().get(Long.parseLong(gridParam)) : Integer.valueOf(level);
      if (gridOrder == null || gridOrder <= 0) {
        throw new io.vertx.ext.web.handler.HttpException(400, "gridBpResolution must be a stored primary matrix resolution");
      }
      final var gridDescriptor = ResolutionDescriptor.fromResolutionOrder(gridOrder);
      final int sampleFactor = gridParam != null
        ? Integer.parseInt(ctx.request().getParam("gridSampleFactor", "1")) : 1;
      if (sampleFactor < 1 || sampleFactor > 65_536 || sampleFactor > gridFile.getResolutions()[gridOrder]) {
        throw new io.vertx.ext.web.handler.HttpException(400, "gridSampleFactor is outside the supported range");
      }
      final var selectedRawMatrix = gridParam != null
        ? queryProjectedSubmatrix(gridFile, gridDescriptor, requestedChunkedFile, resolutionDescriptor,
          startRowPx, startColPx, endRowPx, endColPx, sampleFactor)
        : querySourceSubmatrix(requestedChunkedFile, resolutionDescriptor, startRowPx, startColPx, endRowPx, endColPx);
      if (selectedRawMatrix == null) {
        return encodeTileImage(
          new BufferedImage(Math.max(1, tileWidth), Math.max(1, tileHeight), BufferedImage.TYPE_INT_ARGB),
          format,
          stats,
          chunkedFile,
          tileSignals.snapshot(isLegacyAlias(requestedSourceParam) ? requestedSource : layer.id(), selectedBpResolution, tileRevision)
        );
      }
      final var selectedMatrixWithWeights = isLegacyAlias(requestedSourceParam) ? selectedRawMatrix
        : layerSignalInDeclaredUnits(requestedChunkedFile, selectedRawMatrix);
      final var raw = selectedMatrixWithWeights.matrix();
      final var mask = diagonalGrid(options.getDiagonalMask(), gridFile, selectedMatrixWithWeights,
        QueryLengthUnit.PIXELS, sampleFactor);
      for (int r = 0; r < raw.rows(); r++) for (int c = 0; c < raw.cols(); c++)
        if (selectedMatrixWithWeights.isComputed(r, c) && (mask == null || !mask.contains(r, c)))
          tileSignals.raw.accept(raw.getAsDouble(r, c));
      final BufferedImage sourceImage;
      // Expected views bypass only the PRIMARY graph. Identity percentages and
      // custom secondary processing remain unchanged, and OBSERVED reuses the graph.
      if (renderPipelineConfig.enabled()
          && (customLayerOutput || !"PRIMARY".equals(requestedSource) || options.getSignalDisplayMode() == SignalDisplayMode.OBSERVED)) {
        sourceImage = renderPipelineSingleSourceTile(
          gridFile,
          selectedMatrixWithWeights,
          options,
          renderPipelineConfig,
          renderSource,
          customLayerOutput,
          track1DManager,
          tileSignals,
          sampleFactor,
          QueryLengthUnit.PIXELS,
          null,
          mask
        );
      } else {
        final var selectedExpectedProfile = "PRIMARY".equals(requestedSource)
          || options.getSignalDisplayMode() != SignalDisplayMode.OBSERVED && !isLegacyAlias(requestedSourceParam)
          ? capturedExpectedProfile(capture, map, gridFile, selectedMatrixWithWeights, options, true)
          : null;
        sourceImage = gridFile.tileVisualizationProcessor().visualizeTile(
          selectedMatrixWithWeights,
          options,
          selectedExpectedProfile,
          values -> tileSignals.traditional(values,
            (rowIndex, columnIndex) -> !selectedMatrixWithWeights.isComputed(rowIndex, columnIndex) ||
              (mask != null && mask.contains(rowIndex, columnIndex)))
        );
        if (mask != null) mask.clear(sourceImage);
      }
      final var padded = padTileImage(sourceImage, selectedMatrixWithWeights, startRowPx, startColPx, tileHeight, tileWidth);
      clearOutsideHalf(padded, half, startRowPx, startColPx);
      return encodeTileImage(
        padded,
        format,
        stats,
        chunkedFile,
        tileSignals.snapshot(isLegacyAlias(requestedSourceParam) ? requestedSource : layer.id(), selectedBpResolution, tileRevision)
      );
    }

    final var matrixWithWeights = chunkedFile.matrixQueries().getSubmatrix(
      resolutionDescriptor,
      startRowPx,
      startColPx,
      endRowPx,
      endColPx,
      true
    );
    final var secondaryMatrixWithWeights = querySecondarySubmatrix(
      chunkedFile,
      secondaryChunkedFile,
      chunkedFile.getResolutions()[resolutionDescriptor.getResolutionOrderInArray()],
      startRowPx,
      startColPx,
      endRowPx,
      endColPx
    );
    final var expectedProfile = capturedExpectedProfile(capture, map, chunkedFile, matrixWithWeights, options, true);

    final BufferedImage image;
    if (renderPipelineConfig.enabled() && options.getSignalDisplayMode() == SignalDisplayMode.OBSERVED) {
      image = renderPipelineTile(
        chunkedFile,
        secondaryChunkedFile,
        matrixWithWeights,
        secondaryMatrixWithWeights,
        options,
        renderPipelineConfig,
        track1DManager
      );
    } else if (secondaryChunkedFile != null && secondaryMatrixWithWeights != null) {
      final long primaryBp = chunkedFile.getResolutions()[level];
      final var secondaryGridFile = secondaryChunkedFile.getResolutionToIndex().containsKey(primaryBp)
        ? secondaryChunkedFile : chunkedFile;
      image = renderTraditionalDualSourceTile(
        chunkedFile,
        secondaryGridFile,
        matrixWithWeights,
        secondaryMatrixWithWeights,
        options,
        renderPipelineConfig.swapUpperLower(),
        expectedProfile
      );
    } else {
      image = chunkedFile.tileVisualizationProcessor().visualizeTile(matrixWithWeights, options, expectedProfile);
    }
    final var mask = diagonalGrid(options.getDiagonalMask(), chunkedFile, matrixWithWeights, QueryLengthUnit.PIXELS, 1);
    if (mask != null) mask.clear(image);
    final var padded = padTileImage(image, matrixWithWeights, startRowPx, startColPx, tileHeight, tileWidth);
    clearOutsideHalf(padded, half, startRowPx, startColPx);
    return encodeTileImage(
      padded,
      format,
      stats,
      chunkedFile
    );
  }

  private static boolean isLegacyAlias(String id) {
    return "PRIMARY".equalsIgnoreCase(id) || "SECONDARY".equalsIgnoreCase(id);
  }

  private static SimpleVisualizationOptions visualizationForLayer(LocalMap<String, Object> map, SourceHandle layer) {
    var configured = layer.visualization();
    if (configured != null) return configured;
    var global = ((ShareableWrappers.SimpleVisualizationOptionsWrapper) map.get("visualizationOptions"))
      .getSimpleVisualizationOptions();
    return switch (layer.kind()) {
      case HIC -> global;
      case COMPARISON -> new SimpleVisualizationOptions(0, 0, false, false, false,
        new SimpleLinearGradient(8, Color.WHITE, new Color(168, 18, 39), 0, 2));
      case DOTPLOT -> new SimpleVisualizationOptions(0, 0, false, false, false,
        MultiStopGradient.black());
      case MODDOTPLOT -> new SimpleVisualizationOptions(0, 0, false, false, false,
        MultiStopGradient.blueYellowRed(80));
    };
  }

  static void clearOutsideHalf(BufferedImage image, Half half, long rowStart, long colStart) {
    if (half == Half.FULL) return;
    int[] transparent = new int[image.getWidth()];
    for (int row = 0; row < image.getHeight(); row++) {
      long position = rowStart + row;
      int boundary;
      if (position < colStart) boundary = 0;
      else if (position >= colStart + image.getWidth()) boundary = image.getWidth();
      else boundary = (int)(position - colStart);
      int start = half == Half.UPPER ? 0 : boundary;
      int width = half == Half.UPPER ? boundary : image.getWidth() - boundary;
      if (width > 0) image.setRGB(start, row, width, 1, transparent, 0, width);
    }
  }

  private static MatrixWithWeights layerSignalInDeclaredUnits(ChunkedFile file, MatrixWithWeights raw) {
    final var metadata = file.getSourceMetadata();
    if (metadata.units() != SourceMetadata.Units.IDENTITY_PERCENT || metadata.scoreScale() == 1) return raw;
    var values = new double[raw.matrix().rows()][raw.matrix().cols()];
    for (int row = 0; row < values.length; row++) {
      for (int col = 0; col < values[row].length; col++) {
        values[row][col] = raw.matrix().getAsDouble(row, col) / metadata.scoreScale();
      }
    }
    return new MatrixWithWeights(new DoubleMatrix(values), raw.rowWeights(), raw.colWeights(),
      raw.startRowIncl(), raw.startColIncl(), raw.endRowExcl(), raw.endColExcl(), raw.units(),
      raw.resolutionDescriptor(), raw.computedCells());
  }

  private static final double COMPARISON_EPSILON = 1.0e-9;
  private static final RenderPipelineConfig COMPARISON_DIFFERENCE = comparisonPipeline(ComparisonMode.DIFFERENCE);
  private static final RenderPipelineConfig COMPARISON_LOG_RATIO = comparisonPipeline(ComparisonMode.LOG_RATIO);

  private static RenderPipelineConfig comparisonPipeline(ComparisonMode mode) {
    var a = new JsonObject().put("type", "SOURCE").put("source", "PRIMARY");
    var b = new JsonObject().put("type", "SOURCE").put("source", "SECONDARY");
    JsonObject formula;
    if (mode == ComparisonMode.DIFFERENCE) {
      formula = comparisonBinary("SUB", a, b);
    } else {
      var epsilon = new JsonObject().put("type", "CONSTANT").put("value", COMPARISON_EPSILON);
      var ratio = comparisonBinary("DIV", comparisonBinary("ADD", a, epsilon), comparisonBinary("ADD", b, epsilon));
      formula = new JsonObject().put("type", "UNARY").put("op", "LOG2").put("input", ratio);
    }
    return RenderPipelineConfig.fromJson(new JsonObject().put("enabled", true).put("upper", formula).put("lower", formula));
  }

  private static JsonObject comparisonBinary(String operation, JsonObject left, JsonObject right) {
    return new JsonObject().put("type", "BINARY").put("op", operation).put("left", left).put("right", right);
  }

  private TileResponsePayload comparisonTile(LocalMap<String, Object> map, SourceHandle layer, ChunkedFile grid,
                                               ResolutionDescriptor resolution, SimpleVisualizationOptions options, Half half,
                                               TileFormat format, TileStatisticHolder stats, long rowStart, long rowEnd,
                                               long colStart, long colEnd, int width, int height,
                                               @Nullable RenderPipelineConfig ownPipeline, String revision) {
    var image = new BufferedImage(width, height, BufferedImage.TYPE_INT_ARGB);
    var registry = SourceRegistry.get(map);
    final var signals = new TileSignalStatistics();
    final var displayValues = signals.signal("");
    var comparison = layer.comparison();
    if (registry.describe(layer).containsKey("error")) return encodeTileImage(image, format, stats, grid);
    var pipeline = comparison.mode() == ComparisonMode.DIFFERENCE ? COMPARISON_DIFFERENCE : COMPARISON_LOG_RATIO;
    try (var a = registry.acquire(comparison.a()); var b = registry.acquire(comparison.b())) {
      var left = readComparisonInput(map, a.source(), grid, resolution, rowStart, colStart, rowEnd, colEnd);
      var right = a.source() == b.source() ? left
        : readComparisonInput(map, b.source(), grid, resolution, rowStart, colStart, rowEnd, colEnd);
      if (left != null && right != null) {
        var pixel = new RenderPipelineConfig.MutablePixelContext();
        pixel.signalStatistics = ownPipeline == null ? null : signals;
        for (int row = 0; row < height; row++) {
          for (int col = 0; col < width; col++) {
            pixel.primaryValue = left.valueAt(rowStart + row, colStart + col);
            pixel.secondaryValue = right.valueAt(rowStart + row, colStart + col);
            if (!Double.isFinite(pixel.primaryValue) || !Double.isFinite(pixel.secondaryValue)) continue;
            var value = pipeline.evaluate(true, pixel);
            signals.raw.accept(value);
            if (ownPipeline == null) {
              displayValues.accept(Math.abs(value));
              image.setRGB(col, row, comparisonColor(value, options));
            } else {
              pixel.primaryValue = value;
              pixel.secondaryValue = 0;
              pixel.bpResolution = grid.getResolutions()[resolution.getResolutionOrderInArray()];
              pixel.rowPx = rowStart + row;
              pixel.colPx = colStart + col;
              image.setRGB(col, row, ownPipeline.evaluateArgb(true, pixel, options));
            }
          }
        }
        clearOutsideHalf(image, half, rowStart, colStart);
      }
      a.requireCurrent();
      b.requireCurrent();
    } catch (io.vertx.ext.web.handler.HttpException missing) {
      if (missing.getStatusCode() != 404) throw missing;
      throw new java.util.concurrent.CancellationException("A map used in this comparison was detached");
    }
    return encodeTileImage(image, format, stats, grid,
      signals.snapshot(layer.id(), grid.getResolutions()[resolution.getResolutionOrderInArray()], revision));
  }

  private static boolean comparisonInputChanged(SimpleVisualizationOptions oldOptions, SimpleVisualizationOptions next) {
    return Double.compare(oldOptions.getPreLogBase(), next.getPreLogBase()) != 0
      || Double.compare(oldOptions.getPostLogBase(), next.getPostLogBase()) != 0
      || oldOptions.isApplyCoolerWeights() != next.isApplyCoolerWeights()
      || oldOptions.isResolutionScaling() != next.isResolutionScaling()
      || oldOptions.isResolutionLinearScaling() != next.isResolutionLinearScaling()
      || oldOptions.getSignalDisplayMode() != next.getSignalDisplayMode()
      || oldOptions.getCoolerWeightsNaNPolicy() != next.getCoolerWeightsNaNPolicy();
  }

  private static int comparisonColor(double value, SimpleVisualizationOptions options) {
    if (value == 0) return Color.WHITE.getRGB();
    var color = options.getColormap().mapSignal(Math.abs(value));
    if (value >= 0) return color.getRGB();
    return new Color(color.getBlue(), color.getGreen(), color.getRed(), color.getAlpha()).getRGB();
  }

  private ComparisonInput readComparisonInput(LocalMap<String, Object> map, SourceHandle layer, ChunkedFile grid,
                                              ResolutionDescriptor resolution, long rowStart, long colStart,
                                              long rowEnd, long colEnd) {
    var file = layer.file();
    long bpResolution = grid.getResolutions()[resolution.getResolutionOrderInArray()];
    int order = ResolutionSelection.nearestOrder(file.getResolutions(), bpResolution);
    if (order < 1) return null;
    var nativeLevel = ResolutionDescriptor.fromResolutionOrder(order);
    var raw = file == grid ? querySourceSubmatrix(file, resolution, rowStart, colStart, rowEnd, colEnd)
      : queryProjectedSubmatrix(grid, resolution, file, nativeLevel, rowStart, colStart, rowEnd, colEnd, 1);
    if (raw == null) return null;
    var input = new MatrixWithWeights(raw.matrix(), raw.rowWeights(), raw.colWeights(),
      raw.startRowIncl(), raw.startColIncl(), raw.endRowExcl(), raw.endColExcl(), raw.units(), nativeLevel);
    var options = visualizationForLayer(map, layer);
    var expected = options.getSignalDisplayMode() == SignalDisplayMode.OBSERVED ? null
      : capturedExpectedProfile(null, map, grid, raw, options, true);
    return new ComparisonInput(raw, file.tileVisualizationProcessor().processDisplaySignal(input, options, expected).values());
  }

  private record ComparisonInput(MatrixWithWeights matrix, double[][] values) {
    double valueAt(long row, long col) {
      if (row < matrix.startRowIncl() || row >= matrix.endRowExcl()
          || col < matrix.startColIncl() || col >= matrix.endColExcl()) return Double.NaN;
      int r = Math.toIntExact(row - matrix.startRowIncl());
      int c = Math.toIntExact(col - matrix.startColIncl());
      return matrix.isComputed(r, c) ? values[r][c] : Double.NaN;
    }
  }

  /** Render native-bin colors first, then clip/replicate them over uniform one-base intervals. */
  private TileResponsePayload sequenceScaleTile(
    LocalMap<String, Object> map, ChunkedFile file, String source, ResolutionDescriptor resolution,
    long rowStartBp, long rowEndBp, long colStartBp, long colEndBp,
    ru.itmo.ctlab.hict.hict_library.visualization.SimpleVisualizationOptions options,
    RenderPipelineConfig pipeline, Track1DManager tracks, TileFormat format,
    TileStatisticHolder statistics, ChunkedFile primary, RenderCaptureRegistry.Capture capture, Half half,
    boolean declaredUnits, boolean customLayerOutput, boolean projectInPrimaryBases,
    @Nullable String layerId, String tileRevision
  ) {
    final var nativeSignals = layerId != null && format == TileFormat.JSON_PNG_WITH_RANGES
      ? new TileSignalStatistics() : null;
    final BufferedImage image;
    if (isSequenceOnly(file)) {
      image = new BufferedImage(Math.toIntExact(colEndBp-colStartBp), Math.toIntExact(rowEndBp-rowStartBp), BufferedImage.TYPE_INT_ARGB);
    } else {
      final java.util.function.Function<SequenceGridProjector.Projection, BufferedImage> painter = projection -> {
        if (customLayerOutput) {
          // Both triangles use the same layer expression. Count each native cell once.
          return projection.render(matrix -> renderPipelineSingleSourceTile(
            file, declaredUnits ? layerSignalInDeclaredUnits(file, matrix) : matrix, options, pipeline,
            source, true, tracks, nativeSignals, 1, QueryLengthUnit.BINS, null, null));
        }
        if (pipeline.enabled() && (!"PRIMARY".equals(source) || options.getSignalDisplayMode() == SignalDisplayMode.OBSERVED)) {
          return projection.renderTriangles((matrix, upper) -> renderPipelineSingleSourceTile(
            file, declaredUnits ? layerSignalInDeclaredUnits(file, matrix) : matrix, options, pipeline,
            source, customLayerOutput, tracks, null, 1, QueryLengthUnit.BINS, upper, null));
        }
        return projection.render(matrix -> {
          final var expected = "PRIMARY".equals(source) ? capturedExpectedProfile(capture, map, file, matrix, options, false) : null;
          var signal = declaredUnits ? layerSignalInDeclaredUnits(file, matrix) : matrix;
          return file.tileVisualizationProcessor().visualizeTile(signal, options, expected, nativeSignals == null
            ? null : values -> nativeSignals.traditional(values, (row, col) -> !signal.isComputed(row, col)));
        });
      };
      final java.util.function.BooleanSupplier cancelled = () -> Thread.currentThread().isInterrupted();
      image = projectInPrimaryBases
        ? SequenceGridProjector.renderProjected(primary, file, projectionGrid(file, resolution, false),
          resolution, rowStartBp, rowEndBp, colStartBp, colEndBp, cancelled, painter)
        : painter.apply(SequenceGridProjector.prepare(file, resolution,
          rowStartBp, rowEndBp, colStartBp, colEndBp, cancelled));
    }
    if (options.getDiagonalMask().enabled()) {
      final var rowBp = contiguousAxis(rowStartBp, image.getHeight());
      final var colBp = contiguousAxis(colStartBp, image.getWidth());
      new DiagonalGrid(rowBp, colBp, options.getDiagonalMask().maskedOffsetBins(1)).clear(image);
    }
    // Native-cell histogram counts would misdescribe the expanded display. Keep
    // source contrast limits, but do not publish native sample counts as base samples.
    clearOutsideHalf(image, half, rowStartBp, colStartBp);
    final var encoded = encodeTileImage(image, format, statistics, primary);
    final long nativeBp = file.getResolutions()[resolution.getResolutionOrderInArray()];
    final var grid = new JsonObject().put("unit", "BASE_PAIRS").put("bpPerPixel", 1)
      .put("sourceBpResolution", nativeBp).put("cellSemantics", "SOURCE_BIN_REFERENCE_COLORS")
      .put("contactValuesInterpolated", false).put("startRowBp", rowStartBp).put("endRowBp", rowEndBp)
      .put("startColBp", colStartBp).put("endColBp", colEndBp);
    final var json = encoded.jsonBody() == null ? null : new JsonObject(encoded.jsonBody()).put("displayGrid", grid);
    if (json != null && nativeSignals != null) {
      json.put("nativeSignals", JsonObject.mapFrom(nativeSignals.snapshot(layerId, nativeBp, tileRevision))
        .put("countSemantics", "NATIVE_SOURCE_CELLS"));
    }
    return new TileResponsePayload(encoded.contentType(), json == null ? null : json.encode(), encoded.binaryBody(),
      Map.of("x-hict-display-grid", "SEQUENCE_BP", "x-hict-source-bp-resolution", Long.toString(nativeBp)));
  }

  record DiagonalGrid(long[] rows, long[] columns, long maxOffset) {
    boolean contains(int row, int column) {
      return Math.abs(rows[row] - columns[column]) <= maxOffset;
    }

    void clear(BufferedImage image) {
      final int width = Math.min(columns.length, image.getWidth());
      final int height = Math.min(rows.length, image.getHeight());
      for (int row = 0; row < height; row++) {
        for (int col = 0; col < width; col++) {
          if (contains(row, col)) image.setRGB(col, row, 0);
        }
      }
    }
  }

  private static long[] contiguousAxis(long start, int length) {
    final var axis = new long[length];
    for (int i = 0; i < length; i++) axis[i] = start + i;
    return axis;
  }

  private static @Nullable DiagonalGrid diagonalGrid(
    ru.itmo.ctlab.hict.hict_library.visualization.DiagonalMask mask,
    ChunkedFile file,
    ru.itmo.ctlab.hict.hict_library.chunkedfile.MatrixQueries.MatrixWithWeights window,
    QueryLengthUnit unit,
    int sampleFactor
  ) {
    if (!mask.enabled()) return null;
    final var resolution = window.resolutionDescriptor();
    final long bp = file.getResolutions()[resolution.getResolutionOrderInArray()];
    final long maxOffset = (mask.distanceBp() * sampleFactor - 1) / bp;
    final long axisLength = file.getContigTree().getLengthInUnits(unit, resolution);
    return new DiagonalGrid(
      diagonalAxis(file, resolution, unit, window.startRowIncl(), window.matrix().rows(), sampleFactor, axisLength),
      diagonalAxis(file, resolution, unit, window.startColIncl(), window.matrix().cols(), sampleFactor, axisLength),
      maxOffset
    );
  }

  private static long[] diagonalAxis(ChunkedFile file, ResolutionDescriptor resolution, QueryLengthUnit unit,
    long start, int size, int factor, long axisLength) {
    if (unit == QueryLengthUnit.BINS) return contiguousAxis(start, size);
    final var axis = new long[size];
    long lastPixel = -1L;
    long bin = 0;
    for (int i = 0; i < size; i++) {
      final long pixel = Math.floorDiv(start + i, factor);
      if (pixel != lastPixel || i == 0) {
        bin = file.convertUnits(Math.max(0, Math.min(pixel, axisLength)), resolution,
          QueryLengthUnit.PIXELS, resolution, QueryLengthUnit.BINS);
        lastPixel = pixel;
      }
      axis[i] = bin * factor + Math.floorMod(start + i, factor);
    }
    return axis;
  }

  private static int tileEdge(String raw, String name) {
    final long edge = Long.parseLong(raw);
    if (edge < 1 || edge > MAX_TILE_EDGE) {
      throw new io.vertx.ext.web.handler.HttpException(400, name + " must be between 1 and " + MAX_TILE_EDGE + " pixels");
    }
    return (int) edge;
  }

  private static boolean isSequenceOnly(ChunkedFile file) {
    final var metadata = file.getSourceMetadata();
    return metadata.units() == ru.itmo.ctlab.hict.hict_library.chunkedfile.SourceMetadata.Units.SEQUENCE_ONLY
      && metadata.contactDataState() == ru.itmo.ctlab.hict.hict_library.chunkedfile.SourceMetadata.ContactDataState.ABSENT;
  }

  private @NotNull BufferedImage padTileImage(
    final @NotNull BufferedImage image,
    final @NotNull ru.itmo.ctlab.hict.hict_library.chunkedfile.MatrixQueries.MatrixWithWeights matrixWithWeights,
    final long requestedStartRowPx,
    final long requestedStartColPx,
    final int tileHeight,
    final int tileWidth
  ) {
    final var offsetX = (int) Math.max(
      Integer.MIN_VALUE,
      Math.min(Integer.MAX_VALUE, matrixWithWeights.startColIncl() - requestedStartColPx)
    );
    final var offsetY = (int) Math.max(
      Integer.MIN_VALUE,
      Math.min(Integer.MAX_VALUE, matrixWithWeights.startRowIncl() - requestedStartRowPx)
    );
    return padTileImageAtOffset(image, offsetX, offsetY, tileHeight, tileWidth);
  }

  static @NotNull BufferedImage padTileImageAtOffset(
    final @NotNull BufferedImage image,
    final int offsetX,
    final int offsetY,
    final int tileHeight,
    final int tileWidth
  ) {
    final var safeTileHeight = Math.max(1, tileHeight);
    final var safeTileWidth = Math.max(1, tileWidth);
    if (
      offsetX == 0 &&
      offsetY == 0 &&
      image.getWidth() == safeTileWidth &&
      image.getHeight() == safeTileHeight
    ) {
      return image;
    }
    final var padded = new BufferedImage(safeTileWidth, safeTileHeight, BufferedImage.TYPE_INT_ARGB);
    final var graphics = padded.createGraphics();
    try {
      graphics.setComposite(AlphaComposite.Src);
      graphics.drawImage(image, offsetX, offsetY, null);
    } finally {
      graphics.dispose();
    }
    return padded;
  }

  private @NotNull TileResponsePayload encodeTileImage(final @NotNull BufferedImage image,
                                                       final @NotNull TileFormat format,
                                                       final @NotNull TileStatisticHolder stats,
                                                       final @NotNull ChunkedFile chunkedFile) {
    return encodeTileImage(image, format, stats, chunkedFile, null);
  }

  private @NotNull TileResponsePayload encodeTileImage(final @NotNull BufferedImage image,
                                                       final @NotNull TileFormat format,
                                                       final @NotNull TileStatisticHolder stats,
                                                       final @NotNull ChunkedFile chunkedFile,
                                                       final @Nullable TileSignalStatistics.Snapshot tileSignals) {
    final ByteArrayOutputStream baos = new ByteArrayOutputStream();

    try {
      if (format == TileFormat.JSON_PNG_WITH_RANGES) {
        ImageIO.write(image, "png", baos);
        final byte[] base64 = Base64.getEncoder().encode(baos.toByteArray());
        final String base64image = new String(base64);
        final var result = new TileWithRanges(
          String.format("data:image/png;base64,%s", base64image),
          buildSignalRanges(stats, chunkedFile), tileSignals
        );
        return new TileResponsePayload("application/json", Json.encode(result), null);
      }

      ImageIO.write(image, "png", baos);
      return new TileResponsePayload("image/png", null, Buffer.buffer(baos.toByteArray()));
    } catch (final IOException e) {
      throw new RuntimeException("Cannot write tile image", e);
    }
  }

  private static byte[] createTransparentPng() {
    // Generate once with the normal encoder rather than embedding an unchecked
    // PNG literal. Legacy clients still decode cancellation placeholders.
    final var bytes = new ByteArrayOutputStream();
    try {
      if (!ImageIO.write(new BufferedImage(1, 1, BufferedImage.TYPE_INT_ARGB), "png", bytes)) {
        throw new IllegalStateException("PNG image writer is unavailable");
      }
      return bytes.toByteArray();
    } catch (IOException error) {
      throw new java.io.UncheckedIOException("Cannot encode transparent tile", error);
    }
  }

  private void respondCancelledTile(final @NotNull io.vertx.ext.web.RoutingContext ctx,
                                    final @NotNull TileFormat format) {
    ctx.response().putHeader("x-hict-cancelled", "true").putHeader("cache-control", "no-store");
    if (format == TileFormat.JSON_PNG_WITH_RANGES) {
      final var map = vertx.sharedData().getLocalMap("hict_server");
      final var chunkedFileWrapper = ((ShareableWrappers.ChunkedFileWrapper) map.get("chunkedFile"));
      final var stats = (TileStatisticHolder) map.get("TileStatisticHolder");
      final var ranges = (chunkedFileWrapper != null && stats != null)
        ? buildSignalRanges(stats, chunkedFileWrapper.getChunkedFile())
        : new TileSignalRanges(Collections.emptyMap(), Collections.emptyMap());
      final var result = new TileWithRanges("data:image/png;base64," + TRANSPARENT_PNG_BASE64, ranges);
      ctx.response()
        .putHeader("content-type", "application/json")
        .end(JsonObject.mapFrom(result).put("cancelled", true).encode());
      return;
    }
    ctx.response()
      .putHeader("content-type", "image/png")
      .putHeader("Content-Encoding", "identity")
      .end(Buffer.buffer(TRANSPARENT_PNG_BYTES));
  }

  private void respondCancelledMatrixQuery(final @NotNull io.vertx.ext.web.RoutingContext ctx,
                                           final @NotNull MatrixResponseFormat format) {
    final var headers = Map.of(
      "x-hict-cancelled", "true",
      "cache-control", "no-store",
      "x-hict-rows", "0",
      "x-hict-cols", "0",
      "x-hict-dtype", format.defaultDtype(),
      "x-hict-signal-mode", MatrixSignalMode.TRADITIONAL_NORMALIZED.name()
    );
    if (format == MatrixResponseFormat.JSON) {
      final var payload = new JsonObject()
        .put("cancelled", true)
        .put("rows", 0)
        .put("cols", 0)
        .put("dtype", format.defaultDtype())
        .put("signalMode", MatrixSignalMode.TRADITIONAL_NORMALIZED.name())
        .put("values", new ArrayList<>());
      final var response = ctx.response().putHeader("content-type", "application/json");
      headers.forEach(response::putHeader);
      response.end(payload.encode());
    } else {
      final var response = ctx.response().putHeader("content-type", "application/octet-stream");
      headers.forEach(response::putHeader);
      response.end(Buffer.buffer());
    }
  }

  private MatrixResponsePayload computeMatrixQueryResponse(final @NotNull JsonObject request) {
    return computeMatrixQueryResponse(request, false);
  }

  private MatrixResponsePayload computeMatrixQueryResponse(final @NotNull JsonObject request, boolean statisticsOnly) {
    return computeMatrixQueryResponse(request, statisticsOnly, null);
  }

  private MatrixResponsePayload computeMatrixQueryResponse(final @NotNull JsonObject request, boolean statisticsOnly,
      @Nullable DistanceExpectedNormalizer.DiagonalProfile statisticsExpected) {
    final @NotNull @NonNull LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
    final var primaryChunkedFileWrapper = ((ShareableWrappers.ChunkedFileWrapper) (map.get("chunkedFile")));
    if (primaryChunkedFileWrapper == null) {
      throw new NoOpenFileException("Chunked file is not present in the local map, maybe the file is not yet opened?");
    }
    final var primaryChunkedFile = primaryChunkedFileWrapper.getChunkedFile();
    final var secondaryChunkedFileWrapper = ((ShareableWrappers.ChunkedFileWrapper) (map.get("chunkedFileSecondary")));
    final var secondaryChunkedFile = secondaryChunkedFileWrapper != null ? secondaryChunkedFileWrapper.getChunkedFile() : null;
    final var visualizationOptionsWrapper = ((ShareableWrappers.SimpleVisualizationOptionsWrapper) (map.get("visualizationOptions")));
    if (visualizationOptionsWrapper == null) {
      throw new NoOpenFileException("Visualization options are not present in the local map, maybe the file is not yet opened?");
    }
    final var options = visualizationOptionsWrapper.getSimpleVisualizationOptions();
    final var renderPipelineWrapper = (ShareableWrappers.RenderPipelineConfigWrapper) map.get(RenderPipelineConfig.LOCAL_MAP_KEY);
    final var renderPipelineConfig = renderPipelineWrapper != null
      ? renderPipelineWrapper.getRenderPipelineConfig()
      : RenderPipelineConfig.disabled();
    final var trackManagerWrapper = (ShareableWrappers.Track1DManagerWrapper) map.get("Track1DManager");
    final Track1DManager track1DManager = trackManagerWrapper != null ? trackManagerWrapper.getTrack1DManager() : null;

    final var bpResolution = request.getLong("bpResolution");
    if (bpResolution == null || bpResolution <= 0L) {
      throw new IllegalArgumentException("Field 'bpResolution' must be a positive integer");
    }
    final var requestedSource = "SECONDARY".equalsIgnoreCase(request.getString("source", "PRIMARY"))
      ? "SECONDARY"
      : "PRIMARY";
    final var requestedChunkedFile =
      "SECONDARY".equals(requestedSource) ? secondaryChunkedFile : primaryChunkedFile;
    if (requestedChunkedFile == null) {
      throw new IllegalStateException("Secondary source is not attached");
    }
    final var resolutionOrder = requestedChunkedFile.getResolutionToIndex().get(bpResolution);
    if (resolutionOrder == null) {
      throw new IllegalArgumentException("Requested bpResolution is not present in opened file: " + bpResolution);
    }
    final var resolutionDescriptor = ResolutionDescriptor.fromResolutionOrder(resolutionOrder);

    final var units = parseUnits(request.getString("unit", request.getString("units", "PIXELS")));
    final var startRowInUnits = resolveRangeStart(request, Axis.ROW, units);
    final var startColInUnits = resolveRangeStart(request, Axis.COL, units);
    final var endRowInUnits = resolveRangeEnd(request, Axis.ROW, units, startRowInUnits);
    final var endColInUnits = resolveRangeEnd(request, Axis.COL, units, startColInUnits);
    if (endRowInUnits < startRowInUnits || endColInUnits < startColInUnits) {
      throw new IllegalArgumentException("End coordinates must be greater than or equal to start coordinates");
    }

    // BINS includes hidden contigs. Converting it to PIXELS silently changes the
    // query's shape and drops contact rows at coarse resolutions.
    final boolean visibleOnly = units != QueryLengthUnit.BINS;
    final var startRowPx = visibleOnly ? convertToPixels(requestedChunkedFile, resolutionDescriptor, units, startRowInUnits) : startRowInUnits;
    final var startColPx = visibleOnly ? convertToPixels(requestedChunkedFile, resolutionDescriptor, units, startColInUnits) : startColInUnits;
    // A bp interval includes the bin containing its last base. Mapping the
    // exclusive endpoint as a position drops that bin for non-aligned ends.
    final var endRowPx = units == QueryLengthUnit.BASE_PAIRS && endRowInUnits > startRowInUnits
      ? requestedChunkedFile.bpRangeEndToPixels(endRowInUnits, resolutionDescriptor)
      : visibleOnly ? convertToPixels(requestedChunkedFile, resolutionDescriptor, units, endRowInUnits) : endRowInUnits;
    final var endColPx = units == QueryLengthUnit.BASE_PAIRS && endColInUnits > startColInUnits
      ? requestedChunkedFile.bpRangeEndToPixels(endColInUnits, resolutionDescriptor)
      : visibleOnly ? convertToPixels(requestedChunkedFile, resolutionDescriptor, units, endColInUnits) : endColInUnits;
    final long requestedRows = Math.subtractExact(endRowPx, startRowPx);
    final long requestedCols = Math.subtractExact(endColPx, startColPx);
    if (requestedRows > Integer.MAX_VALUE || requestedCols > Integer.MAX_VALUE
      || (requestedRows > 0 && requestedCols > MAX_MATRIX_QUERY_ELEMENTS / requestedRows))
      throw new IllegalArgumentException("Requested matrix window exceeds " + MAX_MATRIX_QUERY_ELEMENTS + " elements");
    final var matrixWithWeights = requestedChunkedFile.matrixQueries().getSubmatrix(
      resolutionDescriptor, startRowPx, startColPx, endRowPx, endColPx, visibleOnly);
    if (matrixWithWeights == null) {
      throw new IllegalArgumentException("Requested matrix window is outside the available extent for the selected source");
    }
    final var rawMatrix = matrixWithWeights.matrix();
    final var rowCount = rawMatrix.rows();
    final var columnCount = rawMatrix.cols();
    final boolean maskedValues = request.getBoolean("respectDiagonalMask", false);
    final boolean tileStatistics = request.getBoolean("includeTileStatistics", false);
    final var mask = statisticsOnly || tileStatistics || maskedValues
      ? diagonalGrid(options.getDiagonalMask(), requestedChunkedFile, matrixWithWeights,
        visibleOnly ? QueryLengthUnit.PIXELS : QueryLengthUnit.BINS, 1)
      : null;
    final long elementCount = (long) rowCount * (long) columnCount;
    if (elementCount > MAX_MATRIX_QUERY_ELEMENTS) {
      throw new IllegalArgumentException(
        "Requested matrix window is too large (" + elementCount + " elements); limit is " + MAX_MATRIX_QUERY_ELEMENTS
      );
    }

    final var signalMode = MatrixSignalMode.fromRaw(request.getString("signalMode", MatrixSignalMode.TRADITIONAL_NORMALIZED.name()));
    final var format = MatrixResponseFormat.fromRaw(request.getString("format", MatrixResponseFormat.BINARY_FLOAT32.name()));
    final var includeWeights = request.getBoolean("includeWeights", false);
    final var includeBinProvenance = request.getBoolean("includeBinProvenance", false);
    if (includeBinProvenance && format != MatrixResponseFormat.JSON)
      throw new io.vertx.ext.web.handler.HttpException(400, "includeBinProvenance requires format JSON");
    final String cellSemantics = signalMode == MatrixSignalMode.PIPELINE_SIGNAL
      ? "DISPLAY_GRID_SIGNAL" : "SOURCE_BIN_REFERENCES";

    final double[][] signalMatrix;
    switch (signalMode) {
      case RAW_COUNTS -> signalMatrix = null;
      case COOLER_WEIGHTED -> signalMatrix = computeCoolerWeightedSignal(
        rawMatrix,
        matrixWithWeights.rowWeights(),
        matrixWithWeights.colWeights(),
        options.getCoolerWeightsNaNPolicy()
      );
      case TRADITIONAL_NORMALIZED -> {
        final var expectedProfile = statisticsExpected != null ? statisticsExpected : "PRIMARY".equals(requestedSource)
          ? resolveExpectedProfileForTile(map, requestedChunkedFile, matrixWithWeights, options, visibleOnly) : null;
        signalMatrix = requestedChunkedFile.tileVisualizationProcessor().processDisplaySignal(matrixWithWeights, options, expectedProfile).values();
      }
      case PIPELINE_SIGNAL -> {
        if ("SECONDARY".equals(requestedSource)) {
          throw new IllegalArgumentException("PIPELINE_SIGNAL queries are supported only for the primary source");
        }
        // Diagnostics evaluate a supplied numeric branch without changing the
        // active rendering configuration or its tile cache version.
        final var expression = request.getJsonObject("expression");
        final var diagnosticPipeline = expression == null ? renderPipelineConfig
          : RenderPipelineConfig.fromJson(new JsonObject().put("enabled", true)
            .put("upperExpression", expression).put("lowerExpression", expression));
        final var secondaryMatrixWithWeights = diagnosticPipeline.requiresSecondarySource()
          ? querySecondarySubmatrix(primaryChunkedFile, secondaryChunkedFile, bpResolution,
            matrixWithWeights.startRowIncl(), matrixWithWeights.startColIncl(),
            matrixWithWeights.startRowIncl() + rowCount, matrixWithWeights.startColIncl() + columnCount, visibleOnly)
          : null;
        signalMatrix = computePipelineSignalMatrix(
          primaryChunkedFile,
          secondaryChunkedFile,
          matrixWithWeights,
          secondaryMatrixWithWeights,
          options,
          diagnosticPipeline,
          track1DManager
        );
      }
      default -> throw new IllegalStateException("Unsupported matrix signal mode: " + signalMode);
    }

    if (statisticsOnly) {
      double min = Double.POSITIVE_INFINITY, max = Double.NEGATIVE_INFINITY;
      long finite = 0;
      for (int row = 0; row < rowCount; row++) {
        if (Thread.currentThread().isInterrupted()) throw new java.util.concurrent.CancellationException();
        for (int col = 0; col < columnCount; col++) {
          if (mask != null && mask.contains(row, col)) continue;
          final double value = signalMatrix == null ? rawMatrix.getAsDouble(row, col) : signalMatrix[row][col];
          if (Double.isFinite(value)) {
            min = Math.min(min, value);
            max = Math.max(max, value);
            finite++;
          }
        }
      }
      final var payload = new JsonObject().put("rows", rowCount).put("cols", columnCount)
        .put("count", finite).put("min", finite == 0 ? null : min).put("max", finite == 0 ? null : max)
        .put("countSemantics", "DISPLAY_CELLS");
      return new MatrixResponsePayload("application/json", payload.encode(), null, Map.of());
    }

    final String headerCoordinateSuffix = visibleOnly ? "px" : "bin";
    final String jsonCoordinateSuffix = visibleOnly ? "Px" : "Bin";
    final var headers = new HashMap<String, String>();
    if (tileStatistics) {
      final var tileSignals = new TileSignalStatistics();
      final var processed = tileSignals.signal("");
      for (int r = 0; r < rowCount; r++) for (int c = 0; c < columnCount; c++) {
        if (mask != null && mask.contains(r, c)) continue;
        final double raw = rawMatrix.getAsDouble(r, c);
        tileSignals.raw.accept(raw);
        processed.accept(signalMatrix == null ? raw : signalMatrix[r][c]);
      }
      final var scheduler = ((ShareableWrappers.RequestTaskSchedulerWrapper) map.get(RequestTaskScheduler.LOCAL_MAP_KEY))
        .getRequestTaskScheduler();
      headers.put("x-hict-tile-statistics", Json.encode(tileSignals.snapshot(requestedSource, bpResolution,
        statisticsInstance + ":" + scheduler.currentGeneration(RequestTaskScheduler.CancellationDomain.TILE))));
    }
    headers.put("x-hict-rows", Integer.toString(rowCount));
    headers.put("x-hict-cols", Integer.toString(columnCount));
    headers.put("x-hict-signal-mode", signalMode.name());
    headers.put("x-hict-source", requestedSource);
    headers.put("x-hict-cell-semantics", cellSemantics);
    headers.put("x-hict-unit", visibleOnly ? "PIXELS" : "BINS");
    headers.put("x-hict-start-row-" + headerCoordinateSuffix, Long.toString(matrixWithWeights.startRowIncl()));
    headers.put("x-hict-end-row-" + headerCoordinateSuffix, Long.toString(matrixWithWeights.startRowIncl() + rowCount));
    headers.put("x-hict-start-col-" + headerCoordinateSuffix, Long.toString(matrixWithWeights.startColIncl()));
    headers.put("x-hict-end-col-" + headerCoordinateSuffix, Long.toString(matrixWithWeights.startColIncl() + columnCount));
    final var valueMask = maskedValues ? mask : null;

    if (format == MatrixResponseFormat.JSON) {
      final var payload = new JsonObject()
        .put("rows", rowCount)
        .put("cols", columnCount)
        .put("signalMode", signalMode.name())
        .put("cellSemantics", cellSemantics)
        .put("unit", visibleOnly ? "PIXELS" : "BINS")
        .put("startRow" + jsonCoordinateSuffix, matrixWithWeights.startRowIncl())
        .put("endRow" + jsonCoordinateSuffix, matrixWithWeights.startRowIncl() + rowCount)
        .put("startCol" + jsonCoordinateSuffix, matrixWithWeights.startColIncl())
        .put("endCol" + jsonCoordinateSuffix, matrixWithWeights.startColIncl() + columnCount);
      if (signalMode == MatrixSignalMode.RAW_COUNTS) {
        if (rawMatrix instanceof ru.itmo.ctlab.hict.hict_library.chunkedfile.MatrixQueries.DoubleMatrix doubleMatrix) {
          payload.put("dtype", "float64");
          payload.put("values", flattenDoubleMatrix(doubleMatrix.values(), rowCount, columnCount, valueMask));
        } else if (rawMatrix instanceof ru.itmo.ctlab.hict.hict_library.chunkedfile.MatrixQueries.LongMatrix longMatrix) {
          payload.put("dtype", "int64");
          payload.put("values", flattenLongMatrix(longMatrix.values(), rowCount, columnCount, valueMask));
        } else {
          throw new IllegalStateException("Unsupported raw matrix type: " + rawMatrix.getClass().getName());
        }
      } else {
        payload.put("dtype", "float64");
        payload.put("values", flattenDoubleMatrix(signalMatrix, rowCount, columnCount, valueMask));
      }
      if (includeWeights) {
        payload.put("rowWeights", toJsonArray(matrixWithWeights.rowWeights(), rowCount));
        payload.put("colWeights", toJsonArray(matrixWithWeights.colWeights(), columnCount));
      }
      if (includeBinProvenance) {
        final var provenance = new JsonObject().put("identityScope", "SOURCE_AND_RESOLUTION")
          .put("source", requestedSource).put("bpResolution", bpResolution)
          .put("rowAxis", JsonObject.mapFrom(requestedChunkedFile.matrixQueries().sourceBinProvenance(
            resolutionDescriptor, startRowPx, endRowPx, visibleOnly)))
          .put("colAxis", JsonObject.mapFrom(requestedChunkedFile.matrixQueries().sourceBinProvenance(
            resolutionDescriptor, startColPx, endColPx, visibleOnly)));
        payload.put("binProvenance", provenance);
      }
      headers.put("x-hict-dtype", payload.getString("dtype", "float64"));
      return new MatrixResponsePayload("application/json", payload.encode(), null, headers);
    }

    switch (format) {
      case BINARY_INT64 -> {
        if (valueMask != null) throw new IllegalArgumentException("Masked values require JSON or floating-point output");
        final byte[] binary;
        if (signalMode == MatrixSignalMode.RAW_COUNTS) {
          if (rawMatrix instanceof ru.itmo.ctlab.hict.hict_library.chunkedfile.MatrixQueries.LongMatrix longMatrix) {
            headers.put("x-hict-dtype", "int64");
            binary = encodeLongMatrixLittleEndian(longMatrix.values(), rowCount, columnCount);
          } else {
            throw new IllegalArgumentException("BINARY_INT64 is not supported for float-backed RAW_COUNTS matrices");
          }
        } else {
          headers.put("x-hict-dtype", "int64");
          binary = encodeLongMatrixLittleEndian(signalMatrix, rowCount, columnCount);
        }
        return new MatrixResponsePayload("application/octet-stream", null, Buffer.buffer(binary), headers);
      }
      case BINARY_FLOAT64 -> {
        headers.put("x-hict-dtype", "float64");
        final var source = signalMode == MatrixSignalMode.RAW_COUNTS ? toDoubleMatrix(rawMatrix) : signalMatrix;
        final var binary = encodeDoubleMatrixLittleEndian(source, rowCount, columnCount, valueMask);
        return new MatrixResponsePayload("application/octet-stream", null, Buffer.buffer(binary), headers);
      }
      case BINARY_FLOAT32 -> {
        headers.put("x-hict-dtype", "float32");
        final var source = signalMode == MatrixSignalMode.RAW_COUNTS ? toDoubleMatrix(rawMatrix) : signalMatrix;
        final var binary = encodeFloatMatrixLittleEndian(source, rowCount, columnCount, valueMask);
        return new MatrixResponsePayload("application/octet-stream", null, Buffer.buffer(binary), headers);
      }
      default -> throw new IllegalStateException("Unsupported matrix response format: " + format);
    }
  }

  private static double[][] computeCoolerWeightedSignal(final ru.itmo.ctlab.hict.hict_library.chunkedfile.MatrixQueries.RawMatrix rawMatrix,
                                                        final double[] rowWeights,
                                                        final double[] colWeights,
                                                        final @NotNull CoolerWeightsNaNPolicy coolerWeightsNaNPolicy) {
    final var rowCount = rawMatrix.rows();
    final var columnCount = rawMatrix.cols();
    final var result = new double[rowCount][columnCount];
    for (int row = 0; row < rowCount; row++) {
      final var rowWeight = TileVisualizationProcessor.sanitizeCoolerWeight(
        rowWeights != null && row < rowWeights.length ? rowWeights[row] : 1.0d,
        coolerWeightsNaNPolicy
      );
      for (int col = 0; col < columnCount; col++) {
        final var colWeight = TileVisualizationProcessor.sanitizeCoolerWeight(
          colWeights != null && col < colWeights.length ? colWeights[col] : 1.0d,
          coolerWeightsNaNPolicy
        );
        final var signal = rawMatrix.getAsDouble(row, col) * rowWeight * colWeight;
        result[row][col] = Double.isFinite(signal) ? signal : 0.0d;
      }
    }
    return result;
  }

  private @Nullable DistanceExpectedNormalizer.DiagonalProfile resolveExpectedProfile(
    final @NotNull LocalMap<String, Object> map,
    final @NotNull ResolutionDescriptor resolutionDescriptor
  ) {
    return resolveExpectedProfile(map,resolutionDescriptor,true);
  }

  private @Nullable DistanceExpectedNormalizer.DiagonalProfile resolveExpectedProfile(
    LocalMap<String,Object> map, ResolutionDescriptor resolutionDescriptor, boolean visibleOnly
  ) {
    final var wrapper = (ShareableWrappers.DiagonalExpectedProfileWrapper)
      map.get(visibleOnly ? EXPECTED_PROFILE_LOCAL_MAP_KEY : EXPECTED_PROFILE_BINS_KEY);
    if (wrapper == null) {
      return null;
    }
    final var profile = wrapper.getDiagonalProfile();
    return profile.resolutionOrder() == resolutionDescriptor.getResolutionOrderInArray()
      ? profile
      : null;
  }

  /** Fit once across the scan domain, never once per statistics block or into the viewport cache. */
  private DistanceExpectedNormalizer.DiagonalProfile wholeMapStatisticsExpectedProfile(
      ChunkedFile file, ru.itmo.ctlab.hict.hict_library.visualization.SimpleVisualizationOptions options,
      long bpResolution, long size, String revision, RequestTaskScheduler scheduler) {
    final var cached = statisticsExpectedProfile;
    if (cached != null && cached.revision().equals(revision) && cached.bpResolution() == bpResolution)
      return cached.profile();
    final var descriptor = ResolutionDescriptor.fromBpResolution(bpResolution, file);
    final var accumulator = DistanceExpectedNormalizer.newSegmentedAccumulator(
      descriptor.getResolutionOrderInArray(), 0, size, 0, size,
      buildExpectedDomains(file, descriptor, 0, size, 0, size));
    final var weights = expectedSampleWeights(file, descriptor, 0, size, 0, size);
    for (long row = 0; row < size; row += 512) {
      for (long col = 0; col < size; col += 512) {
        if (Thread.currentThread().isInterrupted() ||
            !revision.equals(statisticsInstance + ":" + scheduler.currentGeneration(RequestTaskScheduler.CancellationDomain.TILE)))
          throw new java.util.concurrent.CancellationException("Whole-map expected statistics are obsolete");
        final var matrix = file.matrixQueries().getSubmatrix(descriptor,
          row, col, Math.min(size, row + 512), Math.min(size, col + 512), true);
        accumulator.addSignal(file.tileVisualizationProcessor().prepareSignalMatrix(matrix, options), row, col, weights);
      }
    }
    final var profile = accumulator.toProfile();
    statisticsExpectedProfile = new StatisticsExpectedProfile(revision, bpResolution, profile);
    return profile;
  }

  private DistanceExpectedNormalizer.DiagonalProfile capturedExpectedProfile(
    RenderCaptureRegistry.Capture capture, LocalMap<String, Object> map, ChunkedFile file,
    ru.itmo.ctlab.hict.hict_library.chunkedfile.MatrixQueries.MatrixWithWeights matrix,
    ru.itmo.ctlab.hict.hict_library.visualization.SimpleVisualizationOptions options, boolean visibleOnly) {
    if (capture == null) return resolveExpectedProfileForTile(map, file, matrix, options, visibleOnly);
    if (options.getSignalDisplayMode() == SignalDisplayMode.OBSERVED) return null;
    var profile = capture.profile();
    var metadata = capture.metadata().getJsonObject("expectedProfile");
    if (profile == null || profile.resolutionOrder() != matrix.resolutionDescriptor().getResolutionOrderInArray()
        || !metadata.getString("unit").equals(visibleOnly ? "PIXELS" : "BINS")) {
      renderCaptures.invalidate(capture);
      throw new io.vertx.ext.web.handler.HttpException(409, "Figure tiles do not match the captured fitting grid");
    }
    // Edge tiles extend past the fitted viewport. Their clipped margins are not visible;
    // retaining one profile is essential rather than fitting a second tile-local model.
    return profile;
  }

  /** Never fall back to a cross-scaffold diagonal model while a viewport profile is loading. */
  private @Nullable DistanceExpectedNormalizer.DiagonalProfile resolveExpectedProfileForTile(
    final @NotNull LocalMap<String, Object> map,
    final @NotNull ChunkedFile file,
    final @NotNull ru.itmo.ctlab.hict.hict_library.chunkedfile.MatrixQueries.MatrixWithWeights matrix,
    final @NotNull ru.itmo.ctlab.hict.hict_library.visualization.SimpleVisualizationOptions options
  ) {
    return resolveExpectedProfileForTile(map, file, matrix, options, true);
  }

  private @Nullable DistanceExpectedNormalizer.DiagonalProfile resolveExpectedProfileForTile(
    LocalMap<String, Object> map, ChunkedFile file,
    ru.itmo.ctlab.hict.hict_library.chunkedfile.MatrixQueries.MatrixWithWeights matrix,
    ru.itmo.ctlab.hict.hict_library.visualization.SimpleVisualizationOptions options,
    boolean visibleOnly
  ) {
    if (options.getSignalDisplayMode() == SignalDisplayMode.OBSERVED) return null;
    final var descriptor = matrix.resolutionDescriptor();
    // PIXELS and BINS retain independent fitted axes because BINS includes hidden contigs.
    final var cached = resolveExpectedProfile(map, descriptor, visibleOnly);
    final int rows = (int) Math.max(0L, matrix.endRowExcl() - matrix.startRowIncl());
    final int cols = (int) Math.max(0L, matrix.endColExcl() - matrix.startColIncl());
    if (cached != null && cached.matchesResolutionWindow(matrix.startRowIncl(), matrix.startColIncl(), rows, cols)) {
      return cached;
    }
    final var accumulator = DistanceExpectedNormalizer.newSegmentedAccumulator(
      descriptor.getResolutionOrderInArray(), matrix.startRowIncl(), matrix.endRowExcl(),
      matrix.startColIncl(), matrix.endColExcl(),
      buildExpectedDomains(file, descriptor, matrix.startRowIncl(), matrix.endRowExcl(),
        matrix.startColIncl(), matrix.endColExcl(), visibleOnly));
    accumulator.addSignal(file.tileVisualizationProcessor().prepareSignalMatrix(matrix, options),
      matrix.startRowIncl(), matrix.startColIncl(),
      expectedSampleWeights(file, descriptor, matrix.startRowIncl(), matrix.endRowExcl(),
        matrix.startColIncl(), matrix.endColExcl(), visibleOnly));
    return accumulator.toProfile();
  }

  /** Counts repeated immutable bins within the fitting window, not once per tile chunk. */
  private @Nullable DistanceExpectedNormalizer.SampleWeights expectedSampleWeights(
    ChunkedFile file, ResolutionDescriptor resolution, long rowStart, long rowEnd, long colStart, long colEnd
  ) {
    return expectedSampleWeights(file, resolution, rowStart, rowEnd, colStart, colEnd, true);
  }

  private @Nullable DistanceExpectedNormalizer.SampleWeights expectedSampleWeights(
    ChunkedFile file, ResolutionDescriptor resolution, long rowStart, long rowEnd, long colStart, long colEnd,
    boolean visibleOnly
  ) {
    final var rows = file.matrixQueries().sourceBinProvenance(resolution, rowStart, rowEnd, visibleOnly);
    final var cols = rowStart == colStart && rowEnd == colEnd ? rows
      : file.matrixQueries().sourceBinProvenance(resolution, colStart, colEnd, visibleOnly);
    if (rows.referencedBins() == rows.uniqueSourceBins() && cols.referencedBins() == cols.uniqueSourceBins()) return null;
    return new DistanceExpectedNormalizer.SampleWeights(rowStart, colStart,
      rows, cols);
  }

  private DistanceExpectedNormalizer.PixelDomain @NotNull [] buildExpectedDomains(
    final @NotNull ChunkedFile chunkedFile,
    final @NotNull ResolutionDescriptor resolutionDescriptor,
    final long startRowPx,
    final long endRowPx,
    final long startColPx,
    final long endColPx
  ) {
    return buildExpectedDomains(chunkedFile, resolutionDescriptor, startRowPx, endRowPx, startColPx, endColPx, true);
  }

  private DistanceExpectedNormalizer.PixelDomain @NotNull [] buildExpectedDomains(
    ChunkedFile chunkedFile, ResolutionDescriptor resolutionDescriptor,
    long startRowPx, long endRowPx, long startColPx, long endColPx, boolean visibleOnly
  ) {
    final var coordinateUnit = visibleOnly ? QueryLengthUnit.PIXELS : QueryLengthUnit.BINS;
    final var scaffoldDomains = new ArrayList<DistanceExpectedNormalizer.PixelDomain>();
    final var basePairsResolution = ResolutionDescriptor.fromResolutionOrder(0);
    for (final var scaffold : chunkedFile.getScaffoldTree().getScaffoldList()) {
      final var borders = scaffold.scaffoldBordersBP();
      final var startPx = chunkedFile.convertUnits(
        borders.startBP(),
        basePairsResolution,
        QueryLengthUnit.BASE_PAIRS,
        resolutionDescriptor,
        coordinateUnit
      );
      final var endPx = chunkedFile.convertUnits(
        borders.endBP(),
        basePairsResolution,
        QueryLengthUnit.BASE_PAIRS,
        resolutionDescriptor,
        coordinateUnit
      );
      addExpectedDomain(
        scaffoldDomains,
        startPx,
        endPx
      );
    }

    final var domains = new ArrayList<>(scaffoldDomains);
    long contigStartPx = 0L;
    for (final var contig : chunkedFile.getContigTree().getOrderedContigList()) {
      final var contigLengthPx = contig.descriptor().getLengthInUnits(
        coordinateUnit,
        resolutionDescriptor
      );
      final var currentContigStartPx = contigStartPx;
      final var contigEndPx = currentContigStartPx + contigLengthPx;
      if (contigLengthPx > 0L && scaffoldDomains.stream().noneMatch(domain ->
        intervalsOverlap(currentContigStartPx, contigEndPx, domain.startPx(), domain.endPx())
      )) {
        addExpectedDomain(
          domains,
          currentContigStartPx,
          contigEndPx
        );
      }
      contigStartPx = contigEndPx;
    }

    return domains.stream()
      .filter(domain -> domain.intersects(startRowPx, endRowPx))
      .filter(domain -> domain.intersects(startColPx, endColPx))
      .sorted((left, right) -> Long.compare(left.startPx(), right.startPx()))
      .toArray(DistanceExpectedNormalizer.PixelDomain[]::new);
  }

  private static void addExpectedDomain(final @NotNull ArrayList<DistanceExpectedNormalizer.PixelDomain> domains,
                                        final long startPx,
                                        final long endPx) {
    if (endPx <= startPx) {
      return;
    }
    if (domains.stream().anyMatch(domain -> domain.startPx() == startPx && domain.endPx() == endPx)) {
      return;
    }
    domains.add(new DistanceExpectedNormalizer.PixelDomain(startPx, endPx));
  }

  private static boolean intervalsOverlap(final long leftStart,
                                          final long leftEnd,
                                          final long rightStart,
                                          final long rightEnd) {
    return leftEnd > rightStart && leftStart < rightEnd;
  }

  private double[][] computePipelineSignalMatrix(final @NotNull ChunkedFile primaryChunkedFile,
                                                 final ChunkedFile secondaryChunkedFile,
                                                 final @NotNull ru.itmo.ctlab.hict.hict_library.chunkedfile.MatrixQueries.MatrixWithWeights primaryMatrixWithWeights,
                                                 final ru.itmo.ctlab.hict.hict_library.chunkedfile.MatrixQueries.MatrixWithWeights secondaryMatrixWithWeights,
                                                 final @NotNull ru.itmo.ctlab.hict.hict_library.visualization.SimpleVisualizationOptions options,
                                                 final @NotNull RenderPipelineConfig pipelineConfig,
                                                 final Track1DManager track1DManager) {
    final var primaryValues = primaryMatrixWithWeights.matrix();
    final var rowCount = primaryValues.rows();
    final var columnCount = primaryValues.cols();
    final var result = new double[rowCount][columnCount];
    if (rowCount == 0 || columnCount == 0) {
      return result;
    }

    final var secondaryValues = new double[rowCount][columnCount];
    if (secondaryMatrixWithWeights != null && secondaryChunkedFile != null) {
      final var candidate = secondaryMatrixWithWeights.matrix();
      final var candidateRowCount = candidate.rows();
      final var candidateColCount = candidate.cols();
      final var rowOffset =
        (int) (secondaryMatrixWithWeights.startRowIncl() - primaryMatrixWithWeights.startRowIncl());
      final var colOffset =
        (int) (secondaryMatrixWithWeights.startColIncl() - primaryMatrixWithWeights.startColIncl());
      for (int row = 0; row < candidateRowCount; row++) {
        final var dstRow = row + rowOffset;
        if (dstRow < 0 || dstRow >= rowCount) {
          continue;
        }
        for (int col = 0; col < candidateColCount; col++) {
          final var dstCol = col + colOffset;
          if (dstCol < 0 || dstCol >= columnCount) {
            continue;
          }
          secondaryValues[dstRow][dstCol] = candidate.getAsDouble(row, col);
        }
      }
    }

    final var resolutionDescriptor = primaryMatrixWithWeights.resolutionDescriptor();
    final var coordinateUnit = primaryMatrixWithWeights.units();
    final var bpResolution = primaryChunkedFile.getResolutions()[resolutionDescriptor.getResolutionOrderInArray()];
    final var bpResolutionDescriptor = ResolutionDescriptor.fromResolutionOrder(0);
    final var totalVisiblePixels = primaryChunkedFile.getContigTree().getLengthInUnits(
      coordinateUnit,
      resolutionDescriptor
    );
    final var resolutionOrder = resolutionDescriptor.getResolutionOrderInArray();
    final var totalBinsAtResolution = primaryChunkedFile.getContigTree().getLengthInUnits(
      QueryLengthUnit.BINS, resolutionDescriptor);

    final var rowPxValues = new long[rowCount];
    final var rowBinValues = new long[rowCount];
    final var rowBpValues = new long[rowCount];
    for (int row = 0; row < rowCount; ++row) {
      final var rowPx = primaryMatrixWithWeights.startRowIncl() + row;
      rowPxValues[row] = rowPx;
      rowBinValues[row] = primaryChunkedFile.convertUnits(
        Math.max(0, Math.min(rowPx, totalVisiblePixels)),
        resolutionDescriptor,
        coordinateUnit,
        resolutionDescriptor,
        QueryLengthUnit.BINS
      );
      rowBpValues[row] = primaryChunkedFile.convertUnits(
        Math.max(0, Math.min(rowPx, totalVisiblePixels)),
        resolutionDescriptor,
        coordinateUnit,
        bpResolutionDescriptor,
        QueryLengthUnit.BASE_PAIRS
      );
    }

    final var colPxValues = new long[columnCount];
    final var colBinValues = new long[columnCount];
    final var colBpValues = new long[columnCount];
    for (int col = 0; col < columnCount; ++col) {
      final var colPx = primaryMatrixWithWeights.startColIncl() + col;
      colPxValues[col] = colPx;
      colBinValues[col] = primaryChunkedFile.convertUnits(
        Math.max(0, Math.min(colPx, totalVisiblePixels)),
        resolutionDescriptor,
        coordinateUnit,
        resolutionDescriptor,
        QueryLengthUnit.BINS
      );
      colBpValues[col] = primaryChunkedFile.convertUnits(
        Math.max(0, Math.min(colPx, totalVisiblePixels)),
        resolutionDescriptor,
        coordinateUnit,
        bpResolutionDescriptor,
        QueryLengthUnit.BASE_PAIRS
      );
    }

    final var context = new RenderPipelineConfig.MutablePixelContext();
    final var rowWeights = primaryMatrixWithWeights.rowWeights();
    final var colWeights = primaryMatrixWithWeights.colWeights();
    final var resolutionScalingCoeffs = primaryChunkedFile.getResolutionScalingCoefficient();
    final var resolutionLinearScalingCoeffs = primaryChunkedFile.getResolutionLinearScalingCoefficient();
    final var resolutionScalingCoeff =
      resolutionOrder >= 0 && resolutionOrder < resolutionScalingCoeffs.length
        ? resolutionScalingCoeffs[resolutionOrder]
        : 1.0d;
    final var resolutionLinearScalingCoeff =
      resolutionOrder >= 0 && resolutionOrder < resolutionLinearScalingCoeffs.length
        ? resolutionLinearScalingCoeffs[resolutionOrder]
        : 1.0d;

    final var rowTrackValuesByTrackId = new HashMap<String, double[]>();
    final var colTrackValuesByTrackId = new HashMap<String, double[]>();
    if (track1DManager != null) {
      for (final var binding : pipelineConfig.requiredTrackBindings()) {
        if (binding.axis() == RenderPipelineConfig.TrackAxis.ROW) {
          if (!rowTrackValuesByTrackId.containsKey(binding.trackId())) {
            final var sampled = track1DManager.sampleTrackValues(
              primaryChunkedFile,
              binding.trackId(),
              primaryMatrixWithWeights.startRowIncl(),
              primaryMatrixWithWeights.startRowIncl() + rowCount,
              bpResolution,
              coordinateUnit
            );
            rowTrackValuesByTrackId.put(binding.trackId(), normalizeTrackValues(sampled, rowCount));
          }
        } else {
          if (!colTrackValuesByTrackId.containsKey(binding.trackId())) {
            final var sampled = track1DManager.sampleTrackValues(
              primaryChunkedFile,
              binding.trackId(),
              primaryMatrixWithWeights.startColIncl(),
              primaryMatrixWithWeights.startColIncl() + columnCount,
              bpResolution,
              coordinateUnit
            );
            colTrackValuesByTrackId.put(binding.trackId(), normalizeTrackValues(sampled, columnCount));
          }
        }
      }
    }
    context.rowTrackValuesByTrackId = rowTrackValuesByTrackId;
    context.colTrackValuesByTrackId = colTrackValuesByTrackId;

    for (int row = 0; row < rowCount; ++row) {
      final var rowWeight = rowWeights != null && row < rowWeights.length ? rowWeights[row] : 1.0d;
      final var rowPx = rowPxValues[row];
      final var rowBin = rowBinValues[row];
      final var rowBp = rowBpValues[row];
      for (int col = 0; col < columnCount; ++col) {
        final var primaryValue = primaryValues.getAsDouble(row, col);
        final var secondaryValue = secondaryValues[row][col];
        final var colPx = colPxValues[col];
        final var colBin = colBinValues[col];
        final var rowOutside =
          rowPx < 0L || rowPx >= totalVisiblePixels || rowBin < 0L || rowBin >= totalBinsAtResolution;
        final var colOutside =
          colPx < 0L || colPx >= totalVisiblePixels || colBin < 0L || colBin >= totalBinsAtResolution;
        if (rowOutside || colOutside) {
          result[row][col] = 0.0d;
          continue;
        }
        final var colWeight = colWeights != null && col < colWeights.length ? colWeights[col] : 1.0d;
        context.primaryValue = Double.isFinite(primaryValue) ? primaryValue : 0.0d;
        context.secondaryValue = Double.isFinite(secondaryValue) ? secondaryValue : 0.0d;
        context.rowWeight = rowWeight;
        context.colWeight = colWeight;
        context.resolutionScalingCoeff = resolutionScalingCoeff;
        context.resolutionLinearScalingCoeff = resolutionLinearScalingCoeff;
        context.rowPx = rowPx;
        context.colPx = colPx;
        context.rowBin = rowBin;
        context.colBin = colBin;
        context.rowBp = rowBp;
        context.colBp = colBpValues[col];
        context.bpResolution = bpResolution;
        context.rowLocalIndex = row;
        context.colLocalIndex = col;
        result[row][col] = pipelineConfig.evaluate(context.rowPx <= context.colPx, context);
      }
    }
    return result;
  }

  private static byte[] encodeFloatMatrixLittleEndian(final double[][] matrix, final int rows, final int cols,
    @Nullable DiagonalGrid mask) {
    final var bb = ByteBuffer.allocate(rows * cols * Float.BYTES).order(ByteOrder.LITTLE_ENDIAN);
    for (int row = 0; row < rows; row++) {
      final var sourceRow = matrix[row];
      for (int col = 0; col < cols; col++) {
        bb.putFloat(mask != null && mask.contains(row, col) ? Float.NaN : (float) sourceRow[col]);
      }
    }
    return bb.array();
  }

  private static byte[] encodeDoubleMatrixLittleEndian(final double[][] matrix, final int rows, final int cols,
    @Nullable DiagonalGrid mask) {
    final var bb = ByteBuffer.allocate(rows * cols * Double.BYTES).order(ByteOrder.LITTLE_ENDIAN);
    for (int row = 0; row < rows; row++) {
      final var sourceRow = matrix[row];
      for (int col = 0; col < cols; col++) {
        bb.putDouble(mask != null && mask.contains(row, col) ? Double.NaN : sourceRow[col]);
      }
    }
    return bb.array();
  }

  private static byte[] encodeLongMatrixLittleEndian(final long[][] matrix, final int rows, final int cols) {
    final var bb = ByteBuffer.allocate(rows * cols * Long.BYTES).order(ByteOrder.LITTLE_ENDIAN);
    for (int row = 0; row < rows; row++) {
      final var sourceRow = matrix[row];
      for (int col = 0; col < cols; col++) {
        bb.putLong(sourceRow[col]);
      }
    }
    return bb.array();
  }

  private static byte[] encodeLongMatrixLittleEndian(final double[][] matrix, final int rows, final int cols) {
    final var bb = ByteBuffer.allocate(rows * cols * Long.BYTES).order(ByteOrder.LITTLE_ENDIAN);
    for (int row = 0; row < rows; row++) {
      final var sourceRow = matrix[row];
      for (int col = 0; col < cols; col++) {
        bb.putLong(Math.round(sourceRow[col]));
      }
    }
    return bb.array();
  }

  private static ArrayList<Double> toJsonArray(final double[] values, final int expectedLength) {
    final var result = new ArrayList<Double>(Math.max(0, expectedLength));
    for (int i = 0; i < expectedLength; i++) {
      final var value = values != null && i < values.length ? values[i] : 1.0d;
      result.add(value);
    }
    return result;
  }

  private static ArrayList<Double> flattenDoubleMatrix(final double[][] matrix, final int rows, final int cols,
    @Nullable DiagonalGrid mask) {
    final var result = new ArrayList<Double>(rows * cols);
    for (int row = 0; row < rows; row++) {
      final var sourceRow = matrix[row];
      for (int col = 0; col < cols; col++) {
        result.add((mask == null || !mask.contains(row, col)) && Double.isFinite(sourceRow[col]) ? sourceRow[col] : null);
      }
    }
    return result;
  }

  private static ArrayList<Long> flattenLongMatrix(final long[][] matrix, final int rows, final int cols,
    @Nullable DiagonalGrid mask) {
    final var result = new ArrayList<Long>(rows * cols);
    for (int row = 0; row < rows; row++) {
      final var sourceRow = matrix[row];
      for (int col = 0; col < cols; col++) {
        result.add(mask != null && mask.contains(row, col) ? null : sourceRow[col]);
      }
    }
    return result;
  }

  private static double[][] toDoubleMatrix(final ru.itmo.ctlab.hict.hict_library.chunkedfile.MatrixQueries.RawMatrix matrix) {
    if (matrix instanceof ru.itmo.ctlab.hict.hict_library.chunkedfile.MatrixQueries.DoubleMatrix doubleMatrix) {
      return doubleMatrix.values();
    }
    if (matrix instanceof ru.itmo.ctlab.hict.hict_library.chunkedfile.MatrixQueries.LongMatrix longMatrix) {
      final var rows = longMatrix.rows();
      final var cols = longMatrix.cols();
      final var result = new double[rows][cols];
      final var source = longMatrix.values();
      for (int row = 0; row < rows; row++) {
        final var sourceRow = source[row];
        final var targetRow = result[row];
        for (int col = 0; col < cols; col++) {
          targetRow[col] = sourceRow[col];
        }
      }
      return result;
    }
    throw new IllegalStateException("Unsupported raw matrix type: " + matrix.getClass().getName());
  }

  private long resolveRangeStart(final @NotNull JsonObject request,
                                 final @NotNull Axis axis,
                                 final @NotNull QueryLengthUnit units) {
    final var keySuffix = axis == Axis.ROW ? "Row" : "Col";
    final String[] keys = switch (units) {
      case PIXELS -> new String[]{"start" + keySuffix + "Px", "start" + keySuffix, "startPx", "start"};
      case BINS -> new String[]{"start" + keySuffix + "Bin", "start" + keySuffix, "startBin", "start"};
      case BASE_PAIRS -> new String[]{"start" + keySuffix + "BP", "start" + keySuffix, "startBP", "start"};
    };
    return getLong(request, 0L, keys);
  }

  private long resolveRangeEnd(final @NotNull JsonObject request,
                               final @NotNull Axis axis,
                               final @NotNull QueryLengthUnit units,
                               final long startValue) {
    final var keySuffix = axis == Axis.ROW ? "Row" : "Col";
    final String[] endKeys = switch (units) {
      case PIXELS -> new String[]{"end" + keySuffix + "Px", "end" + keySuffix, "endPx", "end"};
      case BINS -> new String[]{"end" + keySuffix + "Bin", "end" + keySuffix, "endBin", "end"};
      case BASE_PAIRS -> new String[]{"end" + keySuffix + "BP", "end" + keySuffix, "endBP", "end"};
    };
    final var explicitEnd = getOptionalLong(request, endKeys);
    if (explicitEnd != null) {
      return explicitEnd;
    }
    final String[] lengthKeys = axis == Axis.ROW
      ? new String[]{"rows", "height", "rowCount"}
      : new String[]{"cols", "width", "colCount"};
    final var length = getLong(request, 0L, lengthKeys);
    return startValue + Math.max(0L, length);
  }

  private static long convertToPixels(final @NotNull ChunkedFile chunkedFile,
                                      final @NotNull ResolutionDescriptor resolutionDescriptor,
                                      final @NotNull QueryLengthUnit units,
                                      final long value) {
    return switch (units) {
      case PIXELS -> value;
      case BINS -> chunkedFile.convertUnits(
        value,
        resolutionDescriptor,
        QueryLengthUnit.BINS,
        resolutionDescriptor,
        QueryLengthUnit.PIXELS
      );
      case BASE_PAIRS -> chunkedFile.convertUnits(
        value,
        ResolutionDescriptor.fromResolutionOrder(0),
        QueryLengthUnit.BASE_PAIRS,
        resolutionDescriptor,
        QueryLengthUnit.PIXELS
      );
    };
  }

  private static QueryLengthUnit parseUnits(final @NotNull String rawValue) {
    final var normalized = rawValue.trim().toUpperCase();
    return switch (normalized) {
      case "PIXEL", "PIXELS", "PX" -> QueryLengthUnit.PIXELS;
      case "BIN", "BINS" -> QueryLengthUnit.BINS;
      case "BP", "BASE_PAIRS", "BASEPAIR", "BASEPAIRS" -> QueryLengthUnit.BASE_PAIRS;
      default -> throw new IllegalArgumentException(
        "Unsupported unit '" + rawValue + "'. Use one of: PIXELS, BINS, BP."
      );
    };
  }

  private static long getLong(final @NotNull JsonObject request,
                              final long fallback,
                              final @NotNull String... keys) {
    final var value = getOptionalLong(request, keys);
    return value != null ? value : fallback;
  }

  private static Long getOptionalLong(final @NotNull JsonObject request,
                                      final @NotNull String... keys) {
    for (final var key : keys) {
      final var value = request.getValue(key);
      if (value instanceof Number number) {
        return number.longValue();
      }
    }
    return null;
  }

  private TileSignalRanges buildSignalRanges(final @NotNull TileStatisticHolder stats,
                                             final @NotNull ru.itmo.ctlab.hict.hict_library.chunkedfile.ChunkedFile chunkedFile) {
    return new TileSignalRanges(
      IntStream.range(0, chunkedFile.getResolutions().length).boxed().map(
        lvl -> Map.entry(chunkedFile.getResolutions().length - lvl, Double.longBitsToDouble(stats.minimumsAtResolutionDoubleBits().get(lvl)))
      ).collect(Collectors.toUnmodifiableMap(Map.Entry::getKey, Map.Entry::getValue)),
      IntStream.range(0, chunkedFile.getResolutions().length).boxed().map(
        lvl -> Map.entry(chunkedFile.getResolutions().length - lvl, Double.longBitsToDouble(stats.maximumsAtResolutionDoubleBits().get(lvl)))
      ).collect(Collectors.toUnmodifiableMap(Map.Entry::getKey, Map.Entry::getValue))
    );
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


  public enum TileFormat {
    JSON_PNG_WITH_RANGES,
    PNG,
    PNG_BY_PIXELS
  }

  public record TileSignalRanges(@NotNull Map<@NotNull Integer, @NotNull Double> lowerBounds,
                                 @NotNull Map<@NotNull Integer, @NotNull Double> upperBounds) {
  }

  public record TileWithRanges(@NotNull String image, @NotNull TileSignalRanges ranges,
                               @Nullable TileSignalStatistics.Snapshot signals) {
    public TileWithRanges(String image, TileSignalRanges ranges) { this(image, ranges, null); }
  }

  private static final class TileMeasurement {
    private long readCells;
    private long nativeBp;
    private String path = "native";

    private void addReadCells(long cells) {
      readCells += cells;
    }

    private TileResponsePayload describe(TileResponsePayload response) {
      if (response == null) return null;
      final var headers = new HashMap<>(response.headers());
      headers.put("x-hict-tile-path", path);
      headers.put("x-hict-tile-native-bp", Long.toString(nativeBp));
      return new TileResponsePayload(response.contentType(), response.jsonBody(), response.binaryBody(), Map.copyOf(headers));
    }
  }

  private record TileResponsePayload(@NotNull String contentType,
                                     String jsonBody,
                                     Buffer binaryBody,
                                     @NotNull Map<String, String> headers) {
    private TileResponsePayload(String contentType, String jsonBody, Buffer binaryBody) {
      this(contentType, jsonBody, binaryBody, Map.of());
    }
  }

  private record MatrixResponsePayload(@NotNull String contentType,
                                       String jsonBody,
                                       Buffer binaryBody,
                                       @NotNull Map<String, String> headers) {
  }

  private enum Axis {
    ROW,
    COL
  }

  public enum MatrixSignalMode {
    RAW_COUNTS,
    COOLER_WEIGHTED,
    TRADITIONAL_NORMALIZED,
    PIPELINE_SIGNAL;

    static @NotNull MatrixSignalMode fromRaw(final @NotNull String rawValue) {
      final var normalized = rawValue.trim().toUpperCase();
      return switch (normalized) {
        case "RAW", "RAW_COUNTS", "COUNTS" -> RAW_COUNTS;
        case "COOLER_WEIGHTED", "WEIGHTED", "BALANCED" -> COOLER_WEIGHTED;
        case "TRADITIONAL_NORMALIZED", "NORMALIZED", "VISUALIZATION_NORMALIZED" -> TRADITIONAL_NORMALIZED;
        case "PIPELINE_SIGNAL", "PIPELINE", "RENDER_PIPELINE_SIGNAL" -> PIPELINE_SIGNAL;
        default -> throw new IllegalArgumentException(
          "Unsupported matrix signal mode '" + rawValue + "'. Use RAW_COUNTS, COOLER_WEIGHTED, TRADITIONAL_NORMALIZED or PIPELINE_SIGNAL."
        );
      };
    }
  }

  public enum MatrixResponseFormat {
    JSON,
    BINARY_FLOAT32,
    BINARY_FLOAT64,
    BINARY_INT64;

    static @NotNull MatrixResponseFormat fromRaw(final @NotNull String rawValue) {
      final var normalized = rawValue.trim().toUpperCase();
      return switch (normalized) {
        case "JSON", "JSON_FLAT" -> JSON;
        case "BINARY_FLOAT32", "FLOAT32", "F32" -> BINARY_FLOAT32;
        case "BINARY_FLOAT64", "FLOAT64", "F64" -> BINARY_FLOAT64;
        case "BINARY_INT64", "INT64", "I64" -> BINARY_INT64;
        default -> throw new IllegalArgumentException(
          "Unsupported matrix response format '" + rawValue + "'. Use JSON, BINARY_FLOAT32, BINARY_FLOAT64 or BINARY_INT64."
        );
      };
    }

    @NotNull String defaultDtype() {
      return switch (this) {
        case JSON -> "float64";
        case BINARY_FLOAT32 -> "float32";
        case BINARY_FLOAT64 -> "float64";
        case BINARY_INT64 -> "int64";
      };
    }
  }

  private @NotNull BufferedImage renderTraditionalDualSourceTile(final @NotNull ChunkedFile primaryChunkedFile,
                                                                 final @NotNull ChunkedFile secondaryChunkedFile,
                                                                 final @NotNull ru.itmo.ctlab.hict.hict_library.chunkedfile.MatrixQueries.MatrixWithWeights primaryMatrixWithWeights,
                                                                 final @NotNull ru.itmo.ctlab.hict.hict_library.chunkedfile.MatrixQueries.MatrixWithWeights secondaryMatrixWithWeights,
                                                                 final @NotNull ru.itmo.ctlab.hict.hict_library.visualization.SimpleVisualizationOptions options,
                                                                 final boolean swapUpperLower,
                                                                 final @Nullable DistanceExpectedNormalizer.DiagonalProfile expectedProfile) {
    final var primaryImage = primaryChunkedFile.tileVisualizationProcessor().visualizeTile(primaryMatrixWithWeights, options, expectedProfile);
    final var secondaryImage = secondaryChunkedFile.tileVisualizationProcessor().visualizeTile(secondaryMatrixWithWeights, options, expectedProfile);
    final var rowCount = primaryImage.getHeight();
    final var columnCount = primaryImage.getWidth();
    final var result = new BufferedImage(columnCount, rowCount, BufferedImage.TYPE_INT_ARGB);
    if (rowCount <= 0 || columnCount <= 0) {
      return result;
    }
    final var primaryRgba = primaryImage.getRGB(0, 0, columnCount, rowCount, null, 0, columnCount);
    final var secondaryRgba = new int[rowCount * columnCount];
    final var secondaryRows = secondaryImage.getHeight();
    final var secondaryCols = secondaryImage.getWidth();
    final var secondaryOffsetRow =
      Math.max(0, (int) (secondaryMatrixWithWeights.startRowIncl() - primaryMatrixWithWeights.startRowIncl()));
    final var secondaryOffsetCol =
      Math.max(0, (int) (secondaryMatrixWithWeights.startColIncl() - primaryMatrixWithWeights.startColIncl()));
    if (secondaryRows > 0 && secondaryCols > 0) {
      final var rawSecondaryRgba = secondaryImage.getRGB(0, 0, secondaryCols, secondaryRows, null, 0, secondaryCols);
      for (int srcRow = 0; srcRow < secondaryRows; srcRow++) {
        final var dstRow = secondaryOffsetRow + srcRow;
        if (dstRow < 0 || dstRow >= rowCount) {
          continue;
        }
        for (int srcCol = 0; srcCol < secondaryCols; srcCol++) {
          final var dstCol = secondaryOffsetCol + srcCol;
          if (dstCol < 0 || dstCol >= columnCount) {
            continue;
          }
          secondaryRgba[dstRow * columnCount + dstCol] = rawSecondaryRgba[srcRow * secondaryCols + srcCol];
        }
      }
    }
    final var merged = new int[rowCount * columnCount];
    final var rowStartPx = primaryMatrixWithWeights.startRowIncl();
    final var colStartPx = primaryMatrixWithWeights.startColIncl();
    int index = 0;
    for (int row = 0; row < rowCount; row++) {
      final long rowPx = rowStartPx + row;
      for (int col = 0; col < columnCount; col++) {
        final long colPx = colStartPx + col;
        final boolean upperTriangle = rowPx <= colPx;
        final boolean usePrimary = swapUpperLower ? !upperTriangle : upperTriangle;
        merged[index] = usePrimary ? primaryRgba[index] : secondaryRgba[index];
        index++;
      }
    }
    result.setRGB(0, 0, columnCount, rowCount, merged, 0, columnCount);
    return result;
  }

  private @NotNull BufferedImage renderPipelineTile(final @NotNull ChunkedFile primaryChunkedFile,
                                                    final ChunkedFile secondaryChunkedFile,
                                                    final @NotNull ru.itmo.ctlab.hict.hict_library.chunkedfile.MatrixQueries.MatrixWithWeights primaryMatrixWithWeights,
                                                    final ru.itmo.ctlab.hict.hict_library.chunkedfile.MatrixQueries.MatrixWithWeights secondaryMatrixWithWeights,
                                                    final @NotNull ru.itmo.ctlab.hict.hict_library.visualization.SimpleVisualizationOptions options,
                                                    final @NotNull RenderPipelineConfig pipelineConfig,
                                                    final Track1DManager track1DManager) {
    final var primaryValues = primaryMatrixWithWeights.matrix();
    final var rowCount = primaryValues.rows();
    final var columnCount = primaryValues.cols();
    final var image = new BufferedImage(columnCount, rowCount, BufferedImage.TYPE_INT_ARGB);
    final var rgba = new int[Math.max(0, rowCount * columnCount)];
    if (rowCount == 0 || columnCount == 0) {
      return image;
    }

    final var secondaryValues = new double[rowCount][columnCount];
    if (secondaryMatrixWithWeights != null && secondaryChunkedFile != null) {
      final var candidate = secondaryMatrixWithWeights.matrix();
      final var candidateRowCount = candidate.rows();
      final var candidateColCount = candidate.cols();
      final var rowOffset =
        (int) (secondaryMatrixWithWeights.startRowIncl() - primaryMatrixWithWeights.startRowIncl());
      final var colOffset =
        (int) (secondaryMatrixWithWeights.startColIncl() - primaryMatrixWithWeights.startColIncl());
      for (int row = 0; row < candidateRowCount; row++) {
        final var dstRow = row + rowOffset;
        if (dstRow < 0 || dstRow >= rowCount) {
          continue;
        }
        for (int col = 0; col < candidateColCount; col++) {
          final var dstCol = col + colOffset;
          if (dstCol < 0 || dstCol >= columnCount) {
            continue;
          }
          secondaryValues[dstRow][dstCol] = candidate.getAsDouble(row, col);
        }
      }
    }

    final var resolutionDescriptor = primaryMatrixWithWeights.resolutionDescriptor();
    final var bpResolution = primaryChunkedFile.getResolutions()[resolutionDescriptor.getResolutionOrderInArray()];
    final var bpResolutionDescriptor = ResolutionDescriptor.fromResolutionOrder(0);
    final var totalVisiblePixels = primaryChunkedFile.getContigTree().getLengthInUnits(
      QueryLengthUnit.PIXELS,
      resolutionDescriptor
    );
    final var resolutionOrder = resolutionDescriptor.getResolutionOrderInArray();
    final var totalBinsAtResolution = primaryChunkedFile.getContigTree().getLengthInUnits(
      QueryLengthUnit.BINS, resolutionDescriptor);

    final var rowPxValues = new long[rowCount];
    final var rowBinValues = new long[rowCount];
    final var rowBpValues = new long[rowCount];
    for (int row = 0; row < rowCount; ++row) {
      final var rowPx = primaryMatrixWithWeights.startRowIncl() + row;
      rowPxValues[row] = rowPx;
      rowBinValues[row] = primaryChunkedFile.convertUnits(
        rowPx,
        resolutionDescriptor,
        QueryLengthUnit.PIXELS,
        resolutionDescriptor,
        QueryLengthUnit.BINS
      );
      rowBpValues[row] = primaryChunkedFile.convertUnits(
        rowPx,
        resolutionDescriptor,
        QueryLengthUnit.PIXELS,
        bpResolutionDescriptor,
        QueryLengthUnit.BASE_PAIRS
      );
    }

    final var colPxValues = new long[columnCount];
    final var colBinValues = new long[columnCount];
    final var colBpValues = new long[columnCount];
    for (int col = 0; col < columnCount; ++col) {
      final var colPx = primaryMatrixWithWeights.startColIncl() + col;
      colPxValues[col] = colPx;
      colBinValues[col] = primaryChunkedFile.convertUnits(
        colPx,
        resolutionDescriptor,
        QueryLengthUnit.PIXELS,
        resolutionDescriptor,
        QueryLengthUnit.BINS
      );
      colBpValues[col] = primaryChunkedFile.convertUnits(
        colPx,
        resolutionDescriptor,
        QueryLengthUnit.PIXELS,
        bpResolutionDescriptor,
        QueryLengthUnit.BASE_PAIRS
      );
    }

    final var context = new RenderPipelineConfig.MutablePixelContext();
    final var rowWeights = primaryMatrixWithWeights.rowWeights();
    final var colWeights = primaryMatrixWithWeights.colWeights();
    final var resolutionScalingCoeffs = primaryChunkedFile.getResolutionScalingCoefficient();
    final var resolutionLinearScalingCoeffs = primaryChunkedFile.getResolutionLinearScalingCoefficient();
    final var resolutionScalingCoeff =
      resolutionOrder >= 0 && resolutionOrder < resolutionScalingCoeffs.length
        ? resolutionScalingCoeffs[resolutionOrder]
        : 1.0d;
    final var resolutionLinearScalingCoeff =
      resolutionOrder >= 0 && resolutionOrder < resolutionLinearScalingCoeffs.length
        ? resolutionLinearScalingCoeffs[resolutionOrder]
        : 1.0d;

    final var rowTrackValuesByTrackId = new HashMap<String, double[]>();
    final var colTrackValuesByTrackId = new HashMap<String, double[]>();
    if (track1DManager != null) {
      for (final var binding : pipelineConfig.requiredTrackBindings()) {
        if (binding.axis() == RenderPipelineConfig.TrackAxis.ROW) {
          if (!rowTrackValuesByTrackId.containsKey(binding.trackId())) {
            final var sampled = track1DManager.sampleTrackValues(
              primaryChunkedFile,
              binding.trackId(),
              primaryMatrixWithWeights.startRowIncl(),
              primaryMatrixWithWeights.startRowIncl() + rowCount,
              bpResolution,
              QueryLengthUnit.PIXELS
            );
            rowTrackValuesByTrackId.put(binding.trackId(), normalizeTrackValues(sampled, rowCount));
          }
        } else {
          if (!colTrackValuesByTrackId.containsKey(binding.trackId())) {
            final var sampled = track1DManager.sampleTrackValues(
              primaryChunkedFile,
              binding.trackId(),
              primaryMatrixWithWeights.startColIncl(),
              primaryMatrixWithWeights.startColIncl() + columnCount,
              bpResolution,
              QueryLengthUnit.PIXELS
            );
            colTrackValuesByTrackId.put(binding.trackId(), normalizeTrackValues(sampled, columnCount));
          }
        }
      }
    }
    context.rowTrackValuesByTrackId = rowTrackValuesByTrackId;
    context.colTrackValuesByTrackId = colTrackValuesByTrackId;

    int pixelIndex = 0;
    for (int row = 0; row < rowCount; ++row) {
      final var rowWeight = rowWeights != null && row < rowWeights.length ? rowWeights[row] : 1.0d;
      final var rowPx = rowPxValues[row];
      final var rowBin = rowBinValues[row];
      final var rowBp = rowBpValues[row];
      for (int col = 0; col < columnCount; ++col) {
        final var primaryValue = primaryValues.getAsDouble(row, col);
        final var secondaryValue = secondaryValues[row][col];
        final var colPx = colPxValues[col];
        final var colBin = colBinValues[col];
        final var rowOutside =
          rowPx < 0L || rowPx >= totalVisiblePixels || rowBin < 0L || rowBin >= totalBinsAtResolution;
        final var colOutside =
          colPx < 0L || colPx >= totalVisiblePixels || colBin < 0L || colBin >= totalBinsAtResolution;
        if (rowOutside || colOutside) {
          rgba[pixelIndex++] = 0x00000000;
          continue;
        }
        final var colWeight = colWeights != null && col < colWeights.length ? colWeights[col] : 1.0d;
        context.primaryValue = Double.isFinite(primaryValue) ? primaryValue : 0.0d;
        context.secondaryValue = Double.isFinite(secondaryValue) ? secondaryValue : 0.0d;
        context.rowWeight = rowWeight;
        context.colWeight = colWeight;
        context.resolutionScalingCoeff = resolutionScalingCoeff;
        context.resolutionLinearScalingCoeff = resolutionLinearScalingCoeff;
        context.rowPx = rowPx;
        context.colPx = colPx;
        context.rowBin = rowBin;
        context.colBin = colBin;
        context.rowBp = rowBp;
        context.colBp = colBpValues[col];
        context.bpResolution = bpResolution;
        context.rowLocalIndex = row;
        context.colLocalIndex = col;
        rgba[pixelIndex++] = pipelineConfig.evaluateArgb(context.rowPx <= context.colPx, context, options);
      }
    }
    image.setRGB(0, 0, columnCount, rowCount, rgba, 0, columnCount);
    return image;
  }

  private @NotNull BufferedImage renderPipelineSingleSourceTile(
    ChunkedFile sourceChunkedFile,
    ru.itmo.ctlab.hict.hict_library.chunkedfile.MatrixQueries.MatrixWithWeights matrixWithWeights,
    ru.itmo.ctlab.hict.hict_library.visualization.SimpleVisualizationOptions options,
    RenderPipelineConfig pipelineConfig, String sourceName, boolean customLayerOutput, Track1DManager track1DManager,
    @Nullable TileSignalStatistics tileSignals, int sampleFactor, QueryLengthUnit coordinateUnit,
    @Nullable Boolean upperTriangle, @Nullable DiagonalGrid mask
  ) {
    final var values = matrixWithWeights.matrix();
    final var rowCount = values.rows();
    final var columnCount = values.cols();
    final var image = new BufferedImage(columnCount, rowCount, BufferedImage.TYPE_INT_ARGB);
    final var rgba = new int[Math.max(0, rowCount * columnCount)];
    if (rowCount == 0 || columnCount == 0) {
      return image;
    }

    final var resolutionDescriptor = matrixWithWeights.resolutionDescriptor();
    final var resolutionOrder = resolutionDescriptor.getResolutionOrderInArray();
    final var bpResolution = sourceChunkedFile.getResolutions()[resolutionOrder];
    final var bpResolutionDescriptor = ResolutionDescriptor.fromResolutionOrder(0);
    final var totalVisiblePixels = sourceChunkedFile.getContigTree().getLengthInUnits(
      coordinateUnit,
      resolutionDescriptor
    );
    final var totalBinsAtResolution = sourceChunkedFile.getContigTree().getLengthInUnits(
      QueryLengthUnit.BINS, resolutionDescriptor);

    final var rowPxValues = new long[rowCount];
    final var rowBinValues = new long[rowCount];
    final var rowBpValues = new long[rowCount];
    for (int row = 0; row < rowCount; ++row) {
      rowPxValues[row] = matrixWithWeights.startRowIncl() + row;
      final var rowPx = Math.floorDiv(rowPxValues[row], sampleFactor);
      rowBinValues[row] = sourceChunkedFile.convertUnits(
        Math.max(0, Math.min(rowPx, totalVisiblePixels)),
        resolutionDescriptor,
        coordinateUnit,
        resolutionDescriptor,
        QueryLengthUnit.BINS
      );
      rowBpValues[row] = sourceChunkedFile.convertUnits(
        Math.max(0, Math.min(rowPx, totalVisiblePixels)),
        resolutionDescriptor,
        coordinateUnit,
        bpResolutionDescriptor,
        QueryLengthUnit.BASE_PAIRS
      );
    }

    final var colPxValues = new long[columnCount];
    final var colBinValues = new long[columnCount];
    final var colBpValues = new long[columnCount];
    for (int col = 0; col < columnCount; ++col) {
      colPxValues[col] = matrixWithWeights.startColIncl() + col;
      final var colPx = Math.floorDiv(colPxValues[col], sampleFactor);
      colBinValues[col] = sourceChunkedFile.convertUnits(
        Math.max(0, Math.min(colPx, totalVisiblePixels)),
        resolutionDescriptor,
        coordinateUnit,
        resolutionDescriptor,
        QueryLengthUnit.BINS
      );
      colBpValues[col] = sourceChunkedFile.convertUnits(
        Math.max(0, Math.min(colPx, totalVisiblePixels)),
        resolutionDescriptor,
        coordinateUnit,
        bpResolutionDescriptor,
        QueryLengthUnit.BASE_PAIRS
      );
    }

    final var context = new RenderPipelineConfig.MutablePixelContext();
    context.signalStatistics = tileSignals;
    final var rowWeights = matrixWithWeights.rowWeights();
    final var colWeights = matrixWithWeights.colWeights();
    final var resolutionScalingCoeffs = sourceChunkedFile.getResolutionScalingCoefficient();
    final var resolutionLinearScalingCoeffs = sourceChunkedFile.getResolutionLinearScalingCoefficient();
    final var resolutionScalingCoeff =
      resolutionOrder >= 0 && resolutionOrder < resolutionScalingCoeffs.length
        ? resolutionScalingCoeffs[resolutionOrder]
        : 1.0d;
    final var resolutionLinearScalingCoeff =
      resolutionOrder >= 0 && resolutionOrder < resolutionLinearScalingCoeffs.length
        ? resolutionLinearScalingCoeffs[resolutionOrder]
        : 1.0d;

    final var rowTrackValuesByTrackId = new HashMap<String, double[]>();
    final var colTrackValuesByTrackId = new HashMap<String, double[]>();
    if (track1DManager != null) {
      for (final var binding : pipelineConfig.requiredTrackBindings()) {
        if (binding.axis() == RenderPipelineConfig.TrackAxis.ROW) {
          if (!rowTrackValuesByTrackId.containsKey(binding.trackId())) {
            rowTrackValuesByTrackId.put(binding.trackId(), sampleGridTrack(track1DManager, sourceChunkedFile,
              binding.trackId(), matrixWithWeights.startRowIncl(), rowCount, bpResolution, sampleFactor, coordinateUnit));
          }
        } else {
          if (!colTrackValuesByTrackId.containsKey(binding.trackId())) {
            colTrackValuesByTrackId.put(binding.trackId(), sampleGridTrack(track1DManager, sourceChunkedFile,
              binding.trackId(), matrixWithWeights.startColIncl(), columnCount, bpResolution, sampleFactor, coordinateUnit));
          }
        }
      }
    }
    context.rowTrackValuesByTrackId = rowTrackValuesByTrackId;
    context.colTrackValuesByTrackId = colTrackValuesByTrackId;

    final var secondarySource = "SECONDARY".equalsIgnoreCase(sourceName);
    int pixelIndex = 0;
    for (int row = 0; row < rowCount; ++row) {
      final var rowWeight = rowWeights != null && row < rowWeights.length ? rowWeights[row] : 1.0d;
      final var rowPx = rowPxValues[row];
      final var rowBin = rowBinValues[row];
      final var rowBp = rowBpValues[row];
      for (int col = 0; col < columnCount; ++col) {
        final var rawValue = values.getAsDouble(row, col);
        final var value = Double.isFinite(rawValue) ? rawValue : 0.0d;
        final var colPx = colPxValues[col];
        final var colBin = colBinValues[col];
        final var rowOutside =
          rowPx < 0L || rowPx / sampleFactor >= totalVisiblePixels || rowBin < 0L || rowBin >= totalBinsAtResolution;
        final var colOutside =
          colPx < 0L || colPx / sampleFactor >= totalVisiblePixels || colBin < 0L || colBin >= totalBinsAtResolution;
        if (rowOutside || colOutside || !matrixWithWeights.isComputed(row, col) || (mask != null && mask.contains(row, col))) {
          rgba[pixelIndex++] = 0x00000000;
          continue;
        }
        final var colWeight = colWeights != null && col < colWeights.length ? colWeights[col] : 1.0d;
        context.primaryValue = secondarySource ? 0.0d : value;
        context.secondaryValue = secondarySource ? value : 0.0d;
        context.rowWeight = rowWeight;
        context.colWeight = colWeight;
        context.resolutionScalingCoeff = resolutionScalingCoeff;
        context.resolutionLinearScalingCoeff = resolutionLinearScalingCoeff;
        context.rowPx = rowPx;
        context.colPx = colPx;
        context.rowBin = rowBin;
        context.colBin = colBin;
        context.rowBp = rowBp;
        context.colBp = colBpValues[col];
        context.bpResolution = bpResolution;
        context.rowLocalIndex = row;
        context.colLocalIndex = col;
        final boolean upper = upperTriangle != null ? upperTriangle : rowPx <= colPx;
        rgba[pixelIndex++] = customLayerOutput ? pipelineConfig.evaluateArgb(upper, context, options)
          : pipelineConfig.evaluateSourceArgb(sourceName, upper, context, options);
      }
    }
    image.setRGB(0, 0, columnCount, rowCount, rgba, 0, columnCount);
    return image;
  }

  private double[] sampleGridTrack(Track1DManager tracks, ChunkedFile grid, String trackId,
                                   long start, int count, long resolution, int factor, QueryLengthUnit coordinateUnit) {
    final long first = Math.floorDiv(start, factor);
    final long end = Math.floorDiv(start + count - 1, factor) + 1;
    final var samples = normalizeTrackValues(
      tracks.sampleTrackValues(grid, trackId, first, end, resolution, coordinateUnit),
      Math.toIntExact(end - first));
    if (factor == 1) return samples;
    final var expanded = new double[count];
    for (int i = 0; i < count; i++) expanded[i] = samples[Math.toIntExact(Math.floorDiv(start + i, factor) - first)];
    return expanded;
  }

  private double @NotNull [] normalizeTrackValues(final double[] sampled,
                                                   final int expectedLength) {
    final var safeLength = Math.max(0, expectedLength);
    if (safeLength == 0) {
      return new double[0];
    }
    if (sampled == null || sampled.length == 0) {
      return new double[safeLength];
    }
    if (sampled.length == safeLength) {
      return sampled;
    }
    final var result = new double[safeLength];
    System.arraycopy(sampled, 0, result, 0, Math.min(sampled.length, safeLength));
    return result;
  }

  private @Nullable ru.itmo.ctlab.hict.hict_library.chunkedfile.MatrixQueries.MatrixWithWeights querySecondarySubmatrix(
    final @NotNull ChunkedFile primaryChunkedFile,
    final @Nullable ChunkedFile secondaryChunkedFile,
    final long bpResolution,
    final long startRowPx,
    final long startColPx,
    final long endRowPx,
    final long endColPx
  ) {
    return querySecondarySubmatrix(primaryChunkedFile, secondaryChunkedFile, bpResolution,
      startRowPx, startColPx, endRowPx, endColPx, true);
  }

  private @Nullable ru.itmo.ctlab.hict.hict_library.chunkedfile.MatrixQueries.MatrixWithWeights querySecondarySubmatrix(
    ChunkedFile primaryChunkedFile, @Nullable ChunkedFile secondaryChunkedFile, long bpResolution,
    long startRowPx, long startColPx, long endRowPx, long endColPx, boolean visibleOnly
  ) {
    if (secondaryChunkedFile == null) {
      return null;
    }
    final var exactOrder = secondaryChunkedFile.getResolutionToIndex().get(bpResolution);
    if (exactOrder != null) {
      return visibleOnly ? querySourceSubmatrix(secondaryChunkedFile, ResolutionDescriptor.fromResolutionOrder(exactOrder),
        startRowPx, startColPx, endRowPx, endColPx) : secondaryChunkedFile.matrixQueries().getSubmatrix(
          ResolutionDescriptor.fromResolutionOrder(exactOrder), startRowPx, startColPx, endRowPx, endColPx, false);
    }
    final int nearest = ResolutionSelection.nearestOrder(secondaryChunkedFile.getResolutions(), bpResolution);
    if (nearest < 0) return null;
    return queryProjectedSubmatrix(primaryChunkedFile, ResolutionDescriptor.fromBpResolution(bpResolution, primaryChunkedFile),
      secondaryChunkedFile, ResolutionDescriptor.fromResolutionOrder(nearest), startRowPx, startColPx, endRowPx, endColPx, 1, visibleOnly);
  }

  private @Nullable ru.itmo.ctlab.hict.hict_library.chunkedfile.MatrixQueries.MatrixWithWeights queryProjectedSubmatrix(
    ChunkedFile primary, ResolutionDescriptor grid, ChunkedFile source, ResolutionDescriptor nativeLevel,
    long rowStart, long colStart, long rowEnd, long colEnd, int sampleFactor
  ) {
    return queryProjectedSubmatrix(primary, grid, source, nativeLevel, rowStart, colStart, rowEnd, colEnd, sampleFactor, true);
  }

  private @Nullable ru.itmo.ctlab.hict.hict_library.chunkedfile.MatrixQueries.MatrixWithWeights queryProjectedSubmatrix(
    ChunkedFile primary, ResolutionDescriptor grid, ChunkedFile source, ResolutionDescriptor nativeLevel,
    long rowStart, long colStart, long rowEnd, long colEnd, int sampleFactor, boolean visibleOnly
  ) {
    final long visible = Math.multiplyExact(primary.getContigTree().getLengthInUnits(visibleOnly ? QueryLengthUnit.PIXELS : QueryLengthUnit.BINS, grid), sampleFactor);
    final long firstRow = Math.max(0, rowStart);
    final long firstCol = Math.max(0, colStart);
    final long lastRow = Math.min(visible, rowEnd);
    final long lastCol = Math.min(visible, colEnd);
    if (lastRow <= firstRow || lastCol <= firstCol || isSequenceOnly(source)) return null;
    final var reducer = source.getAlignmentPresenceLevels().contains(source.getResolutions()[nativeLevel.getResolutionOrderInArray()])
      ? ProjectedMatrix.Reducer.PRESENCE : switch (source.getSourceMetadata().units()) {
      case IDENTITY_PERCENT -> ProjectedMatrix.Reducer.IDENTITY;
      case ALIGNMENT_PRESENCE -> ProjectedMatrix.Reducer.PRESENCE;
      default -> ProjectedMatrix.Reducer.COUNTS;
    };
    return ProjectedMatrix.query(projectionGrid(primary, grid, visibleOnly), projectionGrid(source, nativeLevel, visibleOnly),
      source, grid, nativeLevel, firstRow, firstCol, lastRow, lastCol, sampleFactor, reducer, visibleOnly);
  }

  private AssemblyBinGrid projectionGrid(ChunkedFile file, ResolutionDescriptor resolution, boolean visibleOnly) {
    final var tree = file.getContigTree();
    final var lock = tree.getRootLock().readLock();
    lock.lock();
    try {
      synchronized (projectionGrids) {
        final var root = tree.getRoot();
        var cached = projectionGrids.get(file);
        if (cached == null || cached.root() != root) {
          cached = new ProjectionGridCache(root, new LinkedHashMap<>(MAX_PROJECTION_GRIDS_PER_SOURCE, 0.75f, true));
          projectionGrids.put(file, cached);
        }
        final var levels = cached.levels();
        final int order = resolution.getResolutionOrderInArray();
        final var key = new ProjectionGridKey(order, visibleOnly);
        final var existing = levels.get(key);
        if (existing != null) return existing;
        final var grid = new AssemblyBinGrid(file, resolution, visibleOnly);
        if (levels.size() == MAX_PROJECTION_GRIDS_PER_SOURCE) levels.remove(levels.keySet().iterator().next());
        levels.put(key, grid);
        return grid;
      }
    } finally {
      lock.unlock();
    }
  }

  private @Nullable ru.itmo.ctlab.hict.hict_library.chunkedfile.MatrixQueries.MatrixWithWeights querySourceSubmatrix(
    final @NotNull ChunkedFile sourceChunkedFile,
    final @NotNull ResolutionDescriptor resolutionDescriptor,
    final long startRowPx,
    final long startColPx,
    final long endRowPx,
    final long endColPx
  ) {
    final var maxVisiblePixels = sourceChunkedFile.getContigTree().getLengthInUnits(
      QueryLengthUnit.PIXELS,
      resolutionDescriptor
    );
    if (maxVisiblePixels <= 0L) {
      return null;
    }
    final var clampedStartRow = Math.max(0L, Math.min(startRowPx, maxVisiblePixels));
    final var clampedEndRow = Math.max(clampedStartRow, Math.min(endRowPx, maxVisiblePixels));
    final var clampedStartCol = Math.max(0L, Math.min(startColPx, maxVisiblePixels));
    final var clampedEndCol = Math.max(clampedStartCol, Math.min(endColPx, maxVisiblePixels));
    if (clampedEndRow <= clampedStartRow || clampedEndCol <= clampedStartCol) {
      return null;
    }
    try {
      return sourceChunkedFile.matrixQueries().getSubmatrix(
        resolutionDescriptor,
        clampedStartRow,
        clampedStartCol,
        clampedEndRow,
        clampedEndCol,
        true,
        true
      );
    } catch (final RuntimeException ex) {
      log.debug("Failed to query submatrix for requested source window", ex);
      return null;
    }
  }
}
