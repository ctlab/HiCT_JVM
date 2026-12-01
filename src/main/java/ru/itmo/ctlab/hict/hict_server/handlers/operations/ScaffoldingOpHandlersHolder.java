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

package ru.itmo.ctlab.hict.hict_server.handlers.operations;

import ru.itmo.ctlab.hict.hict_server.NoOpenFileException;

import io.vertx.core.Vertx;
import io.vertx.core.json.Json;
import io.vertx.core.shareddata.LocalMap;
import io.vertx.ext.web.Router;
import ru.itmo.ctlab.hict.hict_server.dto.RequestJson;
import lombok.NonNull;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.jetbrains.annotations.NotNull;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.ChunkedFile;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.resolution.ResolutionDescriptor;
import ru.itmo.ctlab.hict.hict_library.domain.QueryLengthUnit;
import ru.itmo.ctlab.hict.hict_server.HandlersHolder;
import ru.itmo.ctlab.hict.hict_server.concurrent.RequestTaskScheduler;
import ru.itmo.ctlab.hict.hict_server.dto.request.scaffolding.*;
import ru.itmo.ctlab.hict.hict_server.dto.response.assembly.CompactAssemblyInfoDTO;
import ru.itmo.ctlab.hict.hict_server.handlers.fileop.FileOpHandlersHolder;
import ru.itmo.ctlab.hict.hict_server.handlers.tiles.TileHandlersHolder;
import ru.itmo.ctlab.hict.hict_server.handlers.util.TileStatisticHolder;
import ru.itmo.ctlab.hict.hict_server.util.shareable.ShareableWrappers;

import java.util.ArrayList;
import java.util.List;

@RequiredArgsConstructor
@Slf4j
public class ScaffoldingOpHandlersHolder extends HandlersHolder {
  final Vertx vertx;

  @Override
  public void addHandlersToRouter(final @NotNull Router router) {
    router.post("/split_contig_at_bp").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) return;
      final var json = RequestJson.requireObject(ctx);
      final SplitContigAtBpRequestDTO request;
      try { request = SplitContigAtBpRequestDTO.fromJSONObject(json); }
      catch (IllegalArgumentException invalid) { ctx.fail(new io.vertx.ext.web.handler.HttpException(400, invalid.getMessage())); return; }
      scheduler.submit(ctx, RequestTaskScheduler.RequestPriority.ASSEMBLY, null, () -> {
        final LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
        final var active = extractAssemblyChunkedFiles(map).activeChunkedFile();
        // The active source defines exact sequence intervals. Reproject the
        // other source from immutable original bins, rather than reusing IDs
        // or snapping the same position to its different resolution pyramid.
        active.scaffoldingOperations().splitContigAtBp(request.contigId(), request.offsetBp());
        final long version = incrementVersionAndResetTileStats(map, active, scheduler);
        return CompactAssemblyInfoDTO.response(active, version, json.getValue("assemblyFormat"));
      }, dto -> ctx.response().end(Json.encodeToBuffer(dto)));
    });
    router.post("/reverse_selection_range").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      final var requestJSON = RequestJson.requireObject(ctx);

      final @NotNull @NonNull var request = ReverseSelectionRangeRequestDTO.fromJSONObject(requestJSON);

      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.ASSEMBLY,
        null,
        () -> {
          final @NotNull @NonNull LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
          log.debug("Got map");
          final var chunkedFiles = extractAssemblyChunkedFiles(map);
          final var chunkedFile = chunkedFiles.activeChunkedFile();
          log.debug("Got ChunkedFile from map");

          validateRanges(chunkedFiles, request.startBP(), request.endBP(), null);
          if (request.exactContig()) {
            for (final var file : chunkedFiles.operationOrder()) {
              file.scaffoldingOperations().validateExactContig(request.startBP(), request.endBP());
            }
          }
          for (final var file : chunkedFiles.operationOrder()) {
            file.scaffoldingOperations().reverseSelectionRangeBp(request.startBP(), request.endBP(), request.exactContig());
          }
          final var newVersion = incrementVersionAndResetTileStats(map, chunkedFile, scheduler);
          return CompactAssemblyInfoDTO.response(chunkedFile, newVersion, requestJSON.getValue("assemblyFormat"));
        },
        dto -> ctx.response().end(Json.encodeToBuffer(dto))
      );
    });
    router.post("/move_selection_range").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      final var requestJSON = RequestJson.requireObject(ctx);

      final @NotNull @NonNull var request = MoveSelectionRangeRequestDTO.fromJSONObject(requestJSON);

      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.ASSEMBLY,
        null,
        () -> {
          final @NotNull @NonNull LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
          log.debug("Got map");
          final var chunkedFiles = extractAssemblyChunkedFiles(map);
          final var chunkedFile = chunkedFiles.activeChunkedFile();
          log.debug("Got ChunkedFile from map");

          validateRanges(chunkedFiles, request.startBP(), request.endBP(), request.targetStartBP());
          if (request.exactContig()) {
            for (final var file : chunkedFiles.operationOrder()) {
              file.scaffoldingOperations().validateExactContig(request.startBP(), request.endBP());
            }
          }
          for (final var file : chunkedFiles.operationOrder()) {
            file.scaffoldingOperations().moveSelectionRangeBp(
              request.startBP(), request.endBP(), request.targetStartBP(), request.exactContig());
          }
          final var newVersion = incrementVersionAndResetTileStats(map, chunkedFile, scheduler);
          return CompactAssemblyInfoDTO.response(chunkedFile, newVersion, requestJSON.getValue("assemblyFormat"));
        },
        dto -> ctx.response().end(Json.encodeToBuffer(dto))
      );
    });
    router.post("/split_contig_at_bin").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      final var requestJSON = RequestJson.requireObject(ctx);

      final @NotNull @NonNull var request = SplitContigRequestDTO.fromJSONObject(requestJSON);

      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.ASSEMBLY,
        null,
        () -> {
          final @NotNull @NonNull LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
          log.debug("Got map");
          final var chunkedFiles = extractAssemblyChunkedFiles(map);
          final var chunkedFile = chunkedFiles.activeChunkedFile();
          log.debug("Got ChunkedFile from map");

          final var splitPositionBp = resolveSplitPositionBp(chunkedFiles, request.splitPx(), request.bpResolution());
          if (chunkedFiles.operationOrder().size() > 1) {
            for (final var file : chunkedFiles.operationOrder()) file.scaffoldingOperations().validateBinSplit(splitPositionBp);
          }
          for (final var file : chunkedFiles.operationOrder()) {
            file.scaffoldingOperations().splitContigAtBin(splitPositionBp, ResolutionDescriptor.fromResolutionOrder(0), QueryLengthUnit.BASE_PAIRS);
          }
          final var newVersion = incrementVersionAndResetTileStats(map, chunkedFile, scheduler);
          return CompactAssemblyInfoDTO.response(chunkedFile, newVersion, requestJSON.getValue("assemblyFormat"));
        },
        dto -> ctx.response().end(Json.encodeToBuffer(dto))
      );
    });
    router.post("/group_contigs_into_scaffold").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      final var requestJSON = RequestJson.requireObject(ctx);

      final @NotNull @NonNull var request = ScaffoldRegionRequestDTO.fromJSONObject(requestJSON);

      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.ASSEMBLY,
        null,
        () -> {
          final @NotNull @NonNull LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
          log.debug("Got map");
          final var chunkedFiles = extractAssemblyChunkedFiles(map);
          final var chunkedFile = chunkedFiles.activeChunkedFile();
          log.debug("Got ChunkedFile from map");

          validateRanges(chunkedFiles, request.startBP(), request.endBP(), null);
          for (final var file : chunkedFiles.operationOrder()) {
            file.scaffoldingOperations().scaffoldRegion(request.startBP(), request.endBP(), ResolutionDescriptor.fromResolutionOrder(0), QueryLengthUnit.BASE_PAIRS, null);
          }
          final var newVersion = incrementVersionAndResetTileStats(map, chunkedFile, scheduler);
          return CompactAssemblyInfoDTO.response(chunkedFile, newVersion, requestJSON.getValue("assemblyFormat"));
        },
        dto -> ctx.response().end(Json.encodeToBuffer(dto))
      );
    });
    router.post("/ungroup_contigs_from_scaffold").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      final var requestJSON = RequestJson.requireObject(ctx);

      final @NotNull @NonNull var request = UnscaffoldRegionRequestDTO.fromJSONObject(requestJSON);

      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.ASSEMBLY,
        null,
        () -> {
          final @NotNull @NonNull LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
          log.debug("Got map");
          final var chunkedFiles = extractAssemblyChunkedFiles(map);
          final var chunkedFile = chunkedFiles.activeChunkedFile();
          log.debug("Got ChunkedFile from map");

          validateRanges(chunkedFiles, request.startBP(), request.endBP(), null);
          for (final var file : chunkedFiles.operationOrder()) {
            file.scaffoldingOperations().unscaffoldRegion(request.startBP(), request.endBP(), ResolutionDescriptor.fromResolutionOrder(0), QueryLengthUnit.BASE_PAIRS);
          }
          final var newVersion = incrementVersionAndResetTileStats(map, chunkedFile, scheduler);
          return CompactAssemblyInfoDTO.response(chunkedFile, newVersion, requestJSON.getValue("assemblyFormat"));
        },
        dto -> ctx.response().end(Json.encodeToBuffer(dto))
      );
    });
    router.post("/unscaffold_all").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) return;
      final var requestJSON = RequestJson.requireObject(ctx);
      scheduler.submit(ctx, RequestTaskScheduler.RequestPriority.ASSEMBLY, null, () -> {
        final LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
        final var files = extractAssemblyChunkedFiles(map);
        for (var file : files.operationOrder()) file.scaffoldingOperations().unscaffoldAll();
        final var version = incrementVersionAndResetTileStats(map, files.activeChunkedFile(), scheduler);
        return CompactAssemblyInfoDTO.response(files.activeChunkedFile(), version, requestJSON.getValue("assemblyFormat"));
      }, dto -> ctx.response().end(Json.encodeToBuffer(dto)));
    });
    router.post("/move_selection_to_debris").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      final var requestJSON = RequestJson.requireObject(ctx);

      final @NotNull @NonNull var request = MoveSelectionToDebrisRequestDTO.fromJSONObject(requestJSON);

      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.ASSEMBLY,
        null,
        () -> {
          final @NotNull @NonNull LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
          log.debug("Got map");
          final var chunkedFiles = extractAssemblyChunkedFiles(map);
          final var chunkedFile = chunkedFiles.activeChunkedFile();
          log.debug("Got ChunkedFile from map");

          validateRanges(chunkedFiles, request.startBP(), request.endBP(), null);
          for (final var file : chunkedFiles.operationOrder()) {
            file.scaffoldingOperations().moveRegionToDebris(request.startBP(), request.endBP(), ResolutionDescriptor.fromResolutionOrder(0), QueryLengthUnit.BASE_PAIRS);
          }
          final var newVersion = incrementVersionAndResetTileStats(map, chunkedFile, scheduler);
          return CompactAssemblyInfoDTO.response(chunkedFile, newVersion, requestJSON.getValue("assemblyFormat"));
        },
        dto -> ctx.response().end(Json.encodeToBuffer(dto))
      );
    });
  }

  private AssemblyChunkedFiles extractAssemblyChunkedFiles(final @NotNull LocalMap<String, Object> map) {
    final var activeSource = String.valueOf(map.getOrDefault("assemblyInfoSource", "PRIMARY"));
    final var primaryWrapper = (ShareableWrappers.ChunkedFileWrapper) map.get("chunkedFile");
    final var secondaryWrapper = (ShareableWrappers.ChunkedFileWrapper) map.get("chunkedFileSecondary");

    final ChunkedFile activeChunkedFile;
    final var operationOrder = new ArrayList<ChunkedFile>();
    if ("SECONDARY".equalsIgnoreCase(activeSource)) {
      if (secondaryWrapper == null) {
        throw new IllegalStateException("Secondary source is not attached");
      }
      activeChunkedFile = secondaryWrapper.getChunkedFile();
      if (primaryWrapper != null) {
        operationOrder.add(primaryWrapper.getChunkedFile());
      }
      operationOrder.add(activeChunkedFile);
    } else {
      if (primaryWrapper == null) {
        throw new NoOpenFileException("Open a Hi-C file before using scaffolding operations");
      }
      activeChunkedFile = primaryWrapper.getChunkedFile();
      if (secondaryWrapper != null) {
        operationOrder.add(secondaryWrapper.getChunkedFile());
      }
      operationOrder.add(activeChunkedFile);
    }
    return new AssemblyChunkedFiles(activeChunkedFile, List.copyOf(operationOrder));
  }

  private static void validateRanges(AssemblyChunkedFiles files, long startBp, long endBp, Long moveTargetBp) {
    final var bp = ResolutionDescriptor.fromResolutionOrder(0);
    for (final var file : files.operationOrder()) {
      file.scaffoldingOperations().validateRange(startBp, endBp, bp, QueryLengthUnit.BASE_PAIRS);
      if (moveTargetBp != null && (moveTargetBp < 0 ||
        moveTargetBp > file.getContigTree().getLengthInUnits(QueryLengthUnit.BASE_PAIRS, bp))) {
        throw new IllegalArgumentException("Move target must be within the assembly");
      }
    }
  }

  private long resolveSplitPositionBp(final @NotNull AssemblyChunkedFiles chunkedFiles,
                                      final long splitPx,
                                      final long bpResolution) {
    final var file = chunkedFiles.activeChunkedFile();
    final var order = file.getResolutionToIndex().get(bpResolution);
    if (bpResolution <= 0 || order == null) {
      throw new IllegalArgumentException("Split resolution is unavailable in the active map");
    }
    final var resolution = ResolutionDescriptor.fromResolutionOrder(order);
    if (splitPx <= 0 || splitPx >= file.getContigTree().getLengthInUnits(QueryLengthUnit.PIXELS, resolution)) {
      throw new IllegalArgumentException("Split position must be inside the assembly");
    }
    return file.convertUnits(splitPx, resolution, QueryLengthUnit.PIXELS,
      ResolutionDescriptor.fromResolutionOrder(0), QueryLengthUnit.BASE_PAIRS);
  }

  private long incrementVersionAndResetTileStats(final @NotNull LocalMap<String, Object> map,
                                                 final @NotNull ChunkedFile chunkedFile,
                                                 final @NotNull RequestTaskScheduler scheduler) {
    final var stats = (TileStatisticHolder) map.get("TileStatisticHolder");
    if (stats == null) {
      throw new NoOpenFileException("Tile statistics is not present in the local map, maybe the file is not yet opened?");
    }
    FileOpHandlersHolder.synchronizeOverlayAssemblyForSharedState(map);
    final var newStats = TileStatisticHolder.resetRangesWithIncrementedVersion(stats, maxOpenSourceResolutionCount(map, chunkedFile));
    map.put("TileStatisticHolder", newStats);
    TileHandlersHolder.clearExpectedProfileCache(map);
    scheduler.bumpAssemblyGeneration();
    final var trackManagerWrapper = (ShareableWrappers.Track1DManagerWrapper) map.get("Track1DManager");
    if (trackManagerWrapper != null) {
      trackManagerWrapper.getTrack1DManager().invalidateInMemoryCache();
    }
    return newStats.versionCounter().get();
  }

  private int maxOpenSourceResolutionCount(final @NotNull LocalMap<String, Object> map,
                                           final @NotNull ChunkedFile fallbackChunkedFile) {
    var resolutionCount = fallbackChunkedFile.getResolutions().length;
    final var primaryWrapper = (ShareableWrappers.ChunkedFileWrapper) map.get("chunkedFile");
    if (primaryWrapper != null) {
      resolutionCount = Math.max(resolutionCount, primaryWrapper.getChunkedFile().getResolutions().length);
    }
    final var secondaryWrapper = (ShareableWrappers.ChunkedFileWrapper) map.get("chunkedFileSecondary");
    if (secondaryWrapper != null) {
      resolutionCount = Math.max(resolutionCount, secondaryWrapper.getChunkedFile().getResolutions().length);
    }
    return resolutionCount;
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

  private record AssemblyChunkedFiles(@NotNull ChunkedFile activeChunkedFile,
                                      @NotNull List<ChunkedFile> operationOrder) {
  }
}
