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

package ru.itmo.ctlab.hict.hict_server.handlers.names;

import ru.itmo.ctlab.hict.hict_server.dto.RequestJson;

import ru.itmo.ctlab.hict.hict_server.NoOpenFileException;

import io.vertx.core.Vertx;
import io.vertx.core.json.Json;
import io.vertx.core.shareddata.LocalMap;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.handler.HttpException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.jetbrains.annotations.NotNull;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.ChunkedFile;
import ru.itmo.ctlab.hict.hict_library.domain.ContigDescriptor;
import ru.itmo.ctlab.hict.hict_server.HandlersHolder;
import ru.itmo.ctlab.hict.hict_server.concurrent.RequestTaskScheduler;
import ru.itmo.ctlab.hict.hict_server.dto.request.names.ImportNameMappingRequestDTO;
import ru.itmo.ctlab.hict.hict_server.dto.request.names.RenameContigRequestDTO;
import ru.itmo.ctlab.hict.hict_server.dto.request.names.RenameScaffoldRequestDTO;
import ru.itmo.ctlab.hict.hict_server.dto.response.assembly.AssemblyInfoDTO;
import ru.itmo.ctlab.hict.hict_server.dto.response.assembly.AssemblyInfoWithVersionDTO;
import ru.itmo.ctlab.hict.hict_server.dto.response.names.NameMappingDTO;
import ru.itmo.ctlab.hict.hict_server.handlers.util.TileStatisticHolder;
import ru.itmo.ctlab.hict.hict_server.util.shareable.ShareableWrappers;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;

@RequiredArgsConstructor
@Slf4j
public class NameMappingHandlersHolder extends HandlersHolder {
  private final Vertx vertx;

  @Override
  public void addHandlersToRouter(final @NotNull Router router) {
    router.post("/names/contig").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      final var request = RenameContigRequestDTO.fromJSONObject(RequestJson.requireObject(ctx));
      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.ASSEMBLY,
        null,
        () -> {
          final var chunkedFile = extractChunkedFile();
          final var newName = normalizeName(request.newName());
          validateContigRename(chunkedFile, request.contigId(), newName);
          chunkedFile.setContigNameOverride(request.contigId(), newName);
          final var newVersion = incrementVersionAndResetTileStats(chunkedFile, scheduler);
          return new AssemblyInfoWithVersionDTO(AssemblyInfoDTO.generateFromChunkedFile(chunkedFile), newVersion);
        },
        dto -> ctx.response().end(Json.encode(dto))
      );
    });

    router.post("/names/scaffold").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      final var request = RenameScaffoldRequestDTO.fromJSONObject(RequestJson.requireObject(ctx));
      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.ASSEMBLY,
        null,
        () -> {
          final var chunkedFile = extractChunkedFile();
          final var newName = normalizeName(request.newName());
          validateScaffoldRename(chunkedFile, request.scaffoldId(), newName);
          chunkedFile.setScaffoldNameOverride(request.scaffoldId(), newName);
          final var newVersion = incrementVersionAndResetTileStats(chunkedFile, scheduler);
          return new AssemblyInfoWithVersionDTO(AssemblyInfoDTO.generateFromChunkedFile(chunkedFile), newVersion);
        },
        dto -> ctx.response().end(Json.encode(dto))
      );
    });

    router.get("/names/export").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.EXPORT,
        RequestTaskScheduler.CancellationDomain.EXPORT,
        () -> {
          final var chunkedFile = extractChunkedFile();
          final var contigs = chunkedFile.getContigTree().getOrderedContigList().stream().map(tuple ->
            new NameMappingDTO.ContigNameMappingDTO(
              tuple.descriptor().getContigId(),
              chunkedFile.getContigOriginalName(tuple.descriptor().getContigId()),
              chunkedFile.getContigDisplayName(tuple.descriptor().getContigId())
            )
          ).toList();
          final var scaffolds = chunkedFile.getScaffoldTree().getScaffoldList().stream().map(tuple ->
            new NameMappingDTO.ScaffoldNameMappingDTO(
              tuple.scaffoldDescriptor().scaffoldId(),
              tuple.scaffoldDescriptor().scaffoldName(),
              chunkedFile.getScaffoldNameOverrides().getOrDefault(tuple.scaffoldDescriptor().scaffoldId(), tuple.scaffoldDescriptor().scaffoldName())
            )
          ).toList();
          return new NameMappingDTO(contigs, scaffolds);
        },
        dto -> ctx.response().end(Json.encode(dto)),
        () -> ctx.response().end(Json.encode(new NameMappingDTO(java.util.List.of(), java.util.List.of())))
      );
    });

    router.post("/names/import").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      final var request = ImportNameMappingRequestDTO.fromJSONObject(RequestJson.requireObject(ctx));
      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.ASSEMBLY,
        null,
        () -> {
          final var chunkedFile = extractChunkedFile();

          final Map<Integer, String> contigUpdates = new HashMap<>();
          request.contigs().forEach(entry -> contigUpdates.put(entry.contigId(), normalizeName(entry.name())));
          final Map<Long, String> scaffoldUpdates = new HashMap<>();
          request.scaffolds().forEach(entry -> scaffoldUpdates.put(entry.scaffoldId(), normalizeName(entry.name())));

          validateContigMappingImport(chunkedFile, contigUpdates);
          validateScaffoldMappingImport(chunkedFile, scaffoldUpdates);

          contigUpdates.forEach(chunkedFile::setContigNameOverride);
          scaffoldUpdates.forEach(chunkedFile::setScaffoldNameOverride);

          final var newVersion = incrementVersionAndResetTileStats(chunkedFile, scheduler);
          return new AssemblyInfoWithVersionDTO(AssemblyInfoDTO.generateFromChunkedFile(chunkedFile), newVersion);
        },
        dto -> ctx.response().end(Json.encode(dto))
      );
    });
  }

  private ChunkedFile extractChunkedFile() {
    final @NotNull LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
    final var chunkedFileWrapper = ((ShareableWrappers.ChunkedFileWrapper) (map.get("chunkedFile")));
    if (chunkedFileWrapper == null) {
      throw new NoOpenFileException("Chunked file is not present in the local map, maybe the file is not yet opened?");
    }
    return chunkedFileWrapper.getChunkedFile();
  }

  private long incrementVersionAndResetTileStats(final @NotNull ChunkedFile chunkedFile,
                                                 final @NotNull RequestTaskScheduler scheduler) {
    final @NotNull LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
    final var stats = (TileStatisticHolder) map.get("TileStatisticHolder");
    if (stats == null) {
      throw new NoOpenFileException("Tile statistics is not present in the local map, maybe the file is not yet opened?");
    }
    final var newStats = TileStatisticHolder.resetRangesWithIncrementedVersion(stats, chunkedFile.getResolutions().length);
    map.put("TileStatisticHolder", newStats);
    scheduler.bumpAssemblyGeneration();
    final var trackManagerWrapper = (ShareableWrappers.Track1DManagerWrapper) map.get("Track1DManager");
    if (trackManagerWrapper != null) {
      trackManagerWrapper.getTrack1DManager().invalidateInMemoryCache();
    }
    return newStats.versionCounter().get();
  }

  private RequestTaskScheduler getScheduler(final @NotNull io.vertx.ext.web.RoutingContext ctx) {
    final @NotNull LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
    final var wrapper = (ShareableWrappers.RequestTaskSchedulerWrapper) map.get(RequestTaskScheduler.LOCAL_MAP_KEY);
    if (wrapper == null) {
      ctx.fail(new IllegalStateException("Request scheduler is not initialized"));
      return null;
    }
    return wrapper.getRequestTaskScheduler();
  }

  private static @NotNull String normalizeName(final String name) {
    if (name == null) {
      return "";
    }
    final var normalized = name.trim();
    try { ChunkedFile.validateDisplayName(normalized); }
    catch (IllegalArgumentException invalid) { throw new io.vertx.ext.web.handler.HttpException(400, invalid.getMessage()); }
    return normalized;
  }

  static void validateContigRename(final @NotNull ChunkedFile chunkedFile, final int contigId, final @NotNull String newName) {
    final var contigs = chunkedFile.getContigTree().getOrderedContigList();
    if (contigs.stream()
      .noneMatch(tuple -> tuple.descriptor().getContigId() == contigId))
      throw new HttpException(404, "Contig ID " + contigId + " is no longer in the assembly.");
    if (newName.isBlank()) {
      return;
    }
    for (final var tuple : contigs) {
      final var conflict = tuple.descriptor();
      if (conflict.getContigId() != contigId && newName.equals(chunkedFile.getContigDisplayName(conflict.getContigId()))) {
        throw duplicateName("contig", newName, contigLocus(conflict));
      }
    }
  }

  static void validateScaffoldRename(final @NotNull ChunkedFile chunkedFile, final long scaffoldId, final @NotNull String newName) {
    try {
      chunkedFile.getScaffoldOriginalName(scaffoldId);
    } catch (IllegalArgumentException unknown) {
      throw new HttpException(404, unknown.getMessage());
    }
    if (newName.isBlank()) {
      return;
    }
    final var overrides = chunkedFile.getScaffoldNameOverrides();
    for (final var tuple : chunkedFile.getScaffoldTree().getScaffoldList()) {
      final var conflict = tuple.scaffoldDescriptor();
      if (conflict.scaffoldId() != scaffoldId && newName.equals(overrides.getOrDefault(conflict.scaffoldId(), conflict.scaffoldName()))) {
        final var borders = tuple.scaffoldBordersBP();
        throw duplicateName("scaffold", newName, scaffoldLocus(chunkedFile, borders.startBP(), borders.endBP()));
      }
    }
  }

  private static DuplicateNameException duplicateName(String kind, String name, String locus) {
    final var entity = Character.toUpperCase(kind.charAt(0)) + kind.substring(1);
    return new DuplicateNameException("The name " + name + " is already used by another " + kind + " (" + locus + "). "
      + "Rename that one first, for example to a temporary name.\nTechnical detail: " + entity
      + " name must be unique. Name '" + name + "' already exists.");
  }

  public static final class DuplicateNameException extends IllegalArgumentException {
    private DuplicateNameException(String message) {
      super(message);
    }
  }

  private static String contigLocus(ContigDescriptor contig) {
    final long start = contig.getOffsetInSourceFASTA();
    return formatLocus(contig.getContigNameInSourceFASTA(), start, start + contig.getLengthBp());
  }

  private static String scaffoldLocus(ChunkedFile file, long start, long end) {
    long position = 0;
    for (final var tuple : file.getContigTree().getOrderedContigList()) {
      final var contig = tuple.descriptor();
      final long next = position + contig.getLengthBp();
      if (position == start && next == end) return contigLocus(contig);
      if (next >= end) break;
      position = next;
    }
    return formatLocus("assembly", start, end);
  }

  private static String formatLocus(String sequence, long start, long end) {
    return end - start >= 100_000
      ? String.format(Locale.ROOT, "%s, %.1f–%.1f Mb", sequence, start / 1_000_000.0, end / 1_000_000.0)
      : String.format(Locale.ROOT, "%s, %,d–%,d bp", sequence, start + 1, end);
  }

  private void validateContigMappingImport(final @NotNull ChunkedFile chunkedFile, final @NotNull Map<Integer, String> updates) {
    final var finalNames = new HashMap<Integer, String>();
    chunkedFile.getContigTree().getOrderedContigList().forEach(tuple -> {
      var id = tuple.descriptor().getContigId();
      finalNames.put(id, chunkedFile.getContigDisplayName(id));
    });
    for (var id : updates.keySet()) {
      if (!finalNames.containsKey(id))
        throw new io.vertx.ext.web.handler.HttpException(404, "Contig ID " + id + " is no longer in the assembly.");
    }
    updates.forEach((id, name) -> finalNames.put(id, name.isBlank() ? chunkedFile.getContigOriginalName(id) : name));
    final var seen = new HashSet<String>();
    for (final var name : finalNames.values()) {
      if (!seen.add(name)) {
        throw new io.vertx.ext.web.handler.HttpException(400, "Contig name must be unique. Duplicate name '" + name + "' in import.");
      }
    }
  }

  private void validateScaffoldMappingImport(final @NotNull ChunkedFile chunkedFile, final @NotNull Map<Long, String> updates) {
    final var finalNames = new HashMap<Long, String>();
    chunkedFile.getScaffoldTree().getScaffoldList().forEach(tuple -> finalNames.put(tuple.scaffoldDescriptor().scaffoldId(), chunkedFile.getScaffoldNameOverrides().getOrDefault(tuple.scaffoldDescriptor().scaffoldId(), tuple.scaffoldDescriptor().scaffoldName())));
    updates.forEach((id, name) -> finalNames.put(id, name.isBlank() ? chunkedFile.getScaffoldOriginalName(id) : name));
    final var seen = new HashSet<String>();
    for (final var name : finalNames.values()) {
      if (!seen.add(name)) {
        throw new io.vertx.ext.web.handler.HttpException(400, "Scaffold name must be unique. Duplicate name '" + name + "' in import.");
      }
    }
  }
}
