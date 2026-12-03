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

package ru.itmo.ctlab.hict.hict_server.handlers.files;

import static ru.itmo.ctlab.hict.hict_server.handlers.conversion.ConversionHandlersHolder.UPLOAD_DIRECTORY_NAME;

import io.vertx.core.Vertx;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;
import io.vertx.core.shareddata.LocalMap;
import io.vertx.ext.web.Router;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.jetbrains.annotations.NotNull;
import ru.itmo.ctlab.hict.hict_server.HandlersHolder;
import ru.itmo.ctlab.hict.hict_server.concurrent.RequestTaskScheduler;
import ru.itmo.ctlab.hict.hict_server.jobs.JobArtifacts;
import ru.itmo.ctlab.hict.hict_server.tracks.Track1DManager;
import ru.itmo.ctlab.hict.hict_server.util.cache.FileFingerprintService;
import ru.itmo.ctlab.hict.hict_server.util.cache.MatrixConversionCacheManager;
import ru.itmo.ctlab.hict.hict_server.util.shareable.ShareableWrappers;

import java.io.IOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

@RequiredArgsConstructor
@Slf4j
public class FSHandlersHolder extends HandlersHolder {
  private final Vertx vertx;
  private final FileFingerprintService fingerprintService = new FileFingerprintService();
  private static final Pattern RUNTIME_COMPONENT = Pattern.compile(
    "(?:(?:nativelib-loader_|hict-jhdf5-native-(?:archive-)?|hict-native-processing-|hict-hic-pipeline-|"
      + "hict-hictk-load-pipeline-|hict-mcool-pyramid-pipeline-|hict-hict-to-mcool-)[0-9]+"
      + "|hict-jhdf5-native-resource-[0-9]+\\.tar\\.gz|hict-current-assembly-[0-9]+\\.agp)");
  private static final List<String> FASTA_SUFFIXES = List.of(
    ".fasta", ".fa", ".fna", ".fas",
    ".fasta.gz", ".fa.gz", ".fna.gz", ".fas.gz"
  );
  private static final List<String> CONVERTIBLE_MATRIX_SUFFIXES = List.of(
    ".hic", ".cool", ".mcool",
    ".matrix", ".matrix.gz", ".matrix.xz", ".matrix.zst", ".matrix.zstd", ".matrix.bz2",
    ".coo", ".coo.gz", ".coo.xz", ".coo.zst", ".coo.zstd", ".coo.bz2",
    ".coo.tsv", ".coo.tsv.gz", ".coo.tsv.xz", ".coo.tsv.zst", ".coo.tsv.zstd", ".coo.tsv.bz2",
    ".coo.csv", ".coo.csv.gz", ".coo.csv.xz", ".coo.csv.zst", ".coo.csv.zstd", ".coo.csv.bz2",
    ".tsv", ".tsv.gz", ".tsv.xz", ".tsv.zst", ".tsv.zstd", ".tsv.bz2",
    ".csv", ".csv.gz", ".csv.xz", ".csv.zst", ".csv.zstd", ".csv.bz2",
    ".bg2", ".bg2.gz", ".bg2.xz", ".bg2.zst", ".bg2.zstd", ".bg2.bz2",
    ".bedgraph2", ".bedgraph2.gz", ".bedgraph2.xz", ".bedgraph2.zst", ".bedgraph2.zstd", ".bedgraph2.bz2",
    ".bedpe", ".bedpe.gz", ".bedpe.xz", ".bedpe.zst", ".bedpe.zstd", ".bedpe.bz2",
    ".pairs", ".pairs.gz", ".pairs.bgz", ".pairs.xz", ".pairs.zst", ".pairs.zstd", ".pairs.bz2",
    ".validpairs", ".validpairs.gz", ".validpairs.xz", ".validpairs.zst", ".validpairs.zstd", ".validpairs.bz2"
  );

  @Override
  public void addHandlersToRouter(final @NotNull Router router) {
    router.post("/list_files").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.UI_UX,
        null,
        () -> {
          final var dataDirectoryWrapper = (ShareableWrappers.PathWrapper) vertx.sharedData().getLocalMap("hict_server").get("dataDirectory");
          if (dataDirectoryWrapper == null) {
            throw new RuntimeException("Data directory is not present in local map");
          }
          final var dataDirectory = dataDirectoryWrapper.getPath();

          return listRegularFiles(dataDirectory).stream()
            .map(dataDirectory::relativize)
            .map(Object::toString)
            .collect(Collectors.toList());
        },
        files -> ctx.response().putHeader("content-type", "application/json").end(Json.encode(files))
      );
    });

    router.post("/list_files_detailed").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.UI_UX,
        null,
        () -> {
          final var dataDirectoryWrapper = (ShareableWrappers.PathWrapper) vertx.sharedData().getLocalMap("hict_server").get("dataDirectory");
          if (dataDirectoryWrapper == null) {
            throw new RuntimeException("Data directory is not present in local map");
          }
          final var dataDirectory = dataDirectoryWrapper.getPath();
          return listRegularFiles(dataDirectory).stream()
            .map(path -> toDetailedFileEntry(dataDirectory, path))
            .sorted(Comparator.comparing(FileEntry::path))
            .toList();
        },
        files -> ctx.response().putHeader("content-type", "application/json").end(Json.encode(files))
      );
    });

    router.post("/list_directory").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.UI_UX,
        null,
        () -> {
          final var request = ctx.body() != null && ctx.body().asJsonObject() != null
            ? ctx.body().asJsonObject()
            : new JsonObject();
          final var directory = request.getString("directory", "");
          final var dataDirectory = dataDirectory();
          return listDirectoryEntries(dataDirectory, directory, request.getBoolean("trackPicker", false));
        },
        entries -> ctx.response().putHeader("content-type", "application/json").end(Json.encode(entries))
      );
    });

    router.post("/list_agp_files").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.UI_UX,
        null,
        () -> {
          final var dataDirectoryWrapper = (ShareableWrappers.PathWrapper) vertx.sharedData().getLocalMap("hict_server").get("dataDirectory");
          if (dataDirectoryWrapper == null) {
            throw new RuntimeException("Data directory is not present in local map");
          }
          final var dataDirectory = dataDirectoryWrapper.getPath();

          return listRegularFiles(dataDirectory).stream()
            .map(dataDirectory::relativize)
            .map(Object::toString)
            .filter(p -> p.toLowerCase().endsWith(".agp"))
            .collect(Collectors.toList());
        },
        files -> ctx.response().putHeader("content-type", "application/json").end(Json.encode(files))
      );
    });

    router.post("/list_fasta_files").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.UI_UX,
        null,
        () -> {
          final var dataDirectoryWrapper = (ShareableWrappers.PathWrapper) vertx.sharedData().getLocalMap("hict_server").get("dataDirectory");
          if (dataDirectoryWrapper == null) {
            throw new RuntimeException("Data directory is not present in local map");
          }
          final var dataDirectory = dataDirectoryWrapper.getPath();

          return listRegularFiles(dataDirectory).stream()
            .map(dataDirectory::relativize)
            .map(Object::toString)
            .filter(FSHandlersHolder::isFastaFilename)
            .collect(Collectors.toList());
        },
        files -> ctx.response().putHeader("content-type", "application/json").end(Json.encode(files))
      );
    });

    router.post("/list_coolers").handler(this::handleConvertibleMatrixList);
    router.post("/list_convertible_matrices").handler(this::handleConvertibleMatrixList);

    router.post("/resolve_matrix_source").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.UI_UX,
        null,
        () -> {
          final var request = ctx.body() != null && ctx.body().asJsonObject() != null
            ? ctx.body().asJsonObject()
            : new JsonObject();
          final var filename = request.getString("filename");
          if (filename == null || filename.isBlank()) {
            throw new IllegalArgumentException("filename is required");
          }
          final var requireResolutionPyramid = request.getBoolean("buildResolutionPyramid", false);
          final var requireBalancedInputCooler = request.getBoolean("balanceInputCoolers", false);
          return cacheManager().resolveOpenPath(filename, requireResolutionPyramid, requireBalancedInputCooler).toJson();
        },
        response -> ctx.response().putHeader("content-type", "application/json").end(response.encode())
      );
    });

    router.post("/cache/drop_all").handler(ctx -> {
      final var scheduler = getScheduler(ctx);
      if (scheduler == null) {
        return;
      }
      scheduler.submit(
        ctx,
        RequestTaskScheduler.RequestPriority.ASSEMBLY,
        null,
        () -> {
          final var cacheManager = cacheManager();
          final var matrixDeleted = cacheManager.dropAllMetadata();
          final var processedDirectory = processedDirectory();
          final var trackPrecomputeDir = processedDirectory.resolve("track_precompute");
          final var trackDeleted = deleteRecursively(trackPrecomputeDir);
          final @NotNull LocalMap<String, Object> map = vertx.sharedData().getLocalMap("hict_server");
          final var trackManagerWrapper = (ShareableWrappers.Track1DManagerWrapper) map.get("Track1DManager");
          if (trackManagerWrapper != null) {
            final Track1DManager manager = trackManagerWrapper.getTrack1DManager();
            manager.invalidateInMemoryCache();
            manager.clearPrecomputeStatus();
          }
          return new JsonObject()
            .put("status", "dropped")
            .put("matrixMetadataDeleted", matrixDeleted)
            .put("trackCacheEntriesDeleted", trackDeleted);
        },
        response -> ctx.response().putHeader("content-type", "application/json").end(response.encode())
      );
    });
  }

  private void handleConvertibleMatrixList(final @NotNull io.vertx.ext.web.RoutingContext ctx) {
    final var scheduler = getScheduler(ctx);
    if (scheduler == null) {
      return;
    }
    scheduler.submit(
      ctx,
      RequestTaskScheduler.RequestPriority.UI_UX,
      null,
      () -> {
        final var dataDirectoryWrapper = (ShareableWrappers.PathWrapper) vertx.sharedData().getLocalMap("hict_server").get("dataDirectory");
        if (dataDirectoryWrapper == null) {
          throw new RuntimeException("Data directory is not present in local map");
        }
        final var dataDirectory = dataDirectoryWrapper.getPath();

        return listRegularFiles(dataDirectory).stream()
          .map(dataDirectory::relativize)
          .map(Object::toString)
          .filter(FSHandlersHolder::isConvertibleMatrixFilename)
          .collect(Collectors.toList());
      },
      files -> ctx.response().putHeader("content-type", "application/json").end(Json.encode(files))
    );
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

  private static boolean isFastaFilename(final @NotNull String path) {
    final var lowered = path.toLowerCase();
    return FASTA_SUFFIXES.stream().anyMatch(lowered::endsWith);
  }

  private static boolean isConvertibleMatrixFilename(final @NotNull String path) {
    final var lowered = path.toLowerCase();
    return CONVERTIBLE_MATRIX_SUFFIXES.stream().anyMatch(lowered::endsWith);
  }

  private static @NotNull List<Path> listRegularFiles(final @NotNull Path dataDirectory) {
    final var files = new ArrayList<Path>();
    try {
      // A configured data root may itself be a symlink. Resolve that root
      // without following directory symlinks inside it during discovery.
      final var discoveryRoot = dataDirectory.toRealPath();
      final var exclusions = new DiscoveryExclusions(discoveryRoot,
        discoveryRoot.resolve(UPLOAD_DIRECTORY_NAME), realPathIfAvailable(configuredRuntimeDirectory()));
      Files.walkFileTree(discoveryRoot, new SimpleFileVisitor<>() {
        @Override
        public @NotNull FileVisitResult preVisitDirectory(final @NotNull Path dir,
                                                          final @NotNull BasicFileAttributes attrs) {
          if (!dir.equals(discoveryRoot) && exclusions.contains(dir)) return FileVisitResult.SKIP_SUBTREE;
          if (!dir.equals(discoveryRoot) && attrs.isOther()) {
            log.debug("Skipping non-standard directory while listing files: {}", dir);
            return FileVisitResult.SKIP_SUBTREE;
          }
          return FileVisitResult.CONTINUE;
        }

        @Override
        public @NotNull FileVisitResult visitFile(final @NotNull Path file,
                                                  final @NotNull BasicFileAttributes attrs) {
          if (!exclusions.contains(file) && (attrs.isRegularFile() || Files.isRegularFile(file))) {
            files.add(dataDirectory.resolve(discoveryRoot.relativize(file)));
          }
          return FileVisitResult.CONTINUE;
        }

        @Override
        public @NotNull FileVisitResult visitFileFailed(final @NotNull Path file,
                                                        final @NotNull IOException exc) {
          log.warn("Skipping inaccessible filesystem path while listing files: {} ({})", file, exc.toString());
          return FileVisitResult.CONTINUE;
        }

        @Override
        public @NotNull FileVisitResult postVisitDirectory(final @NotNull Path dir,
                                                           final IOException exc) {
          if (exc != null) {
            log.warn("Skipping unreadable directory while listing files: {} ({})", dir, exc.toString());
          }
          return FileVisitResult.CONTINUE;
        }
      });
    } catch (final IOException e) {
      throw new RuntimeException("Failed to list files under " + dataDirectory, e);
    }
    files.sort(Comparator.comparing(path -> dataDirectory.relativize(path).toString()));
    return files;
  }

  private static @NotNull List<FileEntry> listDirectoryEntries(final @NotNull Path dataDirectory,
                                                               final String requestedDirectory, final boolean trackPicker) {
    final var normalizedDataDirectory = dataDirectory.normalize().toAbsolutePath();
    final var cleanRequestedDirectory = requestedDirectory == null ? "" : requestedDirectory.strip();
    final var directory = cleanRequestedDirectory.isBlank()
      ? normalizedDataDirectory
      : normalizedDataDirectory.resolve(cleanRequestedDirectory).normalize().toAbsolutePath();
    if (!directory.startsWith(normalizedDataDirectory)) {
      throw new IllegalArgumentException("Directory is outside the configured data directory");
    }
    final var exclusions = new DiscoveryExclusions(normalizedDataDirectory);
    if (exclusions.contains(directory)) {
      throw new IllegalArgumentException("This folder is reserved for HiCT runtime files");
    }
    if (!Files.isDirectory(directory)) {
      throw new IllegalArgumentException("Directory does not exist: " + cleanRequestedDirectory);
    }

    final var entries = new ArrayList<FileEntry>();
    try (final var stream = Files.list(directory)) {
      stream.forEach(path -> {
        if (exclusions.contains(path)) return;
        try {
          final var attrs = Files.readAttributes(path, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
          final var target = attrs.isSymbolicLink() ? Files.readAttributes(path, BasicFileAttributes.class) : attrs;
          if (target.isDirectory() || target.isRegularFile()) {
            entries.add(toDetailedFileEntry(normalizedDataDirectory, path, target.isDirectory() ? "directory" : "file",
              attrs.isSymbolicLink(), target, trackPicker && target.isRegularFile() ? trackPickerRejection(path) : null));
          }
        } catch (IOException ex) {
          log.debug("Skipping unreadable directory entry: {}", path, ex);
        }
      });
    } catch (final IOException e) {
      throw new RuntimeException("Failed to list directory " + cleanRequestedDirectory, e);
    }
    entries.sort(
      Comparator.comparing((FileEntry entry) -> !"directory".equals(entry.type()))
        .thenComparing(entry -> entry.name().toLowerCase())
        .thenComparing(FileEntry::path)
    );
    return entries;
  }

  private static Path configuredRuntimeDirectory() {
    return Path.of(System.getProperty("java.io.tmpdir")).toAbsolutePath().normalize();
  }

  private static Path realPathIfAvailable(Path path) {
    try {
      return path.toRealPath();
    } catch (IOException unavailable) {
      return path;
    }
  }

  private record DiscoveryExclusions(Path root, Path uploadDirectory, Path runtimeDirectory) {
    private DiscoveryExclusions(Path root) {
      this(root.toAbsolutePath().normalize(),
        root.toAbsolutePath().normalize().resolve(UPLOAD_DIRECTORY_NAME),
        configuredRuntimeDirectory());
    }

    boolean contains(Path path) {
      final var absolute = path.toAbsolutePath().normalize();
      if (absolute.startsWith(uploadDirectory) || absolute.startsWith(root.resolve(
          ru.itmo.ctlab.hict.hict_server.handlers.fileop.SessionAutosaveService.DIRECTORY_NAME))) return true;
      if (absolute.equals(root)) return false;
      for (var part : root.relativize(absolute)) {
        if (JobArtifacts.isStagingDirectoryName(part.toString())) return true;
      }
      if (!absolute.startsWith(runtimeDirectory) || absolute.equals(runtimeDirectory)) return false;
      final var component = runtimeDirectory.relativize(absolute).getName(0).toString();
      return component.equals("hict-toolchains") || RUNTIME_COMPONENT.matcher(component).matches();
    }
  }

  private static @NotNull FileEntry toDetailedFileEntry(final @NotNull java.nio.file.Path dataDirectory,
                                                        final @NotNull java.nio.file.Path path) {
    try {
      final var attrs = Files.readAttributes(path, BasicFileAttributes.class);
      return toDetailedFileEntry(dataDirectory, path, attrs.isDirectory() ? "directory" : "file", Files.isSymbolicLink(path), attrs, null);
    } catch (IOException ignored) {
      return toDetailedFileEntry(dataDirectory, path, "file", Files.isSymbolicLink(path), null, null);
    }
  }

  private static FileEntry toDetailedFileEntry(Path root, Path path, String type, boolean symlink, BasicFileAttributes attrs, String trackRejection) {
    final var name = path.getFileName().toString();
    final var dot = name.lastIndexOf('.');
    return new FileEntry(root.relativize(path).toString(), name, attrs == null ? -1L : attrs.size(),
      attrs == null ? 0L : attrs.lastModifiedTime().toMillis(), dot < 0 ? "" : name.substring(dot).toLowerCase(java.util.Locale.ROOT),
      type, symlink, trackRejection);
  }

  private record FileEntry(@NotNull String path,
                           @NotNull String name,
                           long sizeBytes,
                           long modifiedAtMs,
                           @NotNull String extension,
                           @NotNull String type,
                           boolean symbolicLink,
                           @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                           String trackRejection) {
  }

  private static String trackPickerRejection(Path path) {
    final var name = path.getFileName().toString().toLowerCase(java.util.Locale.ROOT);
    if (name.endsWith(".bam")) {
      return htsjdk.samtools.SamFiles.findIndex(path) == null ? "Needs .bai index" : null;
    }
    final boolean bigWig = name.endsWith(".bw") || name.endsWith(".bigwig");
    final boolean vcf = name.endsWith(".vcf") || name.endsWith(".vcf.gz");
    if (!bigWig && !vcf) return null;
    try (final var input = Files.newInputStream(path)) {
      if (bigWig) {
        final var magic = input.readNBytes(Integer.BYTES);
        if (magic.length != Integer.BYTES) return "Cannot read BigWig";
        final int signature = java.nio.ByteBuffer.wrap(magic).getInt();
        return signature == 0x888ffc26 || Integer.reverseBytes(signature) == 0x888ffc26 ? null : "Cannot read BigWig";
      }
      if (name.endsWith(".gz")) {
        try (final var compressed = new java.util.zip.GZIPInputStream(input)) {
          return compressed.read() < 0 ? "Cannot read VCF" : null;
        }
      }
      return input.read() < 0 ? "Cannot read VCF" : null;
    } catch (IOException unreadable) {
      return bigWig ? "Cannot read BigWig" : "Cannot read VCF";
    }
  }

  private @NotNull MatrixConversionCacheManager cacheManager() {
    return new MatrixConversionCacheManager(dataDirectory(), processedDirectory(), this.fingerprintService);
  }

  private @NotNull Path dataDirectory() {
    final var dataDirectoryWrapper = (ShareableWrappers.PathWrapper) vertx.sharedData().getLocalMap("hict_server").get("dataDirectory");
    if (dataDirectoryWrapper == null) {
      throw new RuntimeException("Data directory is not present in local map");
    }
    return dataDirectoryWrapper.getPath();
  }

  private @NotNull Path processedDirectory() {
    final var processedDirectoryWrapper =
      (ShareableWrappers.PathWrapper) vertx.sharedData().getLocalMap("hict_server").get("processedDirectory");
    return processedDirectoryWrapper != null
      ? processedDirectoryWrapper.getPath()
      : dataDirectory().resolve("processed").normalize().toAbsolutePath();
  }

  private static int deleteRecursively(final @NotNull Path root) {
    if (!Files.exists(root)) {
      return 0;
    }
    final var deletedCount = new int[]{0};
    try (final var stream = Files.walk(root)) {
      stream.sorted(java.util.Comparator.reverseOrder()).forEach(path -> {
        try {
          Files.deleteIfExists(path);
          deletedCount[0]++;
        } catch (final IOException e) {
          throw new RuntimeException("Failed to delete cache path " + path, e);
        }
      });
      return deletedCount[0];
    } catch (final IOException e) {
      throw new RuntimeException("Failed to delete cache tree " + root, e);
    }
  }
}
