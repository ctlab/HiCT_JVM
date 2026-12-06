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

package ru.itmo.ctlab.hict.hict_server.tracks;

import io.vertx.core.json.Json;
import ru.itmo.ctlab.hict.hict_server.jobs.BackgroundJob;
import ru.itmo.ctlab.hict.hict_server.handlers.conversion.ConversionScratch;
import ru.itmo.ctlab.hict.hict_server.workers.WorkerProcess;
import ru.itmo.ctlab.hict.hict_server.workers.WorkerJobs;
import ru.itmo.ctlab.hict.hict_server.workers.WorkerProgress;

import ch.systemsx.cisd.hdf5.HDF5FloatStorageFeatures;
import ch.systemsx.cisd.hdf5.HDF5Factory;
import ch.systemsx.cisd.hdf5.HDF5IntStorageFeatures;
import htsjdk.samtools.SAMSequenceDictionary;
import htsjdk.samtools.SamReader;
import htsjdk.samtools.SamReaderFactory;
import htsjdk.samtools.ValidationStringency;
import htsjdk.samtools.seekablestream.SeekableFileStream;
import lombok.Getter;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.broad.igv.bbfile.BBFileReader;
import org.broad.igv.bbfile.BBFileHeader;
import org.broad.igv.bbfile.BBTotalSummaryBlock;
import org.broad.igv.bbfile.BPTree;
import org.broad.igv.bbfile.RPChromosomeRegion;
import org.broad.igv.bbfile.RPTreeLeafNodeItem;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.ChunkedFile;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.NormalizationWeights;
import ru.itmo.ctlab.hict.hict_library.assembly.SequenceDisplayAxis;
import ru.itmo.ctlab.hict.hict_library.assembly.AssemblyBinGrid;
import ru.itmo.ctlab.hict.hict_library.assembly.AssemblySequenceLayout;
import ru.itmo.ctlab.hict.hict_library.assembly.AssemblySequenceSnapshot;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.hdf5.HDF5LibraryInitializer;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.resolution.ResolutionDescriptor;
import ru.itmo.ctlab.hict.hict_library.domain.ATUDirection;
import ru.itmo.ctlab.hict.hict_library.domain.ATUDescriptor;
import ru.itmo.ctlab.hict.hict_library.domain.BinCoordinateMapper;
import ru.itmo.ctlab.hict.hict_library.domain.ContigDirection;
import ru.itmo.ctlab.hict.hict_library.domain.ContigHideType;
import ru.itmo.ctlab.hict.hict_library.domain.QueryLengthUnit;
import ru.itmo.ctlab.hict.hict_library.nativeprocessing.NativeProcessingService;
import ru.itmo.ctlab.hict.hict_library.trees.ContigTree;
import ru.itmo.ctlab.hict.hict_server.util.cache.FileFingerprint;
import ru.itmo.ctlab.hict.hict_server.util.cache.FileFingerprintService;

import java.io.BufferedReader;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.RandomAccessFile;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.regex.Pattern;
import java.util.zip.GZIPInputStream;

@Slf4j
public class Track1DManager implements AutoCloseable {
  private static final Set<String> SUPPORTED_EXTENSIONS = Set.of(
    ".bed", ".bed.gz", ".bedgraph", ".bedgraph.gz", ".bdg", ".bdg.gz",
    ".vcf", ".vcf.gz",
    ".gff", ".gff.gz", ".gff3", ".gff3.gz", ".gtf", ".gtf.gz",
    ".bw", ".bigwig", ".bam"
  );
  private static final List<String> COLOR_PALETTE = List.of(
    "#4e79a7", "#f28e2b", "#e15759", "#76b7b2", "#59a14f",
    "#edc948", "#b07aa1", "#ff9da7", "#9c755f", "#bab0ab"
  );
  private static final int MAX_FEATURES_PER_QUERY = 250_000;
  private static final int MAX_VIEWPORT_BUCKETS = 8192;
  private static final int FEATURE_DIRECT_RENDER_MAX_FEATURES = 12_000;
  private static final int FEATURE_DENSITY_MAX_BINS = 2_500;
  private static final String COOLER_WEIGHTS_SOURCE_FILE = "__internal__/cooler_weights";
  private static final String COOLER_WEIGHTS_SOURCE_FILE_PRIMARY = "__internal__/cooler_weights/PRIMARY";
  private static final String COOLER_WEIGHTS_SOURCE_FILE_SECONDARY = "__internal__/cooler_weights/SECONDARY";
  private static final String PRECOMPUTE_CACHE_VERSION = "2";
  private static final String SIGNAL_PRECOMPUTE_CACHE_VERSION = "3";
  private static final String PRECOMPUTE_META_GROUP_PATH = "/cache_meta";
  private static final long MAX_PRECOMPUTE_VISIBLE_PIXELS = 2_000_000L;
  private static final int PRECOMPUTE_JOB_THREADS = Math.min(
    resolveThreadCount("HICT_TRACK_PRECOMPUTE_JOB_THREADS", 2),
    resolveThreadCount("HICT_TRACK_PRECOMPUTE_WORKER_THREADS", Integer.MAX_VALUE));
  private static final int PRECOMPUTE_DATASET_CHUNK_SIZE = 8192;
  private static final int PRECOMPUTE_COMPRESSION_LEVEL = 4;
  private static final long PRECOMPUTE_STATUS_TTL_MS = 15L * 60_000L;

  private final @NotNull Path dataDirectory;
  private final @NotNull Path processedDirectory;
  private final @NotNull ReadWriteLock lock = new ReentrantReadWriteLock();
  private final @NotNull LinkedHashMap<String, TrackState> tracks = new LinkedHashMap<>();
  private final @NotNull AtomicLong trackCounter = new AtomicLong(0L);
  private final @NotNull ExecutorService precomputeJobExecutor;
  private final @NotNull ConcurrentHashMap<PrecomputedSeriesKey, PrecomputedSeries> precomputedSeriesCache = new ConcurrentHashMap<>();
  private final @NotNull ConcurrentHashMap<String, TrackPrecomputeRuntime> precomputeRuntimeByTrackId = new ConcurrentHashMap<>();
  private final @NotNull FileFingerprintService fingerprintService = new FileFingerprintService();
  private volatile @NotNull Map<String, String> linkedFastaAliasesBySource = Map.of();

  public Track1DManager(final @NotNull Path dataDirectory) {
    this(dataDirectory, dataDirectory.resolve("processed"));
  }

  public Track1DManager(final @NotNull Path dataDirectory, final @Nullable Path processedDirectory) {
    this.dataDirectory = dataDirectory.normalize().toAbsolutePath();
    this.processedDirectory = (processedDirectory == null ? this.dataDirectory.resolve("processed") : processedDirectory)
      .normalize()
      .toAbsolutePath();
    try {
      Files.createDirectories(this.processedDirectory);
    } catch (final IOException e) {
      throw new RuntimeException("Failed to create processed directory " + this.processedDirectory, e);
    }
    this.precomputeJobExecutor = Executors.newFixedThreadPool(
      PRECOMPUTE_JOB_THREADS,
      namedDaemonThreadFactory("hict-track-precompute-job")
    );
  }

  private static @NotNull ThreadFactory namedDaemonThreadFactory(final @NotNull String prefix) {
    final var counter = new AtomicLong(0L);
    return runnable -> {
      final var thread = new Thread(runnable);
      thread.setDaemon(true);
      thread.setName(prefix + "-" + counter.incrementAndGet());
      return thread;
    };
  }

  private static int resolveThreadCount(final @NotNull String envKey, final int defaultValue) {
    final String env = System.getenv(envKey);
    if (env != null && !env.isBlank()) {
      try {
        return Math.max(1, Integer.parseInt(env.trim()));
      } catch (final NumberFormatException ignored) {
        // Fallback to default.
      }
    }
    final String property = System.getProperty(envKey);
    if (property != null && !property.isBlank()) {
      try {
        return Math.max(1, Integer.parseInt(property.trim()));
      } catch (final NumberFormatException ignored) {
        // Fallback to default.
      }
    }
    return Math.max(1, defaultValue);
  }

  public @NotNull List<String> listTrackFiles() {
    final var files = new ArrayList<Path>();
    try {
      Files.walkFileTree(this.dataDirectory, new SimpleFileVisitor<>() {
        @Override
        public @NotNull FileVisitResult preVisitDirectory(final @NotNull Path dir,
                                                          final @NotNull BasicFileAttributes attrs) {
          if (!dir.equals(dataDirectory) && (Files.isSymbolicLink(dir) || attrs.isOther())) {
            log.debug("Skipping non-standard directory while listing track files: {}", dir);
            return FileVisitResult.SKIP_SUBTREE;
          }
          return FileVisitResult.CONTINUE;
        }

        @Override
        public @NotNull FileVisitResult visitFile(final @NotNull Path file,
                                                  final @NotNull BasicFileAttributes attrs) {
          if (attrs.isRegularFile()) {
            files.add(file);
          }
          return FileVisitResult.CONTINUE;
        }

        @Override
        public @NotNull FileVisitResult visitFileFailed(final @NotNull Path file,
                                                        final @NotNull IOException exc) {
          log.warn("Skipping inaccessible filesystem path while listing track files: {} ({})", file, exc.toString());
          return FileVisitResult.CONTINUE;
        }
      });
    } catch (final IOException e) {
      throw new RuntimeException("Failed to list track files under " + this.dataDirectory, e);
    }
    return files.stream()
      .map(this.dataDirectory::relativize)
      .map(Path::toString)
      .filter(this::isSupportedTrackPath)
      .sorted()
      .toList();
  }

  public @NotNull TrackSummary openTrack(final @NotNull String relativeFilename,
                                         final String requestedName,
                                         final String requestedColor) {
    try (var candidate = prepareTrack(relativeFilename, requestedName, requestedColor)) {
      return registerTrack(candidate);
    }
  }

  public static final class PreparedTrack implements AutoCloseable {
    private final String filename, name, color;
    private final TrackType type;
    private List<String> warnings;
    private final Long size;
    private TrackDataSource source;

    private PreparedTrack(String filename, String name, String color, TrackType type, TrackDataSource source,
                          List<String> warnings, Long size) {
      this.filename = filename;
      this.name = name;
      this.color = color;
      this.type = type;
      this.source = source;
      this.warnings = warnings;
      this.size = size;
    }

    @Override public synchronized void close() {
      if (source != null) {
        closeDataSourceQuietly(source);
        source = null;
      }
    }
  }

  public PreparedTrack prepareTrack(String relativeFilename, String requestedName, String requestedColor) {
    final var resolvedPath = resolveDataPath(relativeFilename);
    final var trackType = TrackType.fromPath(resolvedPath);
    if (trackType == TrackType.UNSUPPORTED) {
      throw new IllegalArgumentException(
        "Unsupported track format for " + relativeFilename + ". Supported: BED/bedGraph/VCF/GFF/GTF/BigWig/BAM."
      );
    }
    final var resolvedName = (requestedName == null || requestedName.isBlank())
      ? resolvedPath.getFileName().toString()
      : requestedName.trim();
    final TrackDataSource dataSource = prepareDataSource(trackType, resolvedPath);
    final var report = dataSource.importReport();
    if (dataSource instanceof InMemoryTrackDataSource && dataSource.featureCountHint() == 0L) {
      closeDataSourceQuietly(dataSource);
      throw new IllegalArgumentException(
        relativeFilename + " has no usable records"
          + (report.skippedCount() > 0 ? " (" + String.join("; ", report.warnings()) + ")" : "")
          + ". The track list was not changed."
      );
    }
    return new PreparedTrack(relativeFilename, resolvedName, requestedColor, trackType, dataSource, report.warnings(), fileSize(resolvedPath));
  }

  public void checkPreparedTrack(ChunkedFile file, PreparedTrack prepared) {
    final TrackCompatibilityReport report;
    synchronized (prepared) {
      if (prepared.source == null) throw new java.util.concurrent.CancellationException("Track request closed");
      report = describeCompatibility(file, prepared.filename, prepared.type, prepared.source);
    }
    if (report.getTotalNames() > 0 && report.getMatchedAnyNames() == 0) {
      throw new IllegalArgumentException("None of the " + report.getTotalNames() +
        " sequence names match this assembly (for example “" + report.getUnknownNames().getFirst() + "”).");
    }
    if (!report.getUnknownNames().isEmpty()) {
      prepared.warnings = java.util.stream.Stream.concat(prepared.warnings.stream(),
        java.util.stream.Stream.of(report.getMessage() + " " + String.join(", ", report.getUnknownNames())))
        .toList();
    }
  }

  public TrackSummary registerTrack(PreparedTrack candidate) {
    this.lock.writeLock().lock();
    try {
      synchronized (candidate) {
        if (candidate.source == null) throw new IllegalStateException("Track preparation was cancelled");
        final long number = this.trackCounter.incrementAndGet();
        final var trackId = "trk_" + number;
        final var color = normalizeColor(candidate.color, colorForIndex((int) number - 1));
        final var state = new TrackState(
          trackId, candidate.name, candidate.type, candidate.filename, color, true,
          candidate.source, BamRenderMode.COVERAGE, BigWigAggregationMode.MAX, false, true, 0, 1
        );
        this.tracks.put(trackId, state);
        this.trackImportWarnings.put(trackId, candidate.warnings);
        candidate.source = null;
        this.trackFileSizes.put(trackId, candidate.size);
        return summarize(state);
      }
    } finally {
      this.lock.writeLock().unlock();
    }
  }

  public @NotNull TrackSummary openCoolerWeightsTrack(final String requestedName,
                                                      final String requestedColor) {
    return openCoolerWeightsTrack(requestedName, requestedColor, "PRIMARY");
  }

  public @NotNull TrackSummary openCoolerWeightsTrack(final String requestedName,
                                                      final String requestedColor,
                                                      final String requestedSource) {
    return openCoolerWeightsTrack(requestedName, requestedColor, requestedSource, null);
  }

  public @NotNull TrackSummary openCoolerWeightsTrack(final String requestedName, final String requestedColor,
                                                      final String requestedSource, final NormalizationWeights.Mode mode) {
    final var source = normalizeSourceName(requestedSource);
    final var trackId = "trk_" + this.trackCounter.incrementAndGet();
    final var resolvedName = (requestedName == null || requestedName.isBlank())
      ? ("SECONDARY".equals(source) ? "Cooler weights - Secondary" : "Cooler weights - Primary")
      : requestedName.trim();
    final var color = normalizeColor(requestedColor, colorForIndex((int) this.trackCounter.get() - 1));
    final TrackDataSource dataSource = new CoolerWeightsTrackDataSource(source, mode);
    final var state = new TrackState(
      trackId,
      resolvedName,
      TrackType.COOLER_WEIGHTS,
      coolerWeightsSourceFile(source) + (mode == null ? "" : "/" + mode.name()),
      color,
      true,
      dataSource,
      BamRenderMode.COVERAGE,
      BigWigAggregationMode.MAX,
      false,
      true,
      0.0d,
      1.0d
    );
    try {
      this.lock.writeLock().lock();
      this.tracks.put(trackId, state);
    } catch (final RuntimeException ex) {
      closeDataSourceQuietly(dataSource);
      throw ex;
    } finally {
      this.lock.writeLock().unlock();
    }
    return state.toSummary();
  }

  public @NotNull TrackCompatibilityReport probeTrackCompatibility(final @NotNull ChunkedFile chunkedFile,
                                                                   final @NotNull String relativeFilename) {
    final var resolvedPath = resolveDataPath(relativeFilename);
    final var trackType = TrackType.fromPath(resolvedPath);
    if (trackType == TrackType.UNSUPPORTED) {
      throw new IllegalArgumentException(
        "Unsupported track format for " + relativeFilename + ". Supported: BED/bedGraph/VCF/GFF/GTF/BigWig/BAM."
      );
    }
    final TrackDataSource dataSource = prepareDataSource(trackType, resolvedPath);
    try {
      return describeCompatibility(chunkedFile, relativeFilename, trackType, dataSource);
    } finally {
      closeDataSourceQuietly(dataSource);
    }
  }

  private TrackCompatibilityReport describeCompatibility(ChunkedFile chunkedFile, String relativeFilename,
                                                         TrackType trackType, TrackDataSource dataSource) {
    final var sourceNameSet = buildSourceNameSet(chunkedFile, this.linkedFastaAliasesBySource);
    final var assemblyNameSet = buildAssemblyNameSet(chunkedFile);
    final var trackNames = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
    trackNames.addAll(dataSource.sourceNames());
    final int total = trackNames.size();
    int matchedSource = 0;
    int matchedAssembly = 0;
    int matchedAny = 0;
    final var unknownNames = new ArrayList<String>();
    for (final var name : trackNames) {
      final var inSource = sourceNameSet.contains(name);
      final var inAssembly = assemblyNameSet.contains(name);
      if (inSource) {
        matchedSource++;
      }
      if (inAssembly) {
        matchedAssembly++;
      }
      if (inSource || inAssembly) {
        matchedAny++;
      } else if (unknownNames.size() < 32) {
        unknownNames.add(name);
      }
    }
    final var status = resolveCompatibilityStatus(total, matchedAny);
    final var recommendation = matchedSource >= matchedAssembly ? "SOURCE" : "ASSEMBLY";
    final var message = buildCompatibilityMessage(trackType, total, matchedAny, unknownNames.size());
    return new TrackCompatibilityReport(
      relativeFilename,
      trackType.name(),
      status,
      total,
      matchedSource,
      matchedAssembly,
      matchedAny,
      unknownNames,
      recommendation,
      message
    );
  }

  /** Restore into an unpublished, empty manager without changing saved track IDs or order.
   * Failed preparation closes every opened data source and leaves the manager unchanged.
   */
  public void restoreTrackDefinitions(final @NotNull List<TrackSummary> definitions) {
    final var prepared = new LinkedHashMap<String, TrackState>();
    final var sizes = new HashMap<String, Long>();
    this.lock.writeLock().lock();
    try {
      if (!this.tracks.isEmpty()) throw new IllegalStateException("Session tracks require an empty candidate manager");
      long counter = this.trackCounter.get();
      for (final var saved : definitions) {
        final var id = saved.getTrackId();
        if (id == null || !id.matches("trk_[1-9][0-9]*") || prepared.containsKey(id))
          throw new IllegalArgumentException("Invalid session trackId: " + id);
        final long number = Long.parseLong(id.substring(4));
        if (number == Long.MAX_VALUE) throw new IllegalArgumentException("Session trackId exceeds supported range");
        counter = Math.max(counter, number);
        if (saved.getName() == null || saved.getName().isBlank()) throw new IllegalArgumentException("Session track name is required: " + id);
        if (saved.getColor() == null || !saved.getColor().matches("^#[0-9a-fA-F]{6}$"))
          throw new IllegalArgumentException("Invalid session track color: " + id);
        if (!Double.isFinite(saved.getRangeMin()) || !Double.isFinite(saved.getRangeMax()) || saved.getRangeMin() >= saved.getRangeMax())
          throw new IllegalArgumentException("Invalid session track range: " + id);
        final var type = TrackType.valueOf(saved.getType());
        final var renderMode = BamRenderMode.valueOf(saved.getRenderMode());
        final var aggregation = BigWigAggregationMode.valueOf(saved.getAggregationMode());
        final TrackDataSource source;
        if (type == TrackType.COOLER_WEIGHTS) {
          final var parts = saved.getSourceFile().split("/", -1);
          final var matrix = parts.length < 3 ? "PRIMARY" : parts[2];
          if (!(matrix.equals("PRIMARY") || matrix.equals("SECONDARY")) || parts.length > 4 ||
            !(saved.getSourceFile().equals(COOLER_WEIGHTS_SOURCE_FILE)
              || saved.getSourceFile().equals(coolerWeightsSourceFile(matrix))
              || parts.length == 4 && saved.getSourceFile().equals(coolerWeightsSourceFile(matrix) + "/" + parts[3]))) {
            throw new IllegalArgumentException("Invalid weights source for session track " + id);
          }
          final var mode = parts.length == 4 ? NormalizationWeights.Mode.valueOf(parts[3]) : null;
          source = new CoolerWeightsTrackDataSource(matrix, mode);
        } else {
          final var path = resolveDataPath(saved.getSourceFile());
          if (type == TrackType.UNSUPPORTED || TrackType.fromPath(path) != type)
            throw new IllegalArgumentException("Session track type does not match its file: " + id);
          source = prepareDataSource(type, path);
          sizes.put(id, fileSize(path));
        }
        final var state = new TrackState(id, saved.getName(), type, saved.getSourceFile(), saved.getColor(),
          saved.isVisible(), source, renderMode, aggregation, saved.isLogScale(), saved.isRangeAuto(), saved.getRangeMin(), saved.getRangeMax());
        prepared.put(id, state);
        if (!source.renderStyle().name().equals(saved.getRenderStyle()))
          throw new IllegalArgumentException("Session track rendering style changed: " + id);
      }
      this.tracks.putAll(prepared);
      this.trackFileSizes.putAll(sizes);
      this.trackCounter.set(counter);
    } catch (RuntimeException | Error failure) {
      prepared.values().forEach(state -> closeDataSourceQuietly(state.dataSource()));
      throw failure;
    } finally {
      this.lock.writeLock().unlock();
    }
  }

  private final Map<String, List<String>> trackImportWarnings = new HashMap<>();

  private final Map<String, Long> trackFileSizes = new HashMap<>();

  private static Long fileSize(Path path) {
    try {
      return Files.size(path);
    } catch (IOException unreadable) {
      return null;
    }
  }

  private TrackSummary summarize(TrackState track) {
    final var summary = track.toSummary().withImportWarnings(this.trackImportWarnings.getOrDefault(
      track.trackId(), track.dataSource().importReport().warnings()));
    summary.fileSizeBytes = this.trackFileSizes.get(track.trackId());
    summary.damageWarning = track.dataSource().damageWarning();
    return summary;
  }

  public @NotNull List<TrackSummary> listTracks() {
    try {
      this.lock.readLock().lock();
      return this.tracks.values().stream().map(this::summarize).toList();
    } finally {
      this.lock.readLock().unlock();
    }
  }

  public List<TrackSummary> tryCaptureDefinitions(long deadline) {
    if (deadline == Long.MAX_VALUE) return listTracks();
    if (System.nanoTime() >= deadline || !lock.readLock().tryLock()) return null;
    try {
      var definitions = new ArrayList<TrackSummary>(tracks.size());
      for (var track : tracks.values()) {
        if (System.nanoTime() >= deadline) return null;
        definitions.add(summarize(track));
      }
      return List.copyOf(definitions);
    } finally {
      lock.readLock().unlock();
    }
  }

  public @NotNull TrackSummary updateTrack(final @NotNull String trackId,
                                           final Boolean visible,
                                           final String color,
                                           final String name,
                                           final String renderMode,
                                           final String aggregationMode,
                                           final Boolean logScale) {
    return updateTrack(
      trackId,
      visible,
      color,
      name,
      renderMode,
      aggregationMode,
      logScale,
      null,
      null,
      null
    );
  }

  public @NotNull TrackSummary updateTrack(final @NotNull String trackId,
                                           final Boolean visible,
                                           final String color,
                                           final String name,
                                           final String renderMode,
                                           final String aggregationMode,
                                           final Boolean logScale,
                                           final Boolean rangeAuto,
                                           final Double rangeMin,
                                           final Double rangeMax) {
    try {
      this.lock.writeLock().lock();
      final var current = this.tracks.get(trackId);
      if (current == null) {
        throw new IllegalArgumentException("Unknown track id " + trackId);
      }
      final var nextRangeMin = sanitizeTrackRangeValue(rangeMin, current.rangeMin());
      final var nextRangeMax = sanitizeTrackRangeValue(rangeMax, current.rangeMax());
      if ((rangeMin != null || rangeMax != null) && nextRangeMax <= nextRangeMin) {
        throw new IllegalArgumentException(
          "Range minimum (" + nextRangeMin + ") must be less than the maximum (" + nextRangeMax
            + "). The range was not changed."
        );
      }
      final var updated = current.withUpdated(
        visible == null ? current.visible : visible,
        (color == null || color.isBlank()) ? current.color : normalizeColor(color, current.color),
        (name == null || name.isBlank()) ? current.name : name.trim(),
        parseBamRenderMode(renderMode, current.bamRenderMode()),
        parseBigWigAggregationMode(aggregationMode, current.bigWigAggregationMode()),
        logScale == null ? current.logScale() : logScale,
        rangeAuto == null ? current.rangeAuto() : rangeAuto,
        nextRangeMin,
        nextRangeMax
      );
      this.tracks.put(trackId, updated);
      return summarize(updated);
    } finally {
      this.lock.writeLock().unlock();
    }
  }

  private record RemovedTrack(TrackState track, int index) {}
  private RemovedTrack removedTrack;

  public void removeTrack(final @NotNull String trackId) {
    removeTrack(trackId, false);
  }

  public void removeTrack(final @NotNull String trackId, final boolean allowUndo) {
    this.lock.writeLock().lock();
    try {
      final int index = findTrackIndex(new ArrayList<>(this.tracks.values()), trackId);
      final var runtime = this.precomputeRuntimeByTrackId.remove(trackId);
      if (runtime != null) runtime.cancel();
      final var removed = this.tracks.remove(trackId);
      if (removed != null && allowUndo) {
        discardRemovedTrack();
        this.removedTrack = new RemovedTrack(removed, index);
        final var pending = this.removedTrack;
        java.util.concurrent.CompletableFuture.delayedExecutor(10, java.util.concurrent.TimeUnit.SECONDS)
          .execute(() -> expireRemovedTrack(pending));
      } else if (removed != null) {
        this.trackImportWarnings.remove(trackId);
        this.trackFileSizes.remove(trackId);
        closeDataSourceQuietly(removed.dataSource());
      }
      this.precomputedSeriesCache.keySet().removeIf(key -> key.trackId().equals(trackId));
    } finally {
      this.lock.writeLock().unlock();
    }
  }

  private void expireRemovedTrack(RemovedTrack pending) {
    this.lock.writeLock().lock();
    try {
      if (this.removedTrack == pending) discardRemovedTrack();
    } finally {
      this.lock.writeLock().unlock();
    }
  }

  private void discardRemovedTrack() {
    if (this.removedTrack != null) {
      final var removed = this.removedTrack.track();
      this.removedTrack = null;
      this.trackImportWarnings.remove(removed.trackId());
      this.trackFileSizes.remove(removed.trackId());
      closeDataSourceQuietly(removed.dataSource());
    }
  }

  public void undoRemoveTrack(final @NotNull String trackId) {
    this.lock.writeLock().lock();
    try {
      final var previous = this.removedTrack;
      if (previous == null || !trackId.equals(previous.track().trackId())) {
        throw new IllegalArgumentException("The time to undo this removal has passed.");
      }
      final var entries = new ArrayList<>(this.tracks.values());
      entries.add(Math.min(previous.index(), entries.size()), previous.track());
      this.tracks.clear();
      for (final var entry : entries) this.tracks.put(entry.trackId(), entry);
      this.removedTrack = null;
    } finally {
      this.lock.writeLock().unlock();
    }
  }

  public @NotNull List<TrackSummary> reorderTrack(final @NotNull String trackId,
                                                  final int targetIndex) {
    try {
      this.lock.writeLock().lock();
      final var entries = new ArrayList<>(this.tracks.values());
      final var sourceIndex = findTrackIndex(entries, trackId);
      if (sourceIndex < 0) {
        throw new IllegalArgumentException("Unknown track id " + trackId);
      }
      final var moved = entries.remove(sourceIndex);
      final var clampedTarget = Math.max(0, Math.min(targetIndex, entries.size()));
      entries.add(clampedTarget, moved);
      this.tracks.clear();
      for (final var entry : entries) {
        this.tracks.put(entry.trackId(), entry);
      }
      return this.tracks.values().stream().map(this::summarize).toList();
    } finally {
      this.lock.writeLock().unlock();
    }
  }

  @Override
  public void close() {
    // Stop producers before closing their data sources. shutdownNow alone does
    // not wait for a running writer; it could recreate a sidecar after close.
    this.precomputeRuntimeByTrackId.values().forEach(TrackPrecomputeRuntime::cancel);
    final var executors = List.of(this.precomputeJobExecutor);
    executors.forEach(java.util.concurrent.ExecutorService::shutdownNow);
    boolean interrupted = false;
    for (final var executor : executors) {
      try {
        if (!executor.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS)) {
          log.warn("A track precompute worker did not finish within the shutdown deadline");
        }
      } catch (final InterruptedException e) { interrupted = true; }
    }
    try {
      this.lock.writeLock().lock();
      discardRemovedTrack();
      this.trackImportWarnings.clear();
      this.trackFileSizes.clear();
      this.tracks.values().forEach(track -> closeDataSourceQuietly(track.dataSource()));
      this.tracks.clear();
      this.precomputeRuntimeByTrackId.clear();
      this.precomputedSeriesCache.clear();
    } finally {
      this.lock.writeLock().unlock();
      if (interrupted) Thread.currentThread().interrupt();
    }
  }

  public void setLinkedFastaAliasesBySource(final @Nullable Map<String, String> aliases) {
    this.linkedFastaAliasesBySource = aliases == null ? Map.of() : Map.copyOf(aliases);
  }

  public void invalidateInMemoryCache() {
    this.precomputedSeriesCache.clear();
  }

  public void clearPrecomputeStatus() {
    this.precomputeRuntimeByTrackId.values().forEach(TrackPrecomputeRuntime::cancel);
    this.precomputeRuntimeByTrackId.clear();
  }

  public List<BackgroundJob> backgroundJobs() {
    return precomputeRuntimeByTrackId.values().stream().map(runtime -> {
      final var status = runtime.toStatus();
      final var worker = runtime.workerProgress;
      return new BackgroundJob(runtime.jobId, "track_precompute",
        status.getStatus(), status.getProgress(), runtime.createdAtMs, runtime.startedAtMs, runtime.finishedAtMs,
        runtime.message(), runtime.error, List.of(), new BackgroundJob.Details(runtime.trackName(),
          worker == null ? null : worker.completedBytes(), null, null));
    }).toList();
  }

  public boolean cancelBackgroundJob(String id) {
    final var runtime = precomputeRuntimeByTrackId.values().stream().filter(job -> job.jobId.equals(id)).findFirst().orElse(null);
    if (runtime == null) return false;
    synchronized (runtime) { runtime.cancel(); }
    return true;
  }

  public @NotNull TracksPrecomputeStatus getPrecomputeStatus() {
    final var now = System.currentTimeMillis();
    this.precomputeRuntimeByTrackId.entrySet().removeIf(entry ->
      !entry.getValue().isActive() && now - entry.getValue().lastUpdatedMs() > PRECOMPUTE_STATUS_TTL_MS
    );
    final var statuses = this.precomputeRuntimeByTrackId.values().stream()
      .sorted(Comparator.comparing(TrackPrecomputeRuntime::trackName))
      .map(TrackPrecomputeRuntime::toStatus)
      .toList();
    final var runningCount = statuses.stream()
      .filter(status -> "queued".equals(status.getStatus()) || "running".equals(status.getStatus()))
      .count();
    return new TracksPrecomputeStatus(statuses, (int) runningCount, this.processedDirectory.toString());
  }

  public @NotNull TracksPrecomputeStatus startPrecompute(final @NotNull ChunkedFile chunkedFile,
                                                         final @Nullable String trackId,
                                                         final boolean force) {
    return startPrecompute(chunkedFile, null, trackId, force);
  }

  public @NotNull TracksPrecomputeStatus startPrecompute(final @NotNull ChunkedFile primaryChunkedFile,
                                                         final @Nullable ChunkedFile secondaryChunkedFile,
                                                         final @Nullable String trackId,
                                                         final boolean force) {
    final List<TrackState> selectedTracks;
    try {
      this.lock.readLock().lock();
      if (trackId != null && !trackId.isBlank()) {
        final var state = this.tracks.get(trackId);
        if (state == null) {
          throw new IllegalArgumentException("Unknown track id " + trackId);
        }
        selectedTracks = List.of(state);
      } else {
        selectedTracks = this.tracks.values().stream().toList();
      }
    } finally {
      this.lock.readLock().unlock();
    }

    for (final var state : selectedTracks) {
      scheduleTrackPrecompute(resolveChunkedFileForTrack(primaryChunkedFile, secondaryChunkedFile, state), state, force);
    }
    return getPrecomputeStatus();
  }

  public @NotNull QueryResult queryVisibleTracks(final @NotNull ChunkedFile chunkedFile,
                                                 final long start,
                                                 final long end,
                                                 final int widthPx,
                                                 final long bpResolution,
                                                 final @NotNull QueryLengthUnit units) {
    return queryVisibleTracks(chunkedFile, null, start, end, widthPx, bpResolution, units);
  }

  /** One display base per base visible on the finest native contact grid. */
  public @NotNull QueryResult querySequenceTracks(ChunkedFile primary, @Nullable ChunkedFile secondary,
                                                  long startBp, long endBp, int widthPx, long sourceBpResolution) {
    if (!primary.getResolutionToIndex().containsKey(sourceBpResolution) || sourceBpResolution <= 0)
      throw new IllegalArgumentException("Unsupported source resolution for sequence tracks: " + sourceBpResolution);
    if (widthPx < 1 || widthPx > MAX_VIEWPORT_BUCKETS)
      throw new IllegalArgumentException("Sequence track width must be between 1 and 8192 pixels");
    if (Math.subtractExact(Math.max(startBp,endBp),Math.min(startBp,endBp)) > 1_048_576)
      throw new IllegalArgumentException("Sequence track query must span at most 1048576 bases");
    final var segments = buildSourceToAssemblySegments(primary, linkedFastaAliasesBySource, sourceBpResolution, true, true);
    final long total = segments.totalVisiblePixels();
    final long start = Math.max(0,Math.min(total,Math.min(startBp,endBp)));
    final long end = Math.max(start,Math.min(total,Math.max(startBp,endBp)));
    final var renders = new ArrayList<TrackRender>();
    this.lock.readLock().lock();
    try {
      for (var track : this.tracks.values()) {
        if (Thread.currentThread().isInterrupted()) throw new java.util.concurrent.CancellationException();
        if (!track.visible) continue;
        try {
          if (start == end) renders.add(track.toEmptyRender());
          else if (track.dataSource() instanceof CoolerWeightsTrackDataSource) {
            var file = resolveChunkedFileForTrack(primary, secondary, track);
            long resolution = file.getResolutionToIndex().containsKey(sourceBpResolution) ? sourceBpResolution
              : Arrays.stream(file.getResolutions()).filter(r -> r > 0).min().orElseThrow();
            var bins = querySequenceWeights(primary, file, (CoolerWeightsTrackDataSource) track.dataSource(), start, end, widthPx, resolution);
            var render = new TrackRender(track.trackId(),track.name(),track.type().name(),track.color(),
              track.dataSource().renderStyle().name(),bins,bins.stream().mapToDouble(TrackBin::getValue).max().orElse(0),null);
            render.samplingBpResolution = resolution;
            renders.add(render);
          } else {
            // Native-bin precompute sidecars have a different axis and must not be reused here.
            renders.add(track.query(primary,segments.sourceToAssemblySegments(),segments.orderedSegments(),start,end,widthPx,1L));
          }
        } catch (java.util.concurrent.CancellationException cancelled) { throw cancelled; }
        catch (CoverageTrackPendingException pending) {
          renders.add(track.toPendingRender(pending.getMessage()));
        }
        catch (RuntimeException failure) {
          renders.add(track.toErrorRender(failure.getMessage() == null ? failure.getClass().getSimpleName() : failure.getMessage()));
        }
      }
    } finally { this.lock.readLock().unlock(); }
    var result = new QueryResult(start,end,start,end,widthPx,1L,renders);
    result.displayGrid = "SEQUENCE_BP";
    result.sourceBpResolution = sourceBpResolution;
    return result;
  }

  private static List<TrackBin> querySequenceWeights(ChunkedFile primary, ChunkedFile file,
                                                     CoolerWeightsTrackDataSource weightsSource, long start, long end,
                                                     int width, long resolution) {
    var descriptor = ResolutionDescriptor.fromBpResolution(resolution,file);
    int order = descriptor.getResolutionOrderInArray();
    var display = primary == file ? primary.sequenceDisplayAxis(descriptor) : primary.sequenceDisplayAxis();
    var source = primary == file ? null : new AssemblyBinGrid(file, descriptor, false);
    double bucketSpan = Math.max(1d,(end-start)/(double)width);
    double[] maxima = new double[width];
    long[] counts = new long[width];
    // Coarse display buckets may span missing bases. Retain their finite support
    // separately so an aggregate weight never paints a binless/masked interval.
    var support = new ArrayList<LongInterval>();
    long runStart = -1, lastSupported = -2;
    for (var span : display.overlapping(start, end)) {
      if (Thread.currentThread().isInterrupted()) throw new java.util.concurrent.CancellationException();
      var contig = span.contig();
      long bpOffset = span.displayStart();
      long length = contig.getLengthBp();
      long from = Math.max(0,start-bpOffset), to = Math.min(length,end-bpOffset);
      boolean reversed = span.direction() == ContigDirection.REVERSED;
      long bins = source == null ? contig.getLengthBinsAtResolution()[order] : 0;
      if (source == null && bins == 0) continue;
      long origin = source == null ? file.firstOwnedBinOffset(contig,order) : 0;
      var nativeBins = new long[Math.toIntExact(to - from)];
      for (int i = 0; i < nativeBins.length; i++) {
        long local = from + i;
        nativeBins[i] = source == null
          ? span.firstBin() + BinCoordinateMapper.bpToBin(local,length,bins,resolution,origin,reversed)
          : source.pixelForSourceBase(contig.getContigNameInSourceFASTA(),
            contig.getOffsetInSourceFASTA() + (reversed ? length - local - 1 : local));
      }
      for (int i = 0; i < nativeBins.length;) {
        if (Thread.currentThread().isInterrupted()) throw new java.util.concurrent.CancellationException();
        if (nativeBins[i] < 0) { i++; continue; }
        int firstIndex = i++;
        long first = nativeBins[firstIndex], last = first;
        while (i < nativeBins.length && nativeBins[i] >= 0 && Math.abs(nativeBins[i] - nativeBins[i - 1]) <= 1) {
          first = Math.min(first, nativeBins[i]);
          last = Math.max(last, nativeBins[i++]);
        }
        var atus = file.matrixQueries().getATUsForRange(descriptor,first,last+1,false);
        var weights = weightsSource.weights(file, atus, order);
        for (int j = firstIndex; j < i; j++) {
          long local = from + j;
          double value = weights[Math.toIntExact(nativeBins[j]-first)];
          if (!Double.isFinite(value)) continue;
          long position = bpOffset+local;
          if (position != lastSupported+1) {
            if (runStart >= 0) {
              support.add(new LongInterval(runStart,lastSupported+1));
              if (support.size() > 16384) throw new IllegalArgumentException("Zoom in to display fragmented native weights");
            }
            runStart = position;
          }
          lastSupported = position;
          int bucket = Math.min(width-1,(int)((bpOffset+local-start)/bucketSpan));
          maxima[bucket] = counts[bucket] == 0 ? value : Math.max(maxima[bucket],value);
          counts[bucket]++;
        }
      }
    }
    if (runStart >= 0) support.add(new LongInterval(runStart,lastSupported+1));
    var result = new ArrayList<TrackBin>();
    int supportIndex = 0;
    for (int i=0;i<width;i++) if (counts[i]>0) {
      long first = start+(long)Math.ceil(i*bucketSpan), last = Math.min(end,start+(long)Math.ceil((i+1)*bucketSpan));
      while (supportIndex < support.size() && support.get(supportIndex).end() <= first) supportIndex++;
      for (int j=supportIndex;j<support.size() && support.get(j).start()<last;j++) {
        long from = Math.max(first,support.get(j).start()), to = Math.min(last,support.get(j).end());
        if (to<=from) continue;
        if (result.size() >= 16384) throw new IllegalArgumentException("Zoom in to display fragmented native weights");
        for (var span : display.overlapping(from, to)) {
          long a = Math.max(from, span.displayStart()), b = Math.min(to, span.displayEnd());
          long assemblyStart = span.assemblyStart() + a - span.displayStart();
          result.add(new TrackBin(assemblyStart,assemblyStart+b-a,maxima[i],b-a,null,a,b));
        }
      }
    }
    return result;
  }

  public @NotNull QueryResult queryVisibleTracks(final @NotNull ChunkedFile primaryChunkedFile,
                                                 final @Nullable ChunkedFile secondaryChunkedFile,
                                                 final long start,
                                                 final long end,
                                                 final int widthPx,
                                                 final long bpResolution,
                                                 final @NotNull QueryLengthUnit units) {
    final var safeWidth = Math.clamp(widthPx, 1, MAX_VIEWPORT_BUCKETS);
    final var segmentsBuildResult =
      buildSourceToAssemblySegments(primaryChunkedFile, this.linkedFastaAliasesBySource, bpResolution);
    final var totalVisiblePixels = segmentsBuildResult.totalVisiblePixels();
    if (totalVisiblePixels <= 0L) {
      return new QueryResult(0L, 1L, 0L, 1L, safeWidth, bpResolution, List.of());
    }
    final var queryPxRange = resolveQueryPxRange(
      primaryChunkedFile,
      start,
      end,
      bpResolution,
      units,
      segmentsBuildResult.orderedSegments(),
      totalVisiblePixels
    );
    return queryVisibleTracksInternal(
      primaryChunkedFile,
      secondaryChunkedFile,
      segmentsBuildResult,
      queryPxRange.startPx(),
      queryPxRange.endPx(),
      safeWidth,
      bpResolution
    );
  }

  public @NotNull QueryResult queryVisibleTracks(final @NotNull ChunkedFile chunkedFile,
                                                 final long startPx,
                                                 final long endPx,
                                                 final int widthPx,
                                                 final long bpResolution) {
    return queryVisibleTracks(chunkedFile, null, startPx, endPx, widthPx, bpResolution);
  }

  public @NotNull QueryResult queryVisibleTracks(final @NotNull ChunkedFile primaryChunkedFile,
                                                 final @Nullable ChunkedFile secondaryChunkedFile,
                                                 final long startPx,
                                                 final long endPx,
                                                 final int widthPx,
                                                 final long bpResolution) {
    final var safeWidth = Math.clamp(widthPx, 1, MAX_VIEWPORT_BUCKETS);
    final var segmentsBuildResult =
      buildSourceToAssemblySegments(primaryChunkedFile, this.linkedFastaAliasesBySource, bpResolution);
    final var totalVisiblePixels = segmentsBuildResult.totalVisiblePixels();
    if (totalVisiblePixels <= 0L) {
      return new QueryResult(0L, 1L, 0L, 1L, safeWidth, bpResolution, List.of());
    }
    final var queryStartPx = Math.max(0L, Math.min(Math.min(startPx, endPx), totalVisiblePixels - 1L));
    final var queryEndPx = Math.max(queryStartPx + 1L, Math.min(Math.max(startPx, endPx), totalVisiblePixels));
    return queryVisibleTracksInternal(primaryChunkedFile, secondaryChunkedFile, segmentsBuildResult, queryStartPx, queryEndPx, safeWidth, bpResolution);
  }

  public @NotNull FeatureSearchResponse searchFeatures(final @NotNull ChunkedFile chunkedFile,
                                                       final @Nullable String query,
                                                       final int limit,
                                                       final int offset,
                                                       final @Nullable String trackId) {
    final var normalizedQuery = query == null ? "" : query.trim();
    if (normalizedQuery.length() < 2) {
      return new FeatureSearchResponse(normalizedQuery, 0, 0, false, List.of());
    }
    final var safeLimit = Math.max(1, Math.min(500, limit));
    final var safeOffset = Math.max(0, offset);
    final var queryLower = normalizedQuery.toLowerCase(Locale.ROOT);
    final var sourceToAssemblySegments = buildSourceToAssemblyBpSegments(
      chunkedFile,
      this.linkedFastaAliasesBySource
    );
    final List<TrackState> snapshot;
    try {
      this.lock.readLock().lock();
      if (trackId != null && !trackId.isBlank()) {
        final var state = this.tracks.get(trackId);
        snapshot = state == null ? List.of() : List.of(state);
      } else {
        snapshot = this.tracks.values().stream().toList();
      }
    } finally {
      this.lock.readLock().unlock();
    }

    final var hits = new ArrayList<FeatureSearchHit>(safeLimit);
    int skipped = 0;
    boolean hasMore = false;
    outer:
    for (final var track : snapshot) {
      if (!(track.dataSource() instanceof InMemoryTrackDataSource inMemoryDataSource)) {
        continue;
      }
      final var trackNameMatches = track.name().toLowerCase(Locale.ROOT).contains(queryLower);
      for (final var sourceEntry : inMemoryDataSource.featuresBySource().entrySet()) {
        final var sourceName = sourceEntry.getKey();
        final var assemblySegments = sourceToAssemblySegments.get(sourceName);
        if (assemblySegments == null || assemblySegments.isEmpty()) {
          continue;
        }
        final var sourceNameMatches = sourceName.toLowerCase(Locale.ROOT).contains(queryLower);
        for (final var feature : sourceEntry.getValue()) {
          final var featureLabel = resolveFeatureSearchLabel(feature, sourceName);
          final var featureType = normalizeBlankToNull(feature.featureType());
          final var strand = normalizeBlankToNull(feature.strand());
          final var featureLabelMatches = featureLabel.toLowerCase(Locale.ROOT).contains(queryLower);
          final var featureTypeMatches = featureType != null
            && featureType.toLowerCase(Locale.ROOT).contains(queryLower);
          if (!(trackNameMatches || sourceNameMatches || featureLabelMatches || featureTypeMatches)) {
            continue;
          }
          for (final var segment : assemblySegments) {
            final var interval = projectSourceIntervalToAssemblyBp(segment, feature.start(), feature.end());
            if (interval.isEmpty()) {
              continue;
            }
            if (skipped < safeOffset) {
              skipped++;
              continue;
            }
            if (hits.size() >= safeLimit) {
              hasMore = true;
              break outer;
            }
            final var projected = interval.get();
            hits.add(new FeatureSearchHit(
              track.trackId(),
              track.name(),
              sourceName,
              featureLabel,
              featureType,
              strand,
              projected.startBp(),
              projected.endBp()
            ));
          }
        }
      }
    }
    return new FeatureSearchResponse(normalizedQuery, safeLimit, safeOffset, hasMore, hits);
  }

  public @NotNull FeatureContextResponse queryFeatureContext(final @NotNull ChunkedFile chunkedFile,
                                                             final long startBp,
                                                             final long endBp,
                                                             final int widthPx,
                                                             final long bpResolution,
                                                             final double marginScreens) {
    return queryFeatureContextInternal(chunkedFile,null,startBp,endBp,widthPx,bpResolution,marginScreens,false);
  }

  public FeatureContextResponse querySequenceFeatureContext(ChunkedFile primary, @Nullable ChunkedFile secondary,
                                                            long start,long end,int width,long sourceResolution,double margin) {
    return queryFeatureContextInternal(primary,secondary,start,end,width,sourceResolution,margin,true);
  }

  private FeatureContextResponse queryFeatureContextInternal(ChunkedFile chunkedFile,@Nullable ChunkedFile secondary,
                                                              long startBp,long endBp,int widthPx,long sourceResolution,
                                                              double marginScreens,boolean sequenceGrid) {
    final long bpResolution = sequenceGrid ? 1 : sourceResolution;
    final var safeStartBp = Math.max(0L, Math.min(startBp, endBp));
    final var safeEndBp = Math.max(safeStartBp + 1L, Math.max(startBp, endBp));
    final var safeMarginScreens = Double.isFinite(marginScreens)
      ? Math.max(0.0d, Math.min(4.0d, marginScreens))
      : 1.0d;
    final var safeWidthPx = Math.max(64, Math.min(4096, widthPx));
    final var featureSpanBp = Math.max(1L, safeEndBp - safeStartBp);
    final var screenSpanBp = Math.max(featureSpanBp, safeWidthPx * Math.max(1L, bpResolution));
    final var marginBp = (long) Math.floor(screenSpanBp * safeMarginScreens);
    final var centerBp = safeStartBp + ((safeEndBp - safeStartBp) >>> 1);
    final var halfSpan = screenSpanBp >>> 1;
    final var contextStartBp = Math.max(0L, centerBp - halfSpan - marginBp);
    final var contextEndBp = Math.max(
      contextStartBp + 1L,
      centerBp + halfSpan + marginBp + 1L
    );
    final var contextWidthPx = Math.max(
      safeWidthPx,
      Math.min(8192, (int) Math.ceil(safeWidthPx * (1.0d + 2.0d * safeMarginScreens)))
    );
    final var contextQuery = sequenceGrid
      ? querySequenceTracks(chunkedFile,secondary,contextStartBp,contextEndBp,contextWidthPx,sourceResolution)
      : queryVisibleTracks(
      chunkedFile,
      contextStartBp,
      contextEndBp,
      contextWidthPx,
      bpResolution,
      QueryLengthUnit.BASE_PAIRS
    );
    return new FeatureContextResponse(
      safeStartBp,
      safeEndBp,
      contextStartBp,
      contextEndBp,
      safeMarginScreens,
      contextWidthPx,
      bpResolution,
      contextQuery
    );
  }

  public double @NotNull [] sampleTrackValues(final @NotNull ChunkedFile chunkedFile,
                                               final @NotNull String trackId,
                                               final long start,
                                               final long end,
                                               final long bpResolution,
                                               final @NotNull QueryLengthUnit units) {
    final TrackState track;
    try {
      this.lock.readLock().lock();
      track = this.tracks.get(trackId);
    } finally {
      this.lock.readLock().unlock();
    }
    if (track == null) {
      return new double[0];
    }

    if (units == QueryLengthUnit.BINS) return sampleAssemblyBins(chunkedFile, track, start, end, bpResolution);

    final var segmentsBuildResult =
      buildSourceToAssemblySegments(chunkedFile, this.linkedFastaAliasesBySource, bpResolution);
    final var totalVisiblePixels = segmentsBuildResult.totalVisiblePixels();
    if (totalVisiblePixels <= 0L) {
      return new double[0];
    }

    final var pxRange = resolveQueryPxRange(
      chunkedFile,
      start,
      end,
      bpResolution,
      units,
      segmentsBuildResult.orderedSegments(),
      totalVisiblePixels
    );
    final var queryStartPx = pxRange.startPx();
    final var queryEndPx = pxRange.endPx();
    final int widthPx = (int) Math.max(1L, Math.min(Integer.MAX_VALUE, queryEndPx - queryStartPx));

    final var bins = queryBinsForTrack(
      track.type(),
      chunkedFile,
      track.dataSource(),
      segmentsBuildResult.sourceToAssemblySegments(),
      segmentsBuildResult.orderedSegments(),
      queryStartPx,
      queryEndPx,
      widthPx,
      bpResolution,
      track.bamRenderMode(),
      track.bigWigAggregationMode()
    );

    final var values = new double[widthPx];
    Arrays.fill(values, Double.NaN);
    for (final var bin : bins) {
      final long rawStartPx = bin.getStartPx() != null
        ? bin.getStartPx()
        : mapAssemblyBpToVisiblePx(bin.getStartBp(), segmentsBuildResult.orderedSegments(), bpResolution, totalVisiblePixels);
      final long rawEndPx = bin.getEndPx() != null
        ? bin.getEndPx()
        : mapAssemblyBpToVisiblePx(Math.max(bin.getStartBp(), bin.getEndBp() - bpResolution), segmentsBuildResult.orderedSegments(), bpResolution, totalVisiblePixels) + 1L;
      final int from = (int) Math.max(0L, Math.min(rawStartPx - queryStartPx, widthPx - 1L));
      final int to = (int) Math.max(from + 1L, Math.min(rawEndPx - queryStartPx, widthPx));
      final var value = bin.getValue();
      for (int idx = from; idx < to; idx++) {
        if (!Double.isFinite(value)) {
          continue;
        }
        if (Double.isNaN(values[idx])) {
          values[idx] = value;
        } else {
          values[idx] = Math.max(values[idx], value);
        }
      }
    }
    for (int i = 0; i < values.length; i++) {
      if (Double.isNaN(values[i]) || !Double.isFinite(values[i])) {
        values[i] = 0.0d;
      }
    }
    return values;
  }

  /** Numeric native-bin and sequence-scale rendering includes bins hidden from the map pyramid. */
  private double[] sampleAssemblyBins(ChunkedFile file, TrackState track, long start, long end, long resolution) {
    final long length = Math.subtractExact(end, start);
    if (length < 0 || length > 1_048_576)
      throw new IllegalArgumentException("Track bin sample window must contain at most 1048576 bins");
    final var result = new double[(int) length];
    if (length == 0) return result;
    final var descriptor = ResolutionDescriptor.fromBpResolution(resolution, file);
    final long total = file.getContigTree().getLengthInUnits(QueryLengthUnit.BINS, descriptor);
    final long from = Math.max(0, start), to = Math.min(total, end);
    if (to <= from) return result;
    if (track.dataSource() instanceof CoolerWeightsTrackDataSource) {
      final var atus = file.matrixQueries().getATUsForRange(descriptor, from, to, false);
      final var weights = ((CoolerWeightsTrackDataSource) track.dataSource()).weights(file, atus, descriptor.getResolutionOrderInArray());
      for (int i = 0; i < weights.length; i++)
        result[Math.toIntExact(from-start)+i] = Double.isFinite(weights[i]) ? Math.max(0,weights[i]) : 0;
      return result;
    }
    final var segments = buildSourceToAssemblySegments(file, this.linkedFastaAliasesBySource, resolution, true);
    final var bins = queryBinsForTrack(track.type(),file,track.dataSource(),segments.sourceToAssemblySegments(),
      segments.orderedSegments(),from,to,Math.toIntExact(to-from),resolution,track.bamRenderMode(),track.bigWigAggregationMode());
    Arrays.fill(result, Double.NaN);
    for (var bin : bins) {
      final long binStart = bin.getStartPx() != null ? bin.getStartPx()
        : mapAssemblyBpToVisiblePx(bin.getStartBp(),segments.orderedSegments(),resolution,total);
      final long binEnd = bin.getEndPx() != null ? bin.getEndPx()
        : mapAssemblyBpToVisiblePx(Math.max(bin.getStartBp(),bin.getEndBp()-1),segments.orderedSegments(),resolution,total)+1;
      final int first = Math.toIntExact(Math.max(0,Math.min(length,binStart-start)));
      final int last = Math.toIntExact(Math.max(0,Math.min(length,binEnd-start)));
      if (!Double.isFinite(bin.getValue())) continue;
      for (int i = first; i < last; i++)
        result[i] = Double.isNaN(result[i]) ? bin.getValue() : Math.max(result[i],bin.getValue());
    }
    for (int i = 0; i < result.length; i++) if (!Double.isFinite(result[i])) result[i] = 0;
    return result;
  }

  private static @NotNull ChunkedFile resolveChunkedFileForTrack(final @NotNull ChunkedFile primaryChunkedFile,
                                                                  final @Nullable ChunkedFile secondaryChunkedFile,
                                                                  final @NotNull TrackState track) {
    if (track.dataSource() instanceof CoolerWeightsTrackDataSource coolerWeightsTrackDataSource
      && "SECONDARY".equals(coolerWeightsTrackDataSource.source())) {
      if (secondaryChunkedFile == null) {
        throw new IllegalStateException("Secondary source is not attached");
      }
      return secondaryChunkedFile;
    }
    return primaryChunkedFile;
  }

  private @NotNull QueryResult queryVisibleTracksInternal(final @NotNull ChunkedFile primaryChunkedFile,
                                                          final @Nullable ChunkedFile secondaryChunkedFile,
                                                          final @NotNull SegmentBuildResult segmentsBuildResult,
                                                          final long queryStartPx,
                                                          final long queryEndPx,
                                                          final int safeWidth,
                                                          final long bpResolution) {
    final Map<String, List<AssemblySegment>> sourceToAssemblySegments =
      segmentsBuildResult.sourceToAssemblySegments();
    final var assemblySignature = computeAssemblySignature(segmentsBuildResult.orderedSegments(), bpResolution);
    final List<TrackRender> trackRenders = new ArrayList<>();
    try {
      this.lock.readLock().lock();
      this.tracks.values().stream()
        .filter(track -> track.visible)
        .forEach(track -> {
          try {
            final var trackChunkedFile = resolveChunkedFileForTrack(primaryChunkedFile, secondaryChunkedFile, track);
            final var maybePrecomputed = getPrecomputedBinsIfReady(
              trackChunkedFile,
              track,
              sourceToAssemblySegments,
              segmentsBuildResult.orderedSegments(),
              queryStartPx,
              queryEndPx,
              safeWidth,
              bpResolution,
              assemblySignature
            );
            if (maybePrecomputed != null) {
              trackRenders.add(maybePrecomputed);
              return;
            }
            // A cache hit already includes resolution, assembly signature and
            // track mode. Do not enqueue another all-resolution scan per pan.
            final var precomputeRuntime = maybeScheduleTrackPrecomputeFromQuery(trackChunkedFile, track);
            if (precomputeRuntime != null
              && precomputeRuntime.isActive()
              && track.dataSource().renderStyle() != RenderStyle.FEATURE) {
              trackRenders.add(track.toPendingRender("Preparing 1D track index…"));
            } else {
              trackRenders.add(track.query(
                trackChunkedFile,
                sourceToAssemblySegments,
                segmentsBuildResult.orderedSegments(),
                queryStartPx,
                queryEndPx,
                safeWidth,
                bpResolution
              ));
            }
          } catch (java.util.concurrent.CancellationException cancelled) {
            throw cancelled;
          } catch (CoverageTrackPendingException pending) {
            trackRenders.add(track.toPendingRender(pending.getMessage()));
          } catch (TrackQueryLimitException limited) {
            trackRenders.add(track.toErrorRender(limited.getMessage()));
          } catch (final RuntimeException ex) {
            final var message = ex.getMessage() != null ? ex.getMessage() : ex.getClass().getSimpleName();
            log.error("Failed to query 1D track {} ({})", track.name(), track.trackId(), ex);
            trackRenders.add(track.toErrorRender(message));
          }
        });
    } finally {
      this.lock.readLock().unlock();
    }
    final var startBp = mapVisiblePxToAssemblyBp(queryStartPx, segmentsBuildResult.orderedSegments(), bpResolution);
    final var endBp = mapVisiblePxToAssemblyBp(
      Math.max(queryStartPx, queryEndPx - 1L),
      segmentsBuildResult.orderedSegments(),
      bpResolution
    ) + bpResolution;
    return new QueryResult(startBp, endBp, queryStartPx, queryEndPx, safeWidth, bpResolution, trackRenders);
  }

  private static @NotNull QueryPxRange resolveQueryPxRange(final @NotNull ChunkedFile chunkedFile,
                                                           final long start,
                                                           final long end,
                                                           final long bpResolution,
                                                           final @NotNull QueryLengthUnit units,
                                                           final @NotNull List<AssemblySegment> orderedSegments,
                                                           final long totalVisiblePixels) {
    final var resolutionOrder = chunkedFile.getResolutionToIndex().get(bpResolution);
    if (resolutionOrder == null) {
      throw new IllegalArgumentException("Unsupported resolution for 1D track query: " + bpResolution);
    }
    final var minCoord = Math.min(start, end);
    final var maxCoord = Math.max(start, end);
    if (units == QueryLengthUnit.PIXELS) {
      final var startPx = Math.max(0L, Math.min(minCoord, totalVisiblePixels - 1L));
      final var endPx = Math.max(startPx + 1L, Math.min(maxCoord, totalVisiblePixels));
      return new QueryPxRange(startPx, endPx);
    }

    final var bpResolutionDescriptor = ResolutionDescriptor.fromResolutionOrder(resolutionOrder);
    final var bpResolution0 = ResolutionDescriptor.fromResolutionOrder(0);
    final var totalAssemblyBp = chunkedFile.getContigTree().getLengthInUnits(QueryLengthUnit.BASE_PAIRS, bpResolution0);
    if (totalAssemblyBp <= 0L) {
      return new QueryPxRange(0L, 1L);
    }

    final long startBp;
    final long endBpExcl;
    if (units == QueryLengthUnit.BASE_PAIRS) {
      startBp = Math.max(0L, Math.min(minCoord, totalAssemblyBp - 1L));
      endBpExcl = Math.max(startBp + 1L, Math.min(maxCoord, totalAssemblyBp));
    } else if (units == QueryLengthUnit.BINS) {
      final var totalBins = chunkedFile.getContigTree().getLengthInUnits(QueryLengthUnit.BINS, bpResolutionDescriptor);
      if (totalBins <= 0L) {
        return new QueryPxRange(0L, 1L);
      }
      final var startBin = Math.max(0L, Math.min(minCoord, totalBins - 1L));
      final var endBinExcl = Math.max(startBin + 1L, Math.min(maxCoord, totalBins));
      startBp = chunkedFile.convertUnits(
        startBin,
        bpResolutionDescriptor,
        QueryLengthUnit.BINS,
        bpResolution0,
        QueryLengthUnit.BASE_PAIRS
      );
      if (endBinExcl >= totalBins) {
        endBpExcl = totalAssemblyBp;
      } else {
        endBpExcl = chunkedFile.convertUnits(
          endBinExcl,
          bpResolutionDescriptor,
          QueryLengthUnit.BINS,
          bpResolution0,
          QueryLengthUnit.BASE_PAIRS
        );
      }
    } else {
      throw new IllegalArgumentException("Unsupported query units for 1D track query: " + units);
    }

    final var clampedStartBp = Math.max(0L, Math.min(startBp, totalAssemblyBp - 1L));
    final var clampedEndBpExcl = Math.max(clampedStartBp + 1L, Math.min(endBpExcl, totalAssemblyBp));
    final var startPx = mapAssemblyBpToVisiblePx(clampedStartBp, orderedSegments, bpResolution, totalVisiblePixels);
    final var endPx = Math.min(
      totalVisiblePixels,
      mapAssemblyBpToVisiblePx(Math.max(clampedStartBp, clampedEndBpExcl - 1L), orderedSegments, bpResolution, totalVisiblePixels) + 1L
    );
    final var safeEndPx = Math.max(startPx + 1L, endPx);
    return new QueryPxRange(startPx, safeEndPx);
  }

  private @Nullable TrackPrecomputeRuntime maybeScheduleTrackPrecomputeFromQuery(final @NotNull ChunkedFile chunkedFile,
                                                                                 final @NotNull TrackState track) {
    // These weights are already resident and change with the active normalization.
    if (usesViewportQueriesOnly(track)) return null;
    final var runtime = this.precomputeRuntimeByTrackId.get(track.trackId());
    if (runtime != null && (runtime.isActive() || "cancelled".equals(runtime.status) || "failed".equals(runtime.status))) {
      return runtime;
    }
    if (track.dataSource().renderStyle() == RenderStyle.FEATURE
      && hasCompatiblePrecomputeSidecar(precomputeCacheContextForTrack(chunkedFile, track))) {
      return runtime;
    }
    scheduleTrackPrecompute(chunkedFile, track, false);
    return this.precomputeRuntimeByTrackId.get(track.trackId());
  }

  private void scheduleTrackPrecompute(final @NotNull ChunkedFile chunkedFile,
                                       final @NotNull TrackState track,
                                       final boolean force) {
    if (usesViewportQueriesOnly(track)) return;
    synchronized (this.precomputeRuntimeByTrackId) {
      final var previous = this.precomputeRuntimeByTrackId.get(track.trackId());
      if (previous != null && previous.isActive()) return;
      final var runtime = new TrackPrecomputeRuntime(track.trackId(), track.name());
      runtime.markQueued();
      this.precomputeRuntimeByTrackId.put(track.trackId(), runtime);
      runtime.setJob(this.precomputeJobExecutor.submit(() -> runTrackPrecompute(chunkedFile, track, force, runtime)));
    }
  }

  private static boolean usesViewportQueriesOnly(TrackState track) {
    return track.type() == TrackType.COOLER_WEIGHTS
      || track.dataSource() instanceof BigWigTrackDataSource bigWig && (bigWig.useViewportQueriesOnly || !bigWig.damagedBlocks.isEmpty())
      || track.dataSource() instanceof BamTrackDataSource bam && bam.damageWarning() != null;
  }

  private void runTrackPrecompute(final @NotNull ChunkedFile chunkedFile,
                                  final @NotNull TrackState track,
                                  final boolean force,
                                  final @NotNull TrackPrecomputeRuntime runtime) {
    try {
      runtime.checkCancelled();
      final var cacheContext = precomputeCacheContextForTrack(chunkedFile, track);
      final var sidecarPath = cacheContext.sidecarPath();
      log.info("Starting 1D track precompute: track={} name={} sidecar={}", track.trackId(), track.name(), sidecarPath);
      if (track.dataSource().renderStyle() == RenderStyle.FEATURE) {
        runtime.setTotalTasks(1);
        runtime.markRunning("Validating feature index", 0);
        if (force || !hasCompatiblePrecomputeSidecar(cacheContext)) {
          persistPrecomputeMetadataOnly(sidecarPath, cacheContext);
        }
        runtime.markTaskDone(1);
        runtime.markFinished();
        log.info("Finished 1D feature track index validation: track={} name={}", track.trackId(), track.name());
        return;
      }
      final var tasks = buildPrecomputeTasks(chunkedFile, track, sidecarPath, cacheContext, force);
      runtime.setTotalTasks(tasks.size());
      if (tasks.isEmpty()) {
        runtime.markFinished();
        log.info("Finished 1D track precompute with no pending tasks: track={} name={}", track.trackId(), track.name());
        return;
      }
      precomputeInWorker(chunkedFile, track, tasks, sidecarPath, cacheContext, runtime);
      runtime.checkCancelled();
      runtime.markFinished();
      log.info("Finished 1D track precompute: track={} name={} tasks={}", track.trackId(), track.name(), tasks.size());
    } catch (final InterruptedException ex) {
      Thread.currentThread().interrupt();
      runtime.markCancelled();
      log.warn("Track precompute interrupted for track {}", track.trackId());
    } catch (final java.util.concurrent.CancellationException cancelled) {
      runtime.markCancelled();
    } catch (final Exception ex) {
      if (runtime.cancelled.get()) runtime.markCancelled();
      else {
        final var damage = track.dataSource().damageWarning();
        if (damage != null) {
          runtime.markFailed(damage);
        } else {
          runtime.markFailed(ex.getMessage() == null ? ex.getClass().getSimpleName() : ex.getMessage());
          log.error("Failed to precompute track {}", track.trackId(), ex);
        }
      }
    }
  }

  private void precomputeInWorker(ChunkedFile file, TrackState track, List<PrecomputeTask> tasks, Path sidecar,
                                  PrecomputeCacheContext cache, TrackPrecomputeRuntime runtime) throws Exception {
    try (var scratch = new ConversionScratch(message -> log.warn("Track {}: {}", track.trackId(), message))) {
      final var directory = scratch.createRuntimeDirectory();
      final var plan = directory.resolve("track.jsonl");
      try (var writer = Files.newBufferedWriter(plan)) {
        for (final var task : tasks) {
          runtime.checkCancelled();
          final var segments = buildSourceToAssemblySegments(file, this.linkedFastaAliasesBySource, task.bpResolution());
          if (!task.assemblySignature().equals(computeAssemblySignature(segments.orderedSegments(), task.bpResolution()))) {
            throw new CancellationException("The assembly changed during track preparation");
          }
          writer.write(Json.encode(new PrecomputeWorkerTask(task, segments, track.bamRenderMode(), track.bigWigAggregationMode())));
          writer.newLine();
        }
      }
      runtime.markRunning("Starting track preparation", 0);
      WorkerProcess.runTask("track-precompute", List.of(resolveDataPath(track.sourceFile()).toString(), plan.toString()),
        Long.MAX_VALUE, true, message -> log.debug("Track {}: {}", track.trackId(), message),
        progress -> runtime.workerProgress = progress, runtime.cancelled::get);
      runtime.workerProgress = null;
      for (int index = 0; index < tasks.size(); index++) {
        runtime.checkCancelled();
        final var task = tasks.get(index);
        final var series = readWorkerSeries(directory.resolve(index + ".bin"), Math.toIntExact(task.totalVisiblePixels()));
        runtime.markRunning("Saving track index", index);
        persistPrecomputedSeries(sidecar, task, series, cache, runtime.cancelled);
        final var key = new PrecomputedSeriesKey(track.trackId(), task.bpResolution(), task.assemblySignature(), task.modeKey());
        this.precomputedSeriesCache.put(key, series);
        runtime.markTaskDone(index + 1);
      }
    }
  }

  public static void runPrecomputeWorker(Path source, Path plan) throws Exception {
    final var type = TrackType.fromPath(source);
    try (var data = createDataSource(type, source); var reader = Files.newBufferedReader(plan)) {
      int index = 0;
      for (String line; (line = reader.readLine()) != null; index++) {
        final var parameters = Json.decodeValue(line, PrecomputeWorkerTask.class);
        final var task = parameters.task();
        WorkerProgress.step("Preparing " + task.bpResolution() + " bp track index");
        final var series = computePrecomputedSeries(type, data, task, parameters.segments(),
          parameters.bamMode(), parameters.bigWigMode());
        try (var output = new DataOutputStream(new BufferedOutputStream(Files.newOutputStream(plan.resolveSibling(index + ".bin"))))) {
          for (double value : series.values()) output.writeDouble(value);
          for (long count : series.support()) output.writeLong(count);
        }
        WorkerProgress.addBytes(series.values().length * 16L);
      }
    }
  }

  private static PrecomputedSeries readWorkerSeries(Path path, int count) throws IOException {
    if (Files.size(path) != count * 16L) throw new IOException("The track worker returned an incomplete index");
    final var values = new double[count];
    final var support = new long[count];
    try (var input = new DataInputStream(new BufferedInputStream(Files.newInputStream(path)))) {
      for (int i = 0; i < count; i++) values[i] = input.readDouble();
      for (int i = 0; i < count; i++) support[i] = input.readLong();
    }
    return new PrecomputedSeries(values, support);
  }

  private @NotNull List<PrecomputeTask> buildPrecomputeTasks(final @NotNull ChunkedFile chunkedFile,
                                                             final @NotNull TrackState track,
                                                             final @NotNull Path sidecarPath,
                                                             final @NotNull PrecomputeCacheContext cacheContext,
                                                             final boolean force) {
    if (track.dataSource().renderStyle() == RenderStyle.FEATURE) {
      return List.of();
    }
    final var tasks = new ArrayList<PrecomputeTask>();
    // Resolution zero is the internal base-pair axis, not a contact level.
    final var resolutions = Arrays.stream(chunkedFile.getResolutions()).filter(r -> r > 0L)
      .boxed().sorted(Comparator.reverseOrder()).toList();
    final var modeKeys = modeKeysForTrack(track);
    for (final var bpResolution : resolutions) {
      final var segmentsBuildResult = buildSourceToAssemblySegments(chunkedFile, this.linkedFastaAliasesBySource, bpResolution);
      final var totalVisiblePixels = segmentsBuildResult.totalVisiblePixels();
      if (totalVisiblePixels <= 0L || totalVisiblePixels > MAX_PRECOMPUTE_VISIBLE_PIXELS) {
        continue;
      }
      final var assemblySignature = computeAssemblySignature(segmentsBuildResult.orderedSegments(), bpResolution);
      for (final var modeKey : modeKeys) {
        final var key = new PrecomputedSeriesKey(track.trackId(), bpResolution, assemblySignature, modeKey);
        if (!force && this.precomputedSeriesCache.containsKey(key)) {
          continue;
        }
        if (!force) {
          final var cached = loadPrecomputedSeriesFromSidecar(
            sidecarPath,
            bpResolution,
            modeKey,
            assemblySignature,
            totalVisiblePixels,
            cacheContext
          );
          if (cached.isPresent()) {
            this.precomputedSeriesCache.put(key, cached.get());
            continue;
          }
        }
        tasks.add(new PrecomputeTask(bpResolution, modeKey, totalVisiblePixels, assemblySignature));
      }
    }
    return tasks;
  }

  private @Nullable TrackRender getPrecomputedBinsIfReady(final @NotNull ChunkedFile chunkedFile,
                                                          final @NotNull TrackState track,
                                                          final @NotNull Map<String, List<AssemblySegment>> sourceToAssemblySegments,
                                                          final @NotNull List<AssemblySegment> orderedSegments,
                                                          final long queryStartPx,
                                                          final long queryEndPx,
                                                          final int widthPx,
                                                          final long bpResolution,
                                                          final @NotNull String assemblySignature) {
    if (usesViewportQueriesOnly(track) || track.dataSource().renderStyle() == RenderStyle.FEATURE) {
      return null;
    }
    final var totalVisiblePixels = orderedSegments.isEmpty() ? 0L : orderedSegments.get(orderedSegments.size() - 1).visiblePxEnd();
    if (totalVisiblePixels <= 0L || totalVisiblePixels > MAX_PRECOMPUTE_VISIBLE_PIXELS) {
      return null;
    }
    final var modeKey = activeModeKey(track);
    final var key = new PrecomputedSeriesKey(track.trackId(), bpResolution, assemblySignature, modeKey);
    var series = this.precomputedSeriesCache.get(key);
    if (series == null) {
      final var cacheContext = precomputeCacheContextForTrack(chunkedFile, track);
      final var sidecar = cacheContext.sidecarPath();
      series = loadPrecomputedSeriesFromSidecar(
        sidecar,
        bpResolution,
        modeKey,
        assemblySignature,
        totalVisiblePixels,
        cacheContext
      ).orElse(null);
      if (series != null) {
        this.precomputedSeriesCache.put(key, series);
      }
    }
    if (series == null) {
      return null;
    }
    final var strategy = aggregationStrategy(track);
    final var bins = aggregatePrecomputedSeries(
      series,
      queryStartPx,
      queryEndPx,
      widthPx,
      strategy,
      orderedSegments,
      bpResolution
    );
    final var maxValue = bins.stream().mapToDouble(TrackBin::getValue).max().orElse(0.0d);
    return new TrackRender(
      track.trackId(),
      track.name(),
      track.type().name(),
      track.color(),
      track.dataSource().renderStyle().name(),
      bins,
      maxValue,
      null
    );
  }

  private static @NotNull PrecomputedSeries computePrecomputedSeries(TrackType type, TrackDataSource data,
    PrecomputeTask task, SegmentBuildResult segmentsBuildResult, BamRenderMode bamMode, BigWigAggregationMode bigWigMode) {
    final var totalVisiblePixels = (int) Math.max(1L, Math.min(Integer.MAX_VALUE, task.totalVisiblePixels()));
    final var bamRenderMode = bamModeForKey(bamMode, task.modeKey());
    final var bigWigAggregationMode = bigWigModeForKey(bigWigMode, task.modeKey());
    final var bins = queryBinsForTrack(
      type,
      null,
      data,
      segmentsBuildResult.sourceToAssemblySegments(),
      segmentsBuildResult.orderedSegments(),
      0L,
      task.totalVisiblePixels(),
      totalVisiblePixels,
      task.bpResolution(),
      bamRenderMode,
      bigWigAggregationMode
    );
    final var damageWarning = data.damageWarning();
    if (damageWarning != null) throw new IllegalStateException(damageWarning);
    final var values = new double[totalVisiblePixels];
    final boolean zeroFilledBigWig = type == TrackType.BIGWIG && bigWigAggregationMode == BigWigAggregationMode.SUM;
    final boolean representedBpSupport = zeroFilledBigWig || (type == TrackType.BAM && bamRenderMode == BamRenderMode.COVERAGE);
    // Missing BigWig positions still have denominator weight in the zero-filled
    // mean. NaN retains their missing-observation status in fine queries.
    if (zeroFilledBigWig) Arrays.fill(values, Double.NaN);
    final var support = representedBpSupport
      ? representedBpWidths(segmentsBuildResult.orderedSegments(), 0, task.totalVisiblePixels(),
          totalVisiblePixels, task.bpResolution())
      : new long[totalVisiblePixels];
    for (final var bin : bins) {
      if (Thread.currentThread().isInterrupted()) throw new java.util.concurrent.CancellationException();
      final var rawStart = bin.getStartPx() == null ? bin.getStartBp() : bin.getStartPx();
      final var rawEnd = bin.getEndPx() == null ? bin.getEndBp() : bin.getEndPx();
      final int start = (int) Math.max(0L, Math.min(rawStart, totalVisiblePixels - 1L));
      final int end = (int) Math.max(start + 1L, Math.min(rawEnd, totalVisiblePixels));
      for (int i = start; i < end; i++) {
        values[i] = bin.getValue();
        if (!representedBpSupport) support[i] = Math.max(support[i], Math.max(1L, bin.getCount()));
      }
    }
    return new PrecomputedSeries(values, support);
  }

  private @NotNull List<TrackBin> aggregatePrecomputedSeries(final @NotNull PrecomputedSeries series,
                                                             final long queryStartPx,
                                                             final long queryEndPx,
                                                             final int widthPx,
                                                             final @NotNull PrecomputeAggregationStrategy strategy,
                                                             final @NotNull List<AssemblySegment> orderedSegments,
                                                             final long bpResolution) {
    final var bucketCount = Math.max(1, widthPx);
    final var span = Math.max(1L, queryEndPx - queryStartPx);
    final var bucketSpan = Math.max(1.0d, span / (double) bucketCount);
    final boolean bpWeighted = strategy == PrecomputeAggregationStrategy.MEAN_BP_WEIGHTED;
    final var nativeAggregation = (bpWeighted || strategy == PrecomputeAggregationStrategy.MAX_SIGNED) ? null : NativeProcessingService.getInstance().tryAggregatePrecomputedSeries(
      series.values(),
      series.support(),
      queryStartPx,
      queryEndPx,
      bucketCount,
      nativeStrategyCode(strategy)
    );
    if (nativeAggregation != null) {
      return finalizeNativeAggregationBins(
        nativeAggregation,
        queryStartPx,
        queryEndPx,
        bucketSpan,
        orderedSegments,
        bpResolution
      );
    }
    final var bins = new ArrayList<TrackBin>(bucketCount);
    for (int i = 0; i < bucketCount; i++) {
      final var startPx = queryStartPx + (long) Math.floor(i * bucketSpan);
      final var endPx = Math.min(queryEndPx, queryStartPx + (long) Math.ceil((i + 1) * bucketSpan));
      final var safeEndPx = Math.max(startPx + 1L, endPx);
      final int from = (int) Math.max(0L, Math.min(startPx, series.values().length - 1L));
      final int to = (int) Math.max(from + 1L, Math.min(safeEndPx, series.values().length));
      double maxValue = strategy == PrecomputeAggregationStrategy.MAX_SIGNED ? Double.NEGATIVE_INFINITY : 0.0d;
      double sumValue = 0.0d;
      double weightedSum = 0.0d;
      long supportSum = 0L;
      long supportCount = 0L;
      long finiteSupport = 0L;
      for (int idx = from; idx < to; idx++) {
        final var value = series.values()[idx];
        final var support = series.support()[idx];
        if (strategy != PrecomputeAggregationStrategy.MAX_SIGNED || support > 0L) maxValue = Math.max(maxValue, value);
        sumValue += value;
        if (bpWeighted && Double.isFinite(value)) {
          weightedSum += value * support;
          finiteSupport += support;
        }
        supportSum += support;
        if (support > 0L) {
          supportCount++;
        }
      }
      final double value = switch (strategy) {
        case MAX, MAX_SIGNED -> maxValue;
        case MEAN_ALL_PIXELS -> sumValue / Math.max(1.0d, to - from);
        case MEAN_PRESENT_PIXELS -> supportCount > 0L ? (sumValue / supportCount) : 0.0d;
        case MEAN_BP_WEIGHTED -> supportSum > 0L ? weightedSum / supportSum : 0.0d;
        case SUM -> sumValue;
      };
      if ((bpWeighted && finiteSupport <= 0L) || (supportSum <= 0L && value <= 0.0d)) {
        continue;
      }
      bins.add(aggregateSignalBin(
        orderedSegments,
        bpResolution,
        startPx,
        safeEndPx,
        value,
        Math.max(1L, bpWeighted ? finiteSupport : supportSum),
        null
      ));
    }
    return bins;
  }

  private static @NotNull List<TrackBin> finalizeNativeAggregationBins(
    final @NotNull NativeProcessingService.NativeAggregationResult aggregation,
    final long queryStartPx,
    final long queryEndPx,
    final double bucketSpan,
    final @NotNull List<AssemblySegment> orderedSegments,
    final long bpResolution
  ) {
    final var values = aggregation.values();
    final var counts = aggregation.counts();
    final var bins = new ArrayList<TrackBin>(counts.length);
    for (int i = 0; i < counts.length; i++) {
      final var value = values[i];
      final var support = counts[i];
      if (support <= 0L && value <= 0.0d) {
        continue;
      }
      final var startPx = queryStartPx + (long) Math.floor(i * bucketSpan);
      final var endPx = Math.min(queryEndPx, queryStartPx + (long) Math.ceil((i + 1) * bucketSpan));
      bins.add(aggregateSignalBin(
        orderedSegments,
        bpResolution,
        startPx,
        Math.max(startPx + 1L, endPx),
        value,
        Math.max(1L, support),
        null
      ));
    }
    return bins;
  }

  private @NotNull Optional<PrecomputedSeries> loadPrecomputedSeriesFromSidecar(final @NotNull Path sidecarPath,
                                                                                 final long bpResolution,
                                                                                 final @NotNull String modeKey,
                                                                                 final @NotNull String assemblySignature,
                                                                                 final long expectedLength,
                                                                                 final @NotNull PrecomputeCacheContext cacheContext) {
    if (!Files.exists(sidecarPath) || !Files.isRegularFile(sidecarPath)) {
      return Optional.empty();
    }
    final var groupPath = precomputeGroupPath(bpResolution, modeKey, assemblySignature);
    final var valuesPath = groupPath + "/values";
    final var supportPath = groupPath + "/support";
    HDF5LibraryInitializer.initializeHDF5Library();
    try (final var lease = SidecarAccess.read(sidecarPath);
         final var reader = HDF5Factory.openForReading(sidecarPath.toFile())) {
      if (!sidecarMetadataMatches(reader, cacheContext)) {
        return Optional.empty();
      }
      if (reader.object().isGroup(groupPath) && reader.object().hasAttribute(groupPath, "complete")
        && !reader.bool().getAttr(groupPath, "complete")) return Optional.empty();
      if (!reader.object().isDataSet(valuesPath) || !reader.object().isDataSet(supportPath)) {
        return Optional.empty();
      }
      final var valuesDims = reader.object().getDataSetInformation(valuesPath).getDimensions();
      if (valuesDims.length != 1 || valuesDims[0] != expectedLength) {
        return Optional.empty();
      }
      final var values = reader.float64().readArray(valuesPath);
      final var support = reader.int64().readArray(supportPath);
      if (values.length != support.length) {
        return Optional.empty();
      }
      return Optional.of(new PrecomputedSeries(values, support));
    } catch (final Exception e) {
      log.debug("Could not load sidecar precompute {}: {}", sidecarPath, e.getMessage());
      return Optional.empty();
    }
  }

  private void persistPrecomputedSeries(final @NotNull Path sidecarPath,
                                        final @NotNull PrecomputeTask task,
                                        final @NotNull PrecomputedSeries series,
                                        final @NotNull PrecomputeCacheContext cacheContext,
                                        final java.util.concurrent.atomic.AtomicBoolean cancelled) {
    try {
      if (cancelled.get() || Thread.currentThread().isInterrupted()) throw new java.util.concurrent.CancellationException();
      Files.createDirectories(sidecarPath.getParent());
      final var groupPath = precomputeGroupPath(task.bpResolution(), task.modeKey(), task.assemblySignature());
      final var valuesPath = groupPath + "/values";
      final var supportPath = groupPath + "/support";
      final var chunkLen = Math.max(
        1,
        Math.min(PRECOMPUTE_DATASET_CHUNK_SIZE, Math.max(series.values().length, series.support().length))
      );
      HDF5LibraryInitializer.initializeHDF5Library();
      try (final var lease = SidecarAccess.write(sidecarPath);
           final var writer = HDF5Factory.open(sidecarPath.toFile())) {
        writePrecomputeMetadata(writer, cacheContext);
        ensureGroupPath(writer, groupPath);
        writer.bool().setAttr(groupPath, "complete", false);
        writer.file().flushSyncBlocking();
        writer.string().setAttr(groupPath, "version", precomputeCacheVersion(cacheContext.trackType()));
        writer.int64().setAttr(groupPath, "bpResolution", task.bpResolution());
        writer.string().setAttr(groupPath, "mode", task.modeKey());
        writer.string().setAttr(groupPath, "assemblySignature", task.assemblySignature());
        writer.int64().setAttr(groupPath, "length", series.values().length);
        if (!writer.object().isDataSet(valuesPath)) {
          writer.float64().createArray(
            valuesPath,
            series.values().length,
            chunkLen,
            HDF5FloatStorageFeatures.createDeflation(PRECOMPUTE_COMPRESSION_LEVEL)
          );
        }
        if (!writer.object().isDataSet(supportPath)) {
          writer.int64().createArray(
            supportPath,
            series.support().length,
            chunkLen,
            HDF5IntStorageFeatures.createDeflation(PRECOMPUTE_COMPRESSION_LEVEL)
          );
        }
        writer.float64().writeArrayBlockWithOffset(
          valuesPath,
          series.values(),
          series.values().length,
          0L
        );
        writer.int64().writeArrayBlockWithOffset(
          supportPath,
          series.support(),
          series.support().length,
          0L
        );
        if (cancelled.get() || Thread.currentThread().isInterrupted()) throw new java.util.concurrent.CancellationException();
        writer.bool().setAttr(groupPath, "complete", true);
      }
    } catch (final java.util.concurrent.CancellationException cancelledWrite) {
      throw cancelledWrite;
    } catch (final Exception e) {
      throw new IllegalStateException("Could not write precomputed track data", e);
    }
  }

  private void persistPrecomputeMetadataOnly(final @NotNull Path sidecarPath,
                                             final @NotNull PrecomputeCacheContext cacheContext) {
    try {
      Files.createDirectories(sidecarPath.getParent());
      HDF5LibraryInitializer.initializeHDF5Library();
      try (final var lease = SidecarAccess.write(sidecarPath);
           final var writer = HDF5Factory.open(sidecarPath.toFile())) {
        writePrecomputeMetadata(writer, cacheContext);
      }
    } catch (final Exception e) {
      log.warn("Failed to write track precompute metadata {}", sidecarPath, e);
    }
  }

  private static void writePrecomputeMetadata(final @NotNull ch.systemsx.cisd.hdf5.IHDF5Writer writer,
                                              final @NotNull PrecomputeCacheContext cacheContext) {
    ensureGroupPath(writer, PRECOMPUTE_META_GROUP_PATH);
    writer.string().setAttr(PRECOMPUTE_META_GROUP_PATH, "cacheVersion", precomputeCacheVersion(cacheContext.trackType()));
    writer.string().setAttr(PRECOMPUTE_META_GROUP_PATH, "trackType", cacheContext.trackType().name());
    writer.string().setAttr(PRECOMPUTE_META_GROUP_PATH, "sourceIdentity", cacheContext.sourceIdentity());
    if (cacheContext.sourceFingerprint() != null) {
      writeFingerprintAttrs(writer, PRECOMPUTE_META_GROUP_PATH, "source", cacheContext.sourceFingerprint());
    }
    writeFingerprintAttrs(writer, PRECOMPUTE_META_GROUP_PATH, "hict", cacheContext.hictFingerprint());
  }

  private @NotNull Path sidecarPathForTrackCache(final @NotNull ChunkedFile chunkedFile,
                                                 final @NotNull TrackState track) {
    final var cacheContext = precomputeCacheContextForTrack(chunkedFile, track);
    return cacheContext.sidecarPath();
  }

  public @NotNull TrackPrecomputeCacheProbe probePrecomputeCache(final @NotNull ChunkedFile chunkedFile,
                                                                 final @NotNull String relativeFilename) {
    final var resolvedPath = resolveDataPath(relativeFilename);
    final var trackType = TrackType.fromPath(resolvedPath);
    if (trackType == TrackType.UNSUPPORTED) {
      throw new IllegalArgumentException(
        "Unsupported track format for " + relativeFilename + ". Supported: BED/bedGraph/VCF/GFF/GTF/BigWig/BAM."
      );
    }
    final var cacheContext = precomputeCacheContextForTrackSource(chunkedFile, relativeFilename, trackType);
    final var cacheAvailable = hasCompatiblePrecomputeSidecar(cacheContext);
    final var warnings = new ArrayList<String>();
    if (!cacheAvailable) {
      warnings.add("No valid precomputed cache exists for the selected track and current HiCT source.");
    }
    return new TrackPrecomputeCacheProbe(
      relativeFilename,
      trackType.name(),
      true,
      cacheAvailable,
      cacheAvailable,
      cacheContext.sidecarPath().toString(),
      warnings,
      cacheContext.sourceFingerprint(),
      cacheContext.hictFingerprint()
    );
  }

  private boolean hasCompatiblePrecomputeSidecar(final @NotNull PrecomputeCacheContext cacheContext) {
    final var sidecarPath = cacheContext.sidecarPath();
    if (!Files.exists(sidecarPath) || !Files.isRegularFile(sidecarPath)) {
      return false;
    }
    HDF5LibraryInitializer.initializeHDF5Library();
    try (final var lease = SidecarAccess.read(sidecarPath);
         final var reader = HDF5Factory.openForReading(sidecarPath.toFile())) {
      return sidecarMetadataMatches(reader, cacheContext);
    } catch (final Exception e) {
      return false;
    }
  }

  private @NotNull PrecomputeCacheContext precomputeCacheContextForTrack(final @NotNull ChunkedFile chunkedFile,
                                                                         final @NotNull TrackState track) {
    if (track.type() == TrackType.COOLER_WEIGHTS) {
      final var hictPath = chunkedFile.getHdfFilePath().normalize().toAbsolutePath();
      final var hictFingerprint = this.fingerprintService.fingerprint(hictPath);
      return new PrecomputeCacheContext(
        sidecarPathForTrackCache(COOLER_WEIGHTS_SOURCE_FILE, track.type(), hictPath),
        track.type(),
        COOLER_WEIGHTS_SOURCE_FILE,
        null,
        hictFingerprint
      );
    }
    return precomputeCacheContextForTrackSource(chunkedFile, track.sourceFile(), track.type());
  }

  private @NotNull PrecomputeCacheContext precomputeCacheContextForTrackSource(final @NotNull ChunkedFile chunkedFile,
                                                                               final @NotNull String relativeFilename,
                                                                               final @NotNull TrackType trackType) {
    final var trackSource = resolveDataPath(relativeFilename).normalize().toAbsolutePath();
    final var hictPath = chunkedFile.getHdfFilePath().normalize().toAbsolutePath();
    return new PrecomputeCacheContext(
      sidecarPathForTrackCache(trackSource.toString(), trackType, hictPath),
      trackType,
      trackSource.toString(),
      this.fingerprintService.fingerprint(trackSource),
      this.fingerprintService.fingerprint(hictPath)
    );
  }

  private static String precomputeCacheVersion(TrackType type) {
    // BigWig v4 preserves signed values; v3 stored magnitudes. BAM v3 retains
    // base-weighted depth and source centers. Other caches remain compatible.
    if (type == TrackType.BIGWIG) return "4";
    return type == TrackType.BAM ? SIGNAL_PRECOMPUTE_CACHE_VERSION : PRECOMPUTE_CACHE_VERSION;
  }

  private @NotNull Path sidecarPathForTrackCache(final @NotNull String sourceIdentity,
                                                 final @NotNull TrackType trackType,
                                                 final @NotNull Path hictPath) {
    final var fingerprint = String.join("|",
      precomputeCacheVersion(trackType),
      trackType.name(),
      sourceIdentity,
      hictPath.toString()
    );
    final var fileName = sha256Hex(fingerprint) + ".h5";
    return this.processedDirectory.resolve("track_precompute").resolve(fileName);
  }

  private static void writeFingerprintAttrs(final @NotNull ch.systemsx.cisd.hdf5.IHDF5Writer writer,
                                            final @NotNull String groupPath,
                                            final @NotNull String prefix,
                                            final @NotNull FileFingerprint fingerprint) {
    writer.int64().setAttr(groupPath, prefix + "_sizeBytes", fingerprint.sizeBytes());
    writer.int64().setAttr(groupPath, prefix + "_modifiedAtMs", fingerprint.modifiedAtMs());
    writer.string().setAttr(groupPath, prefix + "_sha256", fingerprint.sha256());
    writer.string().setAttr(groupPath, prefix + "_sha512", fingerprint.sha512());
  }

  private static boolean sidecarMetadataMatches(final @NotNull ch.systemsx.cisd.hdf5.IHDF5Reader reader,
                                                final @NotNull PrecomputeCacheContext cacheContext) {
    try {
      if (!reader.object().isGroup(PRECOMPUTE_META_GROUP_PATH)) {
        return false;
      }
      final var cacheVersion = reader.string().getAttr(PRECOMPUTE_META_GROUP_PATH, "cacheVersion");
      final var trackType = reader.string().getAttr(PRECOMPUTE_META_GROUP_PATH, "trackType");
      final var sourceIdentity = reader.string().getAttr(PRECOMPUTE_META_GROUP_PATH, "sourceIdentity");
      if (!precomputeCacheVersion(cacheContext.trackType()).equals(cacheVersion)
        || !cacheContext.trackType().name().equals(trackType)
        || !cacheContext.sourceIdentity().equals(sourceIdentity)) {
        return false;
      }
      if (cacheContext.sourceFingerprint() != null) {
        final var storedSourceFingerprint = readFingerprintAttrs(reader, PRECOMPUTE_META_GROUP_PATH, "source");
        if (!storedSourceFingerprint.matches(cacheContext.sourceFingerprint())) {
          return false;
        }
      }
      final var storedHictFingerprint = readFingerprintAttrs(reader, PRECOMPUTE_META_GROUP_PATH, "hict");
      return storedHictFingerprint.matches(cacheContext.hictFingerprint());
    } catch (final RuntimeException e) {
      return false;
    }
  }

  private static @NotNull FileFingerprint readFingerprintAttrs(final @NotNull ch.systemsx.cisd.hdf5.IHDF5Reader reader,
                                                               final @NotNull String groupPath,
                                                               final @NotNull String prefix) {
    return new FileFingerprint(
      reader.int64().getAttr(groupPath, prefix + "_sizeBytes"),
      reader.int64().getAttr(groupPath, prefix + "_modifiedAtMs"),
      reader.string().getAttr(groupPath, prefix + "_sha256"),
      reader.string().getAttr(groupPath, prefix + "_sha512")
    );
  }

  private static @NotNull String precomputeGroupPath(final long bpResolution,
                                                     final @NotNull String modeKey,
                                                     final @NotNull String assemblySignature) {
    return "/cache/resolutions/" + bpResolution + "/modes/" + modeKey + "/assemblies/" + assemblySignature;
  }

  private static void ensureGroupPath(final @NotNull ch.systemsx.cisd.hdf5.IHDF5Writer writer,
                                      final @NotNull String groupPath) {
    final var parts = groupPath.split("/");
    final var current = new StringBuilder();
    for (final var part : parts) {
      if (part == null || part.isBlank()) {
        continue;
      }
      current.append('/').append(part);
      final var path = current.toString();
      if (!writer.object().isGroup(path)) {
        writer.object().createGroup(path);
      }
    }
  }

  private static @NotNull String computeAssemblySignature(final @NotNull List<AssemblySegment> orderedSegments,
                                                          final long bpResolution) {
    long hash = 1469598103934665603L;
    hash = fnv1a(hash, bpResolution);
    hash = fnv1a(hash, orderedSegments.size());
    for (final var segment : orderedSegments) {
      hash = fnv1a(hash, segment.sourceStart());
      hash = fnv1a(hash, segment.sourceEnd());
      hash = fnv1a(hash, segment.assemblyStart());
      hash = fnv1a(hash, segment.assemblyEnd());
      hash = fnv1a(hash, segment.visiblePxStart());
      hash = fnv1a(hash, segment.visiblePxEnd());
      hash = fnv1a(hash, segment.firstOwnedBinOffset());
      hash = fnv1a(hash, segment.reversed() ? 1L : 0L);
    }
    return Long.toUnsignedString(hash, 16);
  }

  private static long fnv1a(long hash, final long value) {
    hash ^= value;
    hash *= 1099511628211L;
    return hash;
  }

  private static @NotNull String sha256Hex(final @NotNull String input) {
    try {
      final var digest = MessageDigest.getInstance("SHA-256").digest(input.getBytes(StandardCharsets.UTF_8));
      final var sb = new StringBuilder(digest.length * 2);
      for (final byte b : digest) {
        sb.append(String.format("%02x", b));
      }
      return sb.toString();
    } catch (final NoSuchAlgorithmException e) {
      throw new RuntimeException("SHA-256 is not available", e);
    }
  }

  private static @NotNull List<String> modeKeysForTrack(final @NotNull TrackState track) {
    return switch (track.type()) {
      case BIGWIG -> List.of("MAX", "MEAN", "SUM");
      case BAM -> List.of("COVERAGE", "READ_DENSITY");
      case BED, VCF, GFF_GTF, COOLER_WEIGHTS -> List.of("DEFAULT");
      case UNSUPPORTED -> List.of("DEFAULT");
    };
  }

  private static @NotNull String activeModeKey(final @NotNull TrackState track) {
    return switch (track.type()) {
      case BIGWIG -> track.bigWigAggregationMode().name();
      case BAM -> track.bamRenderMode().name();
      case BED, VCF, GFF_GTF, COOLER_WEIGHTS, UNSUPPORTED -> "DEFAULT";
    };
  }

  private static @NotNull BamRenderMode bamModeForKey(final @NotNull BamRenderMode fallback,
                                                       final @NotNull String modeKey) {
    return switch (modeKey) {
      case "READ_DENSITY" -> BamRenderMode.READ_DENSITY;
      case "COVERAGE" -> BamRenderMode.COVERAGE;
      default -> fallback;
    };
  }

  private static @NotNull BigWigAggregationMode bigWigModeForKey(final @NotNull BigWigAggregationMode fallback,
                                                                  final @NotNull String modeKey) {
    return switch (modeKey) {
      case "MAX" -> BigWigAggregationMode.MAX;
      case "MEAN" -> BigWigAggregationMode.MEAN;
      case "SUM" -> BigWigAggregationMode.SUM;
      default -> fallback;
    };
  }

  private static @NotNull PrecomputeAggregationStrategy aggregationStrategy(final @NotNull TrackState track) {
    return switch (track.type()) {
      case BIGWIG -> switch (track.bigWigAggregationMode()) {
        case MAX -> PrecomputeAggregationStrategy.MAX_SIGNED;
        case MEAN, SUM -> PrecomputeAggregationStrategy.MEAN_BP_WEIGHTED;
      };
      case BAM -> switch (track.bamRenderMode()) {
        case COVERAGE -> PrecomputeAggregationStrategy.MEAN_BP_WEIGHTED;
        case READ_DENSITY -> PrecomputeAggregationStrategy.SUM;
      };
      case BED -> isBedGraph(track.sourceFile().toLowerCase(Locale.ROOT))
        ? PrecomputeAggregationStrategy.MAX_SIGNED
        : PrecomputeAggregationStrategy.MAX;
      case VCF, GFF_GTF, COOLER_WEIGHTS, UNSUPPORTED -> PrecomputeAggregationStrategy.MAX;
    };
  }

  private static int nativeStrategyCode(final @NotNull PrecomputeAggregationStrategy strategy) {
    return switch (strategy) {
      case MAX -> 1;
      case MEAN_ALL_PIXELS -> 2;
      case MEAN_PRESENT_PIXELS -> 3;
      case SUM -> 4;
      case MEAN_BP_WEIGHTED, MAX_SIGNED -> throw new IllegalArgumentException("Signed/base-weighted signals use their stored support");
    };
  }

  private @NotNull SegmentBuildResult buildSourceToAssemblySegments(final @NotNull ChunkedFile chunkedFile,
                                                                    final @NotNull Map<String, String> linkedFastaAliasesBySource,
                                                                    final long bpResolution) {
    return buildSourceToAssemblySegments(chunkedFile, linkedFastaAliasesBySource, bpResolution, false);
  }

  private @NotNull SegmentBuildResult buildSourceToAssemblySegments(
    ChunkedFile chunkedFile, Map<String, String> linkedFastaAliasesBySource, long bpResolution, boolean includeHidden
  ) {
    return buildSourceToAssemblySegments(chunkedFile,linkedFastaAliasesBySource,bpResolution,includeHidden,false);
  }

  private @NotNull SegmentBuildResult buildSourceToAssemblySegments(
    ChunkedFile chunkedFile, Map<String,String> linkedFastaAliasesBySource, long bpResolution, boolean includeHidden, boolean sequenceGrid
  ) {
    final var resolutionOrder = chunkedFile.getResolutionToIndex().get(bpResolution);
    if (resolutionOrder == null) {
      throw new IllegalArgumentException("Unsupported resolution for 1D track query: " + bpResolution);
    }
    final var contigs = chunkedFile.getAssemblyInfo().contigs();
    final var sourceToAssemblySegments = new SourceSegmentMap(contigs, chunkedFile);
    final var orderedSegments = new ArrayList<AssemblySegment>();
    long assemblyCursor = 0L;
    long visiblePxCursor = 0L;
    for (int contigIndex = 0; contigIndex < contigs.size(); ++contigIndex) {
      final ContigTree.ContigTuple tuple = contigs.get(contigIndex);
      final var descriptor = tuple.descriptor();
      final var sourceName = descriptor.getContigNameInSourceFASTA();
      final var originalName = descriptor.getContigName();
      final var displayName = chunkedFile.getContigDisplayName(descriptor.getContigId());
      final var sourceStart = descriptor.getOffsetInSourceFASTA();
      final var sourceEnd = sourceStart + descriptor.getLengthBp();
      final var assemblyStart = assemblyCursor;
      final var assemblyEnd = assemblyCursor + descriptor.getLengthBp();
      final var visibleAtResolution = sequenceGrid ? SequenceDisplayAxis.isVisible(descriptor)
        : includeHidden || descriptor.getPresenceAtResolution().get(resolutionOrder) == ContigHideType.SHOWN;
      final var lengthPxAtResolution = sequenceGrid ? descriptor.getLengthBp() : descriptor.getLengthBinsAtResolution()[resolutionOrder];
      if (visibleAtResolution && lengthPxAtResolution > 0L) {
        final var segment = new AssemblySegment(
          sourceStart,
          sourceEnd,
          assemblyStart,
          assemblyEnd,
          tuple.direction() == ContigDirection.REVERSED,
          visiblePxCursor,
          visiblePxCursor + lengthPxAtResolution,
          sequenceGrid ? 0L : chunkedFile.firstOwnedBinOffset(descriptor, resolutionOrder)
        );
        orderedSegments.add(segment);
        sourceToAssemblySegments.computeIfAbsent(sourceName, key -> new ArrayList<>()).add(segment);
        if (originalName != null && !originalName.isBlank() && !originalName.equals(sourceName)) {
          sourceToAssemblySegments.computeIfAbsent(originalName, key -> new ArrayList<>()).add(segment);
        }
        if (displayName != null && !displayName.isBlank()
          && !displayName.equals(sourceName)
          && !displayName.equals(originalName)) {
          sourceToAssemblySegments.computeIfAbsent(displayName, key -> new ArrayList<>()).add(segment);
        }
        final var aliasName = linkedFastaAliasesBySource.get(sourceName);
        if (aliasName != null && !aliasName.equals(sourceName)) {
          sourceToAssemblySegments.computeIfAbsent(aliasName, key -> new ArrayList<>()).add(segment);
        }
        visiblePxCursor += lengthPxAtResolution;
      }
      assemblyCursor = assemblyEnd;
    }
    sourceToAssemblySegments.values().forEach(list -> list.sort(Comparator.comparingLong(AssemblySegment::sourceStart)));
    return new SegmentBuildResult(sourceToAssemblySegments, orderedSegments, visiblePxCursor);
  }

  private boolean isSupportedTrackPath(final @NotNull String path) {
    final var lowered = path.toLowerCase(Locale.ROOT);
    return SUPPORTED_EXTENSIONS.stream().anyMatch(lowered::endsWith);
  }

  private @NotNull Path resolveDataPath(final @NotNull String relativePath) {
    final var resolved = this.dataDirectory.resolve(relativePath).normalize().toAbsolutePath();
    if (!resolved.startsWith(this.dataDirectory)) {
      throw new IllegalArgumentException("Path " + relativePath + " is outside DATA_DIR");
    }
    if (!Files.exists(resolved) || !Files.isRegularFile(resolved)) {
      throw new IllegalArgumentException("Track file " + relativePath + " does not exist");
    }
    return resolved;
  }

  private static @NotNull String normalizeColor(final String requestedColor, final @NotNull String fallback) {
    if (requestedColor == null) {
      return fallback;
    }
    final var trimmed = requestedColor.trim();
    if (trimmed.matches("^#[0-9a-fA-F]{6}$")) {
      return trimmed.toLowerCase(Locale.ROOT);
    }
    return fallback;
  }

  private static double sanitizeTrackRangeValue(final @Nullable Double value, final double fallback) {
    if (value == null || !Double.isFinite(value)) {
      return fallback;
    }
    return value;
  }

  private static @NotNull SignalRange normalizeTrackRange(final double min, final double max) {
    if (!Double.isFinite(min) || !Double.isFinite(max) || max <= min) {
      return new SignalRange(0.0d, 1.0d);
    }
    return new SignalRange(min, max);
  }

  private static int findTrackIndex(final @NotNull List<TrackState> entries,
                                    final @NotNull String trackId) {
    for (int i = 0; i < entries.size(); i++) {
      if (entries.get(i).trackId().equals(trackId)) {
        return i;
      }
    }
    return -1;
  }

  private static @NotNull String colorForIndex(final int index) {
    if (COLOR_PALETTE.isEmpty()) {
      return "#4e79a7";
    }
    return COLOR_PALETTE.get(Math.floorMod(index, COLOR_PALETTE.size()));
  }

  private static @NotNull String normalizeSourceName(final String requestedSource) {
    if (requestedSource != null && "SECONDARY".equalsIgnoreCase(requestedSource.trim())) {
      return "SECONDARY";
    }
    return "PRIMARY";
  }

  public static boolean isSecondaryWeightsSource(String sourceFile) {
    return sourceFile.equals(COOLER_WEIGHTS_SOURCE_FILE_SECONDARY)
      || sourceFile.startsWith(COOLER_WEIGHTS_SOURCE_FILE_SECONDARY + "/");
  }

  private static @NotNull String coolerWeightsSourceFile(final @NotNull String source) {
    return "SECONDARY".equals(source)
      ? COOLER_WEIGHTS_SOURCE_FILE_SECONDARY
      : COOLER_WEIGHTS_SOURCE_FILE_PRIMARY;
  }

  private static @NotNull TrackDataSource createDataSource(final @NotNull TrackType trackType,
                                                           final @NotNull Path resolvedPath) {
    return switch (trackType) {
      case BED -> InMemoryTrackDataSource.fromBed(resolvedPath);
      case VCF -> InMemoryTrackDataSource.fromVcf(resolvedPath);
      case GFF_GTF -> InMemoryTrackDataSource.fromGffOrGtf(resolvedPath);
      case BIGWIG -> new BigWigTrackDataSource(resolvedPath);
      case BAM -> new BamTrackDataSource(resolvedPath);
      case COOLER_WEIGHTS -> new CoolerWeightsTrackDataSource("PRIMARY", null);
      case UNSUPPORTED -> throw new IllegalStateException("Unexpected unsupported track type");
    };
  }

  private static TrackDataSource prepareDataSource(TrackType type, Path source) {
    if (WorkerProgress.inWorker() || System.getProperty("hict.worker.logDirectory") == null) {
      return createDataSource(type, source);
    }
    final boolean text = type == TrackType.BED || type == TrackType.GFF_GTF || type == TrackType.VCF;
    final var scratch = new ConversionScratch(message -> log.warn("Track {}: {}", source.getFileName(), message));
    boolean retained = false;
    try {
      final var directory = scratch.createRuntimeDirectory();
      final var before = Files.readAttributes(source, BasicFileAttributes.class);
      WorkerJobs.index("track_open", "track-open", source, List.of(source.toString(), directory.toString()), true,
        message -> log.debug("Track {}: {}", source.getFileName(), message));
      final var after = Files.readAttributes(source, BasicFileAttributes.class);
      if (before.size() != after.size() || !before.lastModifiedTime().equals(after.lastModifiedTime()) ||
          !Objects.equals(before.fileKey(), after.fileKey())) {
        throw new IOException("The track changed while HiCT was opening it. Add the file again.");
      }
      if (!text) return createDataSource(type, source);
      final var indexed = readTextTrackIndex(directory, scratch);
      retained = true;
      return indexed;
    } catch (InterruptedException cancelled) {
      Thread.currentThread().interrupt();
      throw new CancellationException("Track request closed");
    } catch (RuntimeException failure) {
      throw failure;
    } catch (Exception failure) {
      throw new IllegalArgumentException(ConversionScratch.describe(failure), failure);
    } finally {
      if (!retained) scratch.close();
    }
  }

  public static void runOpenWorker(Path source, Path directory) throws Exception {
    try (var data = createDataSource(TrackType.fromPath(source), source)) {
      if (data instanceof InMemoryTrackDataSource indexed) writeTextTrackIndex(directory, indexed);
    }
  }

  private static @NotNull Set<String> buildSourceNameSet(final @NotNull ChunkedFile chunkedFile,
                                                          final @NotNull Map<String, String> linkedFastaAliasesBySource) {
    final var names = new TreeSet<String>(String.CASE_INSENSITIVE_ORDER);
    for (final var tuple : chunkedFile.getAssemblyInfo().contigs()) {
      final var sourceName = tuple.descriptor().getContigNameInSourceFASTA();
      if (sourceName != null && !sourceName.isBlank()) {
        names.add(sourceName);
      }
      final var alias = linkedFastaAliasesBySource.get(sourceName);
      if (alias != null && !alias.isBlank()) {
        names.add(alias);
      }
    }
    return names;
  }

  private static @NotNull Set<String> buildAssemblyNameSet(final @NotNull ChunkedFile chunkedFile) {
    final var names = new TreeSet<String>(String.CASE_INSENSITIVE_ORDER);
    for (final var tuple : chunkedFile.getAssemblyInfo().contigs()) {
      final var descriptor = tuple.descriptor();
      final var originalName = descriptor.getContigName();
      if (originalName != null && !originalName.isBlank()) {
        names.add(originalName);
      }
      final var displayName = chunkedFile.getContigDisplayName(descriptor.getContigId());
      if (displayName != null && !displayName.isBlank()) {
        names.add(displayName);
      }
    }
    return names;
  }

  private static @NotNull String resolveCompatibilityStatus(final int totalNames, final int matchedAny) {
    if (totalNames <= 0 || matchedAny >= totalNames) {
      return "ok";
    }
    final var ratio = matchedAny / (double) Math.max(1, totalNames);
    if (ratio >= 0.5d) {
      return "warning";
    }
    return "error";
  }

  private static @NotNull String buildCompatibilityMessage(final @NotNull TrackType trackType,
                                                           final int totalNames,
                                                           final int matchedAny,
                                                           final int unknownNamesCount) {
    if (totalNames <= 0) {
      return "Track has no contig/chromosome names to validate.";
    }
    if (matchedAny >= totalNames) {
      return "Track names are compatible with the current assembly.";
    }
    return "Track " + trackType.name() + " contains " + unknownNamesCount
      + " names that do not match current/source assembly names.";
  }

  private static @NotNull BamRenderMode parseBamRenderMode(final String mode, final @NotNull BamRenderMode fallback) {
    if (mode == null || mode.isBlank()) {
      return fallback;
    }
    try {
      return BamRenderMode.valueOf(mode.trim().toUpperCase(Locale.ROOT));
    } catch (final IllegalArgumentException ex) {
      throw new IllegalArgumentException("Unsupported BAM render mode: " + mode + ". Supported: COVERAGE, READ_DENSITY");
    }
  }

  private static @NotNull BigWigAggregationMode parseBigWigAggregationMode(final String mode,
                                                                            final @NotNull BigWigAggregationMode fallback) {
    if (mode == null || mode.isBlank()) {
      return fallback;
    }
    try {
      return BigWigAggregationMode.valueOf(mode.trim().toUpperCase(Locale.ROOT));
    } catch (final IllegalArgumentException ex) {
      throw new IllegalArgumentException("Unsupported BigWig aggregation mode: " + mode + ". Supported: MAX, MEAN, SUM");
    }
  }

  private static void closeDataSourceQuietly(final @NotNull TrackDataSource dataSource) {
    try {
      dataSource.close();
    } catch (final Exception e) {
      log.warn("Failed to close track data source", e);
    }
  }

  private static long parseLongOrThrow(final @NotNull String value, final @NotNull String fieldName, final long lineNo) {
    try {
      return Long.parseLong(value);
    } catch (final NumberFormatException nfe) {
      throw new IllegalArgumentException("Cannot parse " + fieldName + " at line " + lineNo + ": " + value);
    }
  }

  private static double parseOptionalDouble(final String value, final double defaultValue) {
    if (value == null || value.isBlank()) {
      return defaultValue;
    }
    try {
      return Double.parseDouble(value);
    } catch (final NumberFormatException ignored) {
      return defaultValue;
    }
  }

  private static @Nullable Double parseNullableDouble(final String value) {
    if (value == null || value.isBlank()) {
      return null;
    }
    try {
      return Double.parseDouble(value);
    } catch (final NumberFormatException ignored) {
      return null;
    }
  }

  private static boolean isBedStrandToken(final String token) {
    if (token == null) {
      return false;
    }
    final var trimmed = token.trim();
    return "+".equals(trimmed) || "-".equals(trimmed) || ".".equals(trimmed);
  }

  private static @Nullable String normalizeStrand(final String token) {
    if (!isBedStrandToken(token)) {
      return null;
    }
    final var trimmed = token.trim();
    return ".".equals(trimmed) ? null : trimmed;
  }

  private static @NotNull Map<String, String> parseGffAttributes(final @Nullable String rawAttributes,
                                                                  final boolean gtfMode) {
    if (rawAttributes == null || rawAttributes.isBlank() || ".".equals(rawAttributes.trim())) {
      return Map.of();
    }
    final var parsed = new LinkedHashMap<String, String>();
    final var tokens = rawAttributes.split(";");
    for (final var token : tokens) {
      if (token == null || token.isBlank()) {
        continue;
      }
      final var trimmed = token.trim();
      if (gtfMode) {
        final int firstSpace = trimmed.indexOf(' ');
        if (firstSpace <= 0 || firstSpace >= trimmed.length() - 1) {
          continue;
        }
        final var key = trimmed.substring(0, firstSpace).trim();
        var value = trimmed.substring(firstSpace + 1).trim();
        if (value.startsWith("\"") && value.endsWith("\"") && value.length() >= 2) {
          value = value.substring(1, value.length() - 1);
        }
        if (!key.isBlank() && !value.isBlank()) {
          parsed.putIfAbsent(key, value);
        }
      } else {
        final int eqIndex = trimmed.indexOf('=');
        if (eqIndex <= 0 || eqIndex >= trimmed.length() - 1) {
          continue;
        }
        final var key = trimmed.substring(0, eqIndex).trim();
        final var value = trimmed.substring(eqIndex + 1).trim();
        if (!key.isBlank() && !value.isBlank()) {
          parsed.putIfAbsent(key, value);
        }
      }
    }
    return parsed;
  }

  private static @Nullable String firstNonBlank(final @Nullable String... candidates) {
    if (candidates == null) {
      return null;
    }
    for (final var candidate : candidates) {
      if (candidate != null && !candidate.isBlank()) {
        return candidate;
      }
    }
    return null;
  }

  private static boolean isGffBlockLikeFeature(final @NotNull String featureTypeLower) {
    return switch (featureTypeLower) {
      case "exon", "cds", "utr", "five_prime_utr", "three_prime_utr", "start_codon", "stop_codon" -> true;
      default -> false;
    };
  }

  private static boolean isGffTranscriptLikeFeature(final @NotNull String featureTypeLower) {
    return switch (featureTypeLower) {
      case "transcript",
        "mrna",
        "ncrna",
        "trna",
        "rrna",
        "snrna",
        "snorna",
        "lncrna",
        "mirna",
        "pirna",
        "guide_rna",
        "primary_transcript",
        "pseudogenic_transcript" -> true;
      default -> false;
    };
  }

  private static boolean isGffGeneLikeFeature(final @NotNull String featureTypeLower) {
    return "gene".equals(featureTypeLower) || "pseudogene".equals(featureTypeLower);
  }

  private static boolean isGffCodingFeature(final @NotNull String featureTypeLower) {
    return "cds".equals(featureTypeLower) || "start_codon".equals(featureTypeLower) || "stop_codon".equals(featureTypeLower);
  }

  private static @Nullable String sanitizeGffGroupToken(final @Nullable String token) {
    if (token == null || token.isBlank()) {
      return null;
    }
    final var primary = token.split(",")[0].trim();
    if (primary.isBlank()) {
      return null;
    }
    if (primary.startsWith("\"") && primary.endsWith("\"") && primary.length() > 1) {
      return primary.substring(1, primary.length() - 1);
    }
    return primary;
  }

  private static @Nullable String resolveGffGroupKey(final @NotNull Map<String, String> attributes,
                                                      final @NotNull String featureTypeLower) {
    final var transcriptLike = sanitizeGffGroupToken(firstNonBlank(
      attributes.get("transcript_id"),
      attributes.get("transcriptId"),
      attributes.get("Parent"),
      attributes.get("ID")
    ));
    if (transcriptLike != null) {
      return "tx:" + transcriptLike;
    }
    if (isGffGeneLikeFeature(featureTypeLower) || isGffTranscriptLikeFeature(featureTypeLower)) {
      final var geneLike = sanitizeGffGroupToken(firstNonBlank(
        attributes.get("gene_id"),
        attributes.get("gene"),
        attributes.get("gene_name"),
        attributes.get("Name"),
        attributes.get("ID")
      ));
      if (geneLike != null) {
        return "gene:" + geneLike;
      }
    }
    return null;
  }

  private static @NotNull BufferedReader openMaybeGzipReader(final @NotNull Path filePath) throws IOException {
    final InputStream baseStream = Files.newInputStream(filePath);
    final InputStream dataStream;
    final var lowered = filePath.getFileName().toString().toLowerCase(Locale.ROOT);
    if (lowered.endsWith(".gz")) {
      dataStream = new GZIPInputStream(baseStream);
    } else {
      dataStream = baseStream;
    }
    return new BufferedReader(new InputStreamReader(dataStream, StandardCharsets.UTF_8));
  }

  static long localPxToAssemblyBp(final @NotNull AssemblySegment segment,
                                          final long localPx,
                                          final long bpResolution) {
    final var segmentLengthBp = segment.assemblyEnd() - segment.assemblyStart();
    if (segmentLengthBp <= 0L) {
      return segment.assemblyStart();
    }
    final var segmentLengthPx = Math.max(1L, segment.visiblePxEnd() - segment.visiblePxStart());
    final var clampedLocalPx = Math.max(0L, Math.min(localPx, segmentLengthPx - 1L));
    final long localBp = ru.itmo.ctlab.hict.hict_library.domain.BinCoordinateMapper.binToBp(
      clampedLocalPx, segmentLengthBp, segmentLengthPx, bpResolution, segment.firstOwnedBinOffset(), segment.reversed());
    return Math.max(segment.assemblyStart(), Math.min(segment.assemblyEnd() - 1L, segment.assemblyStart() + localBp));
  }

  static long assemblyBpToLocalPx(final @NotNull AssemblySegment segment,
                                          final long assemblyBp,
                                          final long bpResolution) {
    final var segmentLengthBp = segment.assemblyEnd() - segment.assemblyStart();
    if (segmentLengthBp <= 0L) {
      return 0L;
    }
    final var segmentLengthPx = Math.max(1L, segment.visiblePxEnd() - segment.visiblePxStart());
    final var clampedBp = Math.max(segment.assemblyStart(), Math.min(assemblyBp, segment.assemblyEnd() - 1L));
    final var inContigOffsetBp = clampedBp - segment.assemblyStart();
    final long localPx = ru.itmo.ctlab.hict.hict_library.domain.BinCoordinateMapper.bpToBin(
      inContigOffsetBp, segmentLengthBp, segmentLengthPx, bpResolution, segment.firstOwnedBinOffset(), segment.reversed());
    return Math.max(0L, Math.min(localPx, segmentLengthPx - 1L));
  }

  private static long mapVisiblePxToAssemblyBp(final long px,
                                               final @NotNull List<AssemblySegment> orderedSegments,
                                               final long bpResolution) {
    if (orderedSegments.isEmpty()) {
      return 0L;
    }
    int lo = 0;
    int hi = orderedSegments.size();
    while (lo < hi) {
      final int mid = (lo + hi) >>> 1;
      if (orderedSegments.get(mid).visiblePxEnd() <= px) {
        lo = mid + 1;
      } else {
        hi = mid;
      }
    }
    final int idx = Math.max(0, Math.min(lo, orderedSegments.size() - 1));
    AssemblySegment segment = orderedSegments.get(idx);
    if (px < segment.visiblePxStart() && idx > 0) {
      segment = orderedSegments.get(idx - 1);
    }
    final var localPx = Math.max(0L, px - segment.visiblePxStart());
    return localPxToAssemblyBp(segment, localPx, bpResolution);
  }

  private static long mapAssemblyBpToVisiblePx(final long assemblyBp,
                                               final @NotNull List<AssemblySegment> orderedSegments,
                                               final long bpResolution,
                                               final long totalVisiblePixels) {
    if (orderedSegments.isEmpty() || totalVisiblePixels <= 0L) {
      return 0L;
    }
    if (assemblyBp <= orderedSegments.get(0).assemblyStart()) {
      return 0L;
    }
    if (assemblyBp >= orderedSegments.get(orderedSegments.size() - 1).assemblyEnd()) {
      return totalVisiblePixels;
    }
    int lo = 0;
    int hi = orderedSegments.size();
    while (lo < hi) {
      final int mid = (lo + hi) >>> 1;
      if (orderedSegments.get(mid).assemblyEnd() <= assemblyBp) {
        lo = mid + 1;
      } else {
        hi = mid;
      }
    }
    final int idx = Math.max(0, Math.min(lo, orderedSegments.size() - 1));
    final var segment = orderedSegments.get(idx);
    if (assemblyBp < segment.assemblyStart()) {
      return segment.visiblePxStart();
    }
    final var localPx = assemblyBpToLocalPx(segment, assemblyBp, bpResolution);
    return Math.max(0L, Math.min(totalVisiblePixels, segment.visiblePxStart() + localPx));
  }

  private static @NotNull Optional<SourceInterval> mapVisiblePxIntervalToSegmentSource(final @NotNull AssemblySegment segment,
                                                                                        final long queryStartPx,
                                                                                        final long queryEndPx,
                                                                                        final long bpResolution) {
    final var overlapStartPx = Math.max(queryStartPx, segment.visiblePxStart());
    final var overlapEndPx = Math.min(queryEndPx, segment.visiblePxEnd());
    if (overlapEndPx <= overlapStartPx) {
      return Optional.empty();
    }
    final var localStartPx = overlapStartPx - segment.visiblePxStart();
    final var localEndPx = overlapEndPx - segment.visiblePxStart();
    final var assemblyStart = localPxToAssemblyBp(segment, localStartPx, bpResolution);
    // A retained first/last bin may represent fewer than resolution bases.
    // Its exclusive edge is the next bin boundary, never start + resolution.
    final var assemblyEnd = localEndPx >= segment.visiblePxEnd() - segment.visiblePxStart()
      ? segment.assemblyEnd() : localPxToAssemblyBp(segment, localEndPx, bpResolution);
    if (assemblyEnd <= assemblyStart) {
      return Optional.empty();
    }
    return mapAssemblyIntervalToSegmentSource(segment, assemblyStart, assemblyEnd);
  }

  private static @NotNull Optional<ProjectedFeature> projectSourceIntervalOnSegment(final @NotNull AssemblySegment segment,
                                                                                     final long sourceStart,
                                                                                     final long sourceEnd,
                                                                                     final double value,
                                                                                     final String label,
                                                                                     final long queryStartPx,
                                                                                     final long queryEndPx,
                                                                                     final long bpResolution) {
    return projectSourceIntervalOnSegmentRaw(
      segment,
      sourceStart,
      sourceEnd,
      value,
      label,
      queryStartPx,
      queryEndPx,
      bpResolution
    );
  }

  private static @NotNull Optional<ProjectedFeature> projectSourceFeatureOnSegment(final @NotNull AssemblySegment segment,
                                                                                    final @NotNull FeatureRange feature,
                                                                                    final Map<String, List<AssemblySegment>> sourceSegments,
                                                                                    final long queryStartPx,
                                                                                    final long queryEndPx,
                                                                                    final long bpResolution) {
    final var projectedBase = projectSourceIntervalOnSegmentRaw(
      segment,
      feature.start(),
      feature.end(),
      feature.value(),
      feature.label(),
      queryStartPx,
      queryEndPx,
      bpResolution
    );
    if (projectedBase.isEmpty()) {
      return Optional.empty();
    }
    Long thickStartBp = null;
    Long thickEndBp = null;
    Long thickStartPx = null;
    Long thickEndPx = null;
    if (feature.thickStart() != null && feature.thickEnd() != null && feature.thickEnd() > feature.thickStart()) {
      final var projectedThick = projectSourceIntervalOnSegmentRaw(
        segment,
        feature.thickStart(),
        feature.thickEnd(),
        feature.value(),
        null,
        queryStartPx,
        queryEndPx,
        bpResolution
      );
      if (projectedThick.isPresent()) {
        thickStartBp = projectedThick.get().startBp();
        thickEndBp = projectedThick.get().endBp();
        thickStartPx = projectedThick.get().startPx();
        thickEndPx = projectedThick.get().endPx();
      }
    }
    final var projectedBlocks = new ArrayList<ProjectedBlock>();
    for (final var block : feature.blocks()) {
      if (block == null || block.end() <= block.start()) {
        continue;
      }
      final var projectedBlock = projectSourceIntervalOnSegmentRaw(
        segment,
        block.start(),
        block.end(),
        feature.value(),
        null,
        queryStartPx,
        queryEndPx,
        bpResolution
      );
      if (projectedBlock.isPresent()) {
        final var interval = projectedBlock.get();
        projectedBlocks.add(new ProjectedBlock(
          interval.startBp(),
          interval.endBp(),
          interval.startPx(),
          interval.endPx(),
          block.coding()
        ));
      }
    }
    projectedBlocks.sort(Comparator.comparingLong(ProjectedBlock::startPx));
    final var projected = projectedBase.get();
    var attributes = feature.attributes();
    var label = projected.label();
    var strand = feature.strand();
    if (segment.reversed()) strand = "+".equals(strand) ? "-" : "-".equals(strand) ? "+" : strand;
    if (feature.searchMetadata() != null && sourceSegments instanceof SourceSegmentMap sourceMap) {
      var metadata = feature.searchMetadata();
      var projection = sourceMap.project(metadata, feature.attributes().get("field13"));
      attributes = new LinkedHashMap<>(attributes);
      attributes.remove("field13");
      attributes.put("queryId", metadata.queryId());
      attributes.put("query", metadata.description());
      attributes.put("hitId", metadata.hitId());
      attributes.put("matchStatus", projection.status().name().toLowerCase(Locale.ROOT));
      attributes.put("sequencePreserved", Boolean.toString(projection.sequencePreserved()));
      attributes.put("originalMatchLength", Long.toString(metadata.path().length()));
      attributes.put("currentFragmentLength", Long.toString(Math.min(feature.end(), segment.sourceEnd()) - Math.max(feature.start(), segment.sourceStart())));
      attributes.put("analysisSnapshot", metadata.snapshotFingerprint());
      attributes.put("itemRgb", "+".equals(strand) ? metadata.forwardColor() : metadata.reverseColor());
      label = metadata.description();
      var warning = searchHitWarning(metadata, projection, sourceMap.editedSince(metadata).joins());
      if (warning != null) {
        label = "⚠ " + label;
        attributes.put("analysisWarning", warning);
        if (!projection.sequencePreserved()) attributes.put("disruptedMatch", "true");
      }
    }
    return Optional.of(new ProjectedFeature(
      projected.startBp(),
      projected.endBp(),
      projected.startPx(),
      projected.endPx(),
      projected.value(),
      label,
      strand,
      thickStartBp,
      thickEndBp,
      thickStartPx,
      thickEndPx,
      feature.featureType(),
      projectedBlocks,
      attributes
    ));
  }

  private static @NotNull Optional<ProjectedFeature> projectSourceIntervalOnSegmentRaw(final @NotNull AssemblySegment segment,
                                                                                        final long sourceStart,
                                                                                        final long sourceEnd,
                                                                                        final double value,
                                                                                        final String label,
                                                                                        final long queryStartPx,
                                                                                        final long queryEndPx,
                                                                                        final long bpResolution) {
    final var clippedSourceStart = Math.max(sourceStart, segment.sourceStart());
    final var clippedSourceEnd = Math.min(sourceEnd, segment.sourceEnd());
    if (clippedSourceEnd <= clippedSourceStart) {
      return Optional.empty();
    }
    final var segmentLength = segment.sourceEnd() - segment.sourceStart();
    final var localStart = clippedSourceStart - segment.sourceStart();
    final var localEnd = clippedSourceEnd - segment.sourceStart();

    final long assemblyStart;
    final long assemblyEnd;
    if (!segment.reversed()) {
      assemblyStart = segment.assemblyStart() + localStart;
      assemblyEnd = segment.assemblyStart() + localEnd;
    } else {
      assemblyStart = segment.assemblyStart() + (segmentLength - localEnd);
      assemblyEnd = segment.assemblyStart() + (segmentLength - localStart);
    }

    final var clippedAssemblyStart = Math.max(segment.assemblyStart(), Math.min(assemblyStart, assemblyEnd));
    final var clippedAssemblyEnd = Math.min(segment.assemblyEnd(), Math.max(assemblyStart, assemblyEnd));
    if (clippedAssemblyEnd <= clippedAssemblyStart) {
      return Optional.empty();
    }
    final var localStartPx = assemblyBpToLocalPx(segment, clippedAssemblyStart, bpResolution);
    final var localEndPx = assemblyBpToLocalPx(
      segment,
      Math.max(clippedAssemblyStart, clippedAssemblyEnd - 1L),
      bpResolution
    ) + 1L;
    final var featureStartPx = segment.visiblePxStart() + localStartPx;
    final var featureEndPx = segment.visiblePxStart() + localEndPx;
    final var clippedStartPx = Math.max(queryStartPx, featureStartPx);
    final var clippedEndPx = Math.min(queryEndPx, featureEndPx);
    if (clippedEndPx <= clippedStartPx) {
      return Optional.empty();
    }
    return Optional.of(new ProjectedFeature(
      clippedAssemblyStart,
      clippedAssemblyEnd,
      clippedStartPx,
      clippedEndPx,
      value,
      label,
      null,
      null,
      null,
      null,
      null,
      null,
      List.of(),
      Map.of()
    ));
  }

  private static @NotNull Optional<SourceInterval> mapAssemblyIntervalToSegmentSource(final @NotNull AssemblySegment segment,
                                                                                       final long assemblyStart,
                                                                                       final long assemblyEnd) {
    final var overlapAssemblyStart = Math.max(assemblyStart, segment.assemblyStart());
    final var overlapAssemblyEnd = Math.min(assemblyEnd, segment.assemblyEnd());
    if (overlapAssemblyEnd <= overlapAssemblyStart) {
      return Optional.empty();
    }
    final var localStart = overlapAssemblyStart - segment.assemblyStart();
    final var localEnd = overlapAssemblyEnd - segment.assemblyStart();
    final var segmentLength = segment.sourceEnd() - segment.sourceStart();
    if (!segment.reversed()) {
      return Optional.of(new SourceInterval(segment.sourceStart() + localStart, segment.sourceStart() + localEnd));
    }
    final var sourceStart = segment.sourceStart() + (segmentLength - localEnd);
    final var sourceEnd = segment.sourceStart() + (segmentLength - localStart);
    return Optional.of(new SourceInterval(sourceStart, sourceEnd));
  }

  private static @NotNull Optional<AssemblyBpInterval> projectSourceIntervalToAssemblyBp(final @NotNull AssemblyBpSegment segment,
                                                                                          final long sourceStart,
                                                                                          final long sourceEnd) {
    final var clippedSourceStart = Math.max(sourceStart, segment.sourceStart());
    final var clippedSourceEnd = Math.min(sourceEnd, segment.sourceEnd());
    if (clippedSourceEnd <= clippedSourceStart) {
      return Optional.empty();
    }
    final var segmentLength = segment.sourceEnd() - segment.sourceStart();
    final var localStart = clippedSourceStart - segment.sourceStart();
    final var localEnd = clippedSourceEnd - segment.sourceStart();
    final long assemblyStart;
    final long assemblyEnd;
    if (!segment.reversed()) {
      assemblyStart = segment.assemblyStart() + localStart;
      assemblyEnd = segment.assemblyStart() + localEnd;
    } else {
      assemblyStart = segment.assemblyStart() + (segmentLength - localEnd);
      assemblyEnd = segment.assemblyStart() + (segmentLength - localStart);
    }
    final var safeStart = Math.min(assemblyStart, assemblyEnd);
    final var safeEnd = Math.max(assemblyStart, assemblyEnd);
    if (safeEnd <= safeStart) {
      return Optional.empty();
    }
    return Optional.of(new AssemblyBpInterval(safeStart, safeEnd));
  }

  private @NotNull Map<String, List<AssemblyBpSegment>> buildSourceToAssemblyBpSegments(final @NotNull ChunkedFile chunkedFile,
                                                                                          final @NotNull Map<String, String> linkedFastaAliasesBySource) {
    final var sourceToAssemblySegments = new HashMap<String, List<AssemblyBpSegment>>();
    final var contigs = chunkedFile.getAssemblyInfo().contigs();
    long assemblyCursor = 0L;
    for (int contigIndex = 0; contigIndex < contigs.size(); ++contigIndex) {
      final ContigTree.ContigTuple tuple = contigs.get(contigIndex);
      final var descriptor = tuple.descriptor();
      final var sourceName = descriptor.getContigNameInSourceFASTA();
      final var originalName = descriptor.getContigName();
      final var displayName = chunkedFile.getContigDisplayName(descriptor.getContigId());
      final var sourceStart = descriptor.getOffsetInSourceFASTA();
      final var sourceEnd = sourceStart + descriptor.getLengthBp();
      final var assemblyStart = assemblyCursor;
      final var assemblyEnd = assemblyCursor + descriptor.getLengthBp();
      final var segment = new AssemblyBpSegment(
        sourceStart,
        sourceEnd,
        assemblyStart,
        assemblyEnd,
        tuple.direction() == ContigDirection.REVERSED
      );
      sourceToAssemblySegments.computeIfAbsent(sourceName, key -> new ArrayList<>()).add(segment);
      if (originalName != null && !originalName.isBlank() && !originalName.equals(sourceName)) {
        sourceToAssemblySegments.computeIfAbsent(originalName, key -> new ArrayList<>()).add(segment);
      }
      if (displayName != null && !displayName.isBlank()
        && !displayName.equals(sourceName)
        && !displayName.equals(originalName)) {
        sourceToAssemblySegments.computeIfAbsent(displayName, key -> new ArrayList<>()).add(segment);
      }
      final var aliasName = linkedFastaAliasesBySource.get(sourceName);
      if (aliasName != null && !aliasName.equals(sourceName)) {
        sourceToAssemblySegments.computeIfAbsent(aliasName, key -> new ArrayList<>()).add(segment);
      }
      assemblyCursor = assemblyEnd;
    }
    sourceToAssemblySegments.values().forEach(list -> list.sort(Comparator.comparingLong(AssemblyBpSegment::sourceStart)));
    return sourceToAssemblySegments;
  }

  private static @NotNull String resolveFeatureSearchLabel(final @NotNull FeatureRange feature,
                                                           final @NotNull String sourceName) {
    final var preferredLabel = normalizeBlankToNull(feature.label());
    if (preferredLabel != null) {
      return preferredLabel;
    }
    final var featureType = normalizeBlankToNull(feature.featureType());
    if (featureType != null) {
      return featureType;
    }
    return sourceName + ":" + feature.start() + "-" + feature.end();
  }

  private static @Nullable String normalizeBlankToNull(final @Nullable String value) {
    if (value == null) {
      return null;
    }
    final var trimmed = value.trim();
    return trimmed.isEmpty() ? null : trimmed;
  }

  private static @NotNull List<TrackBin> aggregateFeatures(final @NotNull List<ProjectedFeature> projectedFeatures,
                                                           final long queryStartPx,
                                                           final long queryEndPx,
                                                           final int widthPx,
                                                           final @NotNull List<AssemblySegment> orderedSegments,
                                                           final long bpResolution) {
    final var bucketCount = Math.max(1, widthPx);
    final var span = Math.max(1L, queryEndPx - queryStartPx);
    final var bucketSpan = Math.max(1.0d, span / (double) bucketCount);
    final double[] maxValues = new double[bucketCount];
    final long[] counts = new long[bucketCount];
    Arrays.fill(maxValues, 0.0d);
    for (final var feature : projectedFeatures) {
      int left = (int) Math.floor((feature.startPx() - queryStartPx) / bucketSpan);
      int right = (int) Math.ceil((feature.endPx() - queryStartPx) / bucketSpan) - 1;
      left = Math.max(0, Math.min(left, bucketCount - 1));
      right = Math.max(0, Math.min(right, bucketCount - 1));
      for (int i = left; i <= right; i++) {
        maxValues[i] = Math.max(maxValues[i], feature.value());
        counts[i]++;
      }
    }
    final var bins = new ArrayList<TrackBin>(bucketCount);
    for (int i = 0; i < bucketCount; i++) {
      if (counts[i] <= 0) {
        continue;
      }
      final var startPx = queryStartPx + (long) Math.floor(i * bucketSpan);
      final var endPx = Math.min(queryEndPx, queryStartPx + (long) Math.ceil((i + 1) * bucketSpan));
      final var safeEndPx = Math.max(startPx + 1L, endPx);
      bins.add(aggregateSignalBin(
        orderedSegments,
        bpResolution,
        startPx,
        safeEndPx,
        maxValues[i],
        counts[i],
        null
      ));
    }
    return bins;
  }

  private static @NotNull List<TrackBin> aggregateCoverageFeatures(final @NotNull List<ProjectedFeature> projectedFeatures,
                                                                   final long queryStartPx,
                                                                   final long queryEndPx,
                                                                   final int widthPx,
                                                                   final @NotNull List<AssemblySegment> orderedSegments,
                                                                   final long bpResolution) {
    final var bucketCount = Math.max(1, widthPx);
    final var span = Math.max(1L, queryEndPx - queryStartPx);
    final var bucketSpan = Math.max(1.0d, span / (double) bucketCount);
    final var nativeAggregation = tryAggregateProjectedFeaturesNative(
      projectedFeatures,
      queryStartPx,
      queryEndPx,
      bucketCount,
      4,
      false
    );
    if (nativeAggregation != null) {
      return finalizeNativeAggregationBins(
        nativeAggregation,
        queryStartPx,
        queryEndPx,
        bucketSpan,
        orderedSegments,
        bpResolution
      );
    }
    final double[] coverage = new double[bucketCount];
    final long[] counts = new long[bucketCount];
    Arrays.fill(coverage, 0.0d);
    for (final var feature : projectedFeatures) {
      int left = (int) Math.floor((feature.startPx() - queryStartPx) / bucketSpan);
      int right = (int) Math.ceil((feature.endPx() - queryStartPx) / bucketSpan) - 1;
      left = Math.max(0, Math.min(left, bucketCount - 1));
      right = Math.max(0, Math.min(right, bucketCount - 1));
      for (int i = left; i <= right; i++) {
        final var bucketStart = queryStartPx + (long) Math.floor(i * bucketSpan);
        final var bucketEnd = Math.min(queryEndPx, queryStartPx + (long) Math.ceil((i + 1) * bucketSpan));
        final var overlap = Math.min(feature.endPx(), bucketEnd) - Math.max(feature.startPx(), bucketStart);
        if (overlap <= 0L) {
          continue;
        }
        final var norm = overlap / Math.max(1.0d, (double) (bucketEnd - bucketStart));
        coverage[i] += norm;
        counts[i]++;
      }
    }
    final var bins = new ArrayList<TrackBin>(bucketCount);
    for (int i = 0; i < bucketCount; i++) {
      if (counts[i] <= 0) {
        continue;
      }
      final var startPx = queryStartPx + (long) Math.floor(i * bucketSpan);
      final var endPx = Math.min(queryEndPx, queryStartPx + (long) Math.ceil((i + 1) * bucketSpan));
      final var safeEndPx = Math.max(startPx + 1L, endPx);
      bins.add(aggregateSignalBin(
        orderedSegments,
        bpResolution,
        startPx,
        safeEndPx,
        coverage[i],
        counts[i],
        null
      ));
    }
    return bins;
  }

  private static @NotNull List<TrackBin> aggregateReadDensityFeatures(final @NotNull List<ProjectedFeature> projectedFeatures,
                                                                      final long queryStartPx,
                                                                      final long queryEndPx,
                                                                      final int widthPx,
                                                                      final @NotNull List<AssemblySegment> orderedSegments,
                                                                      final long bpResolution) {
    final var bucketCount = Math.max(1, widthPx);
    final var span = Math.max(1L, queryEndPx - queryStartPx);
    final var bucketSpan = Math.max(1.0d, span / (double) bucketCount);
    final var nativeAggregation = tryAggregateProjectedFeaturesNative(
      projectedFeatures,
      queryStartPx,
      queryEndPx,
      bucketCount,
      5,
      false
    );
    if (nativeAggregation != null) {
      return finalizeNativeAggregationBins(
        nativeAggregation,
        queryStartPx,
        queryEndPx,
        bucketSpan,
        orderedSegments,
        bpResolution
      );
    }
    final double[] values = new double[bucketCount];
    final long[] counts = new long[bucketCount];
    Arrays.fill(values, 0.0d);
    for (final var feature : projectedFeatures) {
      final var center = feature.startPx() + ((feature.endPx() - feature.startPx()) >>> 1);
      int idx = (int) Math.floor((center - queryStartPx) / bucketSpan);
      idx = Math.max(0, Math.min(idx, bucketCount - 1));
      values[idx] += 1.0d;
      counts[idx] += 1L;
    }
    final var bins = new ArrayList<TrackBin>(bucketCount);
    for (int i = 0; i < bucketCount; i++) {
      if (counts[i] <= 0L) {
        continue;
      }
      final var startPx = queryStartPx + (long) Math.floor(i * bucketSpan);
      final var endPx = Math.min(queryEndPx, queryStartPx + (long) Math.ceil((i + 1) * bucketSpan));
      final var safeEndPx = Math.max(startPx + 1L, endPx);
      bins.add(aggregateSignalBin(
        orderedSegments,
        bpResolution,
        startPx,
        safeEndPx,
        values[i],
        counts[i],
        null
      ));
    }
    return bins;
  }

  private static @Nullable NativeProcessingService.NativeAggregationResult tryAggregateProjectedFeaturesNative(
    final @NotNull List<ProjectedFeature> projectedFeatures,
    final long queryStartPx,
    final long queryEndPx,
    final int bucketCount,
    final int modeCode,
    final boolean includeValues
  ) {
    if (projectedFeatures.isEmpty() || !NativeProcessingService.getInstance().status().enabled()) {
      return null;
    }
    final var starts = new long[projectedFeatures.size()];
    final var ends = new long[projectedFeatures.size()];
    final var values = includeValues ? new double[projectedFeatures.size()] : null;
    for (int i = 0; i < projectedFeatures.size(); i++) {
      final var feature = projectedFeatures.get(i);
      starts[i] = feature.startPx();
      ends[i] = feature.endPx();
      if (values != null) {
        values[i] = feature.value();
      }
    }
    return NativeProcessingService.getInstance().tryAggregateIntervals(
      starts,
      ends,
      values,
      queryStartPx,
      queryEndPx,
      bucketCount,
      modeCode
    );
  }

  private static void accumulateBigWigValue(final long featureStart,
                                            final long featureEnd,
                                            final double featureValue,
                                            final long queryStartPx,
                                            final long queryEndPx,
                                            final double bucketSpan,
                                            final double[] maxValues,
                                            final double[] weightedSums,
                                            final double[] overlapSums,
                                            final long[] counts) {
    int left = (int) Math.floor((featureStart - queryStartPx) / bucketSpan);
    int right = (int) Math.ceil((featureEnd - queryStartPx) / bucketSpan) - 1;
    left = Math.max(0, Math.min(left, counts.length - 1));
    right = Math.max(0, Math.min(right, counts.length - 1));
    for (int i = left; i <= right; i++) {
      final var bucketStart = queryStartPx + (long) Math.floor(i * bucketSpan);
      final var bucketEnd = Math.min(queryEndPx, queryStartPx + (long) Math.ceil((i + 1) * bucketSpan));
      final var overlap = Math.min(featureEnd, bucketEnd) - Math.max(featureStart, bucketStart);
      if (overlap <= 0L) {
        continue;
      }
      maxValues[i] = counts[i] == 0 ? featureValue : Math.max(maxValues[i], featureValue);
      weightedSums[i] += featureValue * overlap;
      overlapSums[i] += overlap;
      counts[i]++;
    }
  }

  /** Length of the reference represented by each display bucket, including partial bins. */
  private static long[] representedBpWidths(List<AssemblySegment> segments, long queryStart, long queryEnd,
                                            int bucketCount, long resolution) {
    double bucketSpan = Math.max(1.0, (queryEnd - queryStart) / (double) bucketCount);
    long[] widths = new long[bucketCount];
    if (resolution == 1) {
      for (int i = 0; i < bucketCount; i++) {
        long start = queryStart + (long) Math.floor(i * bucketSpan);
        long end = Math.min(queryEnd, queryStart + (long) Math.ceil((i + 1) * bucketSpan));
        widths[i] = Math.max(0, end - start);
      }
      return widths;
    }
    for (var segment : segments) {
      if (segment.visiblePxEnd() <= queryStart || segment.visiblePxStart() >= queryEnd) continue;
      int first = Math.max(0, (int) Math.floor((segment.visiblePxStart() - queryStart) / bucketSpan) - 1);
      int last = Math.min(bucketCount - 1, (int) Math.ceil((segment.visiblePxEnd() - queryStart) / bucketSpan));
      for (int i = first; i <= last; i++) {
        long start = queryStart + (long) Math.floor(i * bucketSpan);
        long end = Math.min(queryEnd, queryStart + (long) Math.ceil((i + 1) * bucketSpan));
        var interval = mapVisiblePxIntervalToSegmentSource(segment, start, end, resolution);
        if (interval.isPresent()) widths[i] = Math.addExact(widths[i], interval.get().end() - interval.get().start());
      }
    }
    return widths;
  }

  private static void accumulateBpCoverage(ProjectedFeature feature, AssemblySegment segment,
                                           long sourceStart, long sourceEnd, long queryStart, long queryEnd,
                                           double bucketSpan, long resolution, long[] widths,
                                           double[] coverage, long[] counts) {
    int first = Math.max(0, (int) Math.floor((feature.startPx() - queryStart) / bucketSpan));
    int last = Math.min(counts.length - 1, (int) Math.ceil((feature.endPx() - queryStart) / bucketSpan) - 1);
    for (int i = first; i <= last; i++) {
      if (widths[i] <= 0) continue;
      long start = queryStart + (long) Math.floor(i * bucketSpan);
      long end = Math.min(queryEnd, queryStart + (long) Math.ceil((i + 1) * bucketSpan));
      var interval = mapVisiblePxIntervalToSegmentSource(segment, start, end, resolution);
      if (interval.isEmpty()) continue;
      long overlap = Math.min(sourceEnd, interval.get().end()) - Math.max(sourceStart, interval.get().start());
      if (overlap > 0) {
        coverage[i] += overlap / (double) widths[i];
        counts[i]++;
      }
    }
  }

  private static void accumulateBigWigRecord(AssemblySegment segment, long sourceStart, long sourceEnd,
                                              double maximum, double mean, double coveredFraction,
                                              long queryStart, long queryEnd, double bucketSpan, long resolution,
                                              double[] maxima, double[] weightedSums, double[] overlapSums,
                                              long[] counts) {
    final long clippedStart = Math.max(sourceStart, segment.sourceStart());
    final long clippedEnd = Math.min(sourceEnd, segment.sourceEnd());
    if (clippedEnd <= clippedStart) return;
    final long assemblyStart = segment.assemblyStart() + (segment.reversed()
      ? segment.sourceEnd() - clippedEnd : clippedStart - segment.sourceStart());
    final long assemblyEnd = segment.assemblyStart() + (segment.reversed()
      ? segment.sourceEnd() - clippedStart : clippedEnd - segment.sourceStart());
    final long startPx = segment.visiblePxStart() + assemblyBpToLocalPx(segment, assemblyStart, resolution);
    final long endPx = segment.visiblePxStart() + assemblyBpToLocalPx(segment, assemblyEnd - 1, resolution) + 1;
    // Bucket ends are rounded outwards. Test the neighboring buckets as well
    // so floating-point rounding at a nominally integral boundary loses no base.
    final int first = Math.max(0, (int) Math.floor((startPx - queryStart) / bucketSpan) - 1);
    final int last = Math.min(counts.length - 1, (int) Math.ceil((endPx - queryStart) / bucketSpan));
    for (int i = first; i <= last; i++) {
      long start = queryStart + (long) Math.floor(i * bucketSpan);
      long end = Math.min(queryEnd, queryStart + (long) Math.ceil((i + 1) * bucketSpan));
      long overlap;
      if (resolution == 1) {
        overlap = Math.min(endPx, end) - Math.max(startPx, start);
      } else {
        var interval = mapVisiblePxIntervalToSegmentSource(segment, start, end, resolution);
        if (interval.isEmpty()) continue;
        overlap = Math.min(clippedEnd, interval.get().end()) - Math.max(clippedStart, interval.get().start());
      }
      if (overlap <= 0) continue;
      // A summary cut by a bucket or an assembly edit has no finer distribution.
      // Apportion its covered bases and sum by the intersected fraction.
      double coveredBases = overlap * coveredFraction;
      maxima[i] = Math.max(maxima[i], maximum);
      weightedSums[i] += mean * coveredBases;
      overlapSums[i] += coveredBases;
      counts[i]++;
    }
  }

  private static void accumulateCoverageValue(final long featureStart,
                                              final long featureEnd,
                                              final long queryStartPx,
                                              final long queryEndPx,
                                              final double bucketSpan,
                                              final double[] coverage,
                                              final long[] counts) {
    int left = (int) Math.floor((featureStart - queryStartPx) / bucketSpan);
    int right = (int) Math.ceil((featureEnd - queryStartPx) / bucketSpan) - 1;
    left = Math.max(0, Math.min(left, counts.length - 1));
    right = Math.max(0, Math.min(right, counts.length - 1));
    for (int i = left; i <= right; i++) {
      final var bucketStart = queryStartPx + (long) Math.floor(i * bucketSpan);
      final var bucketEnd = Math.min(queryEndPx, queryStartPx + (long) Math.ceil((i + 1) * bucketSpan));
      final var overlap = Math.min(featureEnd, bucketEnd) - Math.max(featureStart, bucketStart);
      if (overlap <= 0L) {
        continue;
      }
      coverage[i] += overlap / Math.max(1.0d, (double) (bucketEnd - bucketStart));
      counts[i]++;
    }
  }

  private static void accumulateReadDensityValue(final long featureStart,
                                                 final long featureEnd,
                                                 final long queryStartPx,
                                                 final double bucketSpan,
                                                 final double[] values,
                                                 final long[] counts) {
    final var center = featureStart + ((featureEnd - featureStart) >>> 1);
    int idx = (int) Math.floor((center - queryStartPx) / bucketSpan);
    idx = Math.max(0, Math.min(idx, counts.length - 1));
    values[idx] += 1.0d;
    counts[idx] += 1L;
  }

  private static @NotNull List<TrackBin> finalizeBigWigBins(final long queryStartPx,
                                                            final long queryEndPx,
                                                            final double bucketSpan,
                                                            final double[] maxValues,
                                                            final double[] weightedSums,
                                                            final double[] overlapSums,
                                                            final long[] counts,
                                                            final @NotNull BigWigAggregationMode mode,
                                                            final @NotNull List<AssemblySegment> orderedSegments,
                                                            final long bpResolution,
                                                            final @Nullable long[] representedBpWidths) {
    final var bins = new ArrayList<TrackBin>(counts.length);
    for (int i = 0; i < counts.length; i++) {
      if (counts[i] <= 0L) {
        continue;
      }
      final var startPx = queryStartPx + (long) Math.floor(i * bucketSpan);
      final var endPx = Math.min(queryEndPx, queryStartPx + (long) Math.ceil((i + 1) * bucketSpan));
      final var safeEndPx = Math.max(startPx + 1L, endPx);
      final var bucketWidth = Math.max(1.0d, safeEndPx - startPx);
      final double value = switch (mode) {
        case MAX -> maxValues[i];
        case MEAN -> overlapSums[i] > 0.0d ? weightedSums[i] / overlapSums[i] : 0.0d;
        case SUM -> weightedSums[i] / (representedBpWidths == null ? bucketWidth : Math.max(1, representedBpWidths[i]));
      };
      bins.add(aggregateSignalBin(
        orderedSegments,
        bpResolution,
        startPx,
        safeEndPx,
        value,
        mode == BigWigAggregationMode.MEAN ? Math.max(1L, Math.round(overlapSums[i])) : counts[i],
        null
      ));
    }
    return bins;
  }

  private static @NotNull List<TrackBin> finalizeBins(final long queryStartPx,
                                                      final long queryEndPx,
                                                      final double bucketSpan,
                                                      final double[] values,
                                                      final long[] counts,
                                                      final @NotNull List<AssemblySegment> orderedSegments,
                                                      final long bpResolution) {
    final var bins = new ArrayList<TrackBin>(counts.length);
    for (int i = 0; i < counts.length; i++) {
      if (counts[i] <= 0L) {
        continue;
      }
      final var startPx = queryStartPx + (long) Math.floor(i * bucketSpan);
      final var endPx = Math.min(queryEndPx, queryStartPx + (long) Math.ceil((i + 1) * bucketSpan));
      final var safeEndPx = Math.max(startPx + 1L, endPx);
      bins.add(aggregateSignalBin(
        orderedSegments,
        bpResolution,
        startPx,
        safeEndPx,
        values[i],
        counts[i],
        null
      ));
    }
    return bins;
  }

  private static @NotNull TrackBin aggregateSignalBin(final @NotNull List<AssemblySegment> orderedSegments,
                                                      final long bpResolution,
                                                      final long startPx,
                                                      final long safeEndPx,
                                                      final double value,
                                                      final long count,
                                                      final @Nullable String label) {
    final long totalVisiblePixels = orderedSegments.isEmpty()
      ? Math.max(safeEndPx, startPx + 1L)
      : Math.max(safeEndPx, orderedSegments.get(orderedSegments.size() - 1).visiblePxEnd());
    final long startBp = mapVisiblePxToAssemblyBp(
      Math.max(0L, Math.min(startPx, Math.max(0L, totalVisiblePixels - 1L))),
      orderedSegments,
      bpResolution
    );
    final long endBp = mapVisiblePxToAssemblyBp(
      Math.max(0L, Math.min(Math.max(startPx, safeEndPx - 1L), Math.max(0L, totalVisiblePixels - 1L))),
      orderedSegments,
      bpResolution
    ) + bpResolution;
    return new TrackBin(startBp, Math.max(startBp + 1L, endBp), value, count, label, startPx, safeEndPx);
  }

  private static @NotNull List<TrackBin> toBins(final @NotNull List<ProjectedFeature> projectedFeatures) {
    return projectedFeatures.stream()
      .map(f -> new TrackBin(
        f.startBp(),
        f.endBp(),
        f.value(),
        1L,
        f.label(),
        f.startPx(),
        f.endPx(),
        f.strand(),
        f.thickStartBp(),
        f.thickEndBp(),
        f.thickStartPx(),
        f.thickEndPx(),
        f.featureType(),
        f.blocks().stream()
          .map(block -> new TrackBin.TrackBinBlock(
            block.startBp(),
            block.endBp(),
            block.startPx(),
            block.endPx(),
            block.coding()
          ))
          .toList(),
        f.attributes()
      ))
      .toList();
  }

  private static @NotNull List<TrackBin> queryBinsForTrack(final @NotNull TrackType type,
                                                           final @Nullable ChunkedFile chunkedFile,
                                                           final @NotNull TrackDataSource dataSource,
                                                           final @NotNull Map<String, List<AssemblySegment>> sourceToAssemblySegments,
                                                           final @NotNull List<AssemblySegment> orderedSegments,
                                                           final long queryStartPx,
                                                           final long queryEndPx,
                                                           final int widthPx,
                                                           final long bpResolution,
                                                           final @NotNull BamRenderMode bamRenderMode,
                                                           final @NotNull BigWigAggregationMode bigWigAggregationMode) {
    if (type == TrackType.BAM && dataSource instanceof BamTrackDataSource bamDataSource) {
      return bamDataSource.queryBins(
        sourceToAssemblySegments,
        orderedSegments,
        queryStartPx,
        queryEndPx,
        widthPx,
        bpResolution,
        bamRenderMode
      ).bins();
    }
    if (type == TrackType.BIGWIG && dataSource instanceof BigWigTrackDataSource bigWigDataSource) {
      return bigWigDataSource.queryBins(
        sourceToAssemblySegments,
        orderedSegments,
        queryStartPx,
        queryEndPx,
        widthPx,
        bpResolution,
        bigWigAggregationMode
      ).bins();
    }
    if (type == TrackType.COOLER_WEIGHTS && dataSource instanceof CoolerWeightsTrackDataSource coolerWeightsTrackDataSource) {
      return coolerWeightsTrackDataSource.queryBins(
        Objects.requireNonNull(chunkedFile),
        orderedSegments,
        queryStartPx,
        queryEndPx,
        widthPx,
        bpResolution
      );
    }
    if (type == TrackType.BED || type == TrackType.GFF_GTF) {
      if (dataSource instanceof InMemoryTrackDataSource inMemoryTrackDataSource) {
        return inMemoryTrackDataSource.queryBins(
          sourceToAssemblySegments,
          orderedSegments,
          queryStartPx,
          queryEndPx,
          widthPx,
          bpResolution
        );
      }
      final var projectedFeatures = dataSource.projectFeatures(
        sourceToAssemblySegments,
        queryStartPx,
        queryEndPx,
        bpResolution
      );
      return aggregateCoverageFeatures(
        projectedFeatures,
        queryStartPx,
        queryEndPx,
        widthPx,
        orderedSegments,
        bpResolution
      );
    }
    final var projectedFeatures = dataSource.projectFeatures(
      sourceToAssemblySegments,
      queryStartPx,
      queryEndPx,
      bpResolution
    );
    final var maxFeatureCount = Math.max(widthPx * 8, 8192);
    if (projectedFeatures.size() > maxFeatureCount) {
      return aggregateFeatures(
        projectedFeatures,
        queryStartPx,
        queryEndPx,
        widthPx,
        orderedSegments,
        bpResolution
      );
    }
    return toBins(projectedFeatures);
  }

  private static boolean isBedGraph(String lowered) {
    return lowered.endsWith(".bedgraph") || lowered.endsWith(".bedgraph.gz")
      || lowered.endsWith(".bdg") || lowered.endsWith(".bdg.gz");
  }

  private enum TrackType {
    BED,
    VCF,
    GFF_GTF,
    BIGWIG,
    BAM,
    COOLER_WEIGHTS,
    UNSUPPORTED;

    private static @NotNull TrackType fromPath(final @NotNull Path path) {
      final var lowered = path.getFileName().toString().toLowerCase(Locale.ROOT);
      if (lowered.endsWith(".bed") || lowered.endsWith(".bed.gz") || isBedGraph(lowered)) {
        return BED;
      }
      if (lowered.endsWith(".vcf") || lowered.endsWith(".vcf.gz")) {
        return VCF;
      }
      if (lowered.endsWith(".gff")
        || lowered.endsWith(".gff.gz")
        || lowered.endsWith(".gff3")
        || lowered.endsWith(".gff3.gz")
        || lowered.endsWith(".gtf")
        || lowered.endsWith(".gtf.gz")) {
        return GFF_GTF;
      }
      if (lowered.endsWith(".bw") || lowered.endsWith(".bigwig")) {
        return BIGWIG;
      }
      if (lowered.endsWith(".bam")) {
        return BAM;
      }
      return UNSUPPORTED;
    }
  }

  private enum BamRenderMode {
    COVERAGE,
    READ_DENSITY
  }

  private enum BigWigAggregationMode {
    MAX,
    MEAN,
    SUM
  }

  private enum RenderStyle {
    SIGNAL,
    FEATURE
  }

  /**
   * What reading a track file skipped or corrected, so nothing is dropped silently. Syntax errors
   * (a coordinate that is not an integer, or does not fit in 64 bits) reject the whole file with
   * the line number. Records that parse but cannot be placed are skipped, and values the track
   * model cannot hold are corrected. Both are counted and the first few are listed with line numbers.
   */
  static final class ParseReport {
    static final ParseReport EMPTY = new ParseReport();
    private static final int MAX_EXAMPLES = 5;
    private long records;
    private long skipped;
    private long corrected;
    private final Map<String, Long> reasons = new LinkedHashMap<>();
    private final List<String> examples = new ArrayList<>();

    void read() {
      records++;
    }

    void skip(final long lineNo, final @NotNull String reason) {
      skipped++;
      reasons.merge("skipped: " + reason, 1L, Long::sum);
      if (examples.size() < MAX_EXAMPLES) {
        examples.add("line " + lineNo + " skipped: " + reason);
      }
    }

    void correct(final long lineNo, final @NotNull String reason) {
      corrected++;
      reasons.merge("corrected: " + reason, 1L, Long::sum);
      if (examples.size() < MAX_EXAMPLES) {
        examples.add("line " + lineNo + " corrected: " + reason);
      }
    }

    long records() {
      return records;
    }

    long skippedCount() {
      return skipped;
    }

    long correctedCount() {
      return corrected;
    }

    @NotNull List<String> warnings() {
      if (skipped == 0 && corrected == 0) {
        return List.of();
      }
      final var result = new ArrayList<String>();
      result.add(skipped + " of " + (records + skipped) + " records skipped, " + corrected + " corrected.");
      reasons.forEach((reason, count) -> result.add(count + " x " + reason));
      result.addAll(examples);
      return List.copyOf(result);
    }
  }

  private interface TrackDataSource extends AutoCloseable {
    long featureCountHint();

    default @Nullable String damageWarning() {
      return null;
    }

    @NotNull
    default ParseReport importReport() {
      return ParseReport.EMPTY;
    }

    @NotNull
    Set<String> sourceNames();

    @NotNull
    default RenderStyle renderStyle() {
      return RenderStyle.SIGNAL;
    }

    @NotNull
    List<ProjectedFeature> projectFeatures(@NotNull Map<String, List<AssemblySegment>> sourceToAssemblySegments,
                                           long queryStartPx,
                                           long queryEndPx,
                                           long bpResolution);

    @Override
    default void close() throws Exception {
      // no-op
    }
  }

  private static final int TRACK_INDEX_MAGIC = 0x48544931; // HTI1
  private static final int MAX_INDEXED_FEATURE_BYTES = 8 << 20;

  private record TextTrackHeader(long featureCount, boolean signals, boolean structured, RenderStyle style,
                                 long records, long skipped, long corrected,
                                 Map<String, Long> reasons, List<String> examples) { }

  private static void writeTextTrackIndex(Path directory, InMemoryTrackDataSource source) throws IOException {
    final var report = source.report();
    final var header = new TextTrackHeader(source.featureCount(), source.hasSignalValues(), source.hasStructuredFeatures(),
      source.preferredRenderStyle(), report.records, report.skipped, report.corrected, report.reasons, report.examples);
    try (var index = new DataOutputStream(new BufferedOutputStream(Files.newOutputStream(directory.resolve("track.idx"))));
         var data = new DataOutputStream(new BufferedOutputStream(Files.newOutputStream(directory.resolve("track.features"))))) {
      index.writeInt(TRACK_INDEX_MAGIC);
      index.writeUTF(Json.encode(header));
      index.writeInt(source.featuresBySource().size());
      long offset = 0;
      for (var entry : source.featuresBySource().entrySet()) {
        final var full = source.featureIndex().get(entry.getKey());
        final var density = source.densityIndex().get(entry.getKey());
        index.writeUTF(entry.getKey());
        index.writeInt(full.features.size());
        final var offsets = density == full ? null : new IdentityHashMap<FeatureRange, Long>();
        for (var feature : full.features) {
          if (offsets != null) offsets.put(feature, offset);
          index.writeLong(offset);
          final var encoded = Json.encodeToBuffer(feature);
          if (encoded.length() > MAX_INDEXED_FEATURE_BYTES) throw new IOException("A track feature exceeds HiCT's supported record size");
          data.writeInt(encoded.length());
          data.write(encoded.getBytes());
          offset += Integer.BYTES + encoded.length();
        }
        writeFeatureIndex(index, full);
        index.writeBoolean(offsets != null);
        if (offsets != null) {
          index.writeInt(density.features.size());
          for (var feature : density.features) index.writeLong(offsets.get(feature));
          writeFeatureIndex(index, density);
        }
      }
    }
  }

  private static void writeFeatureIndex(DataOutputStream output, FeatureEndIndex index) throws IOException {
    output.writeInt(index.maxEnds.length);
    for (long end : index.maxEnds) output.writeLong(end);
    for (long start : index.sortedStarts) output.writeLong(start);
    for (long end : index.sortedEnds) output.writeLong(end);
  }

  private static InMemoryTrackDataSource readTextTrackIndex(Path directory, ConversionScratch scratch) throws IOException {
    final var indexPath = directory.resolve("track.idx");
    final long size = Files.size(indexPath);
    if (size > Math.min(64L << 20, Runtime.getRuntime().maxMemory() / 12)) {
      throw new IOException("The track index exceeds the server's memory limit. Split the track into smaller files and add them separately.");
    }
    final var store = new FeatureStore(directory.resolve("track.features"), scratch);
    try (var input = new DataInputStream(new BufferedInputStream(Files.newInputStream(indexPath)))) {
      if (input.readInt() != TRACK_INDEX_MAGIC) throw new IOException("The track worker returned an invalid index");
      final var header = Json.decodeValue(input.readUTF(), TextTrackHeader.class);
      final var report = new ParseReport();
      report.records = header.records();
      report.skipped = header.skipped();
      report.corrected = header.corrected();
      report.reasons.putAll(header.reasons());
      report.examples.addAll(header.examples());
      final var features = new LinkedHashMap<String, List<FeatureRange>>();
      final var indices = new HashMap<String, FeatureEndIndex>();
      final var density = new HashMap<String, FeatureEndIndex>();
      for (int i = indexCount(input, size / 8); i > 0; i--) {
        final var source = input.readUTF();
        final var full = readFeatureIndex(input, store, size);
        features.put(source, full.features);
        indices.put(source, full);
        density.put(source, input.readBoolean() ? readFeatureIndex(input, store, size) : full);
      }
      return new InMemoryTrackDataSource(features, header.featureCount(), header.signals(), header.structured(),
        header.style(), indices, density, report, store);
    } catch (IOException | RuntimeException failure) {
      try { store.close(); }
      catch (IOException cleanup) { failure.addSuppressed(cleanup); }
      throw failure;
    }
  }

  private static FeatureEndIndex readFeatureIndex(DataInputStream input, FeatureStore store, long size) throws IOException {
    final var offsets = new long[indexCount(input, size / 8)];
    for (int i = 0; i < offsets.length; i++) offsets[i] = input.readLong();
    final var maximum = new long[indexCount(input, size / 8)];
    for (int i = 0; i < maximum.length; i++) maximum[i] = input.readLong();
    final var starts = new long[offsets.length];
    for (int i = 0; i < starts.length; i++) starts[i] = input.readLong();
    final var sorted = new long[offsets.length];
    for (int i = 0; i < sorted.length; i++) sorted[i] = input.readLong();
    final List<FeatureRange> features = new AbstractList<>() {
      @Override public FeatureRange get(int index) { return store.get(offsets[index]); }
      @Override public int size() { return offsets.length; }
    };
    return new FeatureEndIndex(features, maximum, starts, sorted);
  }

  private static int indexCount(DataInputStream input, long maximum) throws IOException {
    final int count = input.readInt();
    if (count < 0 || count > maximum) throw new IOException("The track worker returned an invalid index length");
    return count;
  }

  private static final class FeatureStore implements AutoCloseable {
    private final RandomAccessFile data;
    private final ConversionScratch scratch;
    private final Map<Long, FeatureRange> recent = new LinkedHashMap<>(128, .75f, true);

    FeatureStore(Path path, ConversionScratch scratch) throws IOException {
      this.data = new RandomAccessFile(path.toFile(), "r");
      this.scratch = scratch;
    }

    synchronized FeatureRange get(long offset) {
      final var stored = recent.get(offset);
      if (stored != null) return stored;
      try {
        data.seek(offset);
        final int length = data.readInt();
        if (length < 0 || length > MAX_INDEXED_FEATURE_BYTES) throw new IOException("The indexed feature size is invalid");
        final var bytes = new byte[length];
        data.readFully(bytes);
        final var feature = Json.decodeValue(io.vertx.core.buffer.Buffer.buffer(bytes), FeatureRange.class);
        if (recent.size() >= 512) recent.remove(recent.keySet().iterator().next());
        if (length < 16_384) recent.put(offset, feature);
        return feature;
      } catch (IOException failure) {
        throw new UncheckedIOException("Could not read the prepared track index", failure);
      }
    }

    @Override public synchronized void close() throws IOException {
      recent.clear();
      try { data.close(); }
      finally { scratch.close(); }
    }
  }

  private static final class FeatureEndIndex {
    private final List<FeatureRange> features;
    private final long[] maxEnds;
    private final long[] sortedStarts;
    private final long[] sortedEnds;
    private final int leafCount;

    private FeatureEndIndex(List<FeatureRange> features) {
      this.features = features;
      this.leafCount = features.size() <= 1 ? 1 : Integer.highestOneBit(features.size() - 1) << 1;
      this.maxEnds = new long[2 * leafCount];
      for (int i = 0; i < features.size(); i++) maxEnds[leafCount + i] = features.get(i).end();
      for (int i = leafCount - 1; i > 0; i--) maxEnds[i] = Math.max(maxEnds[2 * i], maxEnds[2 * i + 1]);
      this.sortedStarts = features.stream().mapToLong(FeatureRange::start).toArray();
      this.sortedEnds = features.stream().mapToLong(FeatureRange::end).sorted().toArray();
    }

    private FeatureEndIndex(List<FeatureRange> features, long[] maxEnds, long[] sortedStarts, long[] sortedEnds) {
      this.features = features;
      this.maxEnds = maxEnds;
      this.sortedStarts = sortedStarts;
      this.sortedEnds = sortedEnds;
      this.leafCount = maxEnds.length / 2;
    }

    private int nextOverlap(int from, int until, long start) {
      return nextOverlap(1, 0, leafCount, from, until, start);
    }

    private int nextOverlap(int node, int left, int right, int from, int until, long start) {
      if (until <= left || from >= right || maxEnds[node] <= start) return until;
      if (right - left == 1) return left;
      final int middle = (left + right) >>> 1;
      final int inLeft = nextOverlap(node * 2, left, middle, from, until, start);
      return inLeft < until ? inLeft : nextOverlap(node * 2 + 1, middle, right, from, until, start);
    }
  }

  private record InMemoryTrackDataSource(@NotNull Map<String, List<FeatureRange>> featuresBySource,
                                         long featureCount,
                                         boolean hasSignalValues,
                                         boolean hasStructuredFeatures,
                                         @NotNull RenderStyle preferredRenderStyle,
                                         @NotNull Map<String, FeatureEndIndex> featureIndex,
                                         @NotNull Map<String, FeatureEndIndex> densityIndex,
                                         @NotNull ParseReport report,
                                         @Nullable FeatureStore store) implements TrackDataSource {
    private InMemoryTrackDataSource(Map<String, List<FeatureRange>> features, long count,
                                   boolean signals, boolean structured, RenderStyle style) {
      this(features, count, signals, structured, style, ParseReport.EMPTY);
    }

    private InMemoryTrackDataSource(Map<String, List<FeatureRange>> features, long count,
                                   boolean signals, boolean structured, RenderStyle style, ParseReport report) {
      this(features, count, signals, structured, style, indexFeatures(features), report);
    }

    private InMemoryTrackDataSource(Map<String, List<FeatureRange>> features, long count,
                                   boolean signals, boolean structured, RenderStyle style,
                                   Map<String, FeatureEndIndex> index, ParseReport report) {
      this(features, count, signals, structured, style, index, indexDensity(index), report, null);
    }

    @Override public @NotNull ParseReport importReport() {
      return report;
    }

    @Override public void close() throws IOException {
      if (store != null) store.close();
    }

    private static Map<String, FeatureEndIndex> indexFeatures(Map<String, List<FeatureRange>> features) {
      var index = new HashMap<String, FeatureEndIndex>();
      features.forEach((source, ranges) -> index.put(source, new FeatureEndIndex(ranges)));
      return index;
    }

    private static Map<String, FeatureEndIndex> indexDensity(Map<String, FeatureEndIndex> index) {
      final var wholeSequenceTypes = java.util.Set.of("region", "chromosome", "contig", "scaffold", "supercontig");
      var density = new HashMap<String, FeatureEndIndex>();
      index.forEach((source, full) -> {
        final var ranges = full.features.stream()
          .filter(feature -> feature.featureType() == null ||
            !wholeSequenceTypes.contains(feature.featureType().toLowerCase(java.util.Locale.ROOT)))
          .toList();
        density.put(source, ranges.size() == full.features.size() ? full : new FeatureEndIndex(ranges));
      });
      return density;
    }

    // Count half-open source intervals using immutable endpoint ranks. Edits only
    // change the assembly-to-source mapping, including at a newly split bin.
    private static long countOverlaps(FeatureEndIndex index, SourceInterval interval) {
      return lowerBoundByStart(index.sortedStarts, interval.end()) - firstEndAfter(index.sortedEnds, interval.start());
    }

    private long additionalOverlaps(String source, SourceInterval piece, long previousEnd) {
      final var index = densityIndex.get(source);
      if (previousEnd == 0) return countOverlaps(index, piece);
      if (piece.end() <= previousEnd) return 0;
      final int previousStartLimit = lowerBoundByStart(index.sortedStarts, previousEnd);
      if (piece.start() <= previousEnd) {
        return lowerBoundByStart(index.sortedStarts, piece.end()) - previousStartLimit;
      }
      // Each feature spanning the gap has already contributed to this bucket.
      long count = countOverlaps(index, piece);
      for (int i = index.nextOverlap(0, previousStartLimit, piece.start()); i < previousStartLimit;
           i = index.nextOverlap(i + 1, previousStartLimit, piece.start())) {
        count--;
      }
      return count;
    }

    private static int firstEndAfter(long[] ends, long position) {
      int lo = 0, hi = ends.length;
      while (lo < hi) {
        int mid = (lo + hi) >>> 1;
        if (ends[mid] <= position) lo = mid + 1;
        else hi = mid;
      }
      return lo;
    }

    private static final Pattern BED_TRACK_SETTING = Pattern.compile(
      "([a-zA-Z][a-zA-Z0-9_]*)=(?:\"([^\"]*)\"|(\\S+))"
    );

    static @NotNull InMemoryTrackDataSource fromBed(final @NotNull Path filePath) {
      final boolean bedGraph = isBedGraph(filePath.getFileName().toString().toLowerCase(Locale.ROOT));
      final var features = new HashMap<String, List<FeatureRange>>();
      long total = 0L;
      boolean hasSignalValues = false;
      boolean hasStructuredFeatures = false;
      boolean annotationRows = false;
      final var report = new ParseReport();
      try (final BufferedReader reader = openMaybeGzipReader(filePath)) {
        String line;
        String trackRgb = null;
        SequenceSearchGeneration searchGeneration = null;
        String generationFingerprint = null;
        long lineNo = 0L;
        while ((line = reader.readLine()) != null) {
          if (Thread.currentThread().isInterrupted()) throw new java.util.concurrent.CancellationException();
          lineNo++;
          if (line.startsWith(SequenceSearchGeneration.HEADER)) {
            try {
              searchGeneration = SequenceSearchGeneration.decodeHeader(line);
              generationFingerprint = searchGeneration.fingerprint();
            } catch (RuntimeException invalid) {
              searchGeneration = null;
              generationFingerprint = null;
              report.correct(lineNo, "invalid HiCT search generation header ignored");
            }
            continue;
          }
          if (line.startsWith("track ")) {
            trackRgb = null;
            final var settings = BED_TRACK_SETTING.matcher(line);
            while (settings.find()) {
              if (settings.group(1).equals("color")) {
                trackRgb = settings.group(2) != null ? settings.group(2) : settings.group(3);
              }
            }
            continue;
          }
          if (line.isBlank() || line.startsWith("#") || line.startsWith("browser ")) {
            continue;
          }
          final var fields = bedGraph ? line.strip().split("\\s+") : line.split("\t");
          if (bedGraph && fields.length != 4) {
            report.skip(lineNo, "bedGraph requires 4 fields");
            continue;
          }
          if (fields.length < 3) {
            report.skip(lineNo, "fewer than 3 tab-separated fields");
            continue;
          }
          final var sourceName = fields[0];
          final long start = parseLongOrThrow(fields[1], "BED start", lineNo);
          final long end = parseLongOrThrow(fields[2], "BED end", lineNo);
          if (start < 0) {
            report.skip(lineNo, "negative start");
            continue;
          }
          if (end <= start) {
            report.skip(lineNo, "end is not after start");
            continue;
          }
          if (bedGraph) {
            var signal = parseNullableDouble(fields[3]);
            if (signal == null || !Double.isFinite(signal)) {
              report.skip(lineNo, "bedGraph value is not finite");
              continue;
            }
            report.read();
            features.computeIfAbsent(sourceName, ignored -> new ArrayList<>())
              .add(new FeatureRange(start, end, signal, null, null, null, null, null, List.of(), Map.of(), null));
            hasSignalValues = true;
            total++;
            continue;
          }
          report.read();
          var col4Numeric = fields.length >= 4 ? parseNullableDouble(fields[3]) : null;
          var col5Numeric = fields.length >= 5 ? parseNullableDouble(fields[4]) : null;
          if (col4Numeric != null && !Double.isFinite(col4Numeric)) {
            report.correct(lineNo, "non-finite value in column 4 treated as missing");
            col4Numeric = null;
          }
          if (col5Numeric != null && !Double.isFinite(col5Numeric)) {
            report.correct(lineNo, "non-finite score in column 5 treated as missing");
            col5Numeric = null;
          }
          if ((fields.length == 4 && col4Numeric != null && col4Numeric < 0.0d)
            || (fields.length > 4 && col5Numeric != null && col5Numeric < 0.0d)) {
            report.correct(lineNo, "negative value shown as 0");
          }
          final var hasStrand = fields.length >= 6 && isBedStrandToken(fields[5]);
          final String strand = hasStrand ? normalizeStrand(fields[5]) : null;
          final String label = (fields.length >= 4 && !fields[3].isBlank()) ? fields[3] : null;
          Long thickStart = null;
          Long thickEnd = null;
          if (fields.length >= 8) {
            try {
              final var parsedThickStart = Long.parseLong(fields[6]);
              final var parsedThickEnd = Long.parseLong(fields[7]);
              final var clampedThickStart = Math.max(start, Math.min(parsedThickStart, end));
              final var clampedThickEnd = Math.max(clampedThickStart, Math.min(parsedThickEnd, end));
              if (clampedThickEnd > clampedThickStart) {
                thickStart = clampedThickStart;
                thickEnd = clampedThickEnd;
              }
            } catch (final NumberFormatException ignored) {
              // Optional BED fields, ignore malformed thickStart/thickEnd.
            }
          }
          final double value;
          if (fields.length == 4 && col4Numeric != null) {
            // BEDGraph row: chrom start end value
            value = Math.max(0.0d, col4Numeric);
          } else if (hasStrand) {
            // BED6/BED12 annotation-like rows are rendered as features.
            value = 1.0d;
          } else {
            value = Math.max(0.0d, col5Numeric != null ? col5Numeric : 1.0d);
          }
          final var featureType = (fields.length >= 12) ? "BED12" : (hasStrand ? "BED6" : "BED");
          final var attributes = new LinkedHashMap<String, String>();
          attributes.put("chrom", sourceName);
          attributes.put("chromStart", Long.toString(start));
          attributes.put("chromEnd", Long.toString(end));
          if (fields.length >= 4 && !fields[3].isBlank()) {
            attributes.put("name", fields[3]);
          }
          if (fields.length >= 5 && !fields[4].isBlank()) {
            attributes.put("score", fields[4]);
          }
          if (strand != null) {
            attributes.put("strand", strand);
          }
          if (thickStart != null && thickEnd != null) {
            attributes.put("thickStart", Long.toString(thickStart));
            attributes.put("thickEnd", Long.toString(thickEnd));
          }
          if (fields.length >= 9 && !fields[8].isBlank()) {
            attributes.put("itemRgb", fields[8]);
          }
          if (trackRgb != null) {
            attributes.put("trackRgb", trackRgb);
          }
          if (fields.length >= 12) {
            attributes.put("blockCount", fields[9]);
            attributes.put("blockSizes", fields[10]);
            attributes.put("blockStarts", fields[11]);
          }
          for (int fieldIndex = 12; fieldIndex < fields.length; fieldIndex++) {
            attributes.put("field" + (fieldIndex + 1), fields[fieldIndex]);
          }
          annotationRows |= fields.length != 4 || col4Numeric == null;
          final var blocks = fields.length >= 12 ? parseBedBlocks(fields, start, end, thickStart, thickEnd, report, lineNo) : List.<FeatureBlock>of();
          var metadata = attributes.get("field13");
          var search = metadata != null && metadata.startsWith(SequenceSearchMetadata.PREFIX)
            ? SequenceSearchMetadata.decode(metadata, searchGeneration, generationFingerprint) : null;
          features.computeIfAbsent(sourceName, ignored -> new ArrayList<>())
            .add(new FeatureRange(start, end, value, label, strand, thickStart, thickEnd, featureType, blocks, attributes, search));
          if (Math.abs(value - 1.0d) > 1e-9) {
            hasSignalValues = true;
          }
          if (strand != null || (thickStart != null && thickEnd != null)) {
            hasStructuredFeatures = true;
          }
          total++;
        }
      } catch (final IOException e) {
        throw new RuntimeException("Failed to parse BED track " + filePath, e);
      }
      features.values().forEach(list -> list.sort(Comparator.comparingLong(FeatureRange::start)));
      return new InMemoryTrackDataSource(
        features,
        total,
        hasSignalValues,
        hasStructuredFeatures,
        annotationRows ? RenderStyle.FEATURE : RenderStyle.SIGNAL,
        report
      );
    }

    static @NotNull InMemoryTrackDataSource fromVcf(final @NotNull Path filePath) {
      final var features = new HashMap<String, List<FeatureRange>>();
      long total = 0L;
      try (final BufferedReader reader = openMaybeGzipReader(filePath)) {
        String line;
        long lineNo = 0L;
        while ((line = reader.readLine()) != null) {
          if (Thread.currentThread().isInterrupted()) throw new java.util.concurrent.CancellationException();
          lineNo++;
          if (line.isBlank() || line.startsWith("#")) {
            continue;
          }
          final var fields = line.split("\t");
          if (fields.length < 5) {
            continue;
          }
          final var sourceName = fields[0];
          final long pos1Based = parseLongOrThrow(fields[1], "VCF POS", lineNo);
          final long start = Math.max(0L, pos1Based - 1L);
          final var ref = fields[3];
          final long end = VcfReferenceInterval.endExclusive(fields, pos1Based, lineNo);
          final var id = (fields[2] != null && !fields[2].isBlank() && !".".equals(fields[2])) ? fields[2] : null;
          final var alt = fields[4];
          final var label = (id != null) ? id : (ref + ">" + alt);
          features.computeIfAbsent(sourceName, ignored -> new ArrayList<>())
            .add(new FeatureRange(start, end, 1.0d, label, null, null, null, "VCF", List.of(), Map.of()));
          total++;
        }
      } catch (final IOException e) {
        throw new RuntimeException("Failed to parse VCF track " + filePath, e);
      }
      features.values().forEach(list -> list.sort(Comparator.comparingLong(FeatureRange::start)));
      return new InMemoryTrackDataSource(features, total, false, true, RenderStyle.FEATURE);
    }

    static @NotNull InMemoryTrackDataSource fromGffOrGtf(final @NotNull Path filePath) {
      final var features = new HashMap<String, List<FeatureRange>>();
      final var groupedFeatures = new HashMap<String, Map<String, GffTranscriptFeatureBuilder>>();
      long total = 0L;
      boolean hasSignalValues = false;
      final var lowered = filePath.getFileName().toString().toLowerCase(Locale.ROOT);
      final var gtfMode = lowered.endsWith(".gtf") || lowered.endsWith(".gtf.gz");
      try (final BufferedReader reader = openMaybeGzipReader(filePath)) {
        String line;
        long lineNo = 0L;
        while ((line = reader.readLine()) != null) {
          if (Thread.currentThread().isInterrupted()) throw new java.util.concurrent.CancellationException();
          lineNo++;
          if (line.isBlank() || line.startsWith("#")) {
            continue;
          }
          final var fields = line.split("\t");
          if (fields.length < 9) {
            continue;
          }
          final var sourceName = fields[0];
          final var featureType = (fields[2] == null || fields[2].isBlank()) ? "feature" : fields[2];
          final var featureTypeLower = featureType.trim().toLowerCase(Locale.ROOT);
          final long start1Based = parseLongOrThrow(fields[3], "GFF/GTF start", lineNo);
          final long end1Based = parseLongOrThrow(fields[4], "GFF/GTF end", lineNo);
          final long start = Math.max(0L, start1Based - 1L);
          final long end = Math.max(start + 1L, end1Based);
          final var score = parseNullableDouble(fields[5]);
          final double value = Math.max(0.0d, score != null ? score : 1.0d);
          final var strand = normalizeStrand(fields[6]);
          final var attributes = parseGffAttributes(fields[8], gtfMode);
          final var label = firstNonBlank(
            attributes.get("Name"),
            attributes.get("gene_name"),
            attributes.get("gene_id"),
            attributes.get("transcript_id"),
            attributes.get("ID"),
            attributes.get("Parent"),
            featureType
          );
          final var groupKey = resolveGffGroupKey(attributes, featureTypeLower);
          final boolean groupable =
            groupKey != null &&
              (isGffBlockLikeFeature(featureTypeLower) ||
                isGffTranscriptLikeFeature(featureTypeLower));
          if (groupable) {
            final var bySource = groupedFeatures.computeIfAbsent(sourceName, ignored -> new LinkedHashMap<>());
            final var builder = bySource.computeIfAbsent(
              groupKey,
              ignored -> new GffTranscriptFeatureBuilder(groupKey)
            );
            builder.accept(
              start,
              end,
              value,
              label,
              strand,
              featureType,
              featureTypeLower,
              attributes
            );
          } else {
            features.computeIfAbsent(sourceName, ignored -> new ArrayList<>())
              .add(new FeatureRange(start, end, value, label, strand, null, null, featureType, List.of(), attributes));
          }
          if (Math.abs(value - 1.0d) > 1e-9) {
            hasSignalValues = true;
          }
          total++;
        }
      } catch (final IOException e) {
        throw new RuntimeException("Failed to parse GFF/GTF track " + filePath, e);
      }
      for (final var entry : groupedFeatures.entrySet()) {
        final var sourceName = entry.getKey();
        final var destination = features.computeIfAbsent(sourceName, ignored -> new ArrayList<>());
        entry.getValue().values().forEach(builder -> {
          final var aggregated = builder.toFeatureRange();
          if (aggregated != null) {
            destination.add(aggregated);
          }
        });
      }
      features.values().forEach(list -> list.sort(Comparator.comparingLong(FeatureRange::start)));
      return new InMemoryTrackDataSource(features, total, hasSignalValues, true, RenderStyle.FEATURE);
    }

    @Override
    public long featureCountHint() {
      return this.featureCount;
    }

    @Override
    public @NotNull Set<String> sourceNames() {
      return this.featuresBySource.keySet();
    }

    @Override
    public @NotNull RenderStyle renderStyle() {
      return this.preferredRenderStyle;
    }

    @Override
    public @NotNull List<ProjectedFeature> projectFeatures(final @NotNull Map<String, List<AssemblySegment>> sourceToAssemblySegments,
                                                           final long queryStartPx,
                                                           final long queryEndPx,
                                                           final long bpResolution) {
      final var projected = new ArrayList<ProjectedFeature>();
      forEachProjectedFeature(
        sourceToAssemblySegments,
        queryStartPx,
        queryEndPx,
        bpResolution,
        feature -> projected.add(feature),
        MAX_FEATURES_PER_QUERY + 1
      );
      projected.sort(Comparator.comparingLong(ProjectedFeature::startPx));
      if (projected.size() > MAX_FEATURES_PER_QUERY) {
        return projected.subList(0, MAX_FEATURES_PER_QUERY);
      }
      return projected;
    }

    public @NotNull List<TrackBin> queryBins(final @NotNull Map<String, List<AssemblySegment>> sourceToAssemblySegments,
                                             final @NotNull List<AssemblySegment> orderedSegments,
                                             final long queryStartPx,
                                             final long queryEndPx,
                                             final int widthPx,
                                             final long bpResolution) {
      final var bucketCount = Math.max(1, widthPx);
      final var span = Math.max(1L, queryEndPx - queryStartPx);
      final var bucketSpan = Math.max(1.0d, span / (double) bucketCount);

      if (this.renderStyle() == RenderStyle.FEATURE) {
        return queryFeatureBins(
          sourceToAssemblySegments,
          orderedSegments,
          queryStartPx,
          queryEndPx,
          widthPx,
          bpResolution
        );
      }

      if (this.hasSignalValues()) {
        final var budget = new TrackQueryBudget();
        final double[] maxValues = new double[bucketCount];
        final double[] weightedSums = new double[bucketCount];
        final double[] overlapSums = new double[bucketCount];
        final long[] counts = new long[bucketCount];
        forEachProjectedFeature(
          sourceToAssemblySegments,
          queryStartPx,
          queryEndPx,
          bpResolution,
          feature -> {
            budget.visit();
            accumulateBigWigValue(
              feature.startPx(), feature.endPx(), feature.value(), queryStartPx, queryEndPx, bucketSpan,
              maxValues, weightedSums, overlapSums, counts
            );
          },
          MAX_FEATURES_PER_QUERY + 1
        );
        return finalizeBigWigBins(
          queryStartPx,
          queryEndPx,
          bucketSpan,
          maxValues,
          weightedSums,
          overlapSums,
          counts,
          BigWigAggregationMode.MAX,
          orderedSegments,
          bpResolution,
          null
        );
      }

      final double[] values = new double[bucketCount];
      final long[] counts = new long[bucketCount];
      final var budget = new TrackQueryBudget();
      forEachProjectedFeature(
        sourceToAssemblySegments,
        queryStartPx,
        queryEndPx,
        bpResolution,
        feature -> {
          budget.visit();
          accumulateCoverageValue(
            feature.startPx(), feature.endPx(), queryStartPx, queryEndPx, bucketSpan, values, counts
          );
        },
        MAX_FEATURES_PER_QUERY + 1
      );
      return finalizeBins(
        queryStartPx,
        queryEndPx,
        bucketSpan,
        values,
        counts,
        orderedSegments,
        bpResolution
      );
    }

    private @NotNull List<TrackBin> queryFeatureBins(final @NotNull Map<String, List<AssemblySegment>> sourceToAssemblySegments,
                                                     final @NotNull List<AssemblySegment> orderedSegments,
                                                     final long queryStartPx,
                                                     final long queryEndPx,
                                                     final int widthPx,
                                                     final long bpResolution) {
      final int safeWidth = Math.max(1, widthPx);
      long overlaps = 0;
      for (var source : featuresBySource.keySet()) {
        for (var segment : sourceToAssemblySegments.getOrDefault(source, List.of())) {
          var interval = mapVisiblePxIntervalToSegmentSource(segment, queryStartPx, queryEndPx, bpResolution);
          if (interval.isPresent()) overlaps += countOverlaps(featureIndex.get(source), interval.get());
          if (overlaps > MAX_FEATURES_PER_QUERY) throw new TrackQueryLimitException();
        }
      }
      if (overlaps <= FEATURE_DIRECT_RENDER_MAX_FEATURES) {
        var projected = new ArrayList<ProjectedFeature>((int) overlaps);
        forEachProjectedFeature(sourceToAssemblySegments, queryStartPx, queryEndPx, bpResolution,
          projected::add, FEATURE_DIRECT_RENDER_MAX_FEATURES);
        projected.sort(Comparator.comparingLong(ProjectedFeature::startPx).thenComparingLong(ProjectedFeature::endPx));
        return toBins(projected);
      }
      long span = Math.max(1L, queryEndPx - queryStartPx);
      int buckets = (int) Math.min(span, Math.min(safeWidth, FEATURE_DENSITY_MAX_BINS));
      double step = (double) span / buckets;
      var counts = new long[buckets];
      for (var source : featuresBySource.keySet()) {
        var segments = sourceToAssemblySegments.getOrDefault(source, List.of());
        // Visit fragments in source order so a model crossing an assembly cut
        // contributes once to a display bucket, even after a move or reversal.
        long[] previousEnds = null;
        if (segments.size() > 1) {
          segments = segments.stream().sorted(Comparator.comparingLong(AssemblySegment::sourceStart)).toList();
          previousEnds = new long[buckets];
        }
        for (var segment : segments) {
          long start = Math.max(queryStartPx, segment.visiblePxStart());
          long end = Math.min(queryEndPx, segment.visiblePxEnd());
          if (end <= start) continue;
          int first = Math.max(0, (int) Math.floor((start - queryStartPx) / step) - 1);
          int last = Math.min(buckets, (int) Math.ceil((end - queryStartPx) / step) + 1);
          for (int i = first; i < last; i++) {
            long left = queryStartPx + (long) Math.floor(i * step);
            long right = i + 1 == buckets ? queryEndPx : queryStartPx + (long) Math.floor((i + 1) * step);
            var interval = mapVisiblePxIntervalToSegmentSource(segment, left, right, bpResolution);
            if (interval.isEmpty()) continue;
            var piece = interval.get();
            long previousEnd = previousEnds == null ? 0 : previousEnds[i];
            counts[i] += additionalOverlaps(source, piece, previousEnd);
            if (previousEnds != null) previousEnds[i] = Math.max(previousEnd, piece.end());
          }
        }
      }
      var bins = new ArrayList<TrackBin>(buckets);
      for (int i = 0; i < buckets; i++) {
        if (counts[i] == 0) continue;
        long left = queryStartPx + (long) Math.floor(i * step);
        long right = i + 1 == buckets ? queryEndPx : queryStartPx + (long) Math.floor((i + 1) * step);
        bins.add(aggregateSignalBin(orderedSegments, bpResolution, left, right, counts[i], counts[i], null));
      }
      return bins;
    }

    private static List<FeatureBlock> parseBedBlocks(String[] fields, long start, long end, Long thickStart,
                                                       Long thickEnd, ParseReport report, long line) {
      try {
        int count = Integer.parseInt(fields[9]);
        String[] sizes = fields[10].split(","), offsets = fields[11].split(",");
        if (count <= 0 || sizes.length != count || offsets.length != count) throw new IllegalArgumentException();
        var blocks = new ArrayList<FeatureBlock>(count);
        for (int i = 0; i < count; i++) {
          long left = Math.addExact(start, Long.parseLong(offsets[i]));
          long right = Math.addExact(left, Long.parseLong(sizes[i]));
          if (left < start || right > end || left >= right) throw new IllegalArgumentException();
          blocks.add(new FeatureBlock(left, right, false));
          if (thickStart != null && thickEnd != null && left < thickEnd && right > thickStart)
            blocks.add(new FeatureBlock(Math.max(left, thickStart), Math.min(right, thickEnd), true));
        }
        return List.copyOf(blocks);
      } catch (IllegalArgumentException | ArithmeticException ex) {
        report.correct(line, "invalid BED12 blocks; displaying the feature interval");
        return List.of();
      }
    }

    private void forEachProjectedFeature(final @NotNull Map<String, List<AssemblySegment>> sourceToAssemblySegments,
                                         final long queryStartPx,
                                         final long queryEndPx,
                                         final long bpResolution,
                                         final @NotNull java.util.function.Consumer<ProjectedFeature> consumer,
                                         final int maxFeatures) {
      int emitted = 0;
      for (final var entry : this.featuresBySource.entrySet()) {
        final var sourceName = entry.getKey();
        final var sourceFeatures = entry.getValue();
        if (sourceFeatures.isEmpty()) {
          continue;
        }
        final var assemblySegments = sourceToAssemblySegments.get(sourceName);
        if (assemblySegments == null || assemblySegments.isEmpty()) {
          continue;
        }
        for (final var segment : assemblySegments) {
          final var sourceIntervalOptional = mapVisiblePxIntervalToSegmentSource(
            segment,
            queryStartPx,
            queryEndPx,
            bpResolution
          );
          if (sourceIntervalOptional.isEmpty()) {
            continue;
          }
          final var sourceInterval = sourceIntervalOptional.get();
          final var index = featureIndex.get(sourceName);
          final int until = lowerBoundByStart(index.sortedStarts, sourceInterval.end());
          for (int i = index.nextOverlap(0, until, sourceInterval.start()); i < until;
               i = index.nextOverlap(i + 1, until, sourceInterval.start())) {
            if (Thread.currentThread().isInterrupted()) throw new java.util.concurrent.CancellationException();
            final var feature = sourceFeatures.get(i);
            final var projected = projectSourceFeatureOnSegment(
              segment,
              feature,
              sourceToAssemblySegments,
              queryStartPx,
              queryEndPx,
              bpResolution
            );
            if (projected.isEmpty()) {
              continue;
            }
            consumer.accept(projected.get());
            emitted++;
            if (emitted >= maxFeatures) {
              return;
            }
          }
        }
      }
    }

    private static int lowerBoundByStart(final long @NotNull [] starts, final long targetStart) {
      int lo = 0;
      int hi = starts.length;
      while (lo < hi) {
        final int mid = (lo + hi) >>> 1;
        if (starts[mid] < targetStart) {
          lo = mid + 1;
        } else {
          hi = mid;
        }
      }
      return lo;
    }
  }

  private static final class CoverageTrackPendingException extends IllegalStateException {
    private CoverageTrackPendingException() {
      super("Waiting for square-root coverage…");
    }
  }

  private static final class CoolerWeightsTrackDataSource implements TrackDataSource {
    private final @NotNull String source;

    private final NormalizationWeights.Mode mode;

    private CoolerWeightsTrackDataSource(final @NotNull String source, NormalizationWeights.Mode mode) {
      this.source = normalizeSourceName(source);
      this.mode = mode;
    }

    private double[] weights(ChunkedFile file, List<ATUDescriptor> atus, int resolutionOrder) {
      if (this.mode == null) return file.matrixQueries().weightsFor(atus, resolutionOrder);
      final var prepared = file.getNormalizationWeights().prepared();
      if (this.mode == NormalizationWeights.Mode.SQRT_COVERAGE && prepared == null) {
        throw new CoverageTrackPendingException();
      }
      return file.matrixQueries().weightsFor(atus, resolutionOrder, new NormalizationWeights.Snapshot(this.mode, prepared));
    }

    private @NotNull String source() {
      return this.source;
    }

    @Override
    public long featureCountHint() {
      return -1L;
    }

    @Override
    public @NotNull Set<String> sourceNames() {
      return Set.of();
    }

    @Override
    public @NotNull List<ProjectedFeature> projectFeatures(final @NotNull Map<String, List<AssemblySegment>> sourceToAssemblySegments,
                                                           final long queryStartPx,
                                                           final long queryEndPx,
                                                           final long bpResolution) {
      return List.of();
    }

    public @NotNull List<TrackBin> queryBins(final @NotNull ChunkedFile chunkedFile,
                                             final @NotNull List<AssemblySegment> orderedSegments,
                                             final long queryStartPx,
                                             final long queryEndPx,
                                             final int widthPx,
                                             final long bpResolution) {
      final var resolutionOrder = chunkedFile.getResolutionToIndex().get(bpResolution);
      if (resolutionOrder == null || resolutionOrder <= 0) {
        return List.of();
      }
      final var resolutionDescriptor = ResolutionDescriptor.fromResolutionOrder(resolutionOrder);
      final var atus = chunkedFile.matrixQueries().getATUsForRange(
        resolutionDescriptor,
        queryStartPx,
        queryEndPx,
        true
      );
      if (atus.isEmpty()) {
        return List.of();
      }

      final int bucketCount = Math.max(1, widthPx);
      final long span = Math.max(1L, queryEndPx - queryStartPx);
      final double bucketSpan = Math.max(1.0d, span / (double) bucketCount);
      final double[] maxValues = new double[bucketCount];
      final long[] counts = new long[bucketCount];

      // The same weights a tile would apply: the file's, or the computed coverage when that is selected.
      final var queryWeights = weights(chunkedFile, atus, resolutionOrder);
      long pxCursor = queryStartPx;
      for (final double weight : queryWeights) {
        accumulateCoolerWeightValue(pxCursor, weight, queryStartPx, bucketSpan, maxValues, counts);
        pxCursor++;
      }
      return finalizeCoolerWeightBins(
        queryStartPx,
        queryEndPx,
        bucketSpan,
        orderedSegments,
        bpResolution,
        maxValues,
        counts
      );
    }

    private static void accumulateCoolerWeightValue(final long valuePx,
                                                    final double value,
                                                    final long queryStartPx,
                                                    final double bucketSpan,
                                                    final double[] maxValues,
                                                    final long[] counts) {
      if (!Double.isFinite(value)) {
        return;
      }
      final var safeValue = Math.max(0.0d, value);
      int idx = (int) Math.floor((valuePx - queryStartPx) / bucketSpan);
      idx = Math.max(0, Math.min(idx, maxValues.length - 1));
      maxValues[idx] = Math.max(maxValues[idx], safeValue);
      counts[idx]++;
    }

    private static @NotNull List<TrackBin> finalizeCoolerWeightBins(final long queryStartPx,
                                                                     final long queryEndPx,
                                                                     final double bucketSpan,
                                                                     final @NotNull List<AssemblySegment> orderedSegments,
                                                                     final long bpResolution,
                                                                     final double[] maxValues,
                                                                     final long[] counts) {
      final var bins = new ArrayList<TrackBin>(counts.length);
      for (int i = 0; i < counts.length; i++) {
        if (counts[i] <= 0L) {
          continue;
        }
        final var startPx = queryStartPx + (long) Math.floor(i * bucketSpan);
        final var endPx = Math.min(queryEndPx, queryStartPx + (long) Math.ceil((i + 1) * bucketSpan));
        final var safeEndPx = Math.max(startPx + 1L, endPx);
        final var startBp = mapVisiblePxToAssemblyBp(startPx, orderedSegments, bpResolution);
        final var endBp = mapVisiblePxToAssemblyBp(Math.max(startPx, safeEndPx - 1L), orderedSegments, bpResolution) + bpResolution;
        bins.add(new TrackBin(startBp, endBp, maxValues[i], counts[i], null, startPx, safeEndPx));
      }
      return bins;
    }
  }

  private static final class TrackQueryLimitException extends RuntimeException {
    private TrackQueryLimitException() {
      super("Zoom in to see individual features");
    }
  }

  private static final class TrackQueryBudget {
    private static final int MAX_BIGWIG_BLOCKS = 16_384;
    private int blocks;
    private int records;

    private void visitBigWigBlock() {
      if (Thread.currentThread().isInterrupted()) throw new java.util.concurrent.CancellationException();
      if (++blocks > MAX_BIGWIG_BLOCKS) throw new TrackQueryLimitException();
    }

    private void visit() {
      if (Thread.currentThread().isInterrupted()) throw new java.util.concurrent.CancellationException();
      if (++records > MAX_FEATURES_PER_QUERY) throw new TrackQueryLimitException();
    }
  }

  private static final class BigWigTrackDataSource implements TrackDataSource {
    private static final long MAX_PRECOMPUTE_BIGWIG_BYTES = 32L * 1024 * 1024;
    private final @NotNull Path path;
    private final @NotNull Set<String> sourceNames;
    private final boolean useViewportQueriesOnly;
    private @Nullable BBFileReader reader;
    private final ConcurrentMap<Long, String> damagedBlocks = new ConcurrentHashMap<>();
    private volatile DamageSummary damageSummary = new DamageSummary(0, null);

    private record DamageSummary(int count, @Nullable String message) { }

    private BigWigTrackDataSource(final @NotNull Path path) {
      this.path = path;
      // BBFileReader constructs all the interval indexes. Defer that until the
      // first query and keep the track-open path limited to metadata.
      try (var stream = new SeekableFileStream(path.toFile())) {
        final var header = new BBFileHeader(path.toString(), stream, 0);
        if (!header.isHeaderOK() || !header.isBigWig()) {
          throw new IllegalArgumentException("File " + path + " is not a BigWig");
        }
        if (header.getUncompressBuffSize() < 0 || header.getUncompressBuffSize() > BigWigBlockData.MAX_BLOCK_BYTES) {
          throw new IllegalArgumentException("BigWig data blocks exceed HiCT's 8 MiB per-block limit.");
        }
        final var chromosomes = new BPTree(stream, header.getChromosomeTreeOffset(), header.isLowToHigh());
        this.sourceNames = Set.copyOf(chromosomes.getChromosomeNames());
        long coveredBases = header.getVersion() >= 2 && header.getTotalSummaryOffset() > 0
          ? new BBTotalSummaryBlock(stream, header.getTotalSummaryOffset(), header.isLowToHigh()).getBasesCovered() : 0;
        this.useViewportQueriesOnly = coveredBases > MAX_FEATURES_PER_QUERY || stream.length() > MAX_PRECOMPUTE_BIGWIG_BYTES;
      } catch (IOException e) {
        throw new java.io.UncheckedIOException("Failed to open BigWig " + path, e);
      }
    }

    private @NotNull BBFileReader reader() {
      if (reader != null) return reader;
      try {
        var stream = new SeekableFileStream(path.toFile());
        try {
          reader = new BBFileReader(path.toString(), stream);
          return reader;
        } catch (RuntimeException failure) {
          try { stream.close(); }
          catch (IOException closeFailure) { failure.addSuppressed(closeFailure); }
          throw failure;
        }
      } catch (IOException e) {
        throw new java.io.UncheckedIOException("Failed to open BigWig " + path, e);
      }
    }

    private static int selectZoomLevel(BBFileReader reader, double basesPerPixel) {
      if (reader.getZoomLevelCount() == 0) return 0;
      int level = 0;
      int reduction = 0;
      for (var header : reader.getZoomLevels().getZoomLevelHeaders()) {
        int candidate = header.getReductionLevel();
        if (candidate > reduction && candidate <= basesPerPixel) {
          level = header.getZoomLevel();
          reduction = candidate;
        }
      }
      return level;
    }

    private static double finiteValue(double value, String chromosome, long start, long end) {
      if (!Double.isFinite(value)) {
        throw new IllegalArgumentException("BigWig contains a non-finite value at " + chromosome
          + ":" + start + "-" + end + ". Remove invalid values from the source and add the corrected file.");
      }
      return value;
    }

    private record ViewportBins(long start, long end, long resolution, double span, double[] maxima,
                                double[] sums, double[] overlap, long[] counts) {
      private void add(AssemblySegment segment, long left, long right, double maximum, double mean, double coverage) {
        accumulateBigWigRecord(segment, left, right, maximum, mean, coverage, start, end, span, resolution,
          maxima, sums, overlap, counts);
      }
    }

    @FunctionalInterface
    private interface BlockConsumer {
      void accept(java.nio.ByteBuffer data) throws java.util.zip.DataFormatException;
    }

    @Override public @Nullable String damageWarning() {
      var previous = damageSummary;
      int count = damagedBlocks.size();
      if (count == previous.count()) return previous.message();
      String regions = damagedBlocks.entrySet().stream()
        .sorted(Map.Entry.comparingByKey()).limit(6).map(Map.Entry::getValue)
        .collect(java.util.stream.Collectors.joining(", "));
      if (count > 6) regions += ", …";
      var message = count + (count == 1 ? " block of this file is damaged" : " blocks of this file are damaged")
        + " (regions " + regions + "). The rest is shown. Re-copy or re-download the file to fix it.";
      damageSummary = new DamageSummary(count, message);
      return message;
    }

    private void recordDamage(BBFileReader reader, RPTreeLeafNodeItem block, Exception error) {
      String first = reader.getChromosomeName(block.getStartChromID());
      String last = reader.getChromosomeName(block.getEndChromID());
      String region = Objects.equals(first, last)
        ? first + " " + block.getStartBase() + "–" + block.getEndBase()
        : first + " " + block.getStartBase() + "–" + last + " " + block.getEndBase();
      if (damagedBlocks.putIfAbsent(block.getDataOffset(), region) != null) return;
      log.warn("Skipped damaged BigWig block at byte {} in {} ({}): {}",
        block.getDataOffset(), path.getFileName(), region, error.getMessage());
    }

    private void readBlocks(BBFileReader reader, int zoom, int chromosome, int start, int end,
                            AssemblySegment segment, ViewportBins bins, Set<TrackDamagedRange> damaged,
                            TrackQueryBudget budget, BlockConsumer consume) {
      if (end <= start) return;
      var tree = zoom == 0 ? reader.getChromosomeDataTree() : reader.getZoomLevels().getZoomLevelRPTree(zoom);
      var region = new RPChromosomeRegion(chromosome, start, chromosome, end);
      for (var block : tree.getChromosomeDataHits(region, false)) {
        budget.visitBigWigBlock();
        if (!damagedBlocks.containsKey(block.getDataOffset())) {
          try {
            var data = BigWigBlockData.read(reader.getBBFis(), block, tree.getUncompressBuffSize(), reader.isLowToHigh());
            consume.accept(data);
            continue;
          } catch (IOException | java.util.zip.DataFormatException invalid) {
            recordDamage(reader, block, invalid);
          }
        }
        long left = chromosome == block.getStartChromID() ? Math.max(start, block.getStartBase()) : start;
        long right = chromosome == block.getEndChromID() ? Math.min(end, block.getEndBase()) : end;
        projectSourceIntervalOnSegment(segment, left, right, 0, null, bins.start(), bins.end(), bins.resolution())
          .ifPresent(span -> damaged.add(new TrackDamagedRange(span.startPx(), span.endPx())));
      }
    }

    private void readRaw(BBFileReader reader, String sourceName, int chromosome, int start, int end,
                         AssemblySegment segment, ViewportBins bins, Set<TrackDamagedRange> damaged,
                         TrackQueryBudget budget) {
      readBlocks(reader, 0, chromosome, start, end, segment, bins, damaged, budget,
        data -> BigWigBlockData.raw(data, chromosome, start, end, (left, right, sample) -> {
          budget.visit();
          double value = finiteValue(sample, sourceName, left, right);
          bins.add(segment, Math.max(start, left), Math.min(end, right), value, value, 1);
        }));
    }

    @Override
    public long featureCountHint() {
      return -1L;
    }

    @Override
    public @NotNull Set<String> sourceNames() {
      return this.sourceNames;
    }

    @Override
    public @NotNull List<ProjectedFeature> projectFeatures(Map<String, List<AssemblySegment>> segments,
                                                           long start, long end, long resolution) {
      throw new UnsupportedOperationException("Use the BigWig viewport query");
    }

    public synchronized @NotNull SignalQuery queryBins(final @NotNull Map<String, List<AssemblySegment>> sourceToAssemblySegments,
                                                          final @NotNull List<AssemblySegment> orderedSegments,
                                                          final long queryStartPx,
                                                          final long queryEndPx,
                                                          final int widthPx,
                                                          final long bpResolution,
                                                          final @NotNull BigWigAggregationMode mode) {
      // Viewport queries use at most 8192 buckets. Only small tracks can use
      // the separate, bounded native-bin sidecar path.
      final var bucketCount = Math.max(1, widthPx);
      final var span = Math.max(1L, queryEndPx - queryStartPx);
      final var bucketSpan = Math.max(1.0d, span / (double) bucketCount);
      final double[] maxValues = new double[bucketCount];
      Arrays.fill(maxValues, Double.NEGATIVE_INFINITY);
      final double[] weightedSums = new double[bucketCount];
      final double[] overlapSums = new double[bucketCount];
      final long[] counts = new long[bucketCount];
      final long[] bpWidths = mode == BigWigAggregationMode.SUM
        ? representedBpWidths(orderedSegments, queryStartPx, queryEndPx, bucketCount, bpResolution) : null;
      final var bins = new ViewportBins(queryStartPx, queryEndPx, bpResolution, bucketSpan,
        maxValues, weightedSums, overlapSums, counts);
      final var budget = new TrackQueryBudget();
      final Set<TrackDamagedRange> damaged = new LinkedHashSet<>();
      for (final var entry : sourceToAssemblySegments.entrySet()) {
        final var sourceName = entry.getKey();
        if (!this.sourceNames.contains(sourceName)) continue;
        for (final var segment : entry.getValue()) {
          final var sourceInterval = mapVisiblePxIntervalToSegmentSource(segment, queryStartPx, queryEndPx, bpResolution);
          if (sourceInterval.isEmpty()) continue;
          final int start = clampToInt(sourceInterval.get().start());
          final int end = clampToInt(sourceInterval.get().end());
          if (end <= start) continue;
          if (Thread.currentThread().isInterrupted()) throw new java.util.concurrent.CancellationException();

          final var reader = reader();
          final int chromosome = reader.getChromosomeID(sourceName);
          if (chromosome < 0) continue;
          final int zoom = selectZoomLevel(reader, bucketSpan * bpResolution);
          if (zoom == 0) {
            readRaw(reader, sourceName, chromosome, start, end, segment, bins, damaged, budget);
          } else {
            readBlocks(reader, zoom, chromosome, start, end, segment, bins, damaged, budget,
              data -> BigWigBlockData.zoom(data, chromosome, start, end, (left, right, covered, min, max, sum, squares) -> {
                budget.visit();
                final double maximum = finiteValue(max, sourceName, left, right);
                final double minimum = finiteValue(min, sourceName, left, right);
                // Some writers leave both moment fields zero despite reporting
                // nonzero extrema. Read that record's range directly in this case.
                if (squares == 0 && (minimum != 0 || maximum != 0)) {
                  readRaw(reader, sourceName, chromosome, Math.max(start, left), Math.min(end, right),
                    segment, bins, damaged, budget);
                } else {
                  final double weight = covered / (double) (right - left);
                  bins.add(segment, left, right, maximum, finiteValue(sum, sourceName, left, right) / covered, weight);
                }
              }));
          }
        }
      }
      return new SignalQuery(finalizeBigWigBins(queryStartPx, queryEndPx, bucketSpan, maxValues, weightedSums,
        overlapSums, counts, mode, orderedSegments, bpResolution, bpWidths), List.copyOf(damaged));
    }

    @Override
    public synchronized void close() throws IOException {
      if (reader != null) {
        reader.getBBFis().close();
        reader = null;
      }
    }

    private static int clampToInt(long value) {
      return (int) Math.clamp(value, 0L, Integer.MAX_VALUE);
    }
  }

  private static final class BamTrackDataSource implements TrackDataSource {
    private final @NotNull SamReader reader;
    private final @NotNull BamViewportReader viewportReader;
    private final @NotNull Set<String> sequenceNames;

    private BamTrackDataSource(final @NotNull Path path) {
      final SamReaderFactory factory = SamReaderFactory.makeDefault().validationStringency(ValidationStringency.SILENT);
      if (System.getProperty("os.name", "").startsWith("Windows")) {
        // HTSJDK's mapped index buffer is released by GC, not reader.close().
        // Regular index I/O lets Windows release and replace a closed BAM track.
        factory.enable(SamReaderFactory.Option.DONT_MEMORY_MAP_INDEX);
      }
      SamReader opened = null;
      try {
        opened = factory.open(path.toFile());
        if (!opened.hasIndex()) {
          throw new IllegalArgumentException(
            "Failed to open BAM " + path.getFileName() + ": BAM index (.bai) is required and must be readable."
          );
        }
        this.viewportReader = new BamViewportReader(path, opened);
      } catch (IOException | RuntimeException failure) {
        try {
          if (opened != null) opened.close();
        } catch (IOException cleanup) {
          failure.addSuppressed(cleanup);
        }
        throw new IllegalArgumentException("Failed to open BAM " + path.getFileName()
          + ". Ensure the BAM and its index are readable.", failure);
      }
      this.reader = opened;
      final SAMSequenceDictionary dictionary = this.reader.getFileHeader().getSequenceDictionary();
      final var names = new HashSet<String>();
      dictionary.getSequences().forEach(seq -> names.add(seq.getSequenceName()));
      this.sequenceNames = names;
    }

    @Override
    public long featureCountHint() {
      return -1L;
    }

    @Override
    public @NotNull Set<String> sourceNames() {
      return this.sequenceNames;
    }

    @Override
    public @Nullable String damageWarning() {
      return this.viewportReader.damageWarning();
    }

    @Override
    public synchronized @NotNull List<ProjectedFeature> projectFeatures(final @NotNull Map<String, List<AssemblySegment>> sourceToAssemblySegments,
                                                                        final long queryStartPx,
                                                                        final long queryEndPx,
                                                                        final long bpResolution) {
      final var projected = new ArrayList<ProjectedFeature>();
      for (final var entry : sourceToAssemblySegments.entrySet()) {
        final var sourceName = entry.getKey();
        if (!this.sequenceNames.contains(sourceName)) {
          continue;
        }
        for (final var segment : entry.getValue()) {
          final var sourceIntervalOptional = mapVisiblePxIntervalToSegmentSource(
            segment,
            queryStartPx,
            queryEndPx,
            bpResolution
          );
          if (sourceIntervalOptional.isEmpty()) {
            continue;
          }
          final var sourceInterval = sourceIntervalOptional.get();
          final int startInclusive1 = Math.max(1, clampToInt(sourceInterval.start()) + 1);
          final int endInclusive1 = Math.max(startInclusive1, clampToInt(sourceInterval.end()));
          this.viewportReader.visit(sourceName, startInclusive1, endInclusive1, record -> {
            final long recordStart = Math.max(0L, record.getAlignmentStart() - 1L);
            final long recordEnd = Math.max(recordStart + 1L, record.getAlignmentEnd());
            projectSourceIntervalOnSegment(segment, recordStart, recordEnd, 1.0d, null,
              queryStartPx, queryEndPx, bpResolution).ifPresent(projected::add);
            return projected.size() <= MAX_FEATURES_PER_QUERY;
          });
          if (projected.size() > MAX_FEATURES_PER_QUERY) {
            projected.sort(Comparator.comparingLong(ProjectedFeature::startPx));
            return projected;
          }
        }
      }
      projected.sort(Comparator.comparingLong(ProjectedFeature::startPx));
      return projected;
    }

    public synchronized @NotNull SignalQuery queryBins(final @NotNull Map<String, List<AssemblySegment>> sourceToAssemblySegments,
                                                          final @NotNull List<AssemblySegment> orderedSegments,
                                                          final long queryStartPx,
                                                          final long queryEndPx,
                                                          final int widthPx,
                                                          final long bpResolution,
                                                          final @NotNull BamRenderMode mode) {
      final var bucketCount = Math.max(1, widthPx);
      final var span = Math.max(1L, queryEndPx - queryStartPx);
      final var bucketSpan = Math.max(1.0d, span / (double) bucketCount);
      final double[] values = new double[bucketCount];
      final long[] counts = new long[bucketCount];
      final long[] bpWidths = mode == BamRenderMode.COVERAGE && bpResolution > 1
        ? representedBpWidths(orderedSegments, queryStartPx, queryEndPx, bucketCount, bpResolution) : null;
      final var budget = new TrackQueryBudget();
      final Set<TrackDamagedRange> damagedRanges = new LinkedHashSet<>();
      for (final var entry : sourceToAssemblySegments.entrySet()) {
        final var sourceName = entry.getKey();
        if (!this.sequenceNames.contains(sourceName)) {
          continue;
        }
        for (final var segment : entry.getValue()) {
          final var sourceIntervalOptional = mapVisiblePxIntervalToSegmentSource(
            segment,
            queryStartPx,
            queryEndPx,
            bpResolution
          );
          if (sourceIntervalOptional.isEmpty()) {
            continue;
          }
          final var sourceInterval = sourceIntervalOptional.get();
          final int startInclusive1 = Math.max(1, clampToInt(sourceInterval.start()) + 1);
          final int endInclusive1 = Math.max(startInclusive1, clampToInt(sourceInterval.end()));
          final var damaged = this.viewportReader.visit(sourceName, startInclusive1, endInclusive1, record -> {
            budget.visit();
            if (mode == BamRenderMode.READ_DENSITY) {
              // Choose one source-base center before clipping to assembly
              // fragments or the viewport. Cuts must not create extra reads.
              final long start = Math.max(0L, record.getAlignmentStart() - 1L);
              final long end = Math.max(start + 1L, record.getAlignmentEnd());
              final long center = start + ((end - start) >>> 1);
              final var projected = projectSourceIntervalOnSegment(segment, center, center + 1,
                1.0d, null, queryStartPx, queryEndPx, bpResolution);
              if (projected.isEmpty()) return true;
              final var feature = projected.get();
              accumulateReadDensityValue(
                feature.startPx(),
                feature.endPx(),
                queryStartPx,
                bucketSpan,
                values,
                counts
              );
            } else {
              // Alignment blocks contain M/= /X only: neither CIGAR N/D
              // nor insertions or clipping supply an aligned reference base.
              for (final var block : record.getAlignmentBlocks()) {
                final long start = block.getReferenceStart() - 1L;
                final var projected = projectSourceIntervalOnSegment(segment, start, start + block.getLength(),
                  1.0d, null, queryStartPx, queryEndPx, bpResolution);
                if (projected.isEmpty()) continue;
                final var feature = projected.get();
                if (bpWidths != null) {
                  accumulateBpCoverage(feature, segment, start, start + block.getLength(), queryStartPx,
                    queryEndPx, bucketSpan, bpResolution, bpWidths, values, counts);
                  continue;
                }
                accumulateCoverageValue(
                  feature.startPx(),
                  feature.endPx(),
                  queryStartPx,
                  queryEndPx,
                  bucketSpan,
                  values,
                  counts
                );
              }
            }
            return true;
          });
          for (var range : damaged) {
            projectSourceIntervalOnSegment(segment, range.startBp(), range.endBp(), 0.0d, null,
              queryStartPx, queryEndPx, bpResolution)
              .ifPresent(spanPx -> damagedRanges.add(new TrackDamagedRange(spanPx.startPx(), spanPx.endPx())));
          }
        }
      }
      final var bins = finalizeBins(
        queryStartPx,
        queryEndPx,
        bucketSpan,
        values,
        counts,
        orderedSegments,
        bpResolution
      );
      return new SignalQuery(bins, List.copyOf(damagedRanges));
    }

    @Override
    public void close() throws Exception {
      try {
        this.viewportReader.close();
      } finally {
        this.reader.close();
      }
    }

    private static int clampToInt(final long value) {
      if (value <= 0L) {
        return 0;
      }
      if (value >= Integer.MAX_VALUE) {
        return Integer.MAX_VALUE;
      }
      return (int) value;
    }
  }

  private record SignalQuery(List<TrackBin> bins, List<TrackDamagedRange> damagedRanges) { }

  private record SourceInterval(long start, long end) {
  }

  private record AssemblyBpInterval(long startBp, long endBp) {
  }

  private record QueryPxRange(long startPx, long endPx) {
  }

  private record SignalRange(double min, double max) {
  }

  private record PrecomputeTask(long bpResolution,
                                @NotNull String modeKey,
                                long totalVisiblePixels,
                                @NotNull String assemblySignature) {
  }

  private record PrecomputeWorkerTask(PrecomputeTask task, SegmentBuildResult segments,
                                      BamRenderMode bamMode, BigWigAggregationMode bigWigMode) { }

  private record PrecomputeCacheContext(@NotNull Path sidecarPath,
                                        @NotNull TrackType trackType,
                                        @NotNull String sourceIdentity,
                                        FileFingerprint sourceFingerprint,
                                        @NotNull FileFingerprint hictFingerprint) {
  }

  public record TrackPrecomputeCacheProbe(@NotNull String filename,
                                          @NotNull String trackType,
                                          boolean supported,
                                          boolean cacheAvailable,
                                          boolean cacheCurrent,
                                          @NotNull String cacheSidecarPath,
                                          @NotNull List<String> warnings,
                                          FileFingerprint sourceFingerprint,
                                          @NotNull FileFingerprint hictFingerprint) {
  }

  private record PrecomputedSeriesKey(@NotNull String trackId,
                                      long bpResolution,
                                      @NotNull String assemblySignature,
                                      @NotNull String modeKey) {
  }

  private record PrecomputedSeries(double @NotNull [] values,
                                   long @NotNull [] support) {
  }

  private enum PrecomputeAggregationStrategy {
    MAX,
    MAX_SIGNED,
    MEAN_ALL_PIXELS,
    MEAN_PRESENT_PIXELS,
    MEAN_BP_WEIGHTED,
    SUM
  }

  static @Nullable String searchHitWarning(SequenceSearchMetadata metadata,
                                           AssemblySequenceSnapshot.Projection projection, long @Nullable [] editedJoins) {
    if (!projection.sequencePreserved()) return "Part of this match was moved by an edit";
    if (editedJoins == null || editedJoins.length == 0) return null;
    long start = projection.pieces().getFirst().assemblyStart();
    long end = projection.pieces().getFirst().assemblyEnd();
    for (var piece : projection.pieces()) {
      start = Math.min(start, piece.assemblyStart());
      end = Math.max(end, piece.assemblyEnd());
    }
    Integer recordedLength = metadata.generation() == null ? null : metadata.generation().queryLengths().get(metadata.queryId());
    long queryLength = recordedLength == null ? metadata.path().length() : recordedLength;
    return SequenceSearchGeneration.nearJoin(editedJoins, start, end, queryLength)
      ? "Next to an edited join: rerun the search to check for new matches" : null;
  }

  private record SearchEdits(boolean changed, long @Nullable [] joins) {}

  /** Lazily builds the canonical sequence index only for source-anchored search tracks. */
  private static final class SourceSegmentMap extends HashMap<String, List<AssemblySegment>> {
    private static final Pattern LAYOUT_FINGERPRINT = Pattern.compile("layout-v1:([0-9]+):[a-f0-9]{64}");
    private final List<ContigTree.ContigTuple> contigs;
    private AssemblySequenceSnapshot snapshot;
    private final Map<String, AssemblySequenceSnapshot.Projection> projections = new HashMap<>();
    private final ChunkedFile map;
    private final Map<Long, AssemblySequenceLayout> layouts = new HashMap<>();
    private final Map<String, SearchEdits> searchEdits = new HashMap<>();
    SourceSegmentMap(List<ContigTree.ContigTuple> contigs, ChunkedFile map) { this.contigs = contigs; this.map = map; }
    private AssemblySequenceLayout currentLayout(long separator) {
      return layouts.computeIfAbsent(separator, gap -> AssemblySequenceLayout.capture(map, gap));
    }
    synchronized SearchEdits editedSince(SequenceSearchMetadata metadata) {
      return searchEdits.computeIfAbsent(metadata.snapshotFingerprint(), recorded -> {
        var separator = separator(recorded);
        var fileBaseline = map.getInitialSequenceLayout();
        if (separator == null) {
          if (sequence().fingerprint().equals(recorded)) return new SearchEdits(false, new long[0]);
          if (fileBaseline != null && fileBaseline.sequence().fingerprint().equals(recorded)) {
            var joins = SequenceSearchGeneration.editedJoins(
              new AssemblySequenceLayout(fileBaseline.sequence(), List.of()),
              new AssemblySequenceLayout(sequence(), List.of()));
            return new SearchEdits(joins.length > 0, joins);
          }
          return new SearchEdits(true, null);
        }
        var current = currentLayout(separator);
        if (current.fingerprint(separator).equals(recorded)) return new SearchEdits(false, new long[0]);
        var original = metadata.generation() != null ? metadata.generation().layout()
          : fileBaseline == null ? null : fileBaseline.layout(separator);
        if (original == null || metadata.generation() == null && !original.fingerprint(separator).equals(recorded))
          return new SearchEdits(true, null);
        var joins = SequenceSearchGeneration.editedJoins(original, current);
        return new SearchEdits(joins.length > 0, joins);
      });
    }
    private static @Nullable Long separator(@Nullable String fingerprint) {
      if (fingerprint == null) return null;
      var match = LAYOUT_FINGERPRINT.matcher(fingerprint);
      if (!match.matches()) return null;
      try {
        return Long.valueOf(match.group(1));
      } catch (NumberFormatException invalid) {
        return null;
      }
    }
    private AssemblySequenceSnapshot sequence() {
      if (snapshot == null) snapshot = new AssemblySequenceSnapshot(contigs.stream().map(tuple -> {
        var d = tuple.descriptor();
        return new AssemblySequenceSnapshot.Fragment(d.getContigNameInSourceFASTA(),
          d.getOffsetInSourceFASTA(), d.getOffsetInSourceFASTA() + d.getLengthBp(), tuple.direction() == ContigDirection.REVERSED);
      }).toList());
      return snapshot;
    }
    synchronized AssemblySequenceSnapshot.Projection project(SequenceSearchMetadata metadata, String key) {
      return projections.computeIfAbsent(key, ignored -> {
        var result = sequence().project(metadata.path());
        var separator = separator(metadata.snapshotFingerprint());
        if (result.sequencePreserved() && separator != null && result.pieces().size() > 1) {
          var layout = currentLayout(separator);
          long start = result.pieces().stream().mapToLong(p -> p.assemblyStart()).min().orElse(0);
          long end = result.pieces().stream().mapToLong(p -> p.assemblyEnd()).max().orElse(0);
          if (layout.hasGapBetween(start,end)) return new AssemblySequenceSnapshot.Projection(
            result.pieces(), AssemblySequenceSnapshot.FeatureStatus.FRAGMENTED, false);
        }
        return result;
      });
    }
  }

  private record SegmentBuildResult(@NotNull Map<String, List<AssemblySegment>> sourceToAssemblySegments,
                                    @NotNull List<AssemblySegment> orderedSegments,
                                    long totalVisiblePixels) {
  }

  private record AssemblyBpSegment(long sourceStart,
                                   long sourceEnd,
                                   long assemblyStart,
                                   long assemblyEnd,
                                   boolean reversed) {
  }

  record AssemblySegment(long sourceStart,
                                 long sourceEnd,
                                 long assemblyStart,
                                 long assemblyEnd,
                                 boolean reversed,
                                 long visiblePxStart,
                                 long visiblePxEnd,
                                 long firstOwnedBinOffset) {
    AssemblySegment(long sourceStart, long sourceEnd, long assemblyStart, long assemblyEnd,
                    boolean reversed, long visiblePxStart, long visiblePxEnd) {
      this(sourceStart, sourceEnd, assemblyStart, assemblyEnd, reversed, visiblePxStart, visiblePxEnd, 0L);
    }
  }

  private static final class GffTranscriptFeatureBuilder {
    private final String groupKey;
    private final List<LongInterval> exonIntervals = new ArrayList<>();
    private final List<LongInterval> codingIntervals = new ArrayList<>();
    private long start = Long.MAX_VALUE;
    private long end = Long.MIN_VALUE;
    private String label;
    private String strand;
    private String featureType;
    private double maxValue = 1.0d;
    private boolean hasCustomValue = false;

    private GffTranscriptFeatureBuilder(final @NotNull String groupKey) {
      this.groupKey = groupKey;
    }

    private void accept(final long start,
                        final long end,
                        final double value,
                        final String fallbackLabel,
                        final String strand,
                        final String featureType,
                        final String featureTypeLower,
                        final @NotNull Map<String, String> attributes) {
      this.start = Math.min(this.start, start);
      this.end = Math.max(this.end, end);
      if (strand != null && this.strand == null) {
        this.strand = strand;
      }
      final var resolvedLabel = firstNonBlank(
        attributes.get("Name"),
        attributes.get("transcript_name"),
        attributes.get("gene_name"),
        attributes.get("gene_id"),
        attributes.get("transcript_id"),
        attributes.get("ID"),
        attributes.get("Parent"),
        fallbackLabel
      );
      if (shouldPreferLabel(this.label, resolvedLabel, this.featureType)) {
        this.label = resolvedLabel;
      }
      if (this.featureType == null || isGffTranscriptLikeFeature(featureTypeLower) || isGffGeneLikeFeature(featureTypeLower)) {
        this.featureType = featureType;
      }
      if (Math.abs(value - 1.0d) > 1e-9) {
        this.maxValue = Math.max(this.maxValue, value);
        this.hasCustomValue = true;
      }
      if (isGffBlockLikeFeature(featureTypeLower)) {
        final var interval = new LongInterval(start, end);
        this.exonIntervals.add(interval);
        if (isGffCodingFeature(featureTypeLower)) {
          this.codingIntervals.add(interval);
        }
      }
    }

    private @Nullable FeatureRange toFeatureRange() {
      final var mergedExons = mergeIntervals(this.exonIntervals);
      final var mergedCoding = mergeIntervals(this.codingIntervals);
      final var blockIntervals = mergedExons.isEmpty() ? mergedCoding : mergedExons;
      final var blocks = new ArrayList<FeatureBlock>(blockIntervals.size());
      for (final var interval : blockIntervals) {
        blocks.add(new FeatureBlock(
          interval.start(),
          interval.end(),
          overlapsAny(mergedCoding, interval)
        ));
      }
      long effectiveStart = this.start;
      long effectiveEnd = this.end;
      if (effectiveStart == Long.MAX_VALUE || effectiveEnd <= effectiveStart) {
        if (!blockIntervals.isEmpty()) {
          effectiveStart = blockIntervals.get(0).start();
          effectiveEnd = blockIntervals.get(blockIntervals.size() - 1).end();
        } else {
          return null;
        }
      }
      Long thickStart = null;
      Long thickEnd = null;
      if (!mergedCoding.isEmpty()) {
        thickStart = mergedCoding.get(0).start();
        thickEnd = mergedCoding.get(mergedCoding.size() - 1).end();
      }
      final var resolvedFeatureType = firstNonBlank(this.featureType, "transcript");
      final var resolvedLabel = firstNonBlank(this.label, this.groupKey, resolvedFeatureType);
      final var resolvedValue = this.hasCustomValue ? this.maxValue : 1.0d;
      return new FeatureRange(
        effectiveStart,
        Math.max(effectiveStart + 1L, effectiveEnd),
        resolvedValue,
        resolvedLabel,
        this.strand,
        thickStart,
        thickEnd,
        resolvedFeatureType,
        blocks,
        Map.of()
      );
    }

    private static @NotNull List<LongInterval> mergeIntervals(final @NotNull List<LongInterval> intervals) {
      if (intervals.isEmpty()) {
        return List.of();
      }
      final var sorted = new ArrayList<>(intervals);
      sorted.sort(Comparator.comparingLong(LongInterval::start).thenComparingLong(LongInterval::end));
      final var merged = new ArrayList<LongInterval>(sorted.size());
      long currentStart = sorted.get(0).start();
      long currentEnd = sorted.get(0).end();
      for (int i = 1; i < sorted.size(); i++) {
        final var interval = sorted.get(i);
        if (interval.start() <= currentEnd) {
          currentEnd = Math.max(currentEnd, interval.end());
          continue;
        }
        merged.add(new LongInterval(currentStart, currentEnd));
        currentStart = interval.start();
        currentEnd = interval.end();
      }
      merged.add(new LongInterval(currentStart, currentEnd));
      return merged;
    }

    private static boolean overlapsAny(final @NotNull List<LongInterval> codingIntervals,
                                       final @NotNull LongInterval target) {
      for (final var coding : codingIntervals) {
        if (coding.end() <= target.start()) {
          continue;
        }
        if (coding.start() >= target.end()) {
          break;
        }
        return true;
      }
      return false;
    }

    private static boolean shouldPreferLabel(final @Nullable String current,
                                             final @Nullable String candidate,
                                             final @Nullable String featureType) {
      if (candidate == null || candidate.isBlank()) {
        return false;
      }
      if (current == null || current.isBlank()) {
        return true;
      }
      final var currentLower = current.trim().toLowerCase(Locale.ROOT);
      final var candidateLower = candidate.trim().toLowerCase(Locale.ROOT);
      if (currentLower.equals(candidateLower)) {
        return false;
      }
      final var featureTypeLower = featureType == null ? "" : featureType.trim().toLowerCase(Locale.ROOT);
      final boolean currentGeneric =
        currentLower.equals(featureTypeLower) ||
          currentLower.startsWith("tx:") ||
          currentLower.startsWith("gene:");
      final boolean candidateGeneric =
        candidateLower.equals(featureTypeLower) ||
          candidateLower.startsWith("tx:") ||
          candidateLower.startsWith("gene:");
      return currentGeneric && !candidateGeneric;
    }
  }

  private record LongInterval(long start, long end) {
  }

  private record FeatureBlock(long start,
                              long end,
                              boolean coding) {
  }

  private record FeatureRange(long start,
                              long end,
                              double value,
                              String label,
                              String strand,
                              Long thickStart,
                              Long thickEnd,
                              String featureType,
                              @NotNull List<FeatureBlock> blocks,
                              @NotNull Map<String, String> attributes,
                              SequenceSearchMetadata searchMetadata) {
    private FeatureRange(long start, long end, double value, String label, String strand,
                         Long thickStart, Long thickEnd, String featureType, List<FeatureBlock> blocks,
                         Map<String, String> attributes) {
      this(start, end, value, label, strand, thickStart, thickEnd, featureType, blocks, attributes,
        attributes.getOrDefault("field13", "").startsWith(SequenceSearchMetadata.PREFIX)
          ? SequenceSearchMetadata.decode(attributes.get("field13")) : null);
    }
    private FeatureRange {
      attributes = Map.copyOf(attributes);
    }
  }

  private record ProjectedBlock(long startBp,
                                long endBp,
                                long startPx,
                                long endPx,
                                boolean coding) {
  }

  private record ProjectedFeature(long startBp,
                                  long endBp,
                                  long startPx,
                                  long endPx,
                                  double value,
                                  String label,
                                  String strand,
                                  Long thickStartBp,
                                  Long thickEndBp,
                                  Long thickStartPx,
                                  Long thickEndPx,
                                  String featureType,
                                  @NotNull List<ProjectedBlock> blocks,
                                  @NotNull Map<String, String> attributes) {
    private ProjectedFeature {
      attributes = Map.copyOf(attributes);
    }
  }

  @Getter
  @RequiredArgsConstructor
  public static final class TrackPrecomputeStatus {
    private final @NotNull String trackId;
    private final @NotNull String trackName;
    private final @NotNull String status;
    private final int totalTasks;
    private final int completedTasks;
    private final double progress;
    private final @NotNull String currentTask;
    private final String error;
    private final long updatedAtMs;
  }

  @Getter
  @RequiredArgsConstructor
  public static final class TracksPrecomputeStatus {
    private final @NotNull List<TrackPrecomputeStatus> tracks;
    private final int runningJobs;
    private final @NotNull String processedDirectory;
  }

  @Getter
  @RequiredArgsConstructor
  public static final class TrackCompatibilityReport {
    private final @NotNull String filename;
    private final @NotNull String trackType;
    private final @NotNull String status;
    private final int totalNames;
    private final int matchedSourceNames;
    private final int matchedAssemblyNames;
    private final int matchedAnyNames;
    private final @NotNull List<String> unknownNames;
    private final @NotNull String recommendation;
    private final @NotNull String message;
  }

  @Getter
  @RequiredArgsConstructor
  public static final class FeatureSearchResponse {
    private final @NotNull String query;
    private final int limit;
    private final int offset;
    private final boolean hasMore;
    private final @NotNull List<FeatureSearchHit> hits;
  }

  @Getter
  @RequiredArgsConstructor
  public static final class FeatureSearchHit {
    private final @NotNull String trackId;
    private final @NotNull String trackName;
    private final @NotNull String sourceName;
    private final @NotNull String label;
    private final String featureType;
    private final String strand;
    private final long startBp;
    private final long endBp;
  }

  @Getter
  @RequiredArgsConstructor
  public static final class FeatureContextResponse {
    private final long startBp;
    private final long endBp;
    private final long contextStartBp;
    private final long contextEndBp;
    private final double marginScreens;
    private final int contextWidthPx;
    private final long bpResolution;
    private final @NotNull QueryResult query;
  }

  private static final class TrackPrecomputeRuntime {
    private final String trackId;
    private volatile String trackName;
    private volatile String status;
    private volatile int totalTasks;
    private volatile int completedTasks;
    private volatile String currentTask;
    private volatile String error;
    private volatile long lastUpdatedMs;
    private final String jobId = java.util.UUID.randomUUID().toString();
    private final long createdAtMs = System.currentTimeMillis();
    private volatile long startedAtMs;
    private volatile long finishedAtMs;
    private final java.util.concurrent.atomic.AtomicBoolean cancelled = new java.util.concurrent.atomic.AtomicBoolean();
    private volatile Future<?> job;
    private volatile WorkerProcess.Progress workerProgress;

    private void setJob(Future<?> future) {
      job = future;
      if (cancelled.get()) future.cancel(true);
    }

    private void checkCancelled() {
      if (cancelled.get() || Thread.currentThread().isInterrupted()) throw new java.util.concurrent.CancellationException();
    }

    private synchronized void cancel() {
      if (!isActive()) return;
      cancelled.set(true);
      final boolean queued = "queued".equals(status);
      status = "cancelling";
      final var active = job;
      if (active != null) active.cancel(true);
      if (queued) markCancelled();
    }

    private synchronized void markCancelled() {
      status = "cancelled";
      currentTask = "";
      finishedAtMs = lastUpdatedMs = System.currentTimeMillis();
    }

    private TrackPrecomputeRuntime(final @NotNull String trackId, final @NotNull String trackName) {
      this.trackId = trackId;
      this.trackName = trackName;
      this.status = "idle";
      this.totalTasks = 0;
      this.completedTasks = 0;
      this.currentTask = "";
      this.error = null;
      this.lastUpdatedMs = System.currentTimeMillis();
    }

    private boolean isActive() {
      return "queued".equals(this.status) || "running".equals(this.status) || "cancelling".equals(this.status);
    }

    private void markQueued() {
      this.status = "queued";
      this.currentTask = "Waiting for precompute worker";
      this.error = null;
      this.completedTasks = 0;
      this.totalTasks = 0;
      this.lastUpdatedMs = System.currentTimeMillis();
    }

    private void setTotalTasks(final int totalTasks) {
      this.totalTasks = Math.max(0, totalTasks);
      if (this.totalTasks == 0 && !"finished".equals(this.status)) {
        this.currentTask = "No precomputable bins for this track style";
      }
      this.lastUpdatedMs = System.currentTimeMillis();
    }

    private synchronized void markRunning(final @NotNull String currentTask, final int completedTasks) {
      checkCancelled();
      if (startedAtMs == 0) startedAtMs = System.currentTimeMillis();
      this.status = "running";
      this.currentTask = currentTask;
      this.completedTasks = Math.max(0, completedTasks);
      this.lastUpdatedMs = System.currentTimeMillis();
    }

    private void markTaskDone(final int completedTasks) {
      this.completedTasks = Math.max(0, completedTasks);
      this.lastUpdatedMs = System.currentTimeMillis();
    }

    private synchronized void markFinished() {
      checkCancelled();
      finishedAtMs = System.currentTimeMillis();
      this.status = "finished";
      this.currentTask = "";
      this.error = null;
      this.completedTasks = Math.max(this.completedTasks, this.totalTasks);
      this.lastUpdatedMs = System.currentTimeMillis();
    }

    private synchronized void markFailed(final @NotNull String error) {
      finishedAtMs = System.currentTimeMillis();
      this.status = "failed";
      this.error = error;
      this.currentTask = "";
      this.lastUpdatedMs = System.currentTimeMillis();
    }

    private long lastUpdatedMs() {
      return this.lastUpdatedMs;
    }

    private String trackName() {
      return this.trackName;
    }

    private String message() {
      final var progress = workerProgress;
      if (!"running".equals(status) || progress == null) return currentTask;
      return progress.stalled() ? "Not responding" : progress.step();
    }

    private TrackPrecomputeStatus toStatus() {
      final var progress = switch (this.status) {
        case "finished" -> 1.0d;
        case "failed" -> this.totalTasks > 0 ? Math.min(1.0d, this.completedTasks / (double) this.totalTasks) : 0.0d;
        default -> this.totalTasks > 0 ? Math.min(1.0d, this.completedTasks / (double) this.totalTasks) : 0.0d;
      };
      return new TrackPrecomputeStatus(
        this.trackId,
        this.trackName,
        this.status,
        this.totalTasks,
        this.completedTasks,
        progress,
        message() == null ? "" : message(),
        this.error,
        this.lastUpdatedMs
      );
    }
  }

  @Getter
  @RequiredArgsConstructor
  public static final class QueryResult {
    private final long startBp;
    private final long endBp;
    private final long startPx;
    private final long endPx;
    private final int widthPx;
    private final long bpResolution;
    private final @NotNull List<TrackRender> tracks;
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    private String displayGrid;
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    private Long sourceBpResolution;
  }

  @Getter
  @RequiredArgsConstructor
  public static final class TrackSummary {
    private final @NotNull String trackId;
    private final @NotNull String name;
    private final @NotNull String type;
    private final @NotNull String sourceFile;
    private final @NotNull String color;
    private final boolean visible;
    private final long featureCount;
    private final @NotNull String renderStyle;
    private final @NotNull String renderMode;
    private final @NotNull String aggregationMode;
    private final boolean logScale;
    private final boolean rangeAuto;
    private final double rangeMin;
    private final double rangeMax;
    /** Records skipped or corrected while reading the file. Empty when nothing was changed. */
    private @NotNull List<String> importWarnings = List.of();
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    private Long fileSizeBytes;
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    private String damageWarning;

    @NotNull TrackSummary withImportWarnings(final @NotNull List<String> warnings) {
      this.importWarnings = List.copyOf(warnings);
      return this;
    }
  }

  @Getter
  @RequiredArgsConstructor
  public static final class TrackRender {
    private final @NotNull String trackId;
    private final @NotNull String name;
    private final @NotNull String type;
    private final @NotNull String color;
    private final @NotNull String renderStyle;
    private final @NotNull List<TrackBin> bins;
    private final double maxValue;
    private final String error;
    private String statusMessage;
    private String analysisWarning;
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    private String damageWarning;
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_EMPTY)
    private List<TrackDamagedRange> damagedRanges = List.of();
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    private Integer editedJoinCount;
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    private Long samplingBpResolution;
  }

  public record TrackDamagedRange(long startPx, long endPx) { }

  @Getter
  public static final class TrackBin {
    private final long startBp;
    private final long endBp;
    private final double value;
    private final long count;
    private final String label;
    private final Long startPx;
    private final Long endPx;
    private final String strand;
    private final Long thickStartBp;
    private final Long thickEndBp;
    private final Long thickStartPx;
    private final Long thickEndPx;
    private final String featureType;
    private final List<TrackBinBlock> blocks;
    private final Map<String, String> attributes;

    public TrackBin(final long startBp,
                    final long endBp,
                    final double value,
                    final long count,
                    final String label) {
      this(startBp, endBp, value, count, label, null, null, null, null, null, null, null, null, List.of(), Map.of());
    }

    public TrackBin(final long startBp,
                    final long endBp,
                    final double value,
                    final long count,
                    final String label,
                    final Long startPx,
                    final Long endPx) {
      this(startBp, endBp, value, count, label, startPx, endPx, null, null, null, null, null, null, List.of(), Map.of());
    }

    public TrackBin(final long startBp,
                    final long endBp,
                    final double value,
                    final long count,
                    final String label,
                    final Long startPx,
                    final Long endPx,
                    final String strand,
                    final Long thickStartBp,
                    final Long thickEndBp,
                    final Long thickStartPx,
                    final Long thickEndPx,
                    final String featureType) {
      this(
        startBp,
        endBp,
        value,
        count,
        label,
        startPx,
        endPx,
        strand,
        thickStartBp,
        thickEndBp,
        thickStartPx,
        thickEndPx,
        featureType,
        List.of(),
        Map.of()
      );
    }

    public TrackBin(final long startBp,
                    final long endBp,
                    final double value,
                    final long count,
                    final String label,
                    final Long startPx,
                    final Long endPx,
                    final String strand,
                    final Long thickStartBp,
                    final Long thickEndBp,
                    final Long thickStartPx,
                    final Long thickEndPx,
                    final String featureType,
                    final List<TrackBinBlock> blocks) {
      this(
        startBp,
        endBp,
        value,
        count,
        label,
        startPx,
        endPx,
        strand,
        thickStartBp,
        thickEndBp,
        thickStartPx,
        thickEndPx,
        featureType,
        blocks,
        Map.of()
      );
    }

    public TrackBin(final long startBp,
                    final long endBp,
                    final double value,
                    final long count,
                    final String label,
                    final Long startPx,
                    final Long endPx,
                    final String strand,
                    final Long thickStartBp,
                    final Long thickEndBp,
                    final Long thickStartPx,
                    final Long thickEndPx,
                    final String featureType,
                    final List<TrackBinBlock> blocks,
                    final Map<String, String> attributes) {
      this.startBp = startBp;
      this.endBp = endBp;
      this.value = value;
      this.count = count;
      this.label = label;
      this.startPx = startPx;
      this.endPx = endPx;
      this.strand = strand;
      this.thickStartBp = thickStartBp;
      this.thickEndBp = thickEndBp;
      this.thickStartPx = thickStartPx;
      this.thickEndPx = thickEndPx;
      this.featureType = featureType;
      this.blocks = blocks == null ? List.of() : blocks;
      this.attributes = attributes == null ? Map.of() : Map.copyOf(attributes);
    }

    @Getter
    @RequiredArgsConstructor
    public static final class TrackBinBlock {
      private final long startBp;
      private final long endBp;
      private final long startPx;
      private final long endPx;
      private final boolean coding;
    }
  }

  private record TrackState(@NotNull String trackId,
                            @NotNull String name,
                            @NotNull TrackType type,
                            @NotNull String sourceFile,
                            @NotNull String color,
                            boolean visible,
                            @NotNull TrackDataSource dataSource,
                            @NotNull BamRenderMode bamRenderMode,
                            @NotNull BigWigAggregationMode bigWigAggregationMode,
                            boolean logScale,
                            boolean rangeAuto,
                            double rangeMin,
                            double rangeMax) {
    private TrackSummary toSummary() {
      final var safeRange = normalizeTrackRange(rangeMin, rangeMax);
      return new TrackSummary(
        trackId,
        name,
        type.name(),
        sourceFile,
        color,
        visible,
        dataSource.featureCountHint(),
        dataSource.renderStyle().name(),
        bamRenderMode.name(),
        bigWigAggregationMode.name(),
        logScale,
        rangeAuto,
        safeRange.min(),
        safeRange.max()
      );
    }

    private TrackRender toPendingRender(final @NotNull String message) {
      final var render = new TrackRender(trackId, name, type.name(), color,
        dataSource.renderStyle().name(), List.of(), 0.0d, null);
      render.statusMessage = message;
      return render;
    }

    private TrackRender toEmptyRender() {
      return new TrackRender(trackId,name,type.name(),color,dataSource.renderStyle().name(),List.of(),0d,null);
    }

    private TrackRender toErrorRender(final @NotNull String message) {
      return new TrackRender(
        trackId,
        name,
        type.name(),
        color,
        dataSource.renderStyle().name(),
        List.of(),
        0.0d,
        message
      );
    }

    private TrackState withUpdated(final boolean newVisible,
                                   final @NotNull String newColor,
                                   final @NotNull String newName,
                                   final @NotNull BamRenderMode newBamRenderMode,
                                   final @NotNull BigWigAggregationMode newBigWigAggregationMode,
                                   final boolean newLogScale,
                                   final boolean newRangeAuto,
                                   final double newRangeMin,
                                   final double newRangeMax) {
      final var safeRange = normalizeTrackRange(newRangeMin, newRangeMax);
      return new TrackState(
        trackId,
        newName,
        type,
        sourceFile,
        newColor,
        newVisible,
        dataSource,
        newBamRenderMode,
        newBigWigAggregationMode,
        newLogScale,
        newRangeAuto,
        safeRange.min(),
        safeRange.max()
      );
    }

    private TrackRender query(final @NotNull ChunkedFile chunkedFile,
                              final @NotNull Map<String, List<AssemblySegment>> sourceToAssemblySegments,
                              final @NotNull List<AssemblySegment> orderedSegments,
                              final long queryStartPx,
                              final long queryEndPx,
                              final int widthPx,
                              final long bpResolution) {
      final SignalQuery signal;
      if (dataSource instanceof BigWigTrackDataSource bigWig) {
        signal = bigWig.queryBins(sourceToAssemblySegments, orderedSegments, queryStartPx, queryEndPx,
          widthPx, bpResolution, bigWigAggregationMode);
      } else if (dataSource instanceof BamTrackDataSource bam) {
        signal = bam.queryBins(sourceToAssemblySegments, orderedSegments, queryStartPx, queryEndPx,
          widthPx, bpResolution, bamRenderMode);
      } else {
        signal = null;
      }
      final var bins = signal != null ? signal.bins() : queryBinsForTrack(
        type,
        chunkedFile,
        dataSource,
        sourceToAssemblySegments,
        orderedSegments,
        queryStartPx,
        queryEndPx,
        widthPx,
        bpResolution,
        bamRenderMode,
        bigWigAggregationMode
      );
      final var maxValue = bins.stream().mapToDouble(TrackBin::getValue).max().orElse(0.0d);
      var rendered = new TrackRender(
        trackId,
        name,
        type.name(),
        color,
        dataSource.renderStyle().name(),
        bins,
        maxValue,
        null
      );
      if (signal != null) {
        rendered.damagedRanges = signal.damagedRanges();
        rendered.damageWarning = dataSource.damageWarning();
      }
      if (dataSource instanceof InMemoryTrackDataSource memory && sourceToAssemblySegments instanceof SourceSegmentMap sourceMap) {
        var first = memory.featuresBySource().values().stream().filter(v -> !v.isEmpty()).findFirst().orElse(List.of());
        var metadata = first.isEmpty() ? null : first.getFirst().searchMetadata();
        if (metadata != null) {
          var edits = sourceMap.editedSince(metadata);
          if (edits.changed()) {
            var joins = edits.joins();
            if (joins != null) rendered.editedJoinCount = joins.length;
            rendered.analysisWarning = joins != null
              ? "Hits are repositioned. Matches across new joins may be missing; hits next to a join are marked."
              : "Hits are repositioned. The original search assembly is unavailable, so only disrupted hits are marked.";
          }
        }
      }
      return rendered;
    }
  }
}
