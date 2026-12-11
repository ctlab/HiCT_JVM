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

package ru.itmo.ctlab.hict.hict_library.chunkedfile;

import ch.systemsx.cisd.hdf5.HDF5Factory;
import lombok.Getter;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.pool2.ObjectPool;
import org.apache.commons.pool2.impl.GenericObjectPool;
import org.apache.commons.pool2.impl.GenericObjectPoolConfig;
import org.jetbrains.annotations.NotNull;
import ru.itmo.ctlab.hict.hict_library.assembly.AGPInput;
import ru.itmo.ctlab.hict.hict_library.assembly.AGPNames;
import ru.itmo.ctlab.hict.hict_library.assembly.AGPProcessor;
import ru.itmo.ctlab.hict.hict_library.assembly.FASTAProcessor;
import ru.itmo.ctlab.hict.hict_library.assembly.SequenceDisplayAxis;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.hdf5.HDF5FileDatasetsBundle;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.hdf5.HDF5FileDatasetsBundleFactory;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.hdf5.HDF5LibraryInitializer;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.resolution.ResolutionDescriptor;
import ru.itmo.ctlab.hict.hict_library.domain.AssemblyInfo;
import ru.itmo.ctlab.hict.hict_library.domain.ContigDescriptor;
import ru.itmo.ctlab.hict.hict_library.domain.QueryLengthUnit;
import ru.itmo.ctlab.hict.hict_library.trees.ContigTree;
import ru.itmo.ctlab.hict.hict_library.trees.ScaffoldTree;
import ru.itmo.ctlab.hict.hict_library.visualization.TileVisualizationProcessor;

import java.io.IOException;
import java.io.Reader;
import java.nio.file.Path;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.LongStream;

import static ru.itmo.ctlab.hict.hict_library.chunkedfile.util.PathGenerators.getBasisATUDatasetPath;
import static ru.itmo.ctlab.hict.hict_library.chunkedfile.util.PathGenerators.getBlockColsDatasetPath;
import static ru.itmo.ctlab.hict.hict_library.chunkedfile.util.PathGenerators.getBlockLengthDatasetPath;
import static ru.itmo.ctlab.hict.hict_library.chunkedfile.util.PathGenerators.getBlockOffsetDatasetPath;
import static ru.itmo.ctlab.hict.hict_library.chunkedfile.util.PathGenerators.getBlockRowsDatasetPath;
import static ru.itmo.ctlab.hict.hict_library.chunkedfile.util.PathGenerators.getBlockValuesDatasetPath;
import static ru.itmo.ctlab.hict.hict_library.chunkedfile.util.PathGenerators.getContigHideTypeDatasetPath;
import static ru.itmo.ctlab.hict.hict_library.chunkedfile.util.PathGenerators.getContigLengthBinsDatasetPath;
import static ru.itmo.ctlab.hict.hict_library.chunkedfile.util.PathGenerators.getContigsATLDatasetPath;
import static ru.itmo.ctlab.hict.hict_library.chunkedfile.util.PathGenerators.getDenseBlockDatasetPath;
import static ru.itmo.ctlab.hict.hict_library.chunkedfile.util.PathGenerators.getStripeBinWeightsDatasetPath;
import static ru.itmo.ctlab.hict.hict_library.chunkedfile.util.PathGenerators.getStripeLengthsBinsDatasetPath;

@Getter
@Slf4j
public class ChunkedFile implements AutoCloseable {

  private final @NotNull Path hdfFilePath;
  private final @NotNull SourceMetadata sourceMetadata;
  @Getter(lombok.AccessLevel.PACKAGE)
  private final @org.jetbrains.annotations.Nullable SequenceCoverage sequenceCoverage;

  public boolean hasComputedSequenceCoverage() {
    return sequenceCoverage != null;
  }
  private final java.util.Set<Long> alignmentPresenceLevels;
  private final @org.jetbrains.annotations.Nullable ApproximationProvenance.Summary approximationProvenance;
  //  private final long[] blockCount;
  private final int denseBlockSize;
  private final long @NotNull [] resolutions;
  private final Map<@NotNull Long, @NotNull Integer> resolutionToIndex;
  private final long @NotNull [] matrixSizeBins;
  private final int @NotNull [] stripeCount;
  private final double @NotNull [] resolutionScalingCoefficient, resolutionLinearScalingCoefficient;
  private final @NotNull ContigTree contigTree;
  @Getter(lombok.AccessLevel.NONE)
  private final Map<Integer, SequenceAxisCache> sequenceAxes = new ConcurrentHashMap<>();
  private final @NotNull ScaffoldTree scaffoldTree;
  private final @NotNull MatrixQueries matrixQueries;
  private final @NotNull ScaffoldingOperations scaffoldingOperations;
  private final @NotNull List<ObjectPool<HDF5FileDatasetsBundle>> datasetBundlePools;
  private final @NotNull AGPProcessor agpProcessor;
  private final @org.jetbrains.annotations.Nullable ru.itmo.ctlab.hict.hict_library.assembly.AssemblySequenceLayout.Reference initialSequenceLayout;
  private final @NotNull Map<String, ContigDescriptor> originalDescriptors;
  private final @NotNull ru.itmo.ctlab.hict.hict_library.history.VersionedMap<Integer, String> contigNameOverrides = new ru.itmo.ctlab.hict.hict_library.history.VersionedMap<>();
  private final @NotNull ru.itmo.ctlab.hict.hict_library.history.VersionedMap<Long, String> scaffoldNameOverrides = new ru.itmo.ctlab.hict.hict_library.history.VersionedMap<>();
  private final ru.itmo.ctlab.hict.hict_library.history.VersionedMap<Integer, SplitEdit> splitEdits =
    new ru.itmo.ctlab.hict.hict_library.history.VersionedMap<>();
  private final @NotNull Object nameOverrideLock = new Object();
  private final @NotNull TileVisualizationProcessor tileVisualizationProcessor;
  /** Which per-bin weights are applied when a tile uses weights: the file's own, or computed coverage. */
  private final @NotNull NormalizationWeights normalizationWeights = new NormalizationWeights();
  private final @NotNull FASTAProcessor fastaProcessor;
  private final @NotNull AtomicLong coolerWeightsNaNCount = new AtomicLong(0L);
  private boolean usableCoolerWeights;
  @Getter
  private final AtomicInteger parallelThreadCount = new AtomicInteger(4);


  public ChunkedFile(final @NotNull ChunkedFileOptions options) {
    final long openingStarted = System.nanoTime();
    this.hdfFilePath = options.hdfFilePath;

    HDF5LibraryInitializer.initializeHDF5Library();

    try (final var reader = HDF5Factory.openForReading(this.hdfFilePath.toFile())) {
      final var parsedResolutions = reader.object().getAllGroupMembers("/resolutions").stream().flatMap(s -> {
        try {
          log.debug("Trying to parse " + s + " as a resolution");
          final var parsed = Long.parseLong(s);
          log.debug("Found new resolution: " + s);
          return java.util.stream.Stream.of(parsed);
        } catch (final NumberFormatException nfe) {
          log.debug("Not a resolution: " + s);
          return java.util.stream.Stream.empty();
        }
      }).sorted().toList();

      final var requestedResolutions = options.selectedResolutions().stream()
        .filter(resolution -> resolution != null && resolution > 0L)
        .distinct()
        .sorted()
        .toList();
      Initializers.reportProgress("Validating resolution metadata", 0.0);
      final var effectiveResolutions = parsedResolutions.stream()
        .filter(resolution -> requestedResolutions.isEmpty() || requestedResolutions.contains(resolution))
        .filter(resolution -> isResolutionComplete(reader, resolution))
        .toList();
      Initializers.reportProgress("Validating resolution metadata", 1.0);
      if (effectiveResolutions.isEmpty() && requestedResolutions.isEmpty()) {
        throw new IllegalArgumentException(
          "This file contains no complete HiCT resolution and may be incomplete or unsupported. " +
            "Recreate it from the original matrix: " + this.hdfFilePath.getFileName());
      }
      if (effectiveResolutions.isEmpty()) {
        throw new IllegalArgumentException(
          "No requested complete resolutions are present in " + this.hdfFilePath +
            ". Requested " + requestedResolutions + ", resolution groups " + parsedResolutions
        );
      }
      if (!requestedResolutions.isEmpty() && effectiveResolutions.size() != requestedResolutions.size()) {
        final var missing = requestedResolutions.stream()
          .filter(resolution -> !effectiveResolutions.contains(resolution))
          .toList();
        throw new IllegalArgumentException(
          "Some requested resolutions are not present or incomplete in " + this.hdfFilePath +
            ": " + missing + ". Resolution groups are " + parsedResolutions
        );
      }

      this.resolutions = LongStream.concat(LongStream.of(0L), effectiveResolutions.stream().mapToLong(Long::longValue)).sorted().toArray();
      this.alignmentPresenceLevels = effectiveResolutions.stream().filter(bp -> {
        var root = "/resolutions/" + bp;
        return reader.object().hasAttribute(root, "method") && "any_alignment".equals(reader.string().getAttr(root, "method"));
      }).collect(java.util.stream.Collectors.toUnmodifiableSet());
      this.sourceMetadata = SourceMetadata.read(reader, effectiveResolutions);
      this.sequenceCoverage = SequenceCoverage.read(reader, effectiveResolutions);
      this.approximationProvenance = ApproximationProvenance.read(reader, effectiveResolutions);

      this.denseBlockSize = (int) effectiveResolutions.stream()
        .mapToLong(res -> reader.int64().getAttr(String.format("/resolutions/%d/treap_coo", res), "dense_submatrix_size"))
        .max()
        .orElse(256L);
      log.info("Dense block size: " + this.denseBlockSize);

      log.debug("Resolutions count: " + resolutions.length);

      this.stripeCount = new int[resolutions.length];

      this.resolutionToIndex = new ConcurrentHashMap<>();
      for (int i = 0; i < this.resolutions.length; i++) {
        this.resolutionToIndex.put(this.resolutions[i], i);
      }
    }
    this.contigTree = new ContigTree();
    Initializers.initializeContigTree(this);
    final var originalDescriptors = new ConcurrentHashMap<String, ContigDescriptor>();
    this.contigTree.getContigDescriptors().values().forEach(contigDescriptor -> originalDescriptors.put(contigDescriptor.getContigName(), contigDescriptor));
    this.originalDescriptors = originalDescriptors;
    this.matrixSizeBins = new long[this.resolutions.length];
    this.matrixSizeBins[0] = this.contigTree.getLengthInUnits(QueryLengthUnit.BASE_PAIRS, ResolutionDescriptor.fromResolutionOrder(0));
    for (int i = 1; i < this.resolutions.length; ++i) {
      this.matrixSizeBins[i] = this.contigTree.getLengthInUnits(QueryLengthUnit.BINS, ResolutionDescriptor.fromResolutionOrder(i));
      log.debug("Matrix size at resolution order=" + i + " is " + this.matrixSizeBins[i]);
    }
    this.scaffoldTree = new ScaffoldTree(this.matrixSizeBins[0]);
    Initializers.initializeScaffoldTree(this);

    this.matrixQueries = new MatrixQueries(this);
    this.scaffoldingOperations = new ScaffoldingOperations(this);
    {
      this.datasetBundlePools = new CopyOnWriteArrayList<org.apache.commons.pool2.ObjectPool<HDF5FileDatasetsBundle>>();
      this.datasetBundlePools.add(null);
      final var poolConfig = new GenericObjectPoolConfig<HDF5FileDatasetsBundle>();
      poolConfig.setMaxTotal(options.maxDatasetPoolSize());
      poolConfig.setMinIdle(options.minDatasetPoolSize());
      poolConfig.setBlockWhenExhausted(true);
      for (int i = 1; i < this.resolutions.length; ++i) {
        this.datasetBundlePools.add(new GenericObjectPool<HDF5FileDatasetsBundle>(
          new HDF5FileDatasetsBundleFactory(ResolutionDescriptor.fromResolutionOrder(i), this),
          poolConfig
        ));
      }
      log.info("Using dataset pools with minimum of " + options.minDatasetPoolSize() + " readily available bundles and maximum of " + options.maxDatasetPoolSize() + " readily available bundles.");
    }
    this.agpProcessor = new AGPProcessor(this);
    this.tileVisualizationProcessor = new TileVisualizationProcessor(this);
    this.fastaProcessor = new FASTAProcessor(this);
    this.loadNameOverrides();
    this.initialSequenceLayout = captureInitialSequenceLayout();

    this.resolutionScalingCoefficient = new double[this.resolutions.length];
    this.resolutionLinearScalingCoefficient = new double[this.resolutions.length];
    this.resolutionScalingCoefficient[0] = 1.0d;
    this.resolutionScalingCoefficient[1] = 1.0d;
    this.resolutionLinearScalingCoefficient[0] = 1.0d;
    this.resolutionLinearScalingCoefficient[1] = 1.0d;
    for (int i = 2; i < this.resolutions.length; ++i) {
      final double ratio = (double) this.resolutions[i] / this.resolutions[1];
      this.resolutionScalingCoefficient[i] = 1.0d / (ratio * ratio);
      this.resolutionLinearScalingCoefficient[i] = 1.0d / ratio;
    }
    log.info("Opened {}: {} resolutions, {} contigs in {} ms", this.hdfFilePath.getFileName(),
      this.resolutions.length - 1, this.contigTree.getContigDescriptors().size(),
      (System.nanoTime() - openingStarted) / 1_000_000);
  }

  private @org.jetbrains.annotations.Nullable ru.itmo.ctlab.hict.hict_library.assembly.AssemblySequenceLayout.Reference captureInitialSequenceLayout() {
    try {
      return ru.itmo.ctlab.hict.hict_library.assembly.AssemblySequenceLayout.captureReference(this);
    } catch (IllegalArgumentException | IllegalStateException unsuitable) {
      log.debug("File has no usable sequence-search baseline: {}", unsuitable.getMessage());
      return null;
    }
  }

  /** Native split coordinates are relative to the parent in its orientation at the time of the edit. */
  public record SplitEdit(int parentId, String sourceName, long sourceOffsetBp, long parentLengthBp,
                          boolean reversed, long splitOffsetBp, int leftId, int rightId,
                          @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
                          boolean exact) {
    public SplitEdit(int parentId, String sourceName, long sourceOffsetBp, long parentLengthBp,
                     boolean reversed, long splitOffsetBp, int leftId, int rightId) {
      this(parentId, sourceName, sourceOffsetBp, parentLengthBp, reversed, splitOffsetBp, leftId, rightId, false);
    }
  }

  void recordSplit(SplitEdit split) {
    splitEdits.put(split.leftId(), split);
  }

  public List<SplitEdit> getSplitEdits() {
    contigTree.getRootLock().readLock().lock();
    try {
      return splitEdits.values().stream()
        .sorted(java.util.Comparator.comparingInt(SplitEdit::leftId)).toList();
    } finally {
      contigTree.getRootLock().readLock().unlock();
    }
  }

  /** No matrix data or tree traversal: checkpoints share persistent nodes. */
  public record AssemblySnapshot(
      ChunkedFile owner, ContigTree.Node contigs, ScaffoldTree.Snapshot scaffolds,
      ru.itmo.ctlab.hict.hict_library.history.VersionedMap.Version<Integer, ContigDescriptor> descriptors,
      ru.itmo.ctlab.hict.hict_library.history.VersionedMap.Version<Integer, String> contigNames,
      ru.itmo.ctlab.hict.hict_library.history.VersionedMap.Version<Long, String> scaffoldNames,
      ru.itmo.ctlab.hict.hict_library.history.VersionedMap.Version<Integer, SplitEdit> splits,
      AGPProcessor.Annotations annotations) {}

  public AssemblySnapshot snapshotAssembly() {
    contigTree.getRootLock().readLock().lock();
    scaffoldTree.getRootLock().readLock().lock();
    try {
      return captureAssemblyRoots();
    } finally {
      scaffoldTree.getRootLock().readLock().unlock(); contigTree.getRootLock().readLock().unlock();
    }
  }

  public AssemblySnapshot trySnapshotAssembly() {
    var contigLock = contigTree.getRootLock().readLock();
    var scaffoldLock = scaffoldTree.getRootLock().readLock();
    if (!contigLock.tryLock()) return null;
    try {
      if (!scaffoldLock.tryLock()) return null;
      try { return captureAssemblyRoots(); }
      finally { scaffoldLock.unlock(); }
    } finally {
      contigLock.unlock();
    }
  }

  private AssemblySnapshot captureAssemblyRoots() {
    return new AssemblySnapshot(this, contigTree.getRoot(), scaffoldTree.snapshot(),
      contigTree.getContigDescriptors().snapshot(), contigNameOverrides.snapshot(),
      scaffoldNameOverrides.snapshot(), splitEdits.snapshot(), agpProcessor.snapshotAnnotations());
  }

  public void restoreAssembly(AssemblySnapshot state) {
    if (state.owner() != this) throw new IllegalArgumentException("Assembly checkpoint belongs to another file");
    contigTree.getRootLock().writeLock().lock();
    scaffoldTree.getRootLock().writeLock().lock();
    try {
      contigTree.getContigDescriptors().restore(state.descriptors());
      contigNameOverrides.restore(state.contigNames()); scaffoldNameOverrides.restore(state.scaffoldNames());
      splitEdits.restore(state.splits());
      agpProcessor.restoreAnnotations(state.annotations());
      contigTree.commitRoot(state.contigs()); scaffoldTree.restore(state.scaffolds());
    } finally {
      scaffoldTree.getRootLock().writeLock().unlock(); contigTree.getRootLock().writeLock().unlock();
    }
  }

  private void loadNameOverrides() {
    // Name overrides are session-only and should not be loaded from the HDF5 file.
  }

  void recordCoolerWeights(final long count, final boolean usable) {
    if (count > 0L) {
      this.coolerWeightsNaNCount.addAndGet(count);
    }
    this.usableCoolerWeights |= usable;
  }

  private static <K> void readOverrideMap(final @NotNull String encoded, final @NotNull Map<K, String> target, final @NotNull java.util.function.Function<String, K> keyParser) {
    if (encoded.isBlank()) {
      return;
    }
    for (final var line : encoded.split("\n")) {
      if (line.isBlank()) {
        continue;
      }
      final var parts = line.split("\t", 2);
      if (parts.length != 2) {
        continue;
      }
      final var key = keyParser.apply(parts[0]);
      final var value = URLDecoder.decode(parts[1], StandardCharsets.UTF_8);
      if (!value.isBlank()) {
        target.put(key, value);
      }
    }
  }

  private static <K> @NotNull String writeOverrideMap(final @NotNull Map<K, String> source) {
    final var sb = new StringBuilder();
    for (final var entry : source.entrySet()) {
      final var name = entry.getValue();
      if (name == null || name.isBlank()) {
        continue;
      }
      if (!sb.isEmpty()) {
        sb.append('\n');
      }
      sb.append(entry.getKey()).append('\t').append(URLEncoder.encode(name, StandardCharsets.UTF_8));
    }
    return sb.toString();
  }

  private void persistNameOverrides() {
    // Name overrides are session-only and should not be persisted to the HDF5 file.
  }

  public @NotNull String getContigOriginalName(final int contigId) {
    final var descriptor = this.contigTree.getContigDescriptors().get(contigId);
    if (descriptor == null) {
      throw new IllegalArgumentException("Unknown contig id " + contigId);
    }
    return descriptor.getContigName();
  }

  public @NotNull String getContigDisplayName(final int contigId) {
    return Optional.ofNullable(contigNameOverrides.get(contigId)).orElse(getContigOriginalName(contigId));
  }

  public @NotNull String getScaffoldOriginalName(final long scaffoldId) {
    return this.scaffoldTree.getScaffoldList().stream()
      .filter(tuple -> tuple.scaffoldDescriptor().scaffoldId() == scaffoldId)
      .findFirst()
      .map(tuple -> tuple.scaffoldDescriptor().scaffoldName())
      .orElseThrow(() -> new IllegalArgumentException("Unknown scaffold id " + scaffoldId));
  }

  public @NotNull String getScaffoldDisplayName(final long scaffoldId) {
    return Optional.ofNullable(scaffoldNameOverrides.get(scaffoldId)).orElse(getScaffoldOriginalName(scaffoldId));
  }

  /** Display names are also AGP/FASTA identifiers. An empty name resets an override. */
  public static void validateDisplayName(final @NotNull String name) {
    if (name.length() > 4096 || name.codePoints().anyMatch(c -> Character.isWhitespace(c)
      || Character.isSpaceChar(c) || Character.isISOControl(c))) {
      throw new IllegalArgumentException("Names must contain no whitespace or control characters and at most 4096 characters; use underscores between words.");
    }
  }

  public void setContigNameOverride(final int contigId, final @NotNull String newName) {
    validateDisplayName(newName);
    if (newName.isBlank() || newName.equals(getContigOriginalName(contigId))) {
      contigNameOverrides.remove(contigId);
    } else {
      contigNameOverrides.put(contigId, newName);
    }
    persistNameOverrides();
  }

  public void setScaffoldNameOverride(final long scaffoldId, final @NotNull String newName) {
    validateDisplayName(newName);
    if (newName.isBlank() || newName.equals(getScaffoldOriginalName(scaffoldId))) {
      scaffoldNameOverrides.remove(scaffoldId);
    } else {
      scaffoldNameOverrides.put(scaffoldId, newName);
    }
    persistNameOverrides();
  }

  public @NotNull Map<Integer, String> getContigNameOverrides() {
    return contigNameOverrides;
  }

  public @NotNull Map<Long, String> getScaffoldNameOverrides() {
    return scaffoldNameOverrides;
  }

  public @NotNull java.util.Set<String> getAllContigDisplayNames() {
    return this.contigTree.getOrderedContigList().stream()
      .map(tuple -> getContigDisplayName(tuple.descriptor().getContigId()))
      .collect(java.util.stream.Collectors.toSet());
  }

  public @NotNull java.util.Set<String> getAllScaffoldDisplayNames() {
    return this.scaffoldTree.getScaffoldList().stream()
      .map(tuple -> Optional.ofNullable(scaffoldNameOverrides.get(tuple.scaffoldDescriptor().scaffoldId())).orElse(tuple.scaffoldDescriptor().scaffoldName()))
      .collect(java.util.stream.Collectors.toSet());
  }

  public @NotNull ContigDescriptor resolveContigDescriptorByName(final @NotNull String contigName) {
    final var original = originalDescriptors.get(contigName);
    if (original != null) {
      return original;
    }
    for (final var entry : contigNameOverrides.entrySet()) {
      if (contigName.equals(entry.getValue())) {
        final var descriptor = this.contigTree.getContigDescriptors().get(entry.getKey());
        if (descriptor != null) {
          return descriptor;
        }
      }
    }
    for (final var descriptor : this.contigTree.getContigDescriptors().values()) {
      if (contigName.equals(descriptor.getContigName())) return descriptor;
    }
    throw new IllegalArgumentException("Unknown contig name " + contigName);
  }

  public static boolean isResolutionComplete(final @NotNull ch.systemsx.cisd.hdf5.IHDF5Reader reader, final long resolution) {
    try {
      // isDataSet() uses H5O_INFO_ALL in JHDF5 and scans potentially millions of
      // chunk-index entries. Opening the dataspace verifies the same dataset
      // requirement (including link targets), without reading storage statistics.
      for (final var path : List.of(
        getBlockLengthDatasetPath(resolution), getBlockOffsetDatasetPath(resolution),
        getBlockRowsDatasetPath(resolution), getBlockColsDatasetPath(resolution),
        getBlockValuesDatasetPath(resolution), getDenseBlockDatasetPath(resolution),
        getStripeLengthsBinsDatasetPath(resolution), getStripeBinWeightsDatasetPath(resolution),
        getContigLengthBinsDatasetPath(resolution), getContigHideTypeDatasetPath(resolution),
        getContigsATLDatasetPath(resolution), getBasisATUDatasetPath(resolution)
      )) {
        reader.object().getSpaceDimensions(path);
      }
      return true;
    } catch (Exception e) {
      log.warn("Skipping resolution {} due to validation error: {}", resolution, e.getMessage());
      return false;
    }
  }

  public @NotNull MatrixQueries matrixQueries() {
    return this.matrixQueries;
  }

  public @NotNull ScaffoldingOperations scaffoldingOperations() {
    return this.scaffoldingOperations;
  }

  public @NotNull TileVisualizationProcessor tileVisualizationProcessor() {
    return this.tileVisualizationProcessor;
  }

  public long @NotNull [] getResolutions() {
    return this.resolutions;
  }

  public @NotNull List<@NotNull Long> getResolutionsList() {
    return Arrays.stream(this.resolutions).boxed().toList();
  }

  public @NotNull AssemblyInfo getAssemblyInfo() {
    return new AssemblyInfo(this.contigTree.getOrderedContigList(), this.scaffoldTree.getScaffoldList());
  }

  private record SequenceAxisCache(ContigTree.Node root, SequenceDisplayAxis axis) {}

  public SequenceDisplayAxis sequenceDisplayAxis(ResolutionDescriptor sourceResolution) {
    var lock = contigTree.getRootLock().readLock();
    lock.lock();
    try {
      var root = contigTree.getRoot();
      int order = sourceResolution.getResolutionOrderInArray();
      return sequenceAxes.compute(order, (key, cached) -> cached != null && cached.root() == root
        ? cached : new SequenceAxisCache(root, new SequenceDisplayAxis(root, sourceResolution))).axis();
    } finally {
      lock.unlock();
    }
  }

  public SequenceDisplayAxis sequenceDisplayAxis() {
    return sequenceDisplayAxis(ResolutionDescriptor.fromResolutionOrder(1));
  }

  @Override
  public void close() {
    try {
      for (int i = 1; i < resolutions.length; ++i) {
        this.datasetBundlePools.get(i).close();
      }
    } finally {
      try { this.fastaProcessor.close(); }
      catch (IOException e) { log.warn("Could not remove temporary FASTA index", e); }
    }
  }

  public long convertUnits(final long position, final @NotNull @NonNull ResolutionDescriptor fromResolution, final @NotNull @NonNull QueryLengthUnit fromUnits, final @NotNull @NonNull ResolutionDescriptor toResolution, final @NotNull @NonNull QueryLengthUnit toUnits) {
    assert ((QueryLengthUnit.BASE_PAIRS.equals(fromUnits)) == (fromResolution.getResolutionOrderInArray() == 0)) : "If converting from base pairs, set fromResolution=0";
    assert ((QueryLengthUnit.BASE_PAIRS.equals(toUnits)) == (toResolution.getResolutionOrderInArray() == 0)) : "If converting from base pairs, set toResolution=0";

    if (fromUnits == toUnits && fromResolution.getResolutionOrderInArray() == toResolution.getResolutionOrderInArray()) return position;

    final var contigTree = this.contigTree;
    final var lock = contigTree.getRootLock();
    try {
      lock.readLock().lock();
      final var es = contigTree.expose(fromResolution, position, 1 + position, fromUnits);

      final var fromBpResolution = this.resolutions[fromResolution.getResolutionOrderInArray()];
      final var toBpResolution = this.resolutions[toResolution.getResolutionOrderInArray()];

      final long leftFromUnits = (es.less() == null) ? 0L : es.less().getSubtreeLengthInUnits(fromUnits, fromResolution);
      final var leftToUnits = (es.less() == null) ? 0L : es.less().getSubtreeLengthInUnits(toUnits, toResolution);

      // The terminal position is an exclusive boundary, not the first base/bin
      // of a component. Hidden components still contribute to raw/bp totals.
      if (position == contigTree.getLengthInUnits(fromUnits, fromResolution)) {
        return contigTree.getLengthInUnits(toUnits, toResolution);
      }
      if (es.segment() == null || position < 0) throw new IllegalArgumentException("Coordinate outside the assembly");
      final var node = es.segment().push().updateSizes();
      final var descriptor = node.getContigDescriptor();
      final boolean reversed = node.getTrueDirection() == ru.itmo.ctlab.hict.hict_library.domain.ContigDirection.REVERSED;
      final var deltaFromUnits = position - leftFromUnits;
      final var deltaBp = switch (fromUnits) {
        case BASE_PAIRS -> deltaFromUnits;
        case BINS, PIXELS -> ru.itmo.ctlab.hict.hict_library.domain.BinCoordinateMapper.binToBp(
          deltaFromUnits, descriptor.getLengthBp(), descriptor.getLengthBinsAtResolution()[fromResolution.getResolutionOrderInArray()],
          fromBpResolution, firstOwnedBinOffset(descriptor, fromResolution.getResolutionOrderInArray()), reversed);
      };

      final var deltaToUnits = switch (toUnits) {
        case BASE_PAIRS -> deltaBp;
        case BINS, PIXELS -> descriptor.getLengthInUnits(toUnits, toResolution) == 0 ? 0L
          : ru.itmo.ctlab.hict.hict_library.domain.BinCoordinateMapper.bpToBin(
            deltaBp, descriptor.getLengthBp(), descriptor.getLengthBinsAtResolution()[toResolution.getResolutionOrderInArray()],
            toBpResolution, firstOwnedBinOffset(descriptor, toResolution.getResolutionOrderInArray()), reversed);
      };

      return leftToUnits + deltaToUnits;
    } finally {
      lock.readLock().unlock();
    }
  }

  /** Source-coordinate origin of the first retained bin, relative to this piece.
   * Derive it from physical ATU ownership, never from a split piece's new length. */
  public long firstOwnedBinOffset(final ContigDescriptor descriptor, final int order) {
    if (order == 0 || descriptor.getAtus().get(order).isEmpty()) return 0;
    final var first = descriptor.getAtus().get(order).getFirst();
    final int bin = first.getDirection() == ru.itmo.ctlab.hict.hict_library.domain.ATUDirection.FORWARD
      ? first.getStartIndexInStripeIncl() : first.getEndIndexInStripeExcl() - 1;
    final var original = originalDescriptors.get(descriptor.getContigNameInSourceFASTA());
    if (original == descriptor) return 0;
    if (original != null) {
      long result = firstOwnedBinOffset(descriptor, order, first, bin, original);
      if (result != Long.MIN_VALUE) return result;
    }
    for (final var source : originalDescriptors.values()) {
      if (source.getContigNameInSourceFASTA().equals(descriptor.getContigNameInSourceFASTA())) {
        long result = firstOwnedBinOffset(descriptor, order, first, bin, source);
        if (result != Long.MIN_VALUE) return result;
      }
    }
    throw new IllegalArgumentException("Missing original contact-bin ownership for " + descriptor.getContigName());
  }

  /** Sparse source-forward origins, keyed by bp resolution. Missing keys mean zero. */
  public java.util.Map<Long, Long> firstOwnedBinOffsets(final ContigDescriptor descriptor) {
    final var offsets = new java.util.LinkedHashMap<Long, Long>();
    for (int order = 1; order < resolutions.length; order++) {
      final long offset = firstOwnedBinOffset(descriptor, order);
      if (offset != 0) offsets.put(resolutions[order], offset);
    }
    return java.util.Map.copyOf(offsets);
  }

  /** Exclusive visible-bin endpoint of a nonempty half-open bp interval.
   * A hidden component contributes no pixel, including at the interval end. */
  public long bpRangeEndToPixels(long endBp, ResolutionDescriptor resolution) {
    final var tree = getContigTree();
    final var lock = tree.getRootLock().readLock();
    lock.lock();
    try {
      final var bp = ResolutionDescriptor.fromResolutionOrder(0);
      if (endBp <= 0) return 0;
      long total = tree.getLengthInUnits(QueryLengthUnit.BASE_PAIRS, bp);
      if (endBp >= total) return tree.getLengthInUnits(QueryLengthUnit.PIXELS, resolution);
      var segment = tree.expose(bp, endBp - 1, endBp, QueryLengthUnit.BASE_PAIRS).segment();
      long pixel = convertUnits(endBp - 1, bp, QueryLengthUnit.BASE_PAIRS, resolution, QueryLengthUnit.PIXELS);
      return pixel + (segment.getContigDescriptor().getLengthInUnits(QueryLengthUnit.PIXELS, resolution) > 0 ? 1 : 0);
    } finally { lock.unlock(); }
  }

  private long firstOwnedBinOffset(ContigDescriptor descriptor, int order,
                                  ru.itmo.ctlab.hict.hict_library.domain.ATUDescriptor first,
                                  int bin, ContigDescriptor source) {
    long ordinal = 0;
    for (final var atu : source.getAtus().get(order)) {
      if (atu.getStripeDescriptor().stripeId() == first.getStripeDescriptor().stripeId()
          && bin >= atu.getStartIndexInStripeIncl() && bin < atu.getEndIndexInStripeExcl()) {
        long offset = atu.getDirection() == ru.itmo.ctlab.hict.hict_library.domain.ATUDirection.FORWARD
          ? bin - atu.getStartIndexInStripeIncl() : atu.getEndIndexInStripeExcl() - 1L - bin;
        return source.getOffsetInSourceFASTA() + Math.multiplyExact(ordinal + offset, resolutions[order]) - descriptor.getOffsetInSourceFASTA();
      }
      ordinal += atu.getLength();
    }
    return Long.MIN_VALUE;
  }

  public void importAGP(final @NotNull Reader tsvReader) throws IOException, NoSuchFieldException {
    importAGP(tsvReader, ru.itmo.ctlab.hict.hict_library.assembly.AGPImportPlan.MissingComponentsPolicy.EXCLUDE);
  }

  public ru.itmo.ctlab.hict.hict_library.assembly.AGPImportPlan.ImportReport importAGP(final @NotNull Reader tsvReader,
      final ru.itmo.ctlab.hict.hict_library.assembly.AGPImportPlan.MissingComponentsPolicy policy) throws IOException, NoSuchFieldException {
    return importAGP(tsvReader, policy, false);
  }

  public ru.itmo.ctlab.hict.hict_library.assembly.AGPImportPlan.ImportReport importAGPWithSharedBins(Reader reader) throws IOException, NoSuchFieldException {
    return importAGP(reader, ru.itmo.ctlab.hict.hict_library.assembly.AGPImportPlan.MissingComponentsPolicy.EXCLUDE, true);
  }

  private ru.itmo.ctlab.hict.hict_library.assembly.AGPImportPlan.ImportReport importAGP(Reader tsvReader,
      ru.itmo.ctlab.hict.hict_library.assembly.AGPImportPlan.MissingComponentsPolicy policy, boolean sharedBins) throws IOException, NoSuchFieldException {
    final var input = AGPInput.read(tsvReader);
    if (input.hasErrors()) {
      final var issue = input.problems().stream().filter(AGPInput.Problem::isError).findFirst().orElseThrow();
      throw new IllegalArgumentException(issue.summary());
    }
    final var prepared = input.prepare(this);
    return importAGPRecords(prepared.input().records(), policy, sharedBins, prepared.names());
  }

  public ru.itmo.ctlab.hict.hict_library.assembly.AGPImportPlan.ImportReport importAGPRecords(List<AGPProcessor.AGPFileRecord> records,
      ru.itmo.ctlab.hict.hict_library.assembly.AGPImportPlan.MissingComponentsPolicy policy) {
    return importAGPRecords(records, policy, false, Map.of());
  }

  public ru.itmo.ctlab.hict.hict_library.assembly.AGPImportPlan.ImportReport importAGPRecords(AGPInput.Prepared prepared,
      ru.itmo.ctlab.hict.hict_library.assembly.AGPImportPlan.MissingComponentsPolicy policy) {
    return importAGPRecords(prepared.input().records(), policy, false, prepared.names());
  }

  private ru.itmo.ctlab.hict.hict_library.assembly.AGPImportPlan.ImportReport importAGPRecords(List<AGPProcessor.AGPFileRecord> records,
      ru.itmo.ctlab.hict.hict_library.assembly.AGPImportPlan.MissingComponentsPolicy policy, boolean sharedBins,
      Map<AGPNames.Interval, String> names) {
    final var contigLock = this.contigTree.getRootLock().writeLock();
    final var scaffoldLock = this.scaffoldTree.getRootLock().writeLock();
    contigLock.lock();
    scaffoldLock.lock();
    try { return sharedBins ? this.agpProcessor.importRecordsWithSharedBins(records, policy) : this.agpProcessor.importRecords(records, policy, names); }
    finally { scaffoldLock.unlock(); contigLock.unlock(); }
  }

  public record ChunkedFileOptions(
    @NotNull Path hdfFilePath,
    int minDatasetPoolSize,
    int maxDatasetPoolSize,
    @NotNull List<Long> selectedResolutions
  ) {
    public ChunkedFileOptions(final @NotNull Path hdfFilePath,
                              final int minDatasetPoolSize,
                              final int maxDatasetPoolSize) {
      this(hdfFilePath, minDatasetPoolSize, maxDatasetPoolSize, List.of());
    }

    public ChunkedFileOptions {
      selectedResolutions = selectedResolutions == null ? List.of() : List.copyOf(selectedResolutions);
    }
  }
}
