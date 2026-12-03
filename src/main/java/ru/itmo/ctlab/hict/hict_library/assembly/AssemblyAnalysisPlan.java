package ru.itmo.ctlab.hict.hict_library.assembly;

import ru.itmo.ctlab.hict.hict_library.chunkedfile.ChunkedFile;
import ru.itmo.ctlab.hict.hict_library.domain.*;
import ru.itmo.ctlab.hict.hict_library.trees.ContigTree;
import java.util.*;

/** Frozen sequence windows attached to actual source matrix bins, even after AGP splits. */
public record AssemblyAnalysisPlan(AssemblySequenceSnapshot sequence, List<Level> levels) {
  // Keep this layout in sync with overlay_store.py. Stored map levels use their own ATUs.
  private static final int SEQUENCE_STRIPE_WIDTH = 256;
  // Per-stripe Java descriptors, ATUs and contig mappings are resident; unit weight rows are shared.
  private static final long ESTIMATED_BYTES_PER_STRIPE = 1024;

  public record Region(long start, long end) {
    public Region { if (start < 0 || end <= start) throw new IllegalArgumentException("Choose a nonempty sequence interval"); }
    public long length() { return end - start; }

    public static List<Region> union(List<Region> regions) {
      var sorted = regions.stream().sorted(Comparator.comparingLong(Region::start)).toList();
      var merged = new ArrayList<Region>();
      for (var region : sorted) {
        if (merged.isEmpty() || region.start > merged.getLast().end) {
          merged.add(region);
        } else {
          var previous = merged.removeLast();
          merged.add(new Region(previous.start, Math.max(previous.end, region.end)));
        }
      }
      return List.copyOf(merged);
    }
  }
  public record Window(int stripe, int bin, long start, long end, long ownedEnd) {
    public Window { if (stripe < 0 || bin < 0 || start < 0 || end <= start || ownedEnd <= start || ownedEnd > end) throw new IllegalArgumentException("Invalid analysis window"); }
  }
  public record Level(long resolution, List<Window> rows, List<Window> columns) {
    public Level { rows = List.copyOf(rows); columns = List.copyOf(columns); }
  }
  public record ResourceEstimate(long windows, long cells, long expectedBytes, long worstCaseBytes) {
    public long outputBytes() { return worstCaseBytes; }
  }

  public static final class ResourceLimitException extends IllegalArgumentException {
    private final long resolution;

    ResourceLimitException(long resolution, String message) {
      super(message);
      this.resolution = resolution;
    }

    public long resolution() { return resolution; }
  }
  public AssemblyAnalysisPlan { levels = List.copyOf(levels); }

  public static List<Long> pyramidLevels(List<Long> requested, long[] primaryLevels) {
    var anchors = new TreeSet<>(requested);
    long finest = anchors.first();
    if (finest <= 0) throw new IllegalArgumentException("Resolution must be positive");
    for (long bp : primaryLevels) if (bp > finest) anchors.add(bp);
    var levels = new ArrayList<Long>();
    long current = finest;
    for (long anchor : anchors) {
      while (current <= (anchor - 1) / 4) {
        current *= 4;
        levels.add(current);
      }
      levels.add(anchor);
      current = anchor;
    }
    return List.copyOf(levels);
  }

  /**
   * Upper bound before materializing windows. Each nonzero stores three int64s.
   * Power-of-two capacities can retain less than four times the final entries
   * across successive rewrites, with a 64-entry minimum per physical block.
   */
  public static ResourceEstimate estimate(ChunkedFile map, List<Long> resolutions, Region rows, Region columns) {
    return estimate(map, resolutions, rows, columns, (bp, estimate) -> {});
  }

  public static ResourceEstimate estimate(ChunkedFile map, List<Long> resolutions, Region rows, Region columns,
      java.util.function.BiConsumer<Long, ResourceEstimate> levelEstimate) {
    return estimate(map, resolutions, List.of(rows), List.of(columns), levelEstimate);
  }

  public static ResourceEstimate estimate(ChunkedFile map, List<Long> resolutions, List<Region> rows, List<Region> columns,
      java.util.function.BiConsumer<Long, ResourceEstimate> levelEstimate) {
    final var tuples = map.getAssemblyInfo().contigs();
    final long length = tuples.stream().mapToLong(t -> t.descriptor().getLengthBp()).reduce(0, Math::addExact);
    validateBounds(rows, columns, length);
    int contigCount = map.getOriginalDescriptors().size();
    var estimate = initialEstimate(contigCount);
    long syntheticStripes = 0;
    for (long bp : resolutions) {
      final var order = map.getResolutionToIndex().get(bp);
      if (bp <= 0) throw new IllegalArgumentException("Resolution must be positive: " + bp);
      final long stripes;
      if (order == null) {
        final long bins = map.getOriginalDescriptors().values().stream()
          .filter(SequenceDisplayAxis::isVisible)
          .mapToLong(d -> Math.ceilDiv(d.getLengthBp(), bp)).reduce(0, Math::addExact);
        stripes = Math.ceilDiv(bins, SEQUENCE_STRIPE_WIDTH);
        syntheticStripes = Math.addExact(syntheticStripes,stripes);
        checkStripes(bp, stripes, syntheticStripes);
      } else {
        stripes = map.getStripeCount()[order];
      }
      final long rowBins = rows.stream().mapToLong(region -> estimateAxis(tuples, region, order, bp)).reduce(0, Math::addExact);
      final long colBins = rows.equals(columns) ? rowBins
        : columns.stream().mapToLong(region -> estimateAxis(tuples, region, order, bp)).reduce(0, Math::addExact);
      final long rowStripes = Math.min(stripes, rows.stream().mapToLong(region -> estimateStripes(tuples, region, order, bp)).reduce(0, Math::addExact));
      final long colStripes = rows.equals(columns) ? rowStripes
        : Math.min(stripes, columns.stream().mapToLong(region -> estimateStripes(tuples, region, order, bp)).reduce(0, Math::addExact));
      estimate = addLevel(estimate, rowBins, colBins, rowStripes, colStripes, stripes, contigCount);
      levelEstimate.accept(bp, estimate);
    }
    return estimate;
  }

  public static ResourceEstimate estimateFasta(List<Long> contigLengths, List<Long> resolutions,
      java.util.function.BiConsumer<Long, ResourceEstimate> levelEstimate) {
    var estimate = initialEstimate(contigLengths.size());
    long totalStripes = 0;
    for (long bp : resolutions) {
      long bins = contigLengths.stream().mapToLong(length -> Math.ceilDiv(length, bp)).reduce(0, Math::addExact);
      long stripes = Math.ceilDiv(bins, SEQUENCE_STRIPE_WIDTH);
      totalStripes = Math.addExact(totalStripes, stripes);
      checkStripes(bp, stripes, totalStripes);
      estimate = addLevel(estimate, bins, bins, stripes, stripes, stripes, contigLengths.size());
      levelEstimate.accept(bp, estimate);
    }
    return estimate;
  }

  private static ResourceEstimate initialEstimate(int contigCount) {
    long metadata = 32 * 1024L + 64L * contigCount;
    return new ResourceEstimate(0, 0, metadata, metadata);
  }

  private static void checkStripes(long bp, long stripes, long totalStripes) {
    if (stripes > 1_000_000L)
      throw new ResourceLimitException(bp, "Fine resolution exceeds the overlay stripe limit. Select a coarser level.");
    if (Math.multiplyExact(totalStripes, ESTIMATED_BYTES_PER_STRIPE) > Runtime.getRuntime().maxMemory() / 4)
      throw new ResourceLimitException(bp, "The fine-resolution overlay metadata exceeds the available heap. Select fewer fine levels.");
  }

  private static ResourceEstimate addLevel(ResourceEstimate cumulative, long rowBins, long colBins,
      long rowStripes, long colStripes, long stripes, int contigCount) {
    long windows = Math.addExact(rowBins, colBins);
    long cells = Math.multiplyExact(rowBins, colBins);
    // HDF5 group/dataset headers, copied contig metadata and compressed stripe
    // metadata are written even when the requested region covers only one bin.
    long metadata = Math.addExact(40 * 1024L + 9L * contigCount, Math.multiplyExact(stripes, 64L));
    // Likely nonzero cells per window and compressed bytes per stored value.
    long expected = Math.addExact(metadata, Math.multiplyExact(Math.min(cells, Math.multiplyExact(windows, 16L)), 4L));
    long blocks = Math.multiplyExact(rowStripes, colStripes);
    long worstCase = Math.addExact(Math.multiplyExact(cells, 96L),
      Math.multiplyExact(blocks, (64L * 3 + 2) * Long.BYTES));
    worstCase = Math.addExact(worstCase, metadata);
    return new ResourceEstimate(Math.addExact(cumulative.windows(), windows), Math.addExact(cumulative.cells(), cells),
      Math.addExact(cumulative.expectedBytes(), expected), Math.addExact(cumulative.worstCaseBytes(), worstCase));
  }

  private static long estimateStripes(List<ContigTree.ContigTuple> tuples, Region region, Integer order, long bp) {
    long result = 0, start = 0;
    for (var tuple : tuples) {
      var descriptor = tuple.descriptor();
      long end = Math.addExact(start, descriptor.getLengthBp());
      long span = Math.min(end,region.end) - Math.max(start,region.start);
      if (span > 0 && SequenceDisplayAxis.isVisible(descriptor)) {
        long bins = Math.ceilDiv(span,bp) + 1;
        // One extra stripe accounts for an unaligned first bin, including reversed fragments.
        long stripes = order == null ? Math.ceilDiv(bins, SEQUENCE_STRIPE_WIDTH) + 1 : descriptor.getAtus().get(order).size();
        result = Math.addExact(result, Math.min(bins,stripes));
      }
      if (end >= region.end) break;
      start = end;
    }
    return result;
  }

  private static long estimateAxis(List<ContigTree.ContigTuple> tuples, Region region, Integer order, long bp) {
    long result = 0;
    long start = 0;
    for (var tuple : tuples) {
      final var descriptor = tuple.descriptor();
      final long end = Math.addExact(start, descriptor.getLengthBp());
      final long span = Math.min(end, region.end) - Math.max(start, region.start);
      if (span > 0 && SequenceDisplayAxis.isVisible(descriptor)) {
        final long bound = Math.addExact((span - 1) / bp, 2);
        result = Math.addExact(result, order == null ? bound : Math.min(bound, descriptor.getLengthBinsAtResolution()[order]));
      }
      if (end >= region.end) break;
      start = end;
    }
    return result;
  }

  /** Caller holds the assembly scheduler/read lock; jobs retain no mutable map. */
  public static AssemblyAnalysisPlan capture(ChunkedFile map, List<Long> resolutions, Region rows, Region columns) {
    return capture(map, resolutions, List.of(rows), List.of(columns));
  }

  public static AssemblyAnalysisPlan capture(ChunkedFile map, List<Long> resolutions, List<Region> rows, List<Region> columns) {
    var lock = map.getContigTree().getRootLock().readLock();
    lock.lock();
    try {
      var tuples = map.getAssemblyInfo().contigs();
      var display = map.sequenceDisplayAxis();
      var sequence = display.sequence();
      validateBounds(rows, columns, display.assemblyLength());
      if (rows.stream().noneMatch(region -> visible(display, region))
          || columns.stream().noneMatch(region -> visible(display, region)))
        throw new IllegalArgumentException("Choose a region that contains visible contigs.");
      if (resolutions.isEmpty()) throw new IllegalArgumentException("Choose at least one resolution");
      var levels = new ArrayList<Level>();
      for (long resolution : new TreeSet<>(resolutions)) {
        Integer order = map.getResolutionToIndex().get(resolution);
        if (resolution <= 0) throw new IllegalArgumentException("Resolution must be positive: " + resolution);
        final List<Window> r, c;
        if (order == null) {
          var sourceBins = sequenceBins(map.getOriginalDescriptors().values(), resolution, null);
          r = collectWindows(rows, region -> sequenceAxis(tuples, sourceBins, resolution, display, region));
          c = rows.equals(columns) ? r : collectWindows(columns, region -> sequenceAxis(tuples, sourceBins, resolution, display, region));
        } else {
          var owners = owners(map.getOriginalDescriptors().values(), order, resolution);
          r = collectWindows(rows, region -> axis(tuples, owners, order, resolution, display, region));
          c = rows.equals(columns) ? r : collectWindows(columns, region -> axis(tuples, owners, order, resolution, display, region));
        }
        if (r.isEmpty() || c.isEmpty()) throw new IllegalArgumentException("Selection contains no owned contact bins at " + resolution + " bp; choose a larger region or finer resolution");
        levels.add(new Level(resolution, r, c));
      }
      return new AssemblyAnalysisPlan(sequence, levels);
    } finally { lock.unlock(); }
  }

  private static void validateBounds(List<Region> rows, List<Region> columns, long length) {
    if (rows.isEmpty() || columns.isEmpty()) throw new IllegalArgumentException("Selection row and column bounds are required");
    if (rows.stream().anyMatch(region -> region.end > length) || columns.stream().anyMatch(region -> region.end > length))
      throw new IllegalArgumentException("Selection outside active assembly");
  }

  private static boolean visible(SequenceDisplayAxis display, Region region) {
    return display.displayBefore(region.start) < display.displayBefore(region.end);
  }

  private static List<Window> collectWindows(List<Region> regions, java.util.function.Function<Region, List<Window>> capture) {
    if (regions.size() == 1) return capture.apply(regions.getFirst());
    var windows = new LinkedHashMap<Long, Window>();
    for (var region : regions) {
      for (var window : capture.apply(region)) {
        // A cut can leave pieces of the same physical bin in two selected spans.
        long key = ((long) window.stripe << 32) | Integer.toUnsignedLong(window.bin);
        windows.merge(key, window, (left, right) -> left.ownedEnd - left.start >= right.ownedEnd - right.start ? left : right);
      }
    }
    return windows.values().stream().sorted(Comparator.comparingLong(Window::start)).toList();
  }

  private record SourceBins(ContigDescriptor contig, long firstBin) { }

  private static Map<String, List<SourceBins>> sequenceBins(Collection<ContigDescriptor> originals, long resolution,
                                                          long[] storedCounts) {
    var bySourceName = new HashMap<String, List<SourceBins>>();
    long firstBin = 0;
    for (var contig : originals.stream().sorted(Comparator.comparingInt(ContigDescriptor::getContigId)).toList()) {
      final long count = storedCounts != null ? storedCounts[contig.getContigId()]
        : SequenceDisplayAxis.isVisible(contig) ? Math.ceilDiv(contig.getLengthBp(), resolution) : 0;
      if (count == 0) continue;
      bySourceName.computeIfAbsent(contig.getContigNameInSourceFASTA(), ignored -> new ArrayList<>())
        .add(new SourceBins(contig, firstBin));
      firstBin = Math.addExact(firstBin, count);
    }
    return bySourceName;
  }

  private static SourceBins findSourceBins(Map<String, List<SourceBins>> sources, ContigDescriptor active) {
    List<SourceBins> candidates = sources.getOrDefault(active.getContigNameInSourceFASTA(), List.of());
    SourceBins owner = null;
    final long start = active.getOffsetInSourceFASTA();
    final long end = Math.addExact(start, active.getLengthBp());
    for (var candidate : candidates) {
      var contig = candidate.contig();
      long sourceStart = contig.getOffsetInSourceFASTA();
      if (start < sourceStart || end - sourceStart > contig.getLengthBp()) continue;
      if (contig.getContigId() == active.getContigId()) return candidate;
      if (owner != null) throw new IllegalArgumentException("Ambiguous original contig for " + active.getContigNameInSourceFASTA());
      owner = candidate;
    }
    if (owner == null) throw new IllegalArgumentException("Missing original contig for " + active.getContigNameInSourceFASTA());
    return owner;
  }

  private static List<Window> sequenceAxis(List<ContigTree.ContigTuple> tuples, Map<String, List<SourceBins>> sources,
                                           long resolution, SequenceDisplayAxis display, Region region) {
    var windows = new LinkedHashMap<Long, Window>();
    long position = 0;
    for (var tuple : tuples) {
      if (position >= region.end()) break;
      var active = tuple.descriptor();
      long next = Math.addExact(position, active.getLengthBp());
      if (next > region.start() && SequenceDisplayAxis.isVisible(active)) {
        var source = findSourceBins(sources, active);
        long displayStart = display.displayBefore(position);
        long offset = active.getOffsetInSourceFASTA() - source.contig().getOffsetInSourceFASTA();
        long left = Math.max(0, region.start() - position);
        long right = Math.min(active.getLengthBp(), region.end() - position);
        boolean reversed = tuple.direction() == ContigDirection.REVERSED;
        long first = (offset + (reversed ? active.getLengthBp() - right : left)) / resolution;
        long last = (offset + (reversed ? active.getLengthBp() - left : right) - 1) / resolution;
        for (long index = first; index <= last; index++) {
          long ordinal = reversed ? last - (index - first) : index;
          long nominalStart = ordinal * resolution;
          long startInSource = Math.max(offset, nominalStart);
          long endInSource = nominalStart + Math.min(resolution, offset + active.getLengthBp() - nominalStart);
          long start = displayStart + (reversed ? offset + active.getLengthBp() - endInSource : startInSource - offset);
          long sourceBin = source.firstBin() + ordinal;
          var window = new Window(Math.toIntExact(sourceBin / SEQUENCE_STRIPE_WIDTH), (int) (sourceBin % SEQUENCE_STRIPE_WIDTH),
            start, start + Math.min(resolution, display.length() - start), start + endInSource - startInSource);
          // An unaligned cut can expose the same physical bin twice. Keep the
          // longest surviving piece once, breaking equal lengths by assembly order.
          windows.merge(sourceBin, window, (firstWindow, secondWindow) ->
            firstWindow.ownedEnd() - firstWindow.start() >= secondWindow.ownedEnd() - secondWindow.start()
              ? firstWindow : secondWindow);
        }
      }
      position = next;
    }
    return windows.values().stream().sorted(Comparator.comparingLong(Window::start)).toList();
  }

  private record Owner(int first, int end, ContigDescriptor source, long ordinal, boolean reversed) {
    long ordinalOf(int bin) { return ordinal + (reversed ? end - 1 - bin : bin - first); }
  }

  public record RegionBounds(long start, long end, boolean split, List<Region> fragments) {
    public RegionBounds { fragments = List.copyOf(fragments); }
  }

  /** Translate recorded physical bins into the current assembly, including split and reversed contigs. */
  public static List<RegionBounds> currentBounds(ChunkedFile map, long resolution, List<long[]> sortedAxes) {
    return currentBounds(map, resolution, sortedAxes, null);
  }

  public static List<RegionBounds> currentBounds(ChunkedFile map, long resolution, List<long[]> sortedAxes,
                                                 long[] storedCounts) {
    var order = map.getResolutionToIndex().get(resolution);
    var originals = map.getOriginalDescriptors().values();
    var nativeOwners = order == null ? null : owners(originals, order, resolution);
    var syntheticOwners = order == null ? sequenceBins(originals, resolution, storedCounts) : null;
    var bounds = sortedAxes.stream().map(axis -> new BoundsAccumulator()).toList();
    long position = 0;
    for (var tuple : map.getAssemblyInfo().contigs()) {
      var active = tuple.descriptor();
      long length = active.getLengthBp();
      if (!SequenceDisplayAxis.isVisible(active)) {
        position += length;
        continue;
      }
      boolean reversed = tuple.direction() == ContigDirection.REVERSED;
      if (order == null) {
        var source = findSourceBins(syntheticOwners, active);
        long offset = active.getOffsetInSourceFASTA() - source.contig().getOffsetInSourceFASTA();
        long first = source.firstBin() + offset / resolution;
        long last = source.firstBin() + (offset + length - 1) / resolution;
        for (int axis = 0; axis < sortedAxes.size(); axis++) {
          var keys = sortedAxes.get(axis);
          for (int i = lowerBound(keys, sequenceBinKey(first)); i < keys.length && keys[i] <= sequenceBinKey(last); i++) {
            long bin = (keys[i] >>> 32) * SEQUENCE_STRIPE_WIDTH + (int) keys[i];
            long start = (bin - source.firstBin()) * resolution - offset;
            bounds.get(axis).add(position, length, reversed, start, start + resolution);
          }
        }
      } else {
        for (var atu : active.getAtus().get(order)) {
          int stripe = atu.getStripeDescriptor().stripeId();
          long first = (long) stripe << 32 | atu.getStartIndexInStripeIncl();
          long end = (long) stripe << 32 | atu.getEndIndexInStripeExcl();
          for (int axis = 0; axis < sortedAxes.size(); axis++) {
            var keys = sortedAxes.get(axis);
            for (int i = lowerBound(keys, first); i < keys.length && keys[i] < end; i++) {
              int bin = (int) keys[i];
              var owner = ownerAt(nativeOwners.get(stripe), bin);
              long start = owner.source().getOffsetInSourceFASTA() + owner.ordinalOf(bin) * resolution
                - active.getOffsetInSourceFASTA();
              bounds.get(axis).add(position, length, reversed, start, start + resolution);
            }
          }
        }
      }
      position += length;
    }
    return bounds.stream().map(BoundsAccumulator::finish).toList();
  }

  private static long sequenceBinKey(long bin) {
    return (bin / SEQUENCE_STRIPE_WIDTH) << 32 | bin % SEQUENCE_STRIPE_WIDTH;
  }

  private static int lowerBound(long[] keys, long value) {
    int lo = 0, hi = keys.length;
    while (lo < hi) {
      int mid = (lo + hi) >>> 1;
      if (keys[mid] < value) lo = mid + 1;
      else hi = mid;
    }
    return lo;
  }

  private static final class BoundsAccumulator {
    private final java.util.TreeMap<Long, Long> intervals = new java.util.TreeMap<>();

    void add(long position, long length, boolean reversed, long start, long end) {
      start = Math.max(0, start);
      end = Math.min(length, end);
      if (end <= start) return;
      long a = position + (reversed ? length - end : start);
      long b = position + (reversed ? length - start : end);
      var previous = intervals.floorEntry(a);
      if (previous != null && previous.getValue() >= a) {
        a = previous.getKey();
        b = Math.max(b, previous.getValue());
        intervals.remove(a);
      }
      for (var next = intervals.ceilingEntry(a); next != null && next.getKey() <= b; next = intervals.ceilingEntry(a)) {
        b = Math.max(b, next.getValue());
        intervals.remove(next.getKey());
      }
      intervals.put(a, b);
    }

    RegionBounds finish() {
      if (intervals.isEmpty()) return new RegionBounds(0, 0, true, List.of());
      var fragments = intervals.entrySet().stream().map(entry -> new Region(entry.getKey(), entry.getValue())).toList();
      return new RegionBounds(intervals.firstKey(), intervals.lastEntry().getValue(), fragments.size() > 1, fragments);
    }
  }
  private static Map<Integer, List<Owner>> owners(Collection<ContigDescriptor> originals, int order, long resolution) {
    var result = new HashMap<Integer, List<Owner>>();
    for (var d : originals) {
      long ordinal = 0;
      for (var atu : d.getAtus().get(order)) {
        result.computeIfAbsent(atu.getStripeDescriptor().stripeId(), ignored -> new ArrayList<>())
          .add(new Owner(atu.getStartIndexInStripeIncl(), atu.getEndIndexInStripeExcl(), d, ordinal, atu.getDirection() == ATUDirection.REVERSED));
        ordinal += atu.getLength();
      }
    }
    for (var list : result.values()) {
      list.sort(Comparator.comparingInt(Owner::first));
      int end = -1;
      for (var o : list) {
        if (o.first < end) throw new IllegalArgumentException("Source metadata assigns a contact bin more than once");
        end = o.end;
      }
    }
    return result;
  }
  private static Owner ownerAt(List<Owner> owners, int bin) {
    if (owners == null) throw new IllegalArgumentException("Missing original stripe metadata");
    int lo = 0, hi = owners.size();
    while (lo < hi) { int mid = (lo + hi) >>> 1; if (owners.get(mid).end <= bin) lo = mid + 1; else hi = mid; }
    if (lo == owners.size() || owners.get(lo).first > bin) throw new IllegalArgumentException("Missing original contact-bin ownership");
    return owners.get(lo);
  }
  private static List<Window> axis(List<ContigTree.ContigTuple> tuples, Map<Integer, List<Owner>> owners,
                                    int order, long resolution, SequenceDisplayAxis display, Region region) {
    var result = new ArrayList<Window>();
    long position = 0;
    for (var tuple : tuples) {
      var d = tuple.descriptor(); long next = Math.addExact(position, d.getLengthBp());
      if (position >= region.end) break;
      if (next > region.start && SequenceDisplayAxis.isVisible(d)) {
        long displayStart = display.displayBefore(position);
        boolean reversed = tuple.direction() == ContigDirection.REVERSED;
        var atus = d.getAtus().get(order);
        var traversal = reversed ? atus.reversed() : atus;
        for (var atu : traversal) {
          boolean reverseBins = reversed != (atu.getDirection() == ATUDirection.REVERSED);
          int stripe = atu.getStripeDescriptor().stripeId();
          for (int i = 0; i < atu.getLength(); i++) {
            int bin = reverseBins ? atu.getEndIndexInStripeExcl() - i - 1 : atu.getStartIndexInStripeIncl() + i;
            var owner = ownerAt(owners.get(stripe), bin); var source = owner.source;
            if (!source.getContigNameInSourceFASTA().equals(d.getContigNameInSourceFASTA()))
              throw new IllegalArgumentException("Contact bin and FASTA source disagree");
            long sourceStart = source.getOffsetInSourceFASTA() + owner.ordinalOf(bin) * resolution;
            long sourceEnd = Math.min(sourceStart + resolution, source.getOffsetInSourceFASTA() + source.getLengthBp());
            long a = Math.max(sourceStart, d.getOffsetInSourceFASTA());
            long b = Math.min(sourceEnd, d.getOffsetInSourceFASTA() + d.getLengthBp());
            if (b <= a) throw new IllegalArgumentException("Contact bin has no sequence in its active component");
            long start = position + (reversed ? d.getOffsetInSourceFASTA() + d.getLengthBp() - b : a - d.getOffsetInSourceFASTA());
            long end = start + b - a;
            if (start < region.end && end > region.start) {
              long displayed = displayStart + start - position;
              result.add(new Window(stripe, bin, displayed, Math.min(display.length(), displayed + resolution), displayed + b - a));
            }
          }
        }
      }
      position = next;
    }
    return List.copyOf(result);
  }
}
