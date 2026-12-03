package ru.itmo.ctlab.hict.hict_server.tracks;

import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import ru.itmo.ctlab.hict.hict_library.assembly.AssemblySequenceLayout;
import ru.itmo.ctlab.hict.hict_library.assembly.AssemblySequenceSnapshot;

import java.util.Arrays;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/** A single BED header carries the baseline shared by all hits of a local search. */
public record SequenceSearchGeneration(AssemblySequenceLayout layout, long separator, Map<String, Integer> queryLengths) {
  public static final String HEADER = "# hict-search-generation-v1: ";

  public SequenceSearchGeneration {
    queryLengths = Map.copyOf(queryLengths);
  }

  public String fingerprint() {
    return layout.fingerprint(separator);
  }

  public String encodeHeader() {
    var fragments = new JsonArray();
    for (var fragment : layout.sequence().fragments()) {
      fragments.add(new JsonArray().add(fragment.source()).add(fragment.start()).add(fragment.end()).add(fragment.reversed()));
    }
    var gaps = new JsonArray();
    for (var gap : layout.gaps()) gaps.add(new JsonArray().add(gap.position()).add(gap.length()));
    return HEADER + new JsonObject().put("separator", separator).put("fragments", fragments)
      .put("gaps", gaps).put("queryLengths", new JsonObject(new java.util.HashMap<>(queryLengths))).encode();
  }

  static SequenceSearchGeneration decodeHeader(String line) {
    var json = new JsonObject(line.substring(HEADER.length()));
    var fragments = json.getJsonArray("fragments").stream().map(value -> {
      var row = (JsonArray) value;
      return new AssemblySequenceSnapshot.Fragment(row.getString(0), row.getLong(1), row.getLong(2), row.getBoolean(3));
    }).toList();
    var gaps = json.getJsonArray("gaps").stream().map(value -> {
      var row = (JsonArray) value;
      return new AssemblySequenceLayout.Gap(row.getLong(0), row.getLong(1));
    }).toList();
    var lengths = new java.util.HashMap<String, Integer>();
    var encodedLengths = json.getJsonObject("queryLengths");
    for (var id : encodedLengths.fieldNames()) lengths.put(id, encodedLengths.getInteger(id));
    return new SequenceSearchGeneration(new AssemblySequenceLayout(new AssemblySequenceSnapshot(fragments), gaps),
      json.getLong("separator"), lengths);
  }

  private record End(String source, long position, boolean highSide) implements Comparable<End> {
    @Override
    public int compareTo(End other) {
      int name = source.compareTo(other.source);
      if (name != 0) return name;
      int coordinate = Long.compare(position, other.position);
      return coordinate != 0 ? coordinate : Boolean.compare(highSide, other.highSide);
    }
  }

  private record Join(End first, End second, long gap) {}

  private static Map<Long, Join> joins(AssemblySequenceLayout layout) {
    var positions = new TreeMap<Long, Join>();
    var gaps = new java.util.HashMap<Long, Long>();
    for (var gap : layout.gaps()) gaps.put(gap.position(), gap.length());
    var fragments = layout.sequence().fragments();
    long position = 0;
    for (int i = 1; i < fragments.size(); i++) {
      var left = fragments.get(i - 1);
      var right = fragments.get(i);
      position += left.length();
      long gap = gaps.getOrDefault(position, 0L);
      var a = new End(left.source(), left.reversed() ? left.start() : left.end(), !left.reversed());
      var b = new End(right.source(), right.reversed() ? right.end() : right.start(), right.reversed());
      // Splitting a contig without moving its pieces or adding padding does not change the sequence.
      if (gap == 0 && a.source().equals(b.source()) && a.position() == b.position() && a.highSide() != b.highSide()) continue;
      positions.put(position, a.compareTo(b) <= 0 ? new Join(a, b, gap) : new Join(b, a, gap));
    }
    return positions;
  }

  static long[] editedJoins(AssemblySequenceLayout original, AssemblySequenceLayout current) {
    Set<Join> originalJoins = new HashSet<>(joins(original).values());
    return joins(current).entrySet().stream().filter(entry -> !originalJoins.contains(entry.getValue()))
      .mapToLong(Map.Entry::getKey).toArray();
  }

  static boolean nearJoin(long[] editedJoins, long start, long end, long queryLength) {
    long first = Math.max(0L, start - queryLength);
    int found = Arrays.binarySearch(editedJoins, first);
    int index = found < 0 ? -found - 1 : found;
    return index < editedJoins.length && (editedJoins[index] <= end || editedJoins[index] - end <= queryLength);
  }
}
