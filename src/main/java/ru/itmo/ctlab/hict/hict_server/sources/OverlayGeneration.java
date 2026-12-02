package ru.itmo.ctlab.hict.hict_server.sources;

import ch.systemsx.cisd.hdf5.HDF5Factory;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import lombok.extern.slf4j.Slf4j;
import ru.itmo.ctlab.hict.hict_library.assembly.AssemblySequenceSnapshot;
import ru.itmo.ctlab.hict.hict_library.assembly.AssemblySequenceSnapshot.Fragment;
import ru.itmo.ctlab.hict.hict_library.assembly.SequenceDisplayAxis;
import ru.itmo.ctlab.hict.hict_server.util.AsciiJson;

import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** Captured assembly and repeatable settings of the most recent overlay calculation. */
@Slf4j
public final class OverlayGeneration {
  private static final String DATASET = "/sequence_analysis/hict_generation";
  private final AssemblySequenceSnapshot sequence;
  private final Set<Join> originalJoins;
  private final JsonObject options;
  private SequenceDisplayAxis lastAxis;
  private JsonObject lastStatus;

  private OverlayGeneration(AssemblySequenceSnapshot sequence, JsonObject options) {
    this.sequence = sequence;
    this.originalJoins = joins(sequence);
    this.options = options;
  }

  public static void write(Path file, JsonArray fragments, JsonObject options) {
    try (var writer = HDF5Factory.open(file.toFile())) {
      writer.string().writeVL(DATASET, AsciiJson.encode(new JsonObject()
        .put("sourceFragments", fragments).put("options", options), false));
    }
  }

  static OverlayGeneration read(Path file) {
    try (var reader = HDF5Factory.openForReading(file.toFile())) {
      if (!reader.object().isDataSet(DATASET)) return null;
      var metadata = new JsonObject(reader.string().read(DATASET));
      var fragments = metadata.getJsonArray("sourceFragments").stream().map(value -> {
        var fragment = (JsonObject) value;
        return new Fragment(fragment.getString("source"), fragment.getLong("start"),
          fragment.getLong("end"), fragment.getBoolean("reversed"));
      }).toList();
      return new OverlayGeneration(new AssemblySequenceSnapshot(fragments), metadata.getJsonObject("options"));
    } catch (RuntimeException failure) {
      log.warn("Ignoring unreadable optional overlay generation metadata for {}", file, failure);
      return null;
    }
  }

  synchronized JsonObject status(SequenceDisplayAxis axis) {
    if (axis != lastAxis) {
      var current = axis.sequence();
      var changed = joins(current);
      changed.removeAll(originalJoins);
      lastStatus = new JsonObject().put("editedJoins", changed.size());
      if (!changed.isEmpty()) {
        var prefill = options.copy();
        var region = prefill.getJsonObject("region");
        if (region == null) {
          lastStatus.put("options", prefill);
        } else {
          var rows = project(axis, current, region.getLong("rowStart"), region.getLong("rowEnd"));
          var columns = project(axis, current, region.getLong("columnStart"), region.getLong("columnEnd"));
          if (rows != null && columns != null) {
            lastStatus.put("options", prefill.put("region", new JsonObject()
              .put("rowStart", rows[0]).put("rowEnd", rows[1])
              .put("columnStart", columns[0]).put("columnEnd", columns[1])));
          }
        }
      }
      lastAxis = axis;
    }
    return lastStatus.copy();
  }

  private long[] project(SequenceDisplayAxis axis, AssemblySequenceSnapshot current, long start, long end) {
    var pieces = current.project(sequence.slice(start, end)).pieces();
    if (pieces.isEmpty()) return null;
    long low = pieces.stream().mapToLong(AssemblySequenceSnapshot.ProjectedPiece::assemblyStart).min().orElseThrow();
    long high = pieces.stream().mapToLong(AssemblySequenceSnapshot.ProjectedPiece::assemblyEnd).max().orElseThrow();
    var first = axis.overlapping(low, low + 1).getFirst();
    var last = axis.overlapping(high - 1, high).getFirst();
    return new long[] { first.assemblyStart() + low - first.displayStart(), last.assemblyStart() + high - last.displayStart() };
  }

  // An endpoint includes its strand-side, so changing orientation changes the
  // neighboring join while reversing a whole joined block preserves its internal joins.
  private record End(String source, long position, boolean highSide) implements Comparable<End> {
    @Override
    public int compareTo(End other) {
      int name = source.compareTo(other.source);
      if (name != 0) return name;
      int coordinate = Long.compare(position, other.position);
      return coordinate != 0 ? coordinate : Boolean.compare(highSide, other.highSide);
    }
  }

  private record Join(End first, End second) {}

  private static Set<Join> joins(AssemblySequenceSnapshot snapshot) {
    List<Fragment> fragments = snapshot.fragments();
    var joins = new HashSet<Join>();
    for (int i = 1; i < fragments.size(); i++) {
      var left = fragments.get(i - 1);
      var right = fragments.get(i);
      var a = new End(left.source(), left.reversed() ? left.start() : left.end(), !left.reversed());
      var b = new End(right.source(), right.reversed() ? right.end() : right.start(), right.reversed());
      joins.add(a.compareTo(b) <= 0 ? new Join(a, b) : new Join(b, a));
    }
    return joins;
  }
}
