package ru.itmo.ctlab.hict.hict_server.sources;

import ch.systemsx.cisd.hdf5.HDF5Factory;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import lombok.extern.slf4j.Slf4j;
import ru.itmo.ctlab.hict.hict_library.assembly.AssemblyAnalysisPlan.Region;
import ru.itmo.ctlab.hict.hict_library.assembly.AssemblySequenceSnapshot;
import ru.itmo.ctlab.hict.hict_library.assembly.AssemblySequenceSnapshot.Fragment;
import ru.itmo.ctlab.hict.hict_library.assembly.SequenceDisplayAxis;
import ru.itmo.ctlab.hict.hict_server.dto.request.conversion.OverlayRegionScope;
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
        if (!prefill.containsKey("region") && !prefill.containsKey("regions")) {
          lastStatus.put("options", prefill);
        } else {
          var saved = OverlayRegionScope.read(prefill);
          var rows = project(axis, sequence, saved.rows());
          var columns = saved.rows().equals(saved.columns()) ? rows : project(axis, sequence, saved.columns());
          if (!rows.isEmpty() && !columns.isEmpty()) {
            var projected = new OverlayRegionScope(rows, columns);
            projected.write(prefill);
            if (projected.fragmented()) {
              prefill.put("originalRegionSpan", new JsonObject().put("rowBp", saved.rowLength()).put("columnBp", saved.columnLength()));
            }
            lastStatus.put("options", prefill);
          }
        }
      }
      lastAxis = axis;
    }
    return lastStatus.copy();
  }

  static List<Region> project(SequenceDisplayAxis axis, AssemblySequenceSnapshot generated, List<Region> regions) {
    var current = axis.sequence();
    var pieces = regions.stream()
      .flatMap(region -> current.project(generated.slice(region.start(), region.end())).pieces().stream())
      .map(piece -> new Region(piece.assemblyStart(), piece.assemblyEnd())).toList();
    // Omitted contigs collapse on this axis. Adjoining visible pieces keep the
    // same contiguous selection semantics even if omitted bases sit between them.
    return Region.union(pieces).stream().map(region -> {
      var first = axis.overlapping(region.start(), region.start() + 1).getFirst();
      var last = axis.overlapping(region.end() - 1, region.end()).getFirst();
      return new Region(first.assemblyStart() + region.start() - first.displayStart(),
        last.assemblyStart() + region.end() - last.displayStart());
    }).toList();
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
