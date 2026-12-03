package ru.itmo.ctlab.hict.hict_server.dto.request.conversion;

import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import ru.itmo.ctlab.hict.hict_library.assembly.AssemblyAnalysisPlan.Region;
import ru.itmo.ctlab.hict.hict_library.assembly.SequenceDisplayAxis;
import ru.itmo.ctlab.hict.hict_server.dto.RequestJson;

import java.util.ArrayList;
import java.util.List;

/** Half-open base-pair intervals. Rows and columns form a Cartesian product. */
public record OverlayRegionScope(List<Region> rows, List<Region> columns) {
  public OverlayRegionScope {
    rows = Region.union(rows);
    columns = Region.union(columns);
    if (rows.isEmpty() || columns.isEmpty()) {
      throw new IllegalArgumentException("Selection row and column bounds are required");
    }
  }

  public static OverlayRegionScope rectangle(Region rows, Region columns) {
    return new OverlayRegionScope(List.of(rows), List.of(columns));
  }

  public static OverlayRegionScope read(JsonObject options) {
    var union = options.getJsonObject("regions");
    var bounds = options.getJsonObject("region");
    if (union != null && bounds != null) {
      throw new IllegalArgumentException("Choose region or regions for the selection");
    }
    if (union != null) {
      return new OverlayRegionScope(readAxis(union.getJsonArray("rows")), readAxis(union.getJsonArray("columns")));
    }
    if (bounds == null) throw new IllegalArgumentException("Selection row and column bounds are required");
    return rectangle(new Region(RequestJson.requireLong(bounds, "rowStart"), RequestJson.requireLong(bounds, "rowEnd")),
      new Region(RequestJson.requireLong(bounds, "columnStart"), RequestJson.requireLong(bounds, "columnEnd")));
  }

  private static List<Region> readAxis(JsonArray intervals) {
    if (intervals == null) return List.of();
    var result = new ArrayList<Region>(intervals.size());
    for (var item : intervals) {
      if (!(item instanceof JsonObject interval)) throw new IllegalArgumentException("Expected sequence interval bounds");
      result.add(new Region(RequestJson.requireLong(interval, "start"), RequestJson.requireLong(interval, "end")));
    }
    return result;
  }

  public boolean fragmented() {
    return rows.size() > 1 || columns.size() > 1;
  }

  public long rowLength() { return rows.stream().mapToLong(Region::length).sum(); }
  public long columnLength() { return columns.stream().mapToLong(Region::length).sum(); }

  public OverlayRegionScope displayCoordinates(SequenceDisplayAxis axis) {
    if (rows.getLast().end() > axis.assemblyLength() || columns.getLast().end() > axis.assemblyLength()) {
      throw new IllegalArgumentException("Selection outside active assembly");
    }
    var visibleRows = displayAxis(rows, axis);
    var visibleColumns = displayAxis(columns, axis);
    if (visibleRows.isEmpty() || visibleColumns.isEmpty()) {
      throw new IllegalArgumentException("Choose a region that contains visible contigs.");
    }
    return new OverlayRegionScope(visibleRows, visibleColumns);
  }

  private static List<Region> displayAxis(List<Region> regions, SequenceDisplayAxis axis) {
    var visible = new ArrayList<Region>();
    for (var region : regions) {
      long start = axis.displayBefore(region.start());
      long end = axis.displayBefore(region.end());
      if (start < end) visible.add(new Region(start, end));
    }
    return visible;
  }

  public void write(JsonObject options) {
    options.remove("region");
    options.remove("regions");
    if (fragmented()) {
      options.put("regions", new JsonObject().put("rows", writeAxis(rows)).put("columns", writeAxis(columns)));
    } else {
      var row = rows.getFirst();
      var column = columns.getFirst();
      options.put("region", new JsonObject()
        .put("rowStart", row.start()).put("rowEnd", row.end())
        .put("columnStart", column.start()).put("columnEnd", column.end()));
    }
  }

  private static JsonArray writeAxis(List<Region> regions) {
    return new JsonArray(regions.stream().map(region -> new JsonObject()
      .put("start", region.start()).put("end", region.end())).toList());
  }
}
