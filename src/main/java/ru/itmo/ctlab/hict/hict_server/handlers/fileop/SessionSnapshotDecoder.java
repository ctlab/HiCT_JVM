package ru.itmo.ctlab.hict.hict_server.handlers.fileop;

import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.ChunkedFile;
import ru.itmo.ctlab.hict.hict_server.dto.response.fileop.SessionSnapshotDTO;
import ru.itmo.ctlab.hict.hict_server.handlers.tiles.SessionGraphValidator;
import ru.itmo.ctlab.hict.hict_server.tracks.Track1DManager;
import ru.itmo.ctlab.hict.hict_server.sources.SourceRegistry;
import ru.itmo.ctlab.hict.hict_server.sources.SourceRegistry.Kind;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;

/** Pure structural decoder for the resource portion of a session.
 * This is the internal snapshot version, not the portable session envelope.
 * Does not open files or trust the producer's verification flags.
 */
public final class SessionSnapshotDecoder {
  public static final int MAX_BYTES = 8 * 1024 * 1024;
  // Descriptor maps contain a value per contig and resolution, for both sources.
  // Keep a separate work budget without rejecting ordinary multi-map assemblies.
  public static final int MAX_VALUES = 1_000_000;
  private static final long MAX_INTEGER = 9_007_199_254_740_991L;
  public record Decoded(SessionSnapshotDTO snapshot, List<Track1DManager.TrackSummary> tracks) {}
  private int values;
  private long stringBytes;
  private SessionSnapshotDecoder() {}

  public static Decoded decode(JsonObject input) {
    return decode(input, null);
  }

  /** Recover obsolete name entries when opening a portable session. All other checks still apply. */
  static Decoded decode(JsonObject input, List<String> droppedNames) {
    var decoder = new SessionSnapshotDecoder();
    decoder.bound(input, "snapshot", 0);
    if (input == null) fail("snapshot", "expected an object");
    if (input.encode().getBytes(StandardCharsets.UTF_8).length > MAX_BYTES) fail("snapshot", "exceeds 8 MiB");
    // Own the input tree so later caller changes cannot alter the prepared document.
    var root = input.copy();
    final int snapshotVersion = (int) integer(root, "snapshotVersion", "snapshot", 1, 2);
    var primary = object(root, "primary", "snapshot");
    source(primary, "primary", snapshotVersion, droppedNames);
    JsonObject secondary = null;
    if (root.getValue("secondary") != null) {
      secondary = object(root, "secondary", "snapshot");
      source(secondary, "secondary", snapshotVersion, droppedNames);
    }
    String active = choice(root, "assemblySource", "snapshot", "PRIMARY", "SECONDARY");
    if (active.equals("SECONDARY") && secondary == null) fail("snapshot.assemblySource", "secondary source is missing");
    var layers = decodeLayers(root, primary, secondary, active, snapshotVersion, droppedNames);
    var trackArray = array(root, "tracks", "snapshot");
    var definitions = new ArrayList<Track1DManager.TrackSummary>();
    var ids = new HashSet<String>();
    for (int i = 0; i < trackArray.size(); i++) {
      String path = "tracks[" + i + "]";
      var track = asObject(trackArray.getValue(i), path);
      String id = string(track, "trackId", path, false);
      if (!id.matches("trk_[1-9][0-9]*") || !ids.add(id)) fail(path + ".trackId", "invalid or duplicate ID");
      try { if (Long.parseLong(id.substring(4)) == Long.MAX_VALUE) fail(path + ".trackId", "out of range"); }
      catch (NumberFormatException invalid) { fail(path + ".trackId", "out of range"); }
      String type = choice(track, "type", path, "BED", "VCF", "GFF_GTF", "BIGWIG", "BAM", "COOLER_WEIGHTS");
      String file = string(track, "sourceFile", path, false);
      if (type.equals("COOLER_WEIGHTS")) {
        String reference = choice(track, "sourceReference", path, "PRIMARY", "SECONDARY");
        if (reference.equals("SECONDARY") && secondary == null) fail(path + ".sourceReference", "secondary source is missing");
        final var prefix = "__internal__/cooler_weights/" + reference;
        if (!(file.equals(prefix) || file.equals(prefix + "/FILE") || file.equals(prefix + "/SQRT_COVERAGE")
            || (reference.equals("PRIMARY") && file.equals("__internal__/cooler_weights"))))
          fail(path + ".sourceFile", "inconsistent virtual source");
      } else fingerprint(object(track, "fileFingerprint", path), path + ".fileFingerprint");
      String color = string(track, "color", path, false);
      if (!color.matches("#[0-9a-fA-F]{6}")) fail(path + ".color", "expected #RRGGBB");
      double min = number(track, "rangeMin", path), max = number(track, "rangeMax", path);
      if (min >= max) fail(path + ".rangeMax", "must exceed rangeMin");
      definitions.add(new Track1DManager.TrackSummary(id, string(track, "name", path, false), type, file, color,
        bool(track, "visible", path), integer(track, "featureCount", path, -1, MAX_INTEGER),
        choice(track, "renderStyle", path, "SIGNAL", "FEATURE"),
        choice(track, "renderMode", path, "COVERAGE", "READ_DENSITY"),
        choice(track, "aggregationMode", path, "MAX", "MEAN", "SUM"),
        bool(track, "logScale", path), bool(track, "rangeAuto", path), min, max));
    }
    var graph = object(root, "renderPipeline", "snapshot");
    SessionGraphValidator.validate(graph, ids);
    var visualization = object(root, "visualizationOptions", "snapshot");
    SessionVisualizationCodec.decode(visualization);
    var workspace = object(root, "workspace", "snapshot");
    workspace(workspace, active.equals("SECONDARY") ? secondary : primary);
    return new Decoded(new SessionSnapshotDTO(snapshotVersion,
      bool(root, "assemblyVerified", "snapshot"), bool(root, "filesFingerprinted", "snapshot"),
      bool(root, "tracksVerified", "snapshot"), primary, secondary, active, graph, trackArray, workspace, visualization, layers),
      List.copyOf(definitions));
  }

  private static JsonArray decodeLayers(JsonObject root, JsonObject primary, JsonObject secondary,
                                        String active, int snapshotVersion, List<String> droppedNames) {
    var layers = root.containsKey("layers") ? array(root, "layers", "snapshot") : new JsonArray();
    if (layers.isEmpty()) {
      var legacy = new JsonArray().add(legacyLayer("PRIMARY", primary, active, 0));
      if (secondary != null) legacy.add(legacyLayer("SECONDARY", secondary, active, 1));
      return legacy;
    }
    if (layers.size() > SourceRegistry.LIMIT) fail("snapshot.layers", "expected at most 8 layers");
    var ids = new HashSet<String>();
    var slots = new HashSet<String>();
    var kinds = new java.util.HashMap<String, String>();
    for (int i = 0; i < layers.size(); i++) {
      var field = "layers[" + i + "]";
      var layer = asObject(layers.getValue(i), field);
      String id = string(layer, "id", field, false);
      if (!validLayerId(id) || !ids.add(id)) fail(field + ".id", "invalid or duplicate layer ID");
      String kind = choice(layer, "kind", field, "HIC", "DOTPLOT", "MODDOTPLOT", "COMPARISON");
      kinds.put(id, kind);
      if (layer.containsKey("resultSetId")) {
        var setId = string(layer, "resultSetId", field, false);
        if (!(kind.equals("DOTPLOT") || kind.equals("MODDOTPLOT"))
            || !setId.matches("[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")) {
          fail(field + ".resultSetId", "invalid dotplot result set ID");
        }
      }
      if (string(layer, "displayName", field, false).length() > 256) fail(field + ".displayName", "too long");
      choice(layer, "half", field, "FULL", "UPPER", "LOWER");
      if (integer(layer, "order", field, 0, SourceRegistry.LIMIT - 1) != i) fail(field + ".order", "inconsistent layer order");
      if (layer.getValue("visualizationOptions") != null) {
        SessionVisualizationCodec.decode(object(layer, "visualizationOptions", field));
      }
      var slot = layer.containsKey("slot") ? choice(layer, "slot", field, "PRIMARY", "SECONDARY") : "";
      if (bool(layer, "assembly", field) != active.equals(slot)) fail(field + ".assembly", "inconsistent assembly layer");
      if (kind.equals("COMPARISON")) {
        if (!slot.isEmpty()) fail(field + ".slot", "comparison cannot occupy a file slot");
        var comparison = object(layer, "comparison", field);
        for (var key : List.of("a", "b")) {
          if (!validLayerId(string(comparison, key, field + ".comparison", false)))
            fail(field + ".comparison." + key, "invalid layer ID");
        }
        choice(comparison, "mode", field + ".comparison", "DIFFERENCE", "LOG_RATIO");
        continue;
      }
      if (layer.containsKey("comparison")) fail(field + ".comparison", "only comparison layers have inputs");
      final String path = string(layer, "path", field, false);
      if (!slot.isEmpty()) {
        var alias = slot.equals("PRIMARY") ? primary : secondary;
        if (alias == null || !slots.add(slot)) fail(field + ".slot", "missing or duplicate file slot");
        // The file slot owns the fingerprint and path in both generations of snapshot.
        layer.put("path", alias.getString("filename"));
      } else {
        var definition = object(layer, "source", field);
        source(definition, field + ".source", snapshotVersion, droppedNames);
        if (!path.equals(definition.getString("filename"))) fail(field + ".path", "does not match the source");
      }
    }
    if (!slots.contains("PRIMARY") || (secondary != null) != slots.contains("SECONDARY"))
      fail("snapshot.layers", "missing file slot");
    for (int i = 0; i < layers.size(); i++) {
      var comparison = layers.getJsonObject(i).getJsonObject("comparison");
      if (comparison == null) continue;
      for (var key : List.of("a", "b")) {
        String input = kinds.get(comparison.getString(key));
        if (input != null && !input.equals("HIC")) fail("layers[" + i + "].comparison." + key, "must refer to a Hi-C map");
      }
    }
    return layers;
  }

  private static boolean validLayerId(String id) {
    return id.matches("[a-z0-9][a-z0-9-]{0,31}");
  }

  private static JsonObject legacyLayer(String slot, JsonObject source, String active, int order) {
    var path = source.getString("filename");
    var capabilities = source.getJsonObject("capabilities", new JsonObject());
    var kind = switch (capabilities.getString("units", "UNKNOWN")) {
      case "IDENTITY_PERCENT" -> Kind.MODDOTPLOT;
      case "ALIGNMENT_PRESENCE", "ALIGNMENT_SAMPLE_COUNT" -> Kind.DOTPLOT;
      default -> Kind.HIC;
    };
    String portable = path.replace('\\', '/');
    var name = portable.substring(portable.lastIndexOf('/') + 1);
    return new JsonObject().put("id", slot.equals("PRIMARY") ? "source-primary" : "source-secondary")
      .put("slot", slot).put("path", path).put("kind", kind.name()).put("displayName", name)
      .put("order", order).put("half", "FULL").put("assembly", active.equals(slot));
  }

  private static void workspace(JsonObject workspace, JsonObject activeSource) {
    if (workspace.getValue("workspaceState") == null) return;
    var state = object(workspace, "workspaceState", "workspace");
    String path = "workspace.workspaceState";
    if (integer(state, "version", path, 1, MAX_INTEGER) != 1) fail(path + ".version", "unsupported version");
    if (state.containsKey("view")) {
      var view = object(state, "view", path);
      if (view.containsKey("center")) {
        var center = array(view, "center", path + ".view");
        if (center.size() != 2) fail(path + ".view.center", "expected two coordinates");
        for (int i = 0; i < 2; i++) {
          if (!(center.getValue(i) instanceof Number n) || !Double.isFinite(n.doubleValue()))
            fail(path + ".view.center[" + i + "]", "expected a finite coordinate");
        }
      }
      if (view.containsKey("resolution") && number(view, "resolution", path + ".view") <= 0)
        fail(path + ".view.resolution", "must be positive");
      number(view, "rotation", path + ".view");
    }
    if (state.containsKey("axisScopes")) {
      var scopes = object(state, "axisScopes", path);
      var assembly = activeSource.getJsonObject("assemblyInfo");
      for (String axis : new String[]{"row", "column"}) {
        String field = path + ".axisScopes." + axis;
        var scope = object(scopes, axis, path + ".axisScopes");
        String kind = choice(scope, "kind", field, "all", "contig", "scaffold", "selection");
        string(scope, "label", field, false);
        if (kind.equals("all")) continue;
        if (kind.equals("selection")) {
          selectionScope(scope, field, assembly.getJsonArray("contigDescriptors"));
          continue;
        }
        long id = integer(scope, "id", field, 0, MAX_INTEGER);
        var descriptors = assembly.getJsonArray(kind.equals("contig") ? "contigDescriptors" : "scaffoldDescriptors");
        boolean found = false;
        long start = 0;
        for (int i = 0; i < descriptors.size(); i++) {
          var descriptor = descriptors.getJsonObject(i);
          long end;
          if (kind.equals("contig")) end = start + descriptor.getLong("contigLengthBp");
          else {
            start = descriptor.getJsonObject("scaffoldBordersBP").getLong("startBP");
            end = descriptor.getJsonObject("scaffoldBordersBP").getLong("endBP");
          }
          if (descriptor.getLong(kind + "Id") == id) {
            found = true;
            if (scope.containsKey("startBp") && integer(scope, "startBp", field, 0, MAX_INTEGER) != start)
              fail(field + ".startBp", "does not match component interval");
            if (scope.containsKey("endBp") && integer(scope, "endBp", field, 0, MAX_INTEGER) != end)
              fail(field + ".endBp", "does not match component interval");
            break;
          }
          start = end;
        }
        if (!found) fail(field + ".id", "references a missing component");
      }
    }
  }

  private static void selectionScope(JsonObject scope, String path, JsonArray contigs) {
    var selected = new HashSet<Long>();
    if (scope.containsKey("contigIds")) {
      var ids = array(scope, "contigIds", path);
      for (int i = 0; i < ids.size(); i++) {
        String field = path + ".contigIds[" + i + "]";
        if (!selected.add(integer(ids.getValue(i), field, 0, Integer.MAX_VALUE)))
          fail(field, "duplicate contig ID");
      }
    }
    long length = 0;
    long selectionStart = -1;
    long selectionEnd = -1;
    int matches = 0;
    for (int i = 0; i < contigs.size(); i++) {
      var contig = contigs.getJsonObject(i);
      long end = length + contig.getLong("contigLengthBp");
      if (selected.contains(contig.getLong("contigId"))) {
        if (matches == 0) selectionStart = length;
        else if (selectionEnd != length) fail(path + ".contigIds", "contigs must be contiguous");
        selectionEnd = end;
        matches++;
      }
      length = end;
    }
    if (selected.isEmpty()) {
      long start = integer(scope, "startBp", path, 0, length);
      integer(scope, "endBp", path, start + 1, length);
      return;
    }
    if (matches != selected.size()) fail(path + ".contigIds", "references a missing contig");
    if (scope.containsKey("startBp")) integer(scope, "startBp", path, selectionStart, selectionStart);
    if (scope.containsKey("endBp")) integer(scope, "endBp", path, selectionEnd, selectionEnd);
  }

  private static void source(JsonObject source, String path, int snapshotVersion, List<String> droppedNames) {
    if (source.containsKey("exampleProvenance"))
      ru.itmo.ctlab.hict.hict_server.examples.ExampleSourceProvenance.validate(
        object(source, "exampleProvenance", path), source.getString("filename"));
    string(source, "filename", path, false);
    String fasta = string(source, "fastaFilename", path, true);
    fingerprint(object(source, "fileFingerprint", path), path + ".fileFingerprint");
    if (!fasta.isBlank()) fingerprint(object(source, "fastaFingerprint", path), path + ".fastaFingerprint");
    String agp = string(source, "agp", path, true);
    String hash = string(source, "agpSha256", path, false);
    try {
      String actual = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(agp.getBytes(StandardCharsets.UTF_8)));
      if (!actual.equals(hash)) fail(path + ".agpSha256", "does not match AGP content");
    } catch (java.security.NoSuchAlgorithmException impossible) { throw new IllegalStateException(impossible); }
    if (source.containsKey("splitEdits")) {
      final var splits = array(source, "splitEdits", path);
      long previousRightId = -1;
      for (int i = 0; i < splits.size(); i++) {
        final var field = path + ".splitEdits[" + i + "]";
        final var split = asObject(splits.getValue(i), field);
        final long parent = integer(split, "parentId", field, 0, Integer.MAX_VALUE);
        string(split, "sourceName", field, false);
        final long sourceOffset = integer(split, "sourceOffsetBp", field, 0, MAX_INTEGER);
        final long length = integer(split, "parentLengthBp", field, 2, MAX_INTEGER);
        if (length > MAX_INTEGER - sourceOffset) fail(field + ".parentLengthBp", "source interval exceeds supported range");
        bool(split, "reversed", field);
        if (split.containsKey("exact") && bool(split, "exact", field) && snapshotVersion < 2)
          fail(field + ".exact", "exact cuts require snapshot version 2");
        integer(split, "splitOffsetBp", field, 1, length - 1);
        final long left = integer(split, "leftId", field, parent + 1, Integer.MAX_VALUE - 1);
        if (left <= previousRightId) fail(field + ".leftId", "split IDs must increase");
        previousRightId = integer(split, "rightId", field, left + 1, left + 1);
      }
    }
    var assembly = object(source, "assemblyInfo", path);
    var contigs = array(assembly, "contigDescriptors", path + ".assemblyInfo");
    var contigIds = new HashSet<Long>();
    Set<String> resolutions = null;
    long length = 0;
    for (int i = 0; i < contigs.size(); i++) {
      String field = path + ".assemblyInfo.contigDescriptors[" + i + "]";
      var contig = asObject(contigs.getValue(i), field);
      if (contig.containsKey("contigSharedBinSlice") && bool(contig, "contigSharedBinSlice", field) && snapshotVersion < 2)
        fail(field + ".contigSharedBinSlice", "intersecting source bins require snapshot version 2");
      long id = integer(contig, "contigId", field, 0, Integer.MAX_VALUE);
      if (!contigIds.add(id)) fail(field + ".contigId", "duplicate ID");
      name(contig, "contigName", field);
      name(contig, "contigOriginalName", field);
      string(contig, "contigSourceName", field, false);
      final long sourceOffset = integer(contig, "contigOffsetInSource", field, 0, MAX_INTEGER);
      integer(contig, "contigDirection", field, 0, 1);
      long bp = integer(contig, "contigLengthBp", field, 1, MAX_INTEGER);
      if (bp > MAX_INTEGER - sourceOffset) fail(field + ".contigLengthBp", "source interval exceeds supported range");
      if (bp > MAX_INTEGER - length) fail(field + ".contigLengthBp", "assembly length exceeds supported range");
      length += bp;
      var bins = object(contig, "contigLengthBins", field);
      var visibility = object(contig, "contigPresenceAtResolution", field);
      if (!bins.fieldNames().equals(visibility.fieldNames())) fail(field, "resolution fields disagree");
      if (contig.containsKey("contigBinOffsets")) {
        var offsets = object(contig, "contigBinOffsets", field);
        for (String key : offsets.fieldNames()) {
          if (!bins.containsKey(key)) fail(field + ".contigBinOffsets." + key, "unknown resolution");
          integer(offsets, key, field + ".contigBinOffsets", -MAX_INTEGER, MAX_INTEGER);
        }
      }
      if (resolutions == null) resolutions = Set.copyOf(bins.fieldNames());
      else if (!resolutions.equals(bins.fieldNames())) fail(field, "contig resolution sets disagree");
      for (String key : bins.fieldNames()) {
        decimalKey(key, field + ".contigLengthBins." + key, 1);
        integer(bins, key, field + ".contigLengthBins", 0, MAX_INTEGER);
        integer(visibility, key, field + ".contigPresenceAtResolution", 0, 1);
      }
    }
    var scaffolds = array(assembly, "scaffoldDescriptors", path + ".assemblyInfo");
    var scaffoldIds = new HashSet<Long>();
    long previousEnd = 0;
    for (int i = 0; i < scaffolds.size(); i++) {
      String field = path + ".assemblyInfo.scaffoldDescriptors[" + i + "]";
      var scaffold = asObject(scaffolds.getValue(i), field);
      long id = integer(scaffold, "scaffoldId", field, 0, MAX_INTEGER);
      if (!scaffoldIds.add(id)) fail(field + ".scaffoldId", "duplicate ID");
      name(scaffold, "scaffoldName", field);
      name(scaffold, "scaffoldOriginalName", field);
      integer(scaffold, "spacerLength", field, 0, MAX_INTEGER);
      var borders = object(scaffold, "scaffoldBordersBP", field);
      long start = integer(borders, "startBP", field + ".scaffoldBordersBP", 0, length);
      long end = integer(borders, "endBP", field + ".scaffoldBordersBP", 0, length);
      if (start < previousEnd || end <= start) fail(field + ".scaffoldBordersBP", "overlapping or empty interval");
      if (integer(borders, "lengthBp", field + ".scaffoldBordersBP", 1, length) != end - start)
        fail(field + ".scaffoldBordersBP.lengthBp", "does not match interval");
      previousEnd = end;
    }
    overrides(object(source, "contigNameOverrides", path), contigIds, path + ".contigNameOverrides", "contig", droppedNames);
    overrides(object(source, "scaffoldNameOverrides", path), scaffoldIds, path + ".scaffoldNameOverrides", "scaffold", droppedNames);
    object(source, "capabilities", path);
  }

  private static void overrides(JsonObject names, Set<Long> ids, String path, String kind, List<String> droppedNames) {
    for (String key : List.copyOf(names.fieldNames())) {
      long id = decimalKey(key, path + "." + key, 0);
      name(names, key, path);
      if (ids.contains(id)) continue;
      if (droppedNames == null) fail(path + "." + key, (kind.equals("contig") ? "Contig" : "Scaffold")
        + " name override for ID " + id + " refers to a " + kind
        + " that is no longer in the assembly. Remove this override and open the session again.");
      droppedNames.add(SessionSnapshotDTO.describeNameOverride(kind, id, names.getString(key)));
      names.remove(key);
    }
  }

  private static long decimalKey(String key, String path, long min) {
    try {
      long value = Long.parseLong(key);
      if (value < min || value > MAX_INTEGER || !Long.toString(value).equals(key)) fail(path, "invalid integer key");
      return value;
    } catch (NumberFormatException invalid) { fail(path, "invalid integer key"); return 0; }
  }

  private static void fingerprint(JsonObject json, String path) {
    choice(json, "algorithm", path, SessionFileFingerprint.FULL, SessionFileFingerprint.QUICK);
    integer(json, "sizeBytes", path, 0, MAX_INTEGER);
    if (!string(json, "sha256", path, false).matches("[0-9a-f]{64}")) fail(path + ".sha256", "invalid SHA-256 digest");
  }

  private void bound(Object value, String path, int depth) {
    if (depth > 160) fail(path, "exceeds snapshot nesting limit (160 levels)");
    if (++values > MAX_VALUES) fail("snapshot", "exceeds snapshot complexity limit (1,000,000 values)");
    if (value instanceof JsonObject object) {
      for (String key : object.fieldNames()) {
        if (Set.of("__proto__", "constructor", "prototype").contains(key)) fail(path + "." + key, "reserved key");
        countString(key, path);
        bound(object.getValue(key), path + "." + key, depth + 1);
      }
    } else if (value instanceof JsonArray array) {
      for (int i = 0; i < array.size(); i++) bound(array.getValue(i), path + "[" + i + "]", depth + 1);
    } else if (value instanceof String text) countString(text, path);
    else if (value instanceof Number number) {
      if (!Double.isFinite(number.doubleValue())) fail(path, "expected a finite number");
    } else if (value != null && !(value instanceof Boolean)) fail(path, "unsupported JSON value");
  }

  private void countString(String value, String path) {
    if (value.length() > MAX_BYTES) fail(path, "exceeds 8 MiB");
    stringBytes += value.getBytes(StandardCharsets.UTF_8).length;
    if (stringBytes > MAX_BYTES) fail(path, "exceeds 8 MiB");
  }

  private static JsonObject asObject(Object value, String path) {
    if (!(value instanceof JsonObject)) fail(path, "expected an object");
    return (JsonObject)value;
  }
  private static JsonObject object(JsonObject parent, String key, String path) {
    return asObject(parent.getValue(key), path + "." + key);
  }
  private static JsonArray array(JsonObject parent, String key, String path) {
    if (!(parent.getValue(key) instanceof JsonArray)) fail(path + "." + key, "expected an array");
    return parent.getJsonArray(key);
  }
  private static String string(JsonObject parent, String key, String path, boolean empty) {
    Object value = parent.getValue(key);
    if (!(value instanceof String) || (!empty && ((String)value).isBlank())) fail(path + "." + key, "expected a string" + (empty ? "" : " with content"));
    return (String)value;
  }
  private static void name(JsonObject parent, String key, String path) {
    String value = string(parent, key, path, false);
    try { ChunkedFile.validateDisplayName(value); }
    catch (IllegalArgumentException invalid) { fail(path + "." + key, invalid.getMessage()); }
  }
  private static boolean bool(JsonObject parent, String key, String path) {
    if (!(parent.getValue(key) instanceof Boolean)) fail(path + "." + key, "expected a boolean");
    return parent.getBoolean(key);
  }
  private static double number(JsonObject parent, String key, String path) {
    if (!(parent.getValue(key) instanceof Number n) || !Double.isFinite(n.doubleValue())) fail(path + "." + key, "expected a finite number");
    return ((Number)parent.getValue(key)).doubleValue();
  }
  private static long integer(JsonObject parent, String key, String path, long min, long max) {
    return integer(parent.getValue(key), path + "." + key, min, max);
  }
  private static long integer(Object raw, String path, long min, long max) {
    if (!(raw instanceof Number n) || !Double.isFinite(n.doubleValue())) fail(path, "expected a finite number");
    try {
      long value = new BigDecimal(raw.toString()).longValueExact();
      if (value < min || value > max) fail(path, "integer is out of range");
      return value;
    } catch (ArithmeticException | NumberFormatException invalid) { fail(path, "expected an exact integer"); return 0; }
  }
  private static String choice(JsonObject parent, String key, String path, String... choices) {
    String value = string(parent, key, path, false);
    if (!Set.of(choices).contains(value)) fail(path + "." + key, "unsupported value " + value);
    return value;
  }
  private static void fail(String path, String message) {
    throw new IllegalArgumentException(path + ": " + message);
  }
}
