package ru.itmo.ctlab.hict.hict_server.sources;

import io.vertx.core.json.JsonObject;
import io.vertx.core.shareddata.LocalMap;
import io.vertx.core.shareddata.Shareable;
import io.vertx.ext.web.handler.HttpException;
import lombok.extern.slf4j.Slf4j;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.ChunkedFile;
import ru.itmo.ctlab.hict.hict_library.visualization.SimpleVisualizationOptions;
import ru.itmo.ctlab.hict.hict_server.dto.response.fileop.SourceCapabilitiesDTO;
import ru.itmo.ctlab.hict.hict_server.util.shareable.ShareableWrappers.ChunkedFileWrapper;

import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CancellationException;

/** Open data sources in display order. Assembly requests serialize changes to membership. */
@Slf4j
public final class SourceRegistry implements Shareable {
  public static final int LIMIT = 8;
  private static final String KEY = "sourceRegistry";

  public enum Kind {
    HIC, DOTPLOT, MODDOTPLOT, COMPARISON;

    public static Kind of(ChunkedFile file) {
      return switch (file.getSourceMetadata().units()) {
        case IDENTITY_PERCENT -> MODDOTPLOT;
        case ALIGNMENT_SAMPLE_COUNT, ALIGNMENT_PRESENCE -> DOTPLOT;
        default -> HIC;
      };
    }
  }

  public enum Half {
    FULL, UPPER, LOWER;

    public static Half parse(Object value) {
      if (value instanceof String name) {
        for (var half : values()) {
          if (half.name().equalsIgnoreCase(name)) return half;
        }
      }
      throw new HttpException(400, "Layer half must be full, upper or lower.");
    }
  }

  public enum ComparisonMode { LOG_RATIO, DIFFERENCE }

  public record Comparison(String a, String b, ComparisonMode mode) {}

  public static final class SourceHandle {
    private final String id;
    private final Kind kind;
    private final String path;
    private final ChunkedFileWrapper wrapper;
    private final Comparison comparison;
    private String displayName;
    private Half half;
    private JsonObject compatibility;
    private SimpleVisualizationOptions visualization;
    private String resultSetId;
    private OverlayGeneration generation;
    private boolean generationLoaded;
    private final Set<Lease> readers = Collections.newSetFromMap(new IdentityHashMap<>());
    private long version;
    private long contentVersion;
    private long visualizationVersion;
    private boolean retired;

    public SourceHandle(String id, Kind kind, String path, String displayName, Half half,
                        ChunkedFileWrapper wrapper, JsonObject compatibility, Comparison comparison) {
      this.id = Objects.requireNonNull(id);
      this.kind = Objects.requireNonNull(kind);
      this.path = path;
      this.displayName = Objects.requireNonNull(displayName);
      this.half = Objects.requireNonNull(half);
      this.wrapper = wrapper;
      this.compatibility = compatibility;
      this.comparison = comparison;
    }

    public String id() { return id; }
    public Kind kind() { return kind; }
    public String path() { return path; }
    public ChunkedFileWrapper wrapper() { return wrapper; }
    public ChunkedFile file() { return wrapper == null ? null : wrapper.getChunkedFile(); }
    public Comparison comparison() { return comparison; }
    public synchronized Half half() { return half; }
    public synchronized long version() { return version; }
    public synchronized SimpleVisualizationOptions visualization() { return visualization; }
    public synchronized String resultSetId() { return resultSetId; }

    public synchronized void bindResultSet(String id) {
      if (id != null && kind != Kind.DOTPLOT && kind != Kind.MODDOTPLOT) {
        throw new IllegalArgumentException("Only dotplot layers can be bound to a result set");
      }
      resultSetId = id;
    }

    private synchronized JsonObject generationStatus(ChunkedFile assemblyFile) {
      if (kind != Kind.DOTPLOT && kind != Kind.MODDOTPLOT) return null;
      if (!generationLoaded) {
        generation = OverlayGeneration.read(file().getHdfFilePath());
        generationLoaded = true;
      }
      return generation == null ? null : generation.status(assemblyFile.sequenceDisplayAxis());
    }

    public synchronized void setVisualization(SimpleVisualizationOptions next) {
      visualization = next;
      invalidateStyle();
    }

    public void invalidateStyle() {
      invalidateVisualization(false);
    }

    public synchronized void invalidateVisualization(boolean signalChanged) {
      visualizationVersion++;
      version++;
      if (signalChanged) contentVersion = version;
    }

    public synchronized void setCompatibility(JsonObject next) {
      compatibility = next;
    }

    public synchronized boolean sharesReference() {
      return compatibility != null && compatibility.getBoolean("sharedReference", false);
    }

    public synchronized void update(String name, Half placement) {
      boolean renamed = name != null && !displayName.equals(name);
      boolean moved = placement != null && half != placement;
      if (renamed) displayName = name;
      if (moved) half = placement;
      // Display names and default placement are presentation state.
      // Explicit-half tiles still render the same pixels.
      if (renamed || moved) visualizationVersion++;
    }

    public synchronized void invalidate() {
      contentVersion = ++version;
    }

    private synchronized Lease acquire() {
      if (retired) throw new CancellationException("Layer was detached");
      var lease = new Lease(this, version, half);
      readers.add(lease);
      return lease;
    }

    private synchronized void retire() {
      retired = true;
      invalidate();
      if (readers.isEmpty()) closeFile();
    }

    private void closeFile() {
      if (file() == null) return;
      try {
        file().close();
      } catch (Exception failure) {
        log.warn("Could not close detached layer {}", id, failure);
      }
    }

    public synchronized JsonObject sessionDefinition(boolean assembly) {
      var result = new JsonObject().put("id", id).put("kind", kind.name()).put("path", path)
        .put("displayName", displayName).put("half", half.name()).put("assembly", assembly);
      if (comparison != null) result.put("comparison", JsonObject.mapFrom(comparison));
      if (resultSetId != null) result.put("resultSetId", resultSetId);
      return result;
    }

    public synchronized JsonObject describe(boolean assembly) {
      var result = sessionDefinition(assembly).put("version", version).put("contentVersion", contentVersion)
        .put("visualizationVersion", visualizationVersion);
      if (compatibility != null) result.put("compatibility", compatibility.copy());
      if (file() != null) result.put("capabilities", JsonObject.mapFrom(SourceCapabilitiesDTO.fromFile(file())));
      return result;
    }
  }

  /** A cancelled reader may finish native I/O, but can no longer deliver a tile. */
  public static final class Lease implements AutoCloseable {
    private final SourceHandle source;
    private final long version;
    private final Half half;

    private Lease(SourceHandle source, long version, Half half) {
      this.source = source;
      this.version = version;
      this.half = half;
    }

    public SourceHandle source() { return source; }
    public long version() { return version; }
    public Half half() { return half; }

    public void requireCurrent() {
      requireCurrent(null);
    }

    public void requireCurrent(Half defaultHalf) {
      synchronized (source) {
        if (source.retired || source.version != version || (defaultHalf != null && source.half != defaultHalf)) {
          throw new CancellationException("Layer changed");
        }
      }
    }

    @Override
    public void close() {
      synchronized (source) {
        if (source.readers.remove(this) && source.retired && source.readers.isEmpty()) source.closeFile();
      }
    }
  }

  private final LinkedHashMap<String, SourceHandle> sources = new LinkedHashMap<>();
  private String assembly;

  public static SourceRegistry get(LocalMap<String, Object> map) {
    synchronized (map) {
      if (map.get(KEY) instanceof SourceRegistry registry) return registry;
      var registry = new SourceRegistry();
      if (map.get("chunkedFile") instanceof ChunkedFileWrapper primary) {
        var first = legacySource(primary, map.get("openedFilename"), null);
        registry.add(first);
        registry.setInitialAssembly(first);
        if (map.get("chunkedFileSecondary") instanceof ChunkedFileWrapper secondary) {
          registry.add(legacySource(secondary, map.get("openedSecondaryFilename"),
            (JsonObject) map.get("secondarySourceCompatibility")));
        }
      }
      map.put(KEY, registry);
      return registry;
    }
  }

  private static SourceHandle legacySource(ChunkedFileWrapper wrapper, Object filename, JsonObject compatibility) {
    var file = wrapper.getChunkedFile();
    var name = filename instanceof String text && !text.isBlank() ? text : file.getHdfFilePath().getFileName().toString();
    return new SourceHandle(newId(), Kind.of(file), name, name, Half.FULL, wrapper, compatibility, null);
  }

  public static String newId() {
    return UUID.randomUUID().toString().substring(0, 12);
  }

  public synchronized List<SourceHandle> ordered() {
    return List.copyOf(sources.values());
  }

  public synchronized SourceHandle assembly() {
    return sources.get(assembly);
  }

  public synchronized SourceHandle secondary() {
    for (var source : sources.values()) {
      if (!source.id.equals(assembly)) return source;
    }
    return null;
  }

  public synchronized SourceHandle find(ChunkedFile file) {
    if (file == null) return null;
    for (var source : sources.values()) {
      if (source.file() == file) return source;
    }
    return null;
  }

  public synchronized SourceHandle require(String id) {
    if (assembly == null) throw new HttpException(409, "Open a Hi-C map before managing layers.");
    var source = "PRIMARY".equalsIgnoreCase(id) ? assembly()
      : "SECONDARY".equalsIgnoreCase(id) ? secondary() : sources.get(id);
    if (source == null) throw new HttpException(404, "Layer was not found.");
    return source;
  }

  public synchronized Lease acquire(String id) {
    return require(id).acquire();
  }

  public synchronized boolean isCurrent(String id, long version, Half defaultHalf) {
    var source = sources.get(id);
    if (source == null) return false;
    synchronized (source) {
      return source.version == version && (defaultHalf == null || source.half == defaultHalf);
    }
  }

  public synchronized void requireRoom() {
    if (sources.size() >= LIMIT) throw new HttpException(409, "HiCT can show up to 8 layers. Remove one first.");
  }

  public synchronized void add(SourceHandle source) {
    requireRoom();
    if (sources.putIfAbsent(source.id(), source) != null) throw new IllegalArgumentException("Duplicate layer ID");
  }

  public synchronized void setInitialAssembly(SourceHandle source) {
    if (assembly != null || sources.get(source.id) != source) throw new IllegalStateException("Invalid initial layer");
    assembly = source.id;
  }

  public synchronized void setAssembly(SourceHandle source) {
    if (sources.get(source.id) != source) throw new HttpException(404, "Layer was not found.");
    if (source.kind != Kind.HIC) throw new HttpException(409, "Choose a Hi-C map as the assembly layer.");
    assembly = source.id;
    invalidateAll();
  }

  public synchronized void replaceSecondary(SourceHandle replacement) {
    var previous = secondary();
    if (previous == null) {
      add(replacement);
      return;
    }
    var ordered = ordered();
    sources.clear();
    for (var source : ordered) {
      var current = source == previous ? replacement : source;
      sources.put(current.id, current);
    }
    previous.retire();
    invalidateAll();
  }

  public synchronized void replaceDotplot(SourceHandle previous, SourceHandle replacement) {
    if (previous == assembly() || previous.kind != replacement.kind || !previous.id.equals(replacement.id)
        || previous.resultSetId() == null || !previous.resultSetId().equals(replacement.resultSetId())) {
      throw new IllegalArgumentException("Replacement must preserve the dotplot result and layer ID");
    }
    replacement.visualization = previous.visualization();
    replacement.contentVersion = replacement.version = previous.version() + 1;
    replacement.visualizationVersion = previous.visualizationVersion;
    if (!sources.replace(previous.id, previous, replacement)) throw new HttpException(409, "Dotplot layer changed.");
    previous.retire();
  }

  public synchronized void detach(SourceHandle source) {
    if (source.id.equals(assembly)) throw new HttpException(409, "Choose another assembly layer before removing this layer.");
    if (sources.remove(source.id, source)) source.retire();
    for (var candidate : sources.values()) {
      if (candidate.comparison != null &&
          (candidate.comparison.a().equals(source.id) || candidate.comparison.b().equals(source.id))) {
        candidate.invalidate();
      }
    }
  }

  public synchronized void clear() {
    var closing = new ArrayList<>(sources.values());
    sources.clear();
    assembly = null;
    closing.forEach(SourceHandle::retire);
  }

  public synchronized void invalidateComparisonsUsing(SourceHandle dependency) {
    for (var source : sources.values()) {
      if (source.comparison != null && (source.comparison.a().equals(dependency.id) || source.comparison.b().equals(dependency.id))) {
        source.invalidate();
      }
    }
  }

  public synchronized void invalidateAll() {
    sources.values().forEach(SourceHandle::invalidate);
  }

  public synchronized JsonObject describe(SourceHandle source) {
    var result = source.describe(source.id.equals(assembly));
    var assemblySource = sources.get(assembly);
    if (source != assemblySource && assemblySource != null && source.sharesReference()) {
      var generation = source.generationStatus(assemblySource.file());
      if (generation != null) result.put("generation", generation);
    }
    var comparison = source.comparison;
    if (comparison != null) {
      boolean missingA = !sources.containsKey(comparison.a());
      boolean missingB = !sources.containsKey(comparison.b());
      if (missingA && missingB) result.put("error", "Map A and Map B were removed.");
      else if (missingA) result.put("error", "Map A was removed.");
      else if (missingB) result.put("error", "Map B was removed.");
    }
    return result;
  }
}
