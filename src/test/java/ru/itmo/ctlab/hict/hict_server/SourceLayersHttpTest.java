package ru.itmo.ctlab.hict.hict_server;

import ch.systemsx.cisd.hdf5.HDF5Factory;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import ru.itmo.ctlab.hict.fixtures.ReinforcementHdf5Fixture;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.SourceMetadata;
import ru.itmo.ctlab.hict.hict_library.visualization.colormap.gradient.MultiStopGradient;
import ru.itmo.ctlab.hict.hict_library.visualization.colormap.gradient.SimpleLinearGradient;

import javax.imageio.ImageIO;
import java.awt.Color;
import java.awt.image.BufferedImage;
import java.io.ByteArrayInputStream;
import java.nio.file.Path;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;

final class SourceLayersHttpTest {
  @TempDir Path data;

  @Test
  void mixedLayersKeepTheirOrderAcrossEditsDetachAndRestore() throws Exception {
    create("contact", 12, SourceMetadata.Units.CONTACT_COUNT);
    create("dot", 12, SourceMetadata.Units.ALIGNMENT_SAMPLE_COUNT);
    create("moddot", 900, SourceMetadata.Units.IDENTITY_PERCENT);
    var api = start();
    try {
      open(api);
      var primary = layers(api).getJsonObject(0).getString("id");
      var dot = attach(api, "dot");
      var identity = attach(api, "moddot");
      var other = attach(api, "contact");
      var last = attach(api, "contact");
      request(api, "/sources/update", new JsonObject().put("id", last.getString("id"))
        .put("half", "LOWER").put("displayName", "Named contact layer"));
      assertEquals("DOTPLOT", dot.getString("kind"));
      assertEquals("MODDOTPLOT", identity.getString("kind"));
      var identityColor = MultiStopGradient.blueYellowRed(80);
      int expected = identityColor.mapSignal(90).getRGB();
      int actual = tile(api, identity.getString("id"), "full").getRGB(0, 0);
      for (int shift = 0; shift < 32; shift += 8) {
        assertEquals((expected >>> shift) & 255, (actual >>> shift) & 255, 1.0);
      }
      var paletteSource = "?source=" + identity.getString("id");
      var paletteOptions = request(api, "/get_visualization_options" + paletteSource, new JsonObject());
      // The legacy client sends the palette name on the two-stop gradient DTO.
      paletteOptions.put("colormap", new JsonObject()
        .put("colormapType", "SimpleLinearGradient").put("palette", "viridis")
        .put("startColorRGBAString", "rgba(255,255,255,0)").put("endColorRGBAString", "rgba(167,3,39,1)")
        .put("minSignal", 80).put("maxSignal", 100));
      request(api, "/set_visualization_options" + paletteSource, paletteOptions);
      assertEquals(new Color(0x21918c).getRGB(), tile(api, identity.getString("id"), "full").getRGB(0, 0));
      assertEquals("HIC", other.getString("kind"));
      assertEquals(5, layers(api).size());
      assertEquals("dot.hict.hdf5", request(api, "/secondary/status", new JsonObject()).getString("filename"));
      var version = layer(api, last.getString("id")).getLong("version");
      request(api, "/reverse_selection_range", new JsonObject().put("startBP", 0).put("endBP", 16));
      assertTrue(layer(api, last.getString("id")).getLong("version") > version);
      var snapshot = snapshot(api);
      var saved = snapshot.getJsonArray("layers");
      for (int i = 0; i < saved.size(); i++) {
        var layer = saved.getJsonObject(i);
        var assembly = layer.getString("slot", "").equals("PRIMARY") ? snapshot.getJsonObject("primary")
          : layer.getString("slot", "").equals("SECONDARY") ? snapshot.getJsonObject("secondary") : layer.getJsonObject("source");
        assertTrue(assembly.getString("agp").contains("\t-"), assembly.encode());
      }
      var secondaryId = dot.getString("id");
      request(api, "/sources/detach", new JsonObject().put("id", secondaryId));
      assertEquals("moddot.hict.hdf5", request(api, "/secondary/status", new JsonObject()).getString("filename"));
      var history = request(api, "/assembly/history", new JsonObject()).getJsonObject("summary");
      assertTrue(history.getBoolean("canUndo"));
      request(api, "/assembly/history/restore", new JsonObject().put("session", history.getString("session"))
        .put("revision", history.getLong("revision")).put("action", "undo"));
      assertFalse(snapshot(api).getJsonObject("primary").getString("agp").contains("\t-"));
      request(api, "/session/restore", snapshot);
      assertEquals(saved, snapshot(api).getJsonArray("layers"));
      assertEquals("viridis", request(api, "/get_visualization_options" + paletteSource, new JsonObject())
        .getJsonObject("colormap").getString("palette"));
      assertEquals(primary, layers(api).getJsonObject(0).getString("id"));
      var legacy = snapshot.copy();
      legacy.remove("layers");
      request(api, "/session/restore", legacy);
      assertEquals(2, layers(api).size());
      assertEquals("DOTPLOT", layers(api).getJsonObject(1).getString("kind"));
      for (int i = 2; i < 8; i++) attach(api, "contact");
      var limit = api.post("/sources/attach", new JsonObject().put("path", "contact.hict.hdf5").encode());
      assertEquals(409, limit.statusCode());
      assertEquals("HiCT can show up to 8 layers. Remove one first.", new JsonObject(limit.body()).getString("error"));
      var id = layers(api).getJsonObject(3).getString("id");
      var switched = request(api, "/sources/set_assembly", new JsonObject().put("id", id));
      assertEquals(1L, switched.getJsonArray("sources").stream()
        .map(item -> (JsonObject)item).filter(item -> item.getBoolean("assembly")).count());
      assertTrue(layer(api, id).getBoolean("assembly"));
      assertEquals(id, api.get("/get_tile?source=PRIMARY&level=1").headers().firstValue("x-hict-source-id").orElseThrow());
    } finally {
      try { api.post("/close", "{}"); }
      finally { api.tearDown(); }
    }
  }

  @Test
  void pipelineSignalChangesInvalidateTilesAndStatistics() throws Exception {
    create("contact", 12, SourceMetadata.Units.CONTACT_COUNT);
    var api = start();
    try {
      open(api);
      var primary = layers(api).getJsonObject(0).getString("id");
      var source = new JsonObject().put("type", "source").put("source", "PRIMARY");
      var colormap = new JsonObject().put("type", "colormap").put("input", source)
        .put("minSignal", 0).put("maxSignal", 100).put("endColor", "#a50026ff");
      var values = new JsonObject().put("type", "binary").put("op", "MUL").put("left", source)
        .put("right", new JsonObject().put("type", "constant").put("value", 3));
      var readStatistics = new JsonObject().put("bpResolution", 4).put("signalMode", "PIPELINE_SIGNAL");

      request(api, "/render_pipeline/set", new JsonObject().put("enabled", true)
        .put("upperExpression", colormap).put("lowerExpression", colormap));
      var before = layer(api, primary);
      var stats = request(api, "/matrix/statistics", readStatistics);
      assertEquals(12.0, stats.getDouble("max"));
      var recolored = colormap.copy().put("endColor", "#2166acff");
      request(api, "/render_pipeline/set", new JsonObject().put("enabled", true)
        .put("upperExpression", recolored).put("lowerExpression", recolored));
      var afterColor = layer(api, primary);
      assertEquals(before.getLong("contentVersion"), afterColor.getLong("contentVersion"));
      assertTrue(afterColor.getLong("visualizationVersion") > before.getLong("visualizationVersion"));

      var scaled = colormap.copy().put("input", values);
      request(api, "/render_pipeline/set", new JsonObject().put("enabled", true)
        .put("upperExpression", scaled).put("lowerExpression", scaled));
      var afterGlobalSignal = layer(api, primary);
      assertTrue(afterGlobalSignal.getLong("contentVersion") > afterColor.getLong("contentVersion"));
      assertTrue(afterGlobalSignal.getLong("visualizationVersion") > afterColor.getLong("visualizationVersion"));
      var afterStats = request(api, "/matrix/statistics", readStatistics);
      assertEquals(36.0, afterStats.getDouble("max"));
      assertNotEquals(stats.getString("revision"), afterStats.getString("revision"));

      request(api, "/render_pipeline/set", new JsonObject().put("layerOutput", new JsonObject()
        .put("id", primary).put("mode", "CUSTOM").put("expression", values)));
      var afterLayerSignal = layer(api, primary);
      assertTrue(afterLayerSignal.getLong("contentVersion") > afterGlobalSignal.getLong("contentVersion"));
      assertTrue(afterLayerSignal.getLong("visualizationVersion") > afterGlobalSignal.getLong("visualizationVersion"));
      assertEquals(409, api.post("/matrix/statistics",
        readStatistics.copy().put("revision", afterStats.getString("revision")).encode()).statusCode());
      var diagnostic = request(api, "/matrix/statistics", readStatistics.copy().put("expression", values));
      assertEquals(36.0, diagnostic.getDouble("max"));

      var tileResponse = api.get("/get_tile?source=" + primary + "&bpResolution=4&tile_size=4&half=full");
      assertEquals(200, tileResponse.statusCode(), tileResponse.body());
      var tileSignals = new JsonObject(tileResponse.body()).getJsonObject("signals");
      assertEquals(12.0, tileSignals.getJsonObject("raw").getDouble("max"));
      var processed = tileSignals.getJsonArray("processed").getJsonObject(0).getJsonObject("range");
      assertEquals(36.0, processed.getDouble("max"));
      assertEquals(16, processed.getLong("count"));

      var sequenceTile = api.get("/get_tile?source=" + primary + "&bpResolution=4&sequenceScale=true&tile_size=16&half=full");
      assertEquals(200, sequenceTile.statusCode(), sequenceTile.body());
      var nativeSignals = new JsonObject(sequenceTile.body()).getJsonObject("nativeSignals");
      assertEquals("NATIVE_SOURCE_CELLS", nativeSignals.getString("countSemantics"));
      assertEquals(processed, nativeSignals.getJsonArray("processed").getJsonObject(0).getJsonObject("range"));

      request(api, "/render_pipeline/set", new JsonObject().put("layerOutput", new JsonObject()
        .put("id", primary).put("mode", "STANDARD")));
      var beforeReset = layer(api, primary).getLong("contentVersion");
      request(api, "/render_pipeline/reset", new JsonObject());
      assertTrue(layer(api, primary).getLong("contentVersion") > beforeReset);
    } finally {
      try { api.post("/close", "{}"); }
      finally { api.tearDown(); }
    }
  }

  @Test
  void comparisonAndHalfRenderExpectedPixelsAndCancelOnDetach() throws Exception {
    create("contact", 8, SourceMetadata.Units.CONTACT_COUNT);
    create("comparison-input", 6, SourceMetadata.Units.CONTACT_COUNT);
    var api = start();
    try {
      open(api);
      var primary = layers(api).getJsonObject(0).getString("id");
      var secondary = attach(api, "comparison-input").getString("id");
      var diff = compare(api, primary, secondary, "DIFFERENCE");
      var log = compare(api, primary, secondary, "LOG_RATIO");
      var same = compare(api, primary, primary, "LOG_RATIO");
      var full = tile(api, diff, "full");
      var upper = tile(api, diff, "upper");
      var lower = tile(api, diff, "lower");
      var gradient = new SimpleLinearGradient(8, Color.WHITE, new Color(168, 18, 39), 0, 2);
      var ratio = tile(api, log, "full");
      for (int row = 0; row < 4; row++) {
        for (int col = 0; col < 4; col++) {
          var difference = row == 0 && col == 0 ? 2d : 0d;
          var logRatio = difference != 0 ? Math.log((8 + 1.0e-9) / (6 + 1.0e-9)) / Math.log(2) : 0d;
          assertEquals(gradient.mapSignal(difference).getRGB(), full.getRGB(col, row));
          assertEquals(gradient.mapSignal(logRatio).getRGB(), ratio.getRGB(col, row));
        }
      }
      assertEquals(full.getRGB(3, 1), upper.getRGB(3, 1));
      assertEquals(0, upper.getRGB(1, 3));
      assertEquals(0, lower.getRGB(3, 1));
      assertEquals(0, lower.getRGB(0, 0));
      assertEquals(full.getRGB(1, 3), lower.getRGB(1, 3));
      var equal = tile(api, same, "full");
      for (int y = 0; y < 4; y++) for (int x = 0; x < 4; x++) {
        assertEquals(Color.WHITE.getRGB(), equal.getRGB(x, y));
      }
      try (var workers = Executors.newFixedThreadPool(8)) {
        var tiles = IntStream.range(0, 12).mapToObj(i -> workers.submit(() ->
          api.get("/get_tile?source=" + secondary + "&bpResolution=4&tile_size=256&row=" + i))).toList();
        request(api, "/sources/detach", new JsonObject().put("id", secondary));
        for (var response : tiles) {
          var status = response.get(12, TimeUnit.SECONDS).statusCode();
          assertTrue(status == 200 || status == 404, "Unexpected tile response " + status);
        }
      }
      assertEquals(404, api.get("/get_tile?source=" + secondary + "&bpResolution=4&tile_size=4").statusCode());
      assertTrue(layer(api, diff).getString("error").contains("removed"));
      assertEquals(0, tile(api, diff, "full").getRGB(0, 0));
    } finally {
      try { api.post("/close", "{}"); }
      finally { api.tearDown(); }
    }
  }

  private static String compare(ApiHttpIntegrationTest api, String a, String b, String mode) throws Exception {
    return request(api, "/sources/attach_comparison", new JsonObject().put("a", a).put("b", b).put("mode", mode)).getString("id");
  }

  private static BufferedImage tile(ApiHttpIntegrationTest api, String id, String half) throws Exception {
    var result = api.get("/get_tile?source=" + id + "&bpResolution=4&tile_size=4&half=" + half);
    assertEquals(200, result.statusCode(), result.body());
    var dataUrl = new JsonObject(result.body()).getString("image");
    return ImageIO.read(new ByteArrayInputStream(Base64.getDecoder().decode(dataUrl.substring(dataUrl.indexOf(',') + 1))));
  }

  private void create(String name, long diagonal, SourceMetadata.Units units) throws Exception {
    var file = ReinforcementHdf5Fixture.create(data, name, List.of(4L), 16,
      new long[][]{{0, 0, diagonal}, {4, 12, 5}});
    try (var writer = HDF5Factory.open(file.toFile())) {
      writer.int32().setAttr("/", SourceMetadata.VERSION, 1);
      writer.string().setAttr("/", SourceMetadata.UNITS, units.name());
      if (units == SourceMetadata.Units.IDENTITY_PERCENT) writer.float64().setAttr("/", SourceMetadata.SCALE, 10);
    }
  }

  private ApiHttpIntegrationTest start() throws Exception {
    var api = new ApiHttpIntegrationTest();
    api.tempDataDir = data;
    api.startValidationServer();
    return api;
  }

  private static void open(ApiHttpIntegrationTest api) throws Exception {
    request(api, "/open", new JsonObject().put("filename", "contact.hict.hdf5"));
  }

  private static JsonArray layers(ApiHttpIntegrationTest api) throws Exception {
    return request(api, "/sources/list", new JsonObject()).getJsonArray("sources");
  }

  private static JsonObject layer(ApiHttpIntegrationTest api, String id) throws Exception {
    return layers(api).stream().map(item -> (JsonObject)item).filter(item -> id.equals(item.getString("id"))).findFirst().orElseThrow();
  }

  private static JsonObject attach(ApiHttpIntegrationTest api, String name) throws Exception {
    return request(api, "/sources/attach", new JsonObject().put("path", name + ".hict.hdf5"));
  }

  private static JsonObject snapshot(ApiHttpIntegrationTest api) throws Exception {
    return request(api, "/session/snapshot", new JsonObject().put("fingerprintFiles", true)
      .put("verifyAssemblyRoundTrip", true).put("verifyTrackDefinitions", true));
  }

  private static JsonObject request(ApiHttpIntegrationTest api, String path, JsonObject body) throws Exception {
    var result = api.post(path, body.encode());
    assertEquals(200, result.statusCode(), result.body());
    return new JsonObject(result.body());
  }
}
