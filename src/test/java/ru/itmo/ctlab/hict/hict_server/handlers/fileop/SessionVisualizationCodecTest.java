package ru.itmo.ctlab.hict.hict_server.handlers.fileop;

import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import org.junit.jupiter.api.Test;
import ru.itmo.ctlab.hict.hict_library.visualization.SimpleVisualizationOptions;
import ru.itmo.ctlab.hict.hict_library.visualization.SignalDisplayMode;
import ru.itmo.ctlab.hict.hict_library.visualization.CoolerWeightsNaNPolicy;
import ru.itmo.ctlab.hict.hict_library.visualization.colormap.gradient.SimpleLinearGradient;
import ru.itmo.ctlab.hict.hict_library.visualization.colormap.gradient.MultiStopGradient;
import ru.itmo.ctlab.hict.hict_server.dto.symmetric.visualization.ColormapDTO;
import ru.itmo.ctlab.hict.hict_server.dto.symmetric.visualization.MultiStopGradientDTO;
import java.util.List;
import ru.itmo.ctlab.hict.hict_server.handlers.tiles.RenderPipelineConfig;
import java.awt.Color;
import static org.junit.jupiter.api.Assertions.*;

class SessionVisualizationCodecTest {
  static SimpleVisualizationOptions sampleOptions() {
    return new SimpleVisualizationOptions(2, 3, true, true, true, true, .975,
      SignalDisplayMode.OBSERVED_OVER_EXPECTED, CoolerWeightsNaNPolicy.REPLACE_NANS_WITH_ZERO,
      new SimpleLinearGradient(32, new Color(10, 20, 30, 2), new Color(200, 150, 100, 128), -5, 21));
  }
  static JsonObject sample() { return SessionVisualizationCodec.encode(sampleOptions()); }

  @Test void preservesEverySettingAcrossJsonSerialization() {
    var json = sample();
    var restored = SessionVisualizationCodec.decode(new JsonObject(json.encode()));
    assertEquals(json, SessionVisualizationCodec.encode(restored));
    assertEquals(2, restored.getPreLogBase());
    assertEquals(3, restored.getPostLogBase());
    assertTrue(restored.isApplyCoolerWeights());
    assertTrue(restored.isResolutionScaling());
    assertTrue(restored.isResolutionLinearScaling());
    assertTrue(restored.isAutoThresholdEnabled());
    assertEquals(.975, restored.getAutoThresholdQuantile());
    assertEquals(SignalDisplayMode.OBSERVED_OVER_EXPECTED, restored.getSignalDisplayMode());
    assertEquals(CoolerWeightsNaNPolicy.REPLACE_NANS_WITH_ZERO, restored.getCoolerWeightsNaNPolicy());
  }

  @Test void preservesAllByteAlphaValuesAndInterpolatedNumericRootColors() {
    var root = new JsonObject().put("type", "source").put("source", "PRIMARY");
    var pipeline = RenderPipelineConfig.fromJson(new JsonObject().put("enabled", true)
      .put("upperExpression", root).put("lowerExpression", root.copy()));
    var context = new RenderPipelineConfig.MutablePixelContext();
    for (int alpha = 0; alpha < 256; alpha++) {
      var original = new SimpleVisualizationOptions(-1, -1, false, false, false,
        new SimpleLinearGradient(32, new Color(10, 20, 30, alpha), new Color(200, 150, 100, 255-alpha), -5, 21));
      var restored = SessionVisualizationCodec.decode(new JsonObject(SessionVisualizationCodec.encode(original).encode()));
      var gradient = (SimpleLinearGradient)restored.getColormap();
      assertEquals(alpha, gradient.getStartColor().getAlpha());
      assertEquals(255-alpha, gradient.getEndColor().getAlpha());
      for (double value : new double[]{-10, -5, -2.5, 0, 4.125, 12.5, 21, 30}) {
        context.primaryValue = value;
        assertEquals(pipeline.evaluateArgb(true, context, original), pipeline.evaluateArgb(true, context, restored));
      }
    }
  }

  @Test void preservesMultipleStopsWithAlphaThroughSessionAndRequestCodecs() {
    var stops = List.of(new MultiStopGradient.Stop(0, new Color(0, 4, 20, 18)),
      new MultiStopGradient.Stop(.25, new Color(10, 50, 200, 51)),
      new MultiStopGradient.Stop(.75, new Color(200, 80, 10, 147)),
      new MultiStopGradient.Stop(1, new Color(255, 255, 180, 255)));
    var original = new MultiStopGradient(8, stops, 4, 8, 1, null, null, true);
    assertEquals(new Color(0, 0, 0, 0), original.mapSignal(3.5));
    assertEquals(stops.get(0).color(), original.mapSignal(4));
    assertEquals(stops.get(1).color(), original.mapSignal(5));
    assertEquals(new Color(105, 65, 105, 99), original.mapSignal(6));
    assertEquals(stops.getLast().color(), original.mapSignal(8.5));
    var dto = JsonObject.mapFrom(MultiStopGradientDTO.fromEntity(original));
    var restoredRequest = (MultiStopGradient) ColormapDTO.fromJSONObject(new JsonObject(dto.encode())).toEntity();
    var saved = SessionVisualizationCodec.encode(new SimpleVisualizationOptions(0, 0, false, false, false, original));
    var restoredSession = (MultiStopGradient) SessionVisualizationCodec.decode(new JsonObject(saved.encode())).getColormap();
    for (var restored : List.of(restoredRequest, restoredSession)) {
      assertEquals(stops, restored.getStops());
      assertTrue(restored.isTransparentBelowLower());
      for (double signal : new double[]{3.5, 4, 4.2, 5, 6, 6.75, 8, 8.1}) {
        assertEquals(original.mapSignal(signal), restored.mapSignal(signal));
      }
    }
    dto.getJsonArray("stops").getJsonObject(1).put("position", 0);
    assertThrows(IllegalArgumentException.class, () -> ColormapDTO.fromJSONObject(dto));
  }

  @Test void rejectsValuesThatTheLegacyDtoWouldCoerceOrReplace() {
    for (var json : new JsonObject[]{
      sample().put("postLogBase", 1), sample().put("preLogBase", "2"),
      sample().put("applyCoolerWeights", 1), sample().put("autoThresholdQuantile", 2),
      sample().put("signalDisplayMode", "UNKNOWN"), sample().put("coolerWeightsNaNPolicy", "UNKNOWN")}) {
      assertTrue(assertThrows(IllegalArgumentException.class, () -> SessionVisualizationCodec.decode(json))
        .getMessage().startsWith("visualizationOptions."));
    }
    var json = sample();
    json.getJsonObject("colormap").put("startColor", new JsonArray().add(0).add(0).add(0).add(2));
    assertTrue(assertThrows(IllegalArgumentException.class, () -> SessionVisualizationCodec.decode(json))
      .getMessage().contains("colormap.startColor[3]"));
    final var reversed = sample();
    reversed.getJsonObject("colormap").put("maxSignal", -6);
    assertTrue(assertThrows(IllegalArgumentException.class, () -> SessionVisualizationCodec.decode(reversed))
      .getMessage().contains("colormap.maxSignal"));
  }
}
