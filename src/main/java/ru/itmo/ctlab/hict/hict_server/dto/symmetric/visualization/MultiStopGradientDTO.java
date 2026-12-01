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

package ru.itmo.ctlab.hict.hict_server.dto.symmetric.visualization;

import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import lombok.Getter;
import org.jetbrains.annotations.NotNull;
import ru.itmo.ctlab.hict.hict_library.visualization.colormap.gradient.MultiStopGradient;
import ru.itmo.ctlab.hict.hict_library.visualization.colormap.gradient.SimpleLinearGradient;

import java.util.ArrayList;
import java.util.List;

@Getter
public final class MultiStopGradientDTO extends ColormapDTO {
  public record Stop(double position, String colorRGBAString) {}

  private final List<Stop> stops;
  private final double minSignal;
  private final double maxSignal;
  private final boolean transparentBelowLower;
  private final double gamma;
  private final List<Double> curve;
  private final String curveMode;

  private MultiStopGradientDTO(MultiStopGradient gradient) {
    super("MultiStopGradient");
    stops = gradient.getStops().stream().map(stop ->
      new Stop(stop.position(), SimpleLinearGradientDTO.formatRgba(stop.color()))).toList();
    minSignal = gradient.getMinSignal();
    maxSignal = gradient.getMaxSignal();
    transparentBelowLower = gradient.isTransparentBelowLower();
    gamma = gradient.getGamma();
    curve = gradient.getCurve();
    curveMode = gradient.getCurveMode();
  }

  public static MultiStopGradientDTO fromEntity(MultiStopGradient gradient) {
    return new MultiStopGradientDTO(gradient);
  }

  public static @NotNull MultiStopGradientDTO fromJSONObject(JsonObject json) {
    if (!(json.getValue("stops") instanceof JsonArray array) || array.size() < 2 || array.size() > 5)
      throw new IllegalArgumentException("Use two to five gradient stops");
    final var stops = new ArrayList<MultiStopGradient.Stop>(array.size());
    for (var item : array) {
      if (!(item instanceof JsonObject stop) || !(stop.getValue("position") instanceof Number position))
        throw new IllegalArgumentException("Invalid gradient stop");
      stops.add(new MultiStopGradient.Stop(position.doubleValue(),
        SimpleLinearGradientDTO.parseRgba(stop.getString("colorRGBAString"))));
    }
    if (!(json.getValue("minSignal") instanceof Number minimum) || !(json.getValue("maxSignal") instanceof Number maximum))
      throw new IllegalArgumentException("Missing gradient signal limits");
    return new MultiStopGradientDTO(new MultiStopGradient(32, stops, minimum.doubleValue(), maximum.doubleValue(),
      json.getDouble("gamma", 1.0), SimpleLinearGradientDTO.readCurve(json),
      SimpleLinearGradient.validateCurveMode(json.getValue("curveMode")), json.getBoolean("transparentBelowLower", false)));
  }

  @Override
  public @NotNull MultiStopGradient toEntity() {
    return new MultiStopGradient(32, stops.stream().map(stop -> new MultiStopGradient.Stop(
      stop.position(), SimpleLinearGradientDTO.parseRgba(stop.colorRGBAString()))).toList(), minSignal, maxSignal,
      gamma, curve, curveMode, transparentBelowLower);
  }
}
