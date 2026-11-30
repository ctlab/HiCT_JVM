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

import io.vertx.core.json.JsonObject;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.ToString;
import org.jetbrains.annotations.NotNull;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.ChunkedFile;
import ru.itmo.ctlab.hict.hict_library.visualization.colormap.gradient.SimpleLinearGradient;

import java.awt.*;
import java.util.Locale;
import java.util.regex.Pattern;

@Getter(AccessLevel.PUBLIC)
@ToString
public class SimpleLinearGradientDTO extends ColormapDTO {
  private static final Pattern RGBA_EXTRACT_PATTERN = Pattern.compile("rgba\\p{Zs}*\\(\\p{Zs}*(?<red>\\d+)\\p{Zs}*,\\p{Zs}*(?<green>\\d+)\\p{Zs}*,\\p{Zs}*(?<blue>\\d+)\\p{Zs}*,\\p{Zs}*(?<alpha>[+-]?\\d+[.,]?\\d*)\\p{Zs}*\\)");
  private final String startColorRGBAString;
  private final double minSignal;
  private final double maxSignal;
  private final String endColorRGBAString;
  @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
  private final Double gamma;
  @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
  private final java.util.List<Double> curve;
  @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
  private final String curveMode;
  @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
  private final String palette;

  public static java.util.List<Double> readCurve(JsonObject json) {
    if (!json.containsKey("curve") || json.getValue("curve") == null) return null;
    if (!(json.getValue("curve") instanceof io.vertx.core.json.JsonArray points))
      throw new IllegalArgumentException("Expected a color curve array");
    if (points.size() > 128) throw new IllegalArgumentException("Too many color curve points");
    final var values = new java.util.ArrayList<Double>();
    for (Object value : points) {
      if (!(value instanceof Number n)) throw new IllegalArgumentException("Invalid color curve coordinate");
      values.add(n.doubleValue());
    }
    return SimpleLinearGradient.validateCurve(values);
  }

  public SimpleLinearGradientDTO(String startColorHEX, String endColorHEX, double minSignal, double maxSignal) {
    this(startColorHEX, endColorHEX, minSignal, maxSignal, 1.0d);
  }

  public SimpleLinearGradientDTO(String startColorHEX, String endColorHEX, double minSignal, double maxSignal, double gamma) {
    this(startColorHEX,endColorHEX,minSignal,maxSignal,gamma,null,null,null);
  }

  private SimpleLinearGradientDTO(String startColorHEX, String endColorHEX, double minSignal, double maxSignal, double gamma,
                                  java.util.List<Double> curve, String curveMode, String palette) {
    super("SimpleLinearGradient");
    this.curve = curve;
    this.curveMode = curveMode;
    this.palette = palette;
    SimpleLinearGradient.validateGamma(gamma);
    this.gamma = gamma == 1.0d ? null : gamma;
    this.startColorRGBAString = startColorHEX;
    this.endColorRGBAString = endColorHEX;
    this.minSignal = minSignal;
    this.maxSignal = maxSignal;
  }

  public static @NotNull SimpleLinearGradientDTO fromEntity(final @NotNull SimpleLinearGradient cmap, final @NotNull ChunkedFile chunkedFile) {
//    final String startHEX = String.format("#%02x%02x%02x%02x", cmap.getStartColor().getRed(), cmap.getStartColor().getGreen(), cmap.getStartColor().getBlue(), cmap.getStartColor().getAlpha());
//    final String endHEX = String.format("#%02x%02x%02x%02x", cmap.getEndColor().getRed(), cmap.getEndColor().getGreen(), cmap.getEndColor().getBlue(), cmap.getEndColor().getAlpha());

    return new SimpleLinearGradientDTO(
      String.format(Locale.US, "rgba(%d,%d,%d,%f)", cmap.getStartColor().getRed(), cmap.getStartColor().getGreen(), cmap.getStartColor().getBlue(), ((double) cmap.getStartColor().getAlpha() / 255.0d)),
      String.format(Locale.US, "rgba(%d,%d,%d,%f)", cmap.getEndColor().getRed(), cmap.getEndColor().getGreen(), cmap.getEndColor().getBlue(), ((double) cmap.getEndColor().getAlpha() / 255.0d)),
      cmap.getMinSignal(),
      cmap.getMaxSignal(), cmap.getGamma(), cmap.getCurve(), cmap.getCurveMode(), cmap.getPalette()
    );
  }

  public static @NotNull SimpleLinearGradientDTO fromJSONObject(final @NotNull JsonObject json) {
    return new SimpleLinearGradientDTO(
      json.getString("startColorRGBAString"),
      json.getString("endColorRGBAString"),
      json.getDouble("minSignal"),
      json.getDouble("maxSignal"), json.getDouble("gamma", 1.0d), readCurve(json),
      SimpleLinearGradient.validateCurveMode(json.getValue("curveMode")), json.getString("palette")
    );
  }

  public @NotNull SimpleLinearGradient toEntity() {
    final var startColorMatcher = RGBA_EXTRACT_PATTERN.matcher(this.startColorRGBAString);
    final var endColorMatcher = RGBA_EXTRACT_PATTERN.matcher(this.endColorRGBAString);
    final var startMatches = startColorMatcher.matches();
    final var endMatches = endColorMatcher.matches();
    assert startMatches : "Wrong start RGBA color?";
    assert endMatches : "Wrong end RGBA color?";
    return new SimpleLinearGradient(
      32,
      new Color(
        Integer.parseInt(startColorMatcher.group("red")),
        Integer.parseInt(startColorMatcher.group("green")),
        Integer.parseInt(startColorMatcher.group("blue")),
        alphaChannel(startColorMatcher.group("alpha"))
      ),
      new Color(
        Integer.parseInt(endColorMatcher.group("red")),
        Integer.parseInt(endColorMatcher.group("green")),
        Integer.parseInt(endColorMatcher.group("blue")),
        alphaChannel(endColorMatcher.group("alpha"))
      ),
      this.minSignal,
      this.maxSignal, this.gamma == null ? 1.0d : this.gamma, this.curve, this.curveMode, this.palette
    );
  }

  private static int alphaChannel(String value) {
    double alpha = Double.parseDouble(value.replace(',', '.'));
    if (!Double.isFinite(alpha) || alpha < 0 || alpha > 1)
      throw new IllegalArgumentException("Colormap alpha must be a finite value between zero and one");
    double scaledAlpha = 255.0d * alpha;
    double nearestByte = Math.rint(scaledAlpha);
    // The API writes six decimal places. Restore bytes within that rounding
    // error while preserving truncation for other fractional alpha values.
    double serializationTolerance = 255.0d * 0.5e-6;
    if (Math.abs(scaledAlpha - nearestByte) <= serializationTolerance + Math.ulp(scaledAlpha))
      return (int) nearestByte;
    return (int) scaledAlpha;
  }
}
