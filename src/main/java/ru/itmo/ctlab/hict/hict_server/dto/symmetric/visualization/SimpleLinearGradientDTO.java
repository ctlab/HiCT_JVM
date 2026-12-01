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
    return new SimpleLinearGradientDTO(
      formatRgba(cmap.getStartColor()), formatRgba(cmap.getEndColor()),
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
    return new SimpleLinearGradient(32, parseRgba(startColorRGBAString), parseRgba(endColorRGBAString),
      minSignal, maxSignal, gamma == null ? 1.0d : gamma, curve, curveMode, palette);
  }

  static String formatRgba(Color color) {
    return String.format(Locale.US, "rgba(%d,%d,%d,%f)", color.getRed(), color.getGreen(), color.getBlue(),
      color.getAlpha() / 255.0d);
  }

  static Color parseRgba(String value) {
    if (value == null) throw new IllegalArgumentException("Missing RGBA color");
    final var rgba = RGBA_EXTRACT_PATTERN.matcher(value);
    if (!rgba.matches()) throw new IllegalArgumentException("Invalid RGBA color");
    return new Color(Integer.parseInt(rgba.group("red")), Integer.parseInt(rgba.group("green")),
      Integer.parseInt(rgba.group("blue")), alphaChannel(rgba.group("alpha")));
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
