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

package ru.itmo.ctlab.hict.hict_library.visualization.colormap.gradient;

import lombok.Getter;
import org.jetbrains.annotations.NotNull;
import ru.itmo.ctlab.hict.hict_library.visualization.colormap.DoubleColormap;

import java.awt.Color;
import java.util.List;
import java.util.Objects;
import java.util.function.DoubleUnaryOperator;

@Getter
public final class MultiStopGradient extends DoubleColormap {
  private static final Color TRANSPARENT = new Color(0, 0, 0, 0);

  public record Stop(double position, Color color) {
    public Stop {
      if (!(position >= 0 && position <= 1)) throw new IllegalArgumentException("Invalid gradient stop position");
      Objects.requireNonNull(color, "Missing gradient stop color");
    }
  }

  private final List<Stop> stops;
  private final double minSignal;
  private final double maxSignal;
  private final double gamma;
  private final List<Double> curve;
  private final String curveMode;
  private final boolean transparentBelowLower;
  private final DoubleUnaryOperator transfer;

  public MultiStopGradient(int bitDepth, List<Stop> stops, double minSignal, double maxSignal,
                           double gamma, List<Double> curve, String curveMode, boolean transparentBelowLower) {
    super(bitDepth);
    if (!Double.isFinite(minSignal) || !Double.isFinite(maxSignal - minSignal) || maxSignal <= minSignal) {
      throw new IllegalArgumentException("Signal range must be finite and positive");
    }
    this.stops = List.copyOf(stops);
    if (stops.size() < 2 || stops.size() > 5) throw new IllegalArgumentException("Use two to five gradient stops");
    double previous = -1;
    for (var stop : this.stops) {
      if (stop.position() <= previous) throw new IllegalArgumentException("Gradient stops must be in increasing order");
      previous = stop.position();
    }
    SimpleLinearGradient.validateGamma(gamma);
    this.minSignal = minSignal;
    this.maxSignal = maxSignal;
    this.gamma = gamma;
    this.curve = SimpleLinearGradient.validateCurve(curve);
    this.curveMode = SimpleLinearGradient.validateCurveMode(curveMode);
    this.transparentBelowLower = transparentBelowLower;
    transfer = SimpleLinearGradient.prepareTransfer(gamma, this.curve, this.curveMode);
  }

  public static MultiStopGradient black() {
    return new MultiStopGradient(8, List.of(new Stop(0, TRANSPARENT), new Stop(1, Color.BLACK)),
      0, 1, 1, null, null, true);
  }

  public static MultiStopGradient blueYellowRed(double minimumIdentity) {
    return new MultiStopGradient(8, List.of(new Stop(0, new Color(0x2c7bb6)),
      new Stop(0.5, new Color(0xffffbf)), new Stop(1, new Color(0xd7191c))),
      minimumIdentity, 100, 1, null, null, true);
  }

  @Override
  public @NotNull Color mapSignal(double signal) {
    if (!Double.isFinite(signal) || (transparentBelowLower && signal < minSignal)) return TRANSPARENT;
    final double linear = Math.clamp((signal - minSignal) / (maxSignal - minSignal), 0, 1);
    return colorAt(stops, transfer.applyAsDouble(linear));
  }

  public static Color colorAt(List<Stop> stops, double position) {
    var left = stops.getFirst();
    if (position <= left.position()) return left.color();
    for (int i = 1; i < stops.size(); i++) {
      final var right = stops.get(i);
      if (position <= right.position()) {
        final double mix = (position - left.position()) / (right.position() - left.position());
        final Color a = left.color(), b = right.color();
        return new Color(blend(a.getRed(), b.getRed(), mix), blend(a.getGreen(), b.getGreen(), mix),
          blend(a.getBlue(), b.getBlue(), mix), blend(a.getAlpha(), b.getAlpha(), mix));
      }
      left = right;
    }
    return left.color();
  }

  private static int blend(int a, int b, double mix) {
    return (int) Math.round(a + (b - a) * mix);
  }
}
