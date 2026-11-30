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

package ru.itmo.ctlab.hict.hict_library.visualization;

import lombok.Getter;
import lombok.RequiredArgsConstructor;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.ChunkedFile;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.MatrixQueries;
import ru.itmo.ctlab.hict.hict_library.nativeprocessing.NativeProcessingService;
import ru.itmo.ctlab.hict.hict_library.visualization.colormap.gradient.SimpleLinearGradient;
import ru.itmo.ctlab.hict.hict_library.visualization.colormap.Colormap;

import java.awt.*;
import java.awt.image.*;
import java.util.Arrays;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.DoubleStream;

@RequiredArgsConstructor
@Getter
public class TileVisualizationProcessor {
  private final @NotNull ChunkedFile chunkedFile;

  protected DoubleStream applyCoolerWeightsToRow(final DoubleStream rowStream, final double rowWeight, final double @Nullable [] columnWeights) {
    var doubleStream = rowStream;
    if (rowWeight != 1.0) {
      doubleStream = doubleStream.map(signal -> signal * rowWeight);
    }

    if (columnWeights != null) {
      final var atomicColumnIndex = new AtomicInteger();
      doubleStream = doubleStream.sequential().map(signal -> signal * columnWeights[atomicColumnIndex.getAndIncrement()]);
    }
    return doubleStream;
  }

  public @NotNull TileWithWeights applyWeightsToTile(final @NotNull RawTileWithWeights rawTile) {
    final var rowCount = rawTile.values().length;
    final var columnCount = (rawTile.values().length > 0) ? (rawTile.values()[0].length) : 0;
    final var rawValues = rawTile.values();
    final double[] rowWeights;
    final double[] colWeights;
    if (rawTile.rowWeights() != null) {
      rowWeights = rawTile.rowWeights();
    } else {
      rowWeights = new double[rowCount];
      Arrays.fill(rowWeights, 1.0d);
    }
    if (rawTile.columnWeights() != null) {
      colWeights = rawTile.columnWeights();
    } else {
      colWeights = new double[columnCount];
      Arrays.fill(colWeights, 1.0d);
    }
    final var weightedValues = new double[rowCount][];
    try (final var pool = Executors.newFixedThreadPool(this.chunkedFile.getParallelThreadCount().get())) {
      for (int i = 0; i < rowCount; ++i) {
        final var rowIndex = i;
        pool.submit(() -> {
          final var rawRow = rawValues[rowIndex];
          final var wRow = new double[columnCount];
          for (int j = 0; j < columnCount; j++) {
            wRow[j] = rawRow[j] * rowWeights[rowIndex] * colWeights[j];
          }
          weightedValues[rowIndex] = wRow;
        });
      }
    }
    return new TileWithWeights(
      weightedValues,
      rowWeights,
      colWeights
    );
  }

  public TileWithWeights processTile(final @NotNull MatrixQueries.MatrixWithWeights rawTile, final @NotNull SimpleVisualizationOptions visualizationOptions) {
    return processTile(rawTile, visualizationOptions, null);
  }

  public double @NotNull [][] prepareSignalMatrix(final @NotNull MatrixQueries.MatrixWithWeights rawTile,
                                                  final @NotNull SimpleVisualizationOptions visualizationOptions) {
    final var input = rawTile.matrix();
    final var rowWeights = rawTile.rowWeights();
    final var columnWeights = rawTile.colWeights();
    final var rowCount = input.rows();
    final var columnCount = input.cols();
    final var baseSignal = new double[rowCount][columnCount];
    final var resolutionScalingCoeffs = this.chunkedFile.getResolutionScalingCoefficient();
    final var resolutionLinearScalingCoeffs = this.chunkedFile.getResolutionLinearScalingCoefficient();
    final var resolutionScalingCoeff = resolutionScalingCoeffs[rawTile.resolutionDescriptor().getResolutionOrderInArray()];
    final var resolutionLinearScalingCoeff = resolutionLinearScalingCoeffs[rawTile.resolutionDescriptor().getResolutionOrderInArray()];
    final var pre = visualizationOptions.getLnPreLogBase();

    final var nativeBaseSignal = NativeProcessingService.getInstance().tryPrepareBaseSignalMatrix(
      rawTile,
      pre,
      resolutionScalingCoeff,
      resolutionLinearScalingCoeff,
      visualizationOptions.isResolutionScaling(),
      visualizationOptions.isResolutionLinearScaling(),
      visualizationOptions.isApplyCoolerWeights(),
      visualizationOptions.getCoolerWeightsNaNPolicy()
    );
    if (nativeBaseSignal != null) {
      return nativeBaseSignal;
    }

    for (int rowIndex = 0; rowIndex < rowCount; ++rowIndex) {
      final var rowWeight = sanitizeCoolerWeight(
        (rowWeights != null) ? rowWeights[rowIndex] : 1.0d,
        visualizationOptions.getCoolerWeightsNaNPolicy()
      );
      final var resultRow = baseSignal[rowIndex];
      for (int colIndex = 0; colIndex < columnCount; ++colIndex) {
        var signal = input.getAsDouble(rowIndex, colIndex);
        if (!Double.isFinite(signal) || signal < 0.0d) {
          signal = 0.0d;
        }
        if (pre > 0) {
          signal = Math.log1p(signal) / pre;
        }
        if (visualizationOptions.isResolutionScaling()) {
          signal *= resolutionScalingCoeff;
        }
        if (visualizationOptions.isResolutionLinearScaling()) {
          signal *= resolutionLinearScalingCoeff;
        }
        if (visualizationOptions.isApplyCoolerWeights()) {
          final var columnWeight = sanitizeCoolerWeight(
            (columnWeights != null && colIndex < columnWeights.length) ? columnWeights[colIndex] : 1.0d,
            visualizationOptions.getCoolerWeightsNaNPolicy()
          );
          signal *= rowWeight * columnWeight;
        }
        resultRow[colIndex] = Double.isFinite(signal) ? signal : 0.0d;
      }
    }
    return baseSignal;
  }

  public static double sanitizeCoolerWeight(final double weight,
                                            final @NotNull CoolerWeightsNaNPolicy policy) {
    return policy.sanitize(weight);
  }

  public TileWithWeights processTile(final @NotNull MatrixQueries.MatrixWithWeights rawTile,
                                     final @NotNull SimpleVisualizationOptions visualizationOptions,
                                     final @Nullable DistanceExpectedNormalizer.DiagonalProfile expectedProfile) {
    return processTile(rawTile, visualizationOptions, expectedProfile, false);
  }

  /** Numeric display signal, preserving undefined O/E as NaN rather than measured zero. */
  public TileWithWeights processDisplaySignal(final @NotNull MatrixQueries.MatrixWithWeights rawTile,
                                              final @NotNull SimpleVisualizationOptions options,
                                              final @Nullable DistanceExpectedNormalizer.DiagonalProfile expectedProfile) {
    return processTile(rawTile, options, expectedProfile, true);
  }

  private TileWithWeights processTile(final @NotNull MatrixQueries.MatrixWithWeights rawTile,
                                     final @NotNull SimpleVisualizationOptions visualizationOptions,
                                     final @Nullable DistanceExpectedNormalizer.DiagonalProfile expectedProfile,
                                     final boolean maskUndefinedRatios) {
    final var rowWeights = rawTile.rowWeights();
    final var columnWeights = rawTile.colWeights();
    final var rowCount = rawTile.matrix().rows();
    final var columnCount = rawTile.matrix().cols();
    final var baseSignal = prepareSignalMatrix(rawTile, visualizationOptions);
    final var post = visualizationOptions.getLnPostLogBase();
    final var validRowCount = resolveActualLength(
      rawTile.startRowIncl(),
      rawTile.endRowExcl(),
      rowCount
    );
    final var validColumnCount = resolveActualLength(
      rawTile.startColIncl(),
      rawTile.endColExcl(),
      columnCount
    );
    final double[][] transformedSignal;
    if (validRowCount == rowCount && validColumnCount == columnCount) {
      transformedSignal = DistanceExpectedNormalizer.transformSignal(
        baseSignal,
        rawTile.startRowIncl(),
        rawTile.startColIncl(),
        visualizationOptions.getSignalDisplayMode(),
        expectedProfile,
        maskUndefinedRatios
      );
    } else {
      final var croppedSignal = cropTopLeftWindow(
        baseSignal,
        validRowCount,
        validColumnCount
      );
      final var transformedCroppedSignal = DistanceExpectedNormalizer.transformSignal(
        croppedSignal,
        rawTile.startRowIncl(),
        rawTile.startColIncl(),
        visualizationOptions.getSignalDisplayMode(),
        expectedProfile,
        maskUndefinedRatios
      );
      transformedSignal = restoreTopLeftWindow(
        transformedCroppedSignal,
        rowCount,
        columnCount
      );
    }
    if (post > 0 && visualizationOptions.getSignalDisplayMode() != SignalDisplayMode.OBSERVED_OVER_EXPECTED) {
      if (!NativeProcessingService.getInstance().tryApplyPostLogInPlace(transformedSignal, post)) {
        for (int rowIndex = 0; rowIndex < rowCount; ++rowIndex) {
          final var row = transformedSignal[rowIndex];
          for (int colIndex = 0; colIndex < columnCount; ++colIndex) {
            final var value = row[colIndex];
            row[colIndex] = Double.isFinite(value) && value > 0.0d
              ? (Math.log1p(value) / post)
              : 0.0d;
          }
        }
      }
    }
    return new TileWithWeights(transformedSignal, rowWeights, columnWeights);
  }

  static int resolveActualLength(final long startIncl,
                                 final long endExcl,
                                 final int paddedLength) {
    final var actualLength = Math.max(0L, endExcl - startIncl);
    return (int) Math.max(0L, Math.min(actualLength, paddedLength));
  }

  static double[][] cropTopLeftWindow(final double[][] source,
                                      final int rowCount,
                                      final int columnCount) {
    final var safeRowCount = Math.max(0, Math.min(rowCount, source.length));
    final var result = new double[safeRowCount][columnCount];
    for (int rowIndex = 0; rowIndex < safeRowCount; rowIndex++) {
      final var sourceRow = source[rowIndex];
      final var safeColumnCount = Math.max(
        0,
        Math.min(columnCount, sourceRow.length)
      );
      System.arraycopy(sourceRow, 0, result[rowIndex], 0, safeColumnCount);
    }
    return result;
  }

  static double[][] restoreTopLeftWindow(final double[][] source,
                                         final int rowCount,
                                         final int columnCount) {
    final var result = new double[rowCount][columnCount];
    final var safeRowCount = Math.max(0, Math.min(rowCount, source.length));
    for (int rowIndex = 0; rowIndex < safeRowCount; rowIndex++) {
      final var sourceRow = source[rowIndex];
      final var safeColumnCount = Math.max(
        0,
        Math.min(columnCount, sourceRow.length)
      );
      System.arraycopy(sourceRow, 0, result[rowIndex], 0, safeColumnCount);
    }
    return result;
  }

  public @NotNull BufferedImage visualizeTile(final @NotNull MatrixQueries.MatrixWithWeights rawTile, final @NotNull SimpleVisualizationOptions options) {
    return visualizeTile(rawTile, options, null);
  }

  public @NotNull BufferedImage visualizeTile(final @NotNull MatrixQueries.MatrixWithWeights rawTile,
                                              final @NotNull SimpleVisualizationOptions options,
                                              final @Nullable DistanceExpectedNormalizer.DiagonalProfile expectedProfile) {
    return visualizeTile(rawTile, options, expectedProfile, null);
  }

  public @NotNull BufferedImage visualizeTile(final @NotNull MatrixQueries.MatrixWithWeights rawTile,
                                              final @NotNull SimpleVisualizationOptions options,
                                              final @Nullable DistanceExpectedNormalizer.DiagonalProfile expectedProfile,
                                              final @Nullable java.util.function.Consumer<double[][]> signalObserver) {
    final var normalized = processDisplaySignal(rawTile, options, expectedProfile);
    if (signalObserver != null) signalObserver.accept(normalized.values());
    final var colormap = options.getColormap();
    if (colormap instanceof SimpleLinearGradient gradient && gradient.getPalette() == null) {
      if (options.getSignalDisplayMode() == SignalDisplayMode.OBSERVED_OVER_EXPECTED) {
        return createTileImage(mapObservedOverExpectedRgba(normalized.values(), gradient), rawTile);
      }
      final var nativeRgbaValues = NativeProcessingService.getInstance().tryMapLinearGradientRgba(
        normalized.values(),
        gradient
      );
      if (nativeRgbaValues != null) {
        return createTileImage(nativeRgbaValues, rawTile);
      }
    }
    return createTileImage(mapJavaRgba(normalized.values(), colormap), rawTile);
  }

  private static BufferedImage createTileImage(byte[] rgba, MatrixQueries.MatrixWithWeights tile) {
    var coverage = tile.computedCells();
    if (coverage != null) {
      for (int offset = coverage.nextClearBit(0); offset < rgba.length / 4; offset = coverage.nextClearBit(offset + 1)) {
        rgba[4 * offset + 3] = 0;
      }
    }
    return createRgbaImage(rgba, tile.matrix().cols(), tile.matrix().rows());
  }

  static byte[] mapObservedOverExpectedRgba(double[][] ratios, SimpleLinearGradient gradient) {
    final int columns = ratios.length == 0 ? 0 : ratios[0].length;
    final byte[] rgba = new byte[Math.multiplyExact(Math.multiplyExact(ratios.length, columns), 4)];
    int offset = 0;
    for (final double[] row : ratios) {
      for (final double ratio : row) {
        final int argb = ru.itmo.ctlab.hict.hict_library.visualization.colormap.gradient.ObservedExpectedPalette.argb(
          ratio, gradient.getMinSignal(), gradient.getMaxSignal(), gradient.getStartColor(), gradient.getEndColor());
        rgba[offset++] = (byte) (argb >> 16);
        rgba[offset++] = (byte) (argb >> 8);
        rgba[offset++] = (byte) argb;
        rgba[offset++] = (byte) (argb >>> 24);
      }
    }
    return rgba;
  }

  /** Preserve the colormap's exact channel/alpha semantics without per-pixel streams or boxed bytes. */
  static byte[] mapJavaRgba(double[][] values, Colormap colormap) {
    final int rows = values.length;
    final int columns = rows == 0 ? 0 : values[0].length;
    final byte[] rgba = new byte[Math.multiplyExact(Math.multiplyExact(rows, columns), 4)];
    int offset = 0;
    for (final double[] row : values) {
      if (row.length != columns) throw new IllegalArgumentException("Tile rows must have equal lengths");
      for (final double value : row) {
        final Color color = colormap.mapSignal(value);
        rgba[offset++] = (byte) color.getRed();
        rgba[offset++] = (byte) color.getGreen();
        rgba[offset++] = (byte) color.getBlue();
        rgba[offset++] = (byte) color.getAlpha();
      }
    }
    return rgba;
  }

  private static @NotNull BufferedImage createRgbaImage(final byte @NotNull [] rgbValues,
                                                        final int columnCount,
                                                        final int rowCount) {
    final DataBuffer buffer = new DataBufferByte(rgbValues, rgbValues.length);

    final WritableRaster raster = Raster.createInterleavedRaster(buffer, columnCount, rowCount, 4 * columnCount, 4, new int[]{0, 1, 2, 3}, null);
    final ColorModel cm = new ComponentColorModel(ColorModel.getRGBdefault().getColorSpace(), true, false, Transparency.TRANSLUCENT, DataBuffer.TYPE_BYTE);
    // Both colormap paths emit straight (not alpha-premultiplied) RGBA.
    // A mismatched flag makes BufferedImage unpremultiply every pixel, which
    // both changes translucent colours and adds a full raster conversion.
    return new BufferedImage(cm, raster, false, null);
  }
}
