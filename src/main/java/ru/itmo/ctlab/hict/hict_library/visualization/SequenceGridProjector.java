package ru.itmo.ctlab.hict.hict_library.visualization;

import ru.itmo.ctlab.hict.hict_library.assembly.AssemblyBinGrid;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.ChunkedFile;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.MatrixQueries.MatrixWithWeights;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.resolution.ResolutionDescriptor;
import ru.itmo.ctlab.hict.hict_library.domain.BinCoordinateMapper;
import ru.itmo.ctlab.hict.hict_library.domain.ContigDirection;
import ru.itmo.ctlab.hict.hict_library.domain.QueryLengthUnit;
import ru.itmo.ctlab.hict.hict_library.trees.ContigTree;

import java.awt.image.BufferedImage;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.function.BooleanSupplier;
import java.util.function.BiFunction;
import java.util.function.Function;

/** Draw native cell colors on a uniform one-base grid without interpolating contact values. */
public final class SequenceGridProjector {
  public static final int MAX_EDGE = 1024;
  private static final long MAX_NATIVE_CELLS = (long) MAX_EDGE * MAX_EDGE;
  private SequenceGridProjector() {}

  public static Projection prepare(ChunkedFile file, ResolutionDescriptor resolution,
                                   long rowStartBp, long rowEndBp, long colStartBp, long colEndBp,
                                   BooleanSupplier cancelled) {
    checkCancelled(cancelled);
    final int rows = edge(rowStartBp, rowEndBp), cols = edge(colStartBp, colEndBp);
    final var lock = file.getContigTree().getRootLock().readLock();
    lock.lock();
    try {
      final var rowAxis = axis(file, resolution, rowStartBp, rows, cancelled);
      final var colAxis = rowStartBp == colStartBp && rows == cols ? rowAxis
        : axis(file, resolution, colStartBp, cols, cancelled);
      return prepareWindow(file, resolution, rowAxis, colAxis, rowStartBp, colStartBp, cancelled);
    } finally {
      lock.unlock();
    }
  }

  /**
   * Paint a layer with its own assembly in the display assembly's base grid.
   * Each continuous native run is read separately, so a scaffold junction
   * never reads the unshown interval between distant native bins.
   */
  public static BufferedImage renderProjected(
    ChunkedFile display, ChunkedFile file, AssemblyBinGrid nativeGrid, ResolutionDescriptor resolution,
    long rowStartBp, long rowEndBp, long colStartBp, long colEndBp, BooleanSupplier cancelled,
    Function<Projection, BufferedImage> renderer
  ) {
    checkCancelled(cancelled);
    final int rows = edge(rowStartBp, rowEndBp), cols = edge(colStartBp, colEndBp);
    final List<Run> rowRuns, colRuns;
    final var displayLock = display.getContigTree().getRootLock().readLock();
    displayLock.lock();
    try {
      rowRuns = referenceRuns(display, nativeGrid, rowStartBp, rows, cancelled);
      colRuns = rowStartBp == colStartBp && rows == cols ? rowRuns
        : referenceRuns(display, nativeGrid, colStartBp, cols, cancelled);
    } finally {
      displayLock.unlock();
    }
    final var output = new BufferedImage(cols, rows, BufferedImage.TYPE_INT_ARGB);
    final var sourceLock = file.getContigTree().getRootLock().readLock();
    sourceLock.lock();
    try {
      for (var row : rowRuns) {
        for (var col : colRuns) {
          final var window = prepareWindow(file, resolution, row.axis, col.axis,
            Math.addExact(rowStartBp, row.offset), Math.addExact(colStartBp, col.offset), cancelled);
          final var image = renderer.apply(window);
          final int width = image.getWidth(), height = image.getHeight();
          output.setRGB(col.offset, row.offset, width, height,
            image.getRGB(0, 0, width, height, null, 0, width), 0, width);
        }
      }
      return output;
    } finally {
      sourceLock.unlock();
    }
  }

  private static Projection prepareWindow(ChunkedFile file, ResolutionDescriptor resolution, Axis rows, Axis cols,
                                          long rowStartBp, long colStartBp, BooleanSupplier cancelled) {
    final int height = rows.bins.length, width = cols.bins.length;
    if (rows.first < 0 || cols.first < 0)
      return new Projection(null, new int[height], new int[width], height, width, rowStartBp, colStartBp, cancelled);
    final long nativeRows = Math.addExact(Math.subtractExact(rows.last, rows.first), 1);
    final long nativeCols = Math.addExact(Math.subtractExact(cols.last, cols.first), 1);
    if (nativeRows > MAX_NATIVE_CELLS || nativeCols > MAX_NATIVE_CELLS / nativeRows)
      throw new IllegalArgumentException("Sequence tile spans too many native bins; choose a coarser matrix resolution");
    checkCancelled(cancelled);
    final var matrix = file.matrixQueries().getSubmatrix(resolution, rows.first, cols.first,
      Math.addExact(rows.last, 1), Math.addExact(cols.last, 1), false, file.hasComputedSequenceCoverage());
    return new Projection(matrix, relative(rows), relative(cols), height, width, rowStartBp, colStartBp, cancelled);
  }

  private static List<Run> referenceRuns(
    ChunkedFile display, AssemblyBinGrid nativeGrid, long startBp, int length, BooleanSupplier cancelled
  ) {
    final var bins = new long[length];
    Arrays.fill(bins, -1);
    final var bp = ResolutionDescriptor.fromResolutionOrder(0);
    final var tree = display.getContigTree();
    final long start = Math.max(0, startBp);
    final long end = Math.min(tree.getLengthInUnits(QueryLengthUnit.BASE_PAIRS, bp), Math.addExact(startBp, length));
    if (end <= start) return List.of();
    final var exposed = tree.expose(bp, start, end, QueryLengthUnit.BASE_PAIRS);
    final long[] offset = {exposed.less() == null ? 0
      : exposed.less().getSubtreeLengthInUnits(QueryLengthUnit.BASE_PAIRS, bp)};
    ContigTree.Node.traverseNode(exposed.segment(), node -> {
      checkCancelled(cancelled);
      final var contig = node.getContigDescriptor();
      final long limit = Math.addExact(offset[0], contig.getLengthBp());
      final boolean reversed = node.getTrueDirection() == ContigDirection.REVERSED;
      final var name = contig.getContigNameInSourceFASTA();
      for (long position = Math.max(start, offset[0]); position < Math.min(end, limit); position++) {
        final long local = reversed ? limit - position - 1 : position - offset[0];
        final long sourceBp = Math.addExact(contig.getOffsetInSourceFASTA(), local);
        bins[Math.toIntExact(position - startBp)] = nativeGrid.pixelForSourceBase(name, sourceBp);
      }
      offset[0] = limit;
    });
    final var runs = new ArrayList<Run>();
    for (int i = 0; i < length;) {
      if (bins[i] < 0) {
        i++;
        continue;
      }
      final int first = i++;
      long min = bins[first], max = bins[first];
      while (i < length && bins[i] >= 0 && Math.abs(bins[i] - bins[i - 1]) <= 1) {
        min = Math.min(min, bins[i]);
        max = Math.max(max, bins[i++]);
      }
      runs.add(new Run(first, new Axis(Arrays.copyOfRange(bins, first, i), min, max)));
    }
    return runs;
  }

  private static int edge(long start, long end) {
    final long length = Math.subtractExact(end, start);
    if (length < 1 || length > MAX_EDGE)
      throw new IllegalArgumentException("Sequence tile edges must be between 1 and " + MAX_EDGE + " bases");
    return (int) length;
  }

  private static Axis axis(ChunkedFile file, ResolutionDescriptor resolution, long startBp, int length,
                           BooleanSupplier cancelled) {
    final var bins = new long[length];
    Arrays.fill(bins, -1L);
    final var bp = ResolutionDescriptor.fromResolutionOrder(0);
    final var tree = file.getContigTree();
    final long total = tree.getLengthInUnits(QueryLengthUnit.BASE_PAIRS, bp);
    final long start = Math.max(0, startBp), end = Math.min(total, Math.addExact(startBp, length));
    if (end <= start) return new Axis(bins, -1, -1);
    final var exposed = tree.expose(bp, start, end, QueryLengthUnit.BASE_PAIRS);
    final long[] offset = {
      exposed.less() == null ? 0 : exposed.less().getSubtreeLengthInUnits(QueryLengthUnit.BASE_PAIRS, bp),
      exposed.less() == null ? 0 : exposed.less().getSubtreeLengthInUnits(QueryLengthUnit.BINS, resolution)
    };
    final int order = resolution.getResolutionOrderInArray();
    final long nativeBp = file.getResolutions()[order];
    ContigTree.Node.traverseNode(exposed.segment(), node -> {
      checkCancelled(cancelled);
      final var descriptor = node.getContigDescriptor();
      final long contigEnd = Math.addExact(offset[0], descriptor.getLengthBp());
      final long count = descriptor.getLengthInUnits(QueryLengthUnit.BINS, resolution);
      if (count > 0) {
        final long origin = file.firstOwnedBinOffset(descriptor, order);
        final boolean reversed = node.getTrueDirection() == ContigDirection.REVERSED;
        for (long position = Math.max(start, offset[0]); position < Math.min(end, contigEnd); position++) {
          if ((position & 63) == 0) checkCancelled(cancelled);
          final long local = BinCoordinateMapper.bpToBin(position - offset[0], descriptor.getLengthBp(),
            count, nativeBp, origin, reversed);
          bins[Math.toIntExact(position - startBp)] = Math.addExact(offset[1], local);
        }
      }
      offset[0] = contigEnd;
      offset[1] = Math.addExact(offset[1], count);
    });
    long first = Long.MAX_VALUE, last = -1;
    for (long bin : bins) if (bin >= 0) { first = Math.min(first, bin); last = Math.max(last, bin); }
    return new Axis(bins, last < 0 ? -1 : first, last);
  }

  private static int[] relative(Axis axis) {
    final var indices = new int[axis.bins.length];
    for (int i = 0; i < indices.length; i++)
      indices[i] = axis.bins[i] < 0 ? -1 : Math.toIntExact(axis.bins[i] - axis.first);
    return indices;
  }

  private record Axis(long[] bins, long first, long last) {}
  private record Run(int offset, Axis axis) {}

  public static final class Projection {
    private final MatrixWithWeights nativeMatrix;
    private final int[] rows, cols;
    private final int height, width;
    private final long rowStartBp, colStartBp;
    private final BooleanSupplier cancelled;

    private Projection(MatrixWithWeights nativeMatrix, int[] rows, int[] cols, int height, int width,
                       long rowStartBp, long colStartBp, BooleanSupplier cancelled) {
      this.nativeMatrix = nativeMatrix;
      this.rows = rows;
      this.cols = cols;
      this.height = height;
      this.width = width;
      this.rowStartBp = rowStartBp;
      this.colStartBp = colStartBp;
      this.cancelled = cancelled;
    }

    /** The renderer receives real native bin coordinates and weights, never one-base pseudo counts. */
    public BufferedImage render(Function<MatrixWithWeights, BufferedImage> renderer) {
      return render((matrix, upper) -> renderer.apply(matrix), false);
    }

    /** Keep upper/lower source choices correct even inside a single native diagonal cell. */
    public BufferedImage renderTriangles(BiFunction<MatrixWithWeights, Boolean, BufferedImage> renderer) {
      return render(renderer, true);
    }

    private BufferedImage render(BiFunction<MatrixWithWeights, Boolean, BufferedImage> renderer, boolean splitTriangles) {
      checkCancelled(cancelled);
      final var result = new BufferedImage(width, height, BufferedImage.TYPE_INT_ARGB);
      if (nativeMatrix == null) return result;
      final boolean hasUpper = rowStartBp <= Math.addExact(colStartBp, width - 1L);
      final boolean hasLower = Math.addExact(rowStartBp, height - 1L) > colStartBp;
      final var first = renderer.apply(nativeMatrix, !splitTriangles || hasUpper);
      checkCancelled(cancelled);
      final var second = splitTriangles && hasUpper && hasLower ? renderer.apply(nativeMatrix, false) : first;
      for (var image : new BufferedImage[]{first, second}) {
        if (image.getWidth() != nativeMatrix.matrix().cols() || image.getHeight() != nativeMatrix.matrix().rows())
          throw new IllegalArgumentException("Native renderer returned inconsistent tile dimensions");
      }
      final var output = new int[width * height];
      final var firstRow = new int[width];
      final var secondRow = first == second ? firstRow : new int[width];
      int renderedRow = -1;
      for (int row = 0; row < height; row++) {
        if ((row & 31) == 0) checkCancelled(cancelled);
        final int nativeRow = rows[row];
        if (nativeRow < 0) continue;
        if (nativeRow != renderedRow) {
          copyNativeColors(first, nativeRow, firstRow);
          if (first != second) copyNativeColors(second, nativeRow, secondRow);
          renderedRow = nativeRow;
        }
        final int lowerWidth = first == second ? 0
          : (int) Math.max(0L, Math.min(width, Math.addExact(rowStartBp, row) - colStartBp));
        final int offset = row * width;
        System.arraycopy(secondRow, 0, output, offset, lowerWidth);
        System.arraycopy(firstRow, lowerWidth, output, offset + lowerWidth, width - lowerWidth);
      }
      checkCancelled(cancelled);
      result.setRGB(0, 0, width, height, output, 0, width);
      return result;
    }

    private void copyNativeColors(BufferedImage image, int row, int[] colors) {
      int previousCol = -2;
      int color = 0;
      for (int i = 0; i < cols.length; i++) {
        final int nativeCol = cols[i];
        if (nativeCol != previousCol) {
          color = nativeCol < 0 ? 0 : image.getRGB(nativeCol, row);
          previousCol = nativeCol;
        }
        colors[i] = color;
      }
    }
  }

  private static void checkCancelled(BooleanSupplier cancelled) {
    if (cancelled.getAsBoolean() || Thread.currentThread().isInterrupted())
      throw new CancellationException("Sequence tile is obsolete");
  }
}
