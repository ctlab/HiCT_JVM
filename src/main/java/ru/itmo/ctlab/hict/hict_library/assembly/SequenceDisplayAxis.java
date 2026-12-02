package ru.itmo.ctlab.hict.hict_library.assembly;

import ru.itmo.ctlab.hict.hict_library.chunkedfile.resolution.ResolutionDescriptor;
import ru.itmo.ctlab.hict.hict_library.domain.ContigDescriptor;
import ru.itmo.ctlab.hict.hict_library.domain.ContigDirection;
import ru.itmo.ctlab.hict.hict_library.domain.QueryLengthUnit;
import ru.itmo.ctlab.hict.hict_library.trees.ContigTree;

import java.util.ArrayList;
import java.util.List;

/** Base positions of contigs visible on the finest native contact grid. */
public final class SequenceDisplayAxis {
  private static final ResolutionDescriptor FINEST = ResolutionDescriptor.fromResolutionOrder(1);

  public record Span(ContigDescriptor contig, ContigDirection direction, long assemblyStart,
                     long displayStart, long firstBin) {
    public long assemblyEnd() { return Math.addExact(assemblyStart, contig.getLengthBp()); }
    public long displayEnd() { return Math.addExact(displayStart, contig.getLengthBp()); }

    public AssemblySequenceSnapshot.Fragment fragment() {
      return new AssemblySequenceSnapshot.Fragment(contig.getContigNameInSourceFASTA(),
        contig.getOffsetInSourceFASTA(), Math.addExact(contig.getOffsetInSourceFASTA(), contig.getLengthBp()),
        direction == ContigDirection.REVERSED);
    }
  }

  private final List<Span> spans;
  private final long assemblyLength;
  private volatile AssemblySequenceSnapshot sequence;

  public SequenceDisplayAxis(ContigTree.Node root, ResolutionDescriptor sourceResolution) {
    final var visible = new ArrayList<Span>();
    final long[] offset = {0, 0, 0};
    ContigTree.Node.traverseNode(root, node -> {
      var contig = node.getContigDescriptor();
      if (isVisible(contig)) {
        visible.add(new Span(contig, node.getTrueDirection(), offset[0], offset[1], offset[2]));
        offset[1] = Math.addExact(offset[1], contig.getLengthBp());
      }
      offset[0] = Math.addExact(offset[0], contig.getLengthBp());
      offset[2] = Math.addExact(offset[2], contig.getLengthInUnits(QueryLengthUnit.BINS, sourceResolution));
    });
    spans = List.copyOf(visible);
    assemblyLength = offset[0];
  }

  public static boolean isVisible(ContigDescriptor contig) {
    return contig.getLengthInUnits(QueryLengthUnit.PIXELS, FINEST) > 0 && !contig.getAtus().get(1).isEmpty();
  }

  public long assemblyLength() { return assemblyLength; }
  public long length() { return spans.isEmpty() ? 0 : spans.getLast().displayEnd(); }

  /** An omitted interval collapses to a single boundary on the display. */
  public long displayBefore(long bp) {
    int index = firstEndingAfter(bp, true);
    if (index == spans.size()) return length();
    var span = spans.get(index);
    return Math.addExact(span.displayStart(), Math.max(0, bp - span.assemblyStart()));
  }

  public List<Span> overlapping(long start, long end) {
    int first = firstEndingAfter(start, false);
    int limit = first;
    while (limit < spans.size() && spans.get(limit).displayStart() < end) limit++;
    return spans.subList(first, limit);
  }

  public AssemblySequenceSnapshot sequence() {
    var cached = sequence;
    if (cached == null) sequence = cached = new AssemblySequenceSnapshot(spans.stream().map(Span::fragment).toList());
    return cached;
  }

  private int firstEndingAfter(long position, boolean assembly) {
    int first = 0, end = spans.size();
    while (first < end) {
      int mid = (first + end) >>> 1;
      var span = spans.get(mid);
      if ((assembly ? span.assemblyEnd() : span.displayEnd()) <= position) first = mid + 1;
      else end = mid;
    }
    return first;
  }
}
