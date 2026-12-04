package ru.itmo.ctlab.hict.hict_server.handlers.conversion;

import ru.itmo.ctlab.hict.hict_library.assembly.AlignmentDetail;
import ru.itmo.ctlab.hict.hict_library.assembly.FASTAProcessor;
import ru.itmo.ctlab.hict.hict_library.assembly.SequenceDisplayAxis;
import ru.itmo.ctlab.hict.hict_library.trees.ScaffoldTree;

import java.util.ArrayList;
import java.util.List;

/** FASTA records retain their absolute position on the ruler used by the alignment request. */
record AlignmentSequenceWindow(String sequence, List<Piece> pieces) {
  record Piece(long start, String bases) { }

  AlignmentSequenceWindow {
    pieces = List.copyOf(pieces);
  }

  static AlignmentSequenceWindow visible(long start, long end, String sequence,
                                         SequenceDisplayAxis axis, ScaffoldTree scaffolds) {
    var layout = new Layout(start, sequence, scaffolds);
    for (var span : axis.overlapping(start, end)) {
      long from = Math.max(start, span.displayStart());
      layout.add(from, Math.min(end, span.displayEnd()), span.assemblyStart() + from - span.displayStart());
    }
    return layout.finish();
  }

  static AlignmentSequenceWindow projected(FASTAProcessor.SequenceWindow window, ScaffoldTree scaffolds) {
    var layout = new Layout(window.startBp(), window.sequence(), scaffolds);
    for (var piece : window.segments()) {
      if (!piece.gap()) layout.add(piece.start(), piece.end(), piece.assemblyStart());
    }
    return layout.finish();
  }

  String fasta(String prefix) {
    var fasta = new StringBuilder();
    for (int i = 0; i < pieces.size(); i++) {
      fasta.append('>').append(prefix).append(i).append('\n').append(pieces.get(i).bases()).append('\n');
    }
    return fasta.toString();
  }

  static List<AlignmentDetail.Segment> parsePaf(String line, AlignmentSequenceWindow rows,
                                                AlignmentSequenceWindow columns, int limit) {
    var fields = line.split("\t", 7);
    if (fields.length < 7) throw new IllegalArgumentException("Missing alignment record names");
    var row = rows.find(fields[5], "row");
    var column = columns.find(fields[0], "column");
    return AlignmentDetail.parsePaf(line, row.bases(), column.bases(), row.start(), column.start(), limit);
  }

  private Piece find(String name, String prefix) {
    if (name.startsWith(prefix)) {
      try {
        int index = Integer.parseInt(name, prefix.length(), name.length(), 10);
        if (index >= 0 && index < pieces.size()) return pieces.get(index);
      } catch (NumberFormatException ignored) {
        // Report an unknown record in the same form as an out-of-range index.
      }
    }
    throw new IllegalArgumentException("Alignment refers to an unknown FASTA record: " + name);
  }

  private static final class Layout {
    private final long offset;
    private final String sequence;
    private final ScaffoldTree scaffolds;
    private final List<Piece> pieces = new ArrayList<>();
    private Long scaffoldId;
    private long start, end;

    private Layout(long offset, String sequence, ScaffoldTree scaffolds) {
      this.offset = offset;
      this.sequence = sequence;
      this.scaffolds = scaffolds;
    }

    private void add(long from, long to, long assemblyStart) {
      var scaffold = scaffolds.getScaffoldAtBp(assemblyStart);
      Long id = scaffold == null ? null : scaffold.scaffoldId();
      if (id == null || !id.equals(scaffoldId)) {
        flush();
        start = from;
      }
      // An internal export gap belongs to the same scaffold. A gap between
      // records remains in the displayed offsets and is omitted from both records.
      end = to;
      scaffoldId = id;
    }

    private void flush() {
      if (end > start) {
        pieces.add(new Piece(start, sequence.substring(Math.toIntExact(start - offset), Math.toIntExact(end - offset))));
      }
    }

    private AlignmentSequenceWindow finish() {
      flush();
      return new AlignmentSequenceWindow(sequence, pieces);
    }
  }
}
