package ru.itmo.ctlab.hict.hict_library.assembly;

import ru.itmo.ctlab.hict.hict_library.assembly.AGPProcessor.AGPFileRecord;
import ru.itmo.ctlab.hict.hict_library.assembly.AGPProcessor.ContigAGPRecord;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.ChunkedFile;
import ru.itmo.ctlab.hict.hict_library.domain.ContigDescriptor;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/** HiCT comment records accompanying a portable AGP layout. */
public record AGPNames(List<Entry> names, Map<String, Entry> aliases) {
  static final String VERSION = "# hict-names-version 1";
  static final String NAME = "# hict-contig-name";
  static final String ALIAS = "# hict-contig-component";
  static final AGPNames EMPTY = new AGPNames(List.of(), Map.of());

  public record Interval(String sequence, long start, long end) {
    public Interval(ContigDescriptor contig) {
      this(contig.getContigNameInSourceFASTA(), contig.getOffsetInSourceFASTA() + 1,
        contig.getOffsetInSourceFASTA() + contig.getLengthBp());
    }

    Interval(ContigAGPRecord row) {
      this(row.getContigName(), row.getIntraContigStartBpIncl(), row.getIntraContigEndBpIncl());
    }

    long length() {
      return end - start + 1;
    }

    String columns() {
      return sequence + "\t" + start + "\t" + end;
    }

    ContigAGPRecord inRow(ContigAGPRecord row) {
      return new ContigAGPRecord(row.getScaffoldName(), row.getInterScaffoldStartIncl(), row.getInterScaffoldEndIncl(),
        row.getPartNumber(), sequence, start, end, row.getContigOrientation(), row.getComponentType());
    }
  }

  public record Entry(Interval interval, String name, int line, String excerpt) {
    AGPInput.Problem warning(String message) {
      return new AGPInput.Problem(AGPInput.Severity.WARNING, AGPInput.Kind.HICT_CONTIG_NAMES, line, excerpt, message);
    }
  }

  static final class Builder {
    private final List<Entry> names = new ArrayList<>();
    private final Map<String, Entry> aliases = new LinkedHashMap<>();
    private boolean versionOne;

    void comment(String text, int line, boolean header, List<AGPInput.Problem> problems) {
      if (text.startsWith("# hict-names-version ")) {
        versionOne = header && VERSION.equals(text);
        if (!versionOne) problems.add(warning(line, text, "Skipped an unsupported HiCT contig-name header."));
        return;
      }
      final var fields = text.split("\t", -1);
      final boolean alias = ALIAS.equals(fields[0]);
      if (!alias && !NAME.equals(fields[0])) return;
      if (!header || !versionOne || fields.length != 5) {
        problems.add(warning(line, text, "Skipped a malformed HiCT contig-name comment."));
        return;
      }
      try {
        final int first = alias ? 2 : 1;
        final var interval = new Interval(fields[first], Long.parseLong(fields[first + 1]), Long.parseLong(fields[first + 2]));
        final String name = fields[alias ? 1 : 4];
        ChunkedFile.validateDisplayName(name);
        ChunkedFile.validateDisplayName(interval.sequence());
        if (name.isEmpty() || interval.sequence().isEmpty() || interval.start() < 1 || interval.end() < interval.start()) {
          throw new IllegalArgumentException();
        }
        final var entry = new Entry(interval, name, line, excerpt(text));
        if (!alias) names.add(entry);
        else if (aliases.putIfAbsent(name, entry) != null) {
          problems.add(entry.warning("Skipped a duplicate HiCT component alias."));
        }
      } catch (IllegalArgumentException invalid) {
        problems.add(warning(line, text, "Skipped a malformed HiCT contig-name comment."));
      }
    }

    AGPNames build() {
      return new AGPNames(List.copyOf(names), Map.copyOf(aliases));
    }

    private static AGPInput.Problem warning(int line, String text, String message) {
      return new AGPInput.Problem(AGPInput.Severity.WARNING, AGPInput.Kind.HICT_CONTIG_NAMES, line, excerpt(text), message);
    }

    private static String excerpt(String text) {
      return text.length() <= 160 ? text : text.substring(0, 159) + "…";
    }
  }

  static List<AGPFileRecord> restoreSourceRows(List<AGPFileRecord> records, Map<String, Entry> aliases,
      ChunkedFile file) {
    if (aliases.isEmpty()) return records;
    final var originals = file.getOriginalDescriptors().values().stream()
      .collect(Collectors.groupingBy(ContigDescriptor::getContigNameInSourceFASTA));
    // A map made from the paired FASTA already uses these identifiers.
    // Translate the rows only when the complete original layout is available.
    if (aliases.values().stream().map(Entry::interval).anyMatch(interval ->
        originals.getOrDefault(interval.sequence(), List.of()).stream().noneMatch(contig ->
          interval.start() > contig.getOffsetInSourceFASTA()
            && interval.end() - contig.getOffsetInSourceFASTA() <= contig.getLengthBp()))) {
      return records;
    }
    return records.stream().map(row -> {
      if (!(row instanceof ContigAGPRecord component)) return row;
      final var alias = aliases.get(component.getContigName());
      return alias != null && component.getIntraContigStartBpIncl() == 1
        && component.getIntraContigEndBpIncl() == alias.interval().length()
        ? alias.interval().inRow(component) : row;
    }).toList();
  }

  AGPInput.Prepared prepare(AGPInput.Checked input, ChunkedFile file) {
    if (names.isEmpty() && aliases.isEmpty()) return new AGPInput.Prepared(input, Map.of());
    final var records = restoreSourceRows(input.records(), aliases, file);
    final var componentIntervals = records.stream().filter(ContigAGPRecord.class::isInstance)
      .map(ContigAGPRecord.class::cast).map(Interval::new).collect(Collectors.toSet());
    final var warnings = new ArrayList<>(input.problems());
    final var restored = new HashMap<Interval, String>();
    final var displayNames = new HashSet<String>();
    for (final var entry : names) {
      var interval = entry.interval();
      if (records == input.records() && aliases.containsKey(entry.name())) {
        final var alias = aliases.get(entry.name());
        if (alias.interval().equals(interval)) interval = new Interval(entry.name(), 1, interval.length());
      }
      if (!componentIntervals.contains(interval)) {
        warnings.add(entry.warning("Skipped contig name '" + entry.name() + "' because its source interval does not match an AGP component."));
      } else if (restored.containsKey(interval) || !displayNames.add(entry.name())) {
        warnings.add(entry.warning("Skipped a duplicate HiCT contig name '" + entry.name() + "'."));
      } else {
        restored.put(interval, entry.name());
      }
    }
    return new AGPInput.Prepared(new AGPInput.Checked(input.rowsRead(), records, List.copyOf(warnings)), Map.copyOf(restored));
  }
}
