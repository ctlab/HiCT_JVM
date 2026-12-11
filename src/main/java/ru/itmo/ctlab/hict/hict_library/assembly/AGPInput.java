package ru.itmo.ctlab.hict.hict_library.assembly;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.Reader;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import ru.itmo.ctlab.hict.hict_library.chunkedfile.ChunkedFile;

import static ru.itmo.ctlab.hict.hict_library.assembly.AGPProcessor.*;

/** Reads AGP rows with their physical line numbers and keeps independent problems together. */
public final class AGPInput {
  private AGPInput() {}

  public enum Severity { WARNING, ERROR }

  public enum Kind {
    COLUMNS, OBJECT_COORDINATES, OBJECT_ORDER, CONTINUOUS_PART_NUMBERS, COMPONENT_TYPE, COMPONENT_COORDINATES,
    ORIENTATION, DEFAULT_ORIENTATION, GAP_LENGTH, GAP_COLUMNS_SWAPPED, GAP_TYPE,
    LINKAGE, LINKAGE_EVIDENCE, RECORD_FIELDS, HICT_CONTIG_NAMES
  }

  public record Problem(Severity severity, Kind kind, int line, String lineText, String message) {
    public boolean isError() { return severity == Severity.ERROR; }

    public String summary() {
      return kind == Kind.GAP_LENGTH
        ? "The gap length on line " + line + " must be a positive whole number."
        : "AGP line " + line + ": " + message;
    }
  }

  public record Prepared(Checked input, Map<AGPNames.Interval, String> names) {}

  public record Checked(int rowsRead, List<AGPFileRecord> records, List<Problem> problems, AGPNames names) {
    public Checked(int rowsRead, List<AGPFileRecord> records, List<Problem> problems) {
      this(rowsRead, records, problems, AGPNames.EMPTY);
    }

    public Prepared prepare(ChunkedFile file) {
      return names.prepare(this, file);
    }

    public boolean hasErrors() { return problems.stream().anyMatch(Problem::isError); }

    /** An explicit skip can apply only if the remaining coordinates still describe a layout. */
    public boolean hasConsistentLayout() {
      if (records.stream().noneMatch(ContigAGPRecord.class::isInstance)) return false;
      try {
        validateLayout(records);
        return true;
      } catch (IllegalArgumentException invalid) {
        return false;
      }
    }
  }

  private record Line(int number, String text, List<Problem> problems) {
    void error(Kind kind, String message) { add(Severity.ERROR, kind, message); }
    void warn(Kind kind, String message) { add(Severity.WARNING, kind, message); }

    private void add(Severity severity, Kind kind, String message) {
      String excerpt = text.length() <= 160 ? text : text.substring(0, 159) + "…";
      problems.add(new Problem(severity, kind, number, excerpt, message));
    }
  }

  private static final class InputOrder {
    final LayoutOrder layout = new LayoutOrder();
    private String object;
    private int previousPart;
    private int objectPartOffset;

    int normalizePart(String name, long begin, int part, Line line) {
      if (!name.equals(object)) {
        object = name;
        objectPartOffset = 0;
        if (begin == 1 && previousPart > 0 && part - 1 == previousPart) {
          objectPartOffset = previousPart;
          line.warn(Kind.CONTINUOUS_PART_NUMBERS,
            "Part numbers continued from the previous object. HiCT restarted them at 1 for this object.");
        }
      }
      previousPart = part;
      return part - objectPartOffset;
    }
  }

  public static Checked read(Reader reader) throws IOException {
    final var records = new ArrayList<AGPFileRecord>();
    final var problems = new ArrayList<Problem>();
    final var order = new InputOrder();
    final var names = new AGPNames.Builder();
    int rows = 0;
    try (var input = new BufferedReader(reader)) {
      int lineNumber = 0;
      for (String value; (value = input.readLine()) != null; ) {
        if (++lineNumber == 1 && value.startsWith("\uFEFF")) value = value.substring(1);
        final String text = value.strip();
        if (text.isEmpty()) continue;
        if (text.startsWith("#")) {
          names.comment(text, lineNumber, rows == 0, problems);
          continue;
        }
        rows++;
        final var line = new Line(lineNumber, value, problems);
        final var record = readRow(fields(text), line, order);
        if (record != null) records.add(record);
      }
    }
    return new Checked(rows, List.copyOf(records), List.copyOf(problems), names.build());
  }

  private static List<String> fields(String text) {
    final var tabbed = text.split("\\t+");
    if (tabbed.length == 8 || tabbed.length == 9) {
      return Arrays.stream(tabbed).map(String::strip).toList();
    }
    return List.of(text.split("(?U)\\s+"));
  }

  private static AGPFileRecord readRow(List<String> row, Line line, InputOrder order) {
    if (row.size() < 4) {
      line.error(Kind.COLUMNS, "This row has too few columns for AGP.");
      return null;
    }
    final String object = row.getFirst();
    final Long begin = integer(row.get(1)), end = integer(row.get(2)), inputPart = integer(row.get(3));
    if (object.isEmpty() || object.chars().anyMatch(Character::isWhitespace)
        || begin == null || end == null || inputPart == null || inputPart < 1 || inputPart > Integer.MAX_VALUE
        || begin < 1 || end < begin) {
      line.error(Kind.OBJECT_COORDINATES, "Check the object name, start, end and part number.");
      return null;
    }
    final int part = order.normalizePart(object, begin, inputPart.intValue(), line);
    final String positionError = order.layout.check(object, begin, end, part);
    if (positionError != null) line.error(Kind.OBJECT_ORDER, positionError);
    if (row.size() != 8 && row.size() != 9) {
      line.error(Kind.COLUMNS, "Expected 8 or 9 columns, found " + row.size() + ".");
      return null;
    }
    final AGPComponentType kind = switch (row.get(4)) {
      case "A" -> AGPComponentType.ACTIVE_FINISHING;
      case "D" -> AGPComponentType.DRAFT_HTG;
      case "F" -> AGPComponentType.FINISHED_HTG;
      case "G" -> AGPComponentType.WHOLE_GENOME_FINISHING;
      case "O" -> AGPComponentType.OTHER_SEQUENCE;
      case "P" -> AGPComponentType.PRE_DRAFT;
      case "W" -> AGPComponentType.WGS_CONTIG;
      case "N" -> AGPComponentType.GAP_WITH_SPECIFIED_SIZE;
      case "U" -> AGPComponentType.GAP_OF_UNKNOWN_SIZE;
      default -> null;
    };
    if (kind == null) {
      line.error(Kind.COMPONENT_TYPE, "The component type is unknown.");
      return null;
    }
    final var record = switch (kind) {
      case GAP_WITH_SPECIFIED_SIZE, GAP_OF_UNKNOWN_SIZE -> gap(row, line, object, begin, end, part, kind);
      default -> component(row, line, object, begin, end, part, kind);
    };
    if (record == null) return null;
    final String fieldsError = recordProblem(record);
    if (fieldsError != null) line.error(Kind.RECORD_FIELDS, fieldsError);
    return positionError == null && fieldsError == null ? record : null;
  }

  private static ContigAGPRecord component(List<String> row, Line line, String name,
      long begin, long end, int part, AGPComponentType type) {
    final Long start = integer(row.get(6)), stop = integer(row.get(7));
    if (start == null || stop == null) {
      line.error(Kind.COMPONENT_COORDINATES, "The component start and end must be whole numbers.");
      return null;
    }
    if (row.size() == 8) line.warn(Kind.DEFAULT_ORIENTATION, "This AGP row has no orientation. HiCT read it as forward.");
    final var orientation = switch (row.size() == 8 ? "+" : row.get(8).toLowerCase(Locale.ROOT)) {
      case "+" -> AGPContigOrientation.PLUS;
      case "-" -> AGPContigOrientation.MINUS;
      case "?", "0" -> AGPContigOrientation.UNKNOWN;
      case "na" -> AGPContigOrientation.IRRELEVANT;
      default -> null;
    };
    if (orientation == null) {
      line.error(Kind.ORIENTATION, "Use +, -, ?, 0 or na for component orientation.");
      return null;
    }
    return new ContigAGPRecord(name, begin, end, part, row.get(5), start, stop, orientation, type);
  }

  private static GapAGPRecord gap(List<String> row, Line line, String name,
      long begin, long end, int part, AGPComponentType type) {
    Long length = integer(row.get(5));
    String gapType = row.get(6);
    if (length == null && integer(gapType) != null) {
      length = integer(gapType);
      gapType = row.get(5);
      line.warn(Kind.GAP_COLUMNS_SWAPPED, "The gap length and gap type were swapped. HiCT read them in the correct order.");
    }
    if (length == null || length <= 0) {
      line.error(Kind.GAP_LENGTH, "The gap length must be a positive whole number.");
      return null;
    }
    AGPGapType gap = agpValue(AGPGapType.class, gapType);
    if (gap == null) {
      gap = AGPGapType.OTHER;
      line.warn(Kind.GAP_TYPE, "This gap type is unknown. HiCT recorded it as other.");
    }
    final Boolean linked = switch (row.get(7).toLowerCase(Locale.ROOT)) {
      case "yes" -> true;
      case "no" -> false;
      default -> null;
    };
    if (linked == null) {
      line.error(Kind.LINKAGE, "Use yes or no for gap linkage.");
      return null;
    }
    // AGP 1.1 does not have a linkage evidence column.
    if (row.size() == 8) return new GapAGPRecord(name, begin, end, part, length, gap, linked,
      List.of(linked ? LinkageEvidence.UNSPECIFIED : LinkageEvidence.NA), type);
    final var evidence = new ArrayList<LinkageEvidence>();
    boolean unknownEvidence = false;
    for (String value : row.get(8).split(";", -1)) {
      final var recognized = agpValue(LinkageEvidence.class, value);
      evidence.add(recognized == null ? LinkageEvidence.OTHER : recognized);
      unknownEvidence |= recognized == null;
    }
    if (unknownEvidence) line.warn(Kind.LINKAGE_EVIDENCE, "This linkage evidence is unknown. HiCT recorded it as other.");
    return new GapAGPRecord(name, begin, end, part, length, gap, linked, evidence, type);
  }

  private static Long integer(String text) {
    try { return Long.valueOf(text); }
    catch (NumberFormatException invalid) { return null; }
  }

  private static <T extends Enum<T>> T agpValue(Class<T> type, String text) {
    final String spelling = text.strip().toUpperCase(Locale.ROOT).replaceAll("[-\\s]+", "_");
    try { return Enum.valueOf(type, spelling); }
    catch (IllegalArgumentException unknown) { return null; }
  }
}
