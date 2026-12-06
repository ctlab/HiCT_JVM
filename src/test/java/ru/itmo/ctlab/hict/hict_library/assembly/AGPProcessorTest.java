package ru.itmo.ctlab.hict.hict_library.assembly;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.StringReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

class AGPProcessorTest {
  @ParameterizedTest
  @ValueSource(strings = {"A", "D", "F", "G", "O", "P", "W"})
  void sequenceTypesAndInclusiveSingleBaseIntervalsRoundTrip(String type) throws Exception {
    final var line = "obj\t1\t1\t1\t" + type + "\tcomponent\t25\t25\t-";
    assertEquals(line, AGPProcessor.parseRecordsFromReader(new StringReader(line)).get(0).toString());
  }

  @ParameterizedTest
  @ValueSource(strings = {"+", "-", "?", "0", "na"})
  void acceptsAllStandardOrientations(String orientation) throws Exception {
    final var records = AGPProcessor.parseRecordsFromReader(new StringReader(
      "obj\t1\t10\t1\tW\tcomponent\t11\t20\t" + orientation));
    assertEquals(1, records.size());
  }

  @ParameterizedTest
  @ValueSource(longs = {1, 76, 100, 500, 1000, 2345})
  void acceptsSpecifiedGapsWithoutChangingTheirSize(long gap) throws Exception {
    final var text = "obj\t1\t10\t1\tW\ta\t1\t10\t+\n"
      + "obj\t11\t" + (10 + gap) + "\t2\tN\t" + gap + "\tscaffold\tyes\tproximity_ligation\n"
      + "obj\t" + (11 + gap) + "\t" + (20 + gap) + "\t3\tW\tb\t1\t10\t-";
    assertEquals(text, AGPProcessor.parseRecordsFromReader(new StringReader(text)).stream()
      .map(Object::toString).collect(Collectors.joining("\n")));
  }

  @Test
  void preservesUnknownGapTypeAndMultipleEvidenceWithStandardSpelling() throws Exception {
    final var text = "obj\t1\t100\t1\tU\t100\tscaffold\tyes\tpaired-ends;align_xgenus";
    final var previous = Locale.getDefault();
    try {
      Locale.setDefault(Locale.forLanguageTag("tr-TR"));
      final var records = AGPProcessor.parseRecordsFromReader(new StringReader(text));
      assertEquals(text, records.get(0).toString());
    } finally {
      Locale.setDefault(previous);
    }
  }

  @Test
  void acceptsBiologicalTerminalGapsAndHeaders() throws Exception {
    final var text = "##agp-version 2.1\n# header\n"
      + "chrY\t1\t10000\t1\tN\t10000\ttelomere\tno\tna\n"
      + "chrY\t10001\t13043\t2\tW\tscf1\t1\t3043\t?\n"
      + "chrY\t13044\t13143\t3\tU\t100\tcontig\tno\tna\n";
    assertEquals(3, AGPProcessor.parseRecordsFromReader(new StringReader(text)).size());
  }

  @ParameterizedTest
  @ValueSource(strings = {"1.1", "2.0", "2.1"})
  void readsLegacyColumnsAndReportsNormalizationWithPhysicalLineNumbers(String version) throws Exception {
    final var text = "\uFEFF##agp-version " + version + "\r\n# header\r"
      + "obj 1 10 1 W a 1 10\t\t\r\n"
      + "obj\t11\t86\t2\tU\tUnfamiliar gap\t76\tyes\tPaired Ends;unknown method\t\n"
      + "obj 87 96 3 W b 1 10 -\r"
      + "obj 97 106 4 N 10 contig no\n";
    final var checked = AGPInput.read(new StringReader(text));
    assertEquals(4, checked.rowsRead());
    assertTrue(checked.hasConsistentLayout());
    assertFalse(checked.hasErrors());
    assertEquals(List.of(3, 4, 4, 4), checked.problems().stream().map(AGPInput.Problem::line).toList());
    assertEquals(List.of(AGPInput.Kind.DEFAULT_ORIENTATION, AGPInput.Kind.GAP_COLUMNS_SWAPPED,
      AGPInput.Kind.GAP_TYPE, AGPInput.Kind.LINKAGE_EVIDENCE), checked.problems().stream().map(AGPInput.Problem::kind).toList());
    final var gap = (AGPProcessor.GapAGPRecord) checked.records().get(1);
    assertEquals(76, gap.getGapLength());
    assertEquals(AGPProcessor.AGPComponentType.GAP_OF_UNKNOWN_SIZE, gap.getComponentType());
    assertEquals(AGPProcessor.AGPGapType.OTHER, gap.getGapType());
    assertEquals(List.of(AGPProcessor.LinkageEvidence.PAIRED_ENDS, AGPProcessor.LinkageEvidence.OTHER), gap.getLinkageEvidence());
  }

  @Test
  void keepsSeparateErrorsAndChecksWhetherTheirRowsCanBeSkipped() throws Exception {
    final String badGap = "one 11 20 2 N bad contig no na";
    final String adjacent = "one 1 10 1 W a 1 10 +\n" + badGap + "\none 21 30 3 W b 1 10 -\n";
    final var bad = AGPInput.read(new StringReader("# header\n" + adjacent + "broken row\n"));
    assertEquals(4, bad.rowsRead());
    assertEquals(List.of(3, 5), bad.problems().stream().map(AGPInput.Problem::line).toList());
    assertEquals(badGap, bad.problems().getFirst().lineText());
    assertFalse(bad.hasConsistentLayout());
    final var skippable = AGPInput.read(new StringReader("one 1 10 1 W a 1 10 +\n"
      + "broken row\none 11 20 2 W b 1 10 +\n"));
    assertTrue(skippable.hasErrors());
    assertTrue(skippable.hasConsistentLayout());
    assertEquals(2, skippable.records().size());
  }

  @Test
  void normalizesContinuedPartNumbersOnlyAtAnObjectBoundary() throws Exception {
    final String layout = "one 1 10 1 W a 1 10 +\none 11 20 2 W b 1 10 +\n"
      + "two 1 10 3 W c 1 10 +\ntwo 11 20 4 W d 1 10 -\n"
      + "three 1 10 1 W e 1 10 +\n";
    final var checked = AGPInput.read(new StringReader(layout));
    assertTrue(checked.hasConsistentLayout());
    assertFalse(checked.hasErrors());
    assertEquals(List.of(1, 2, 1, 2, 1), checked.records().stream().map(AGPProcessor.AGPFileRecord::getPartNumber).toList());
    assertEquals(List.of(AGPInput.Kind.CONTINUOUS_PART_NUMBERS), checked.problems().stream().map(AGPInput.Problem::kind).toList());
    assertEquals(3, checked.problems().getFirst().line());

    for (String invalid : List.of(layout.replace("two 11 20 4", "two 10 19 4"),
      layout.replace("two 1 10 3", "two 1 10 7"), layout.replace("two 11 20 4", "two 11 20 5"))) {
      assertThrows(IllegalArgumentException.class, () -> AGPProcessor.parseRecordsFromReader(new StringReader(invalid)));
    }
  }

  @Test
  void readsTheAatrFirstTwentyLinesWhenTheLocalFixtureIsProvided() throws Exception {
    final String path = System.getenv("HICT_TEST_AATR_AGP_FIRST20");
    org.junit.jupiter.api.Assumptions.assumeTrue(path != null && !path.isBlank(), "Local Aatr AGP fixture was not supplied");
    try (var reader = Files.newBufferedReader(Path.of(path))) {
      final var checked = AGPInput.read(reader);
      assertEquals(20, checked.rowsRead());
      assertFalse(checked.hasErrors(), checked.problems().toString());
      assertTrue(checked.hasConsistentLayout());
      assertTrue(checked.problems().stream().anyMatch(problem -> problem.kind() == AGPInput.Kind.GAP_COLUMNS_SWAPPED));
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {
    "obj\t1\t500\t1\tN\t500\tscaffold\tno\tna",
    "obj\t1\t500\t1\tN\t500\tcontig\tyes\tmap",
    "obj\t1\t500\t1\tN\t500\ttelomere\tyes\tmap",
    "obj\t1\t500\t1\tN\t500\trepeat\tno\tmap",
    "obj\t1\t500\t1\tN\t500\trepeat\tyes\tna",
    "obj\t1\t500\t1\tN\t499\trepeat\tyes\tmap",
    "obj\t1\t11\t1\tW\ta\t1\t10\t+",
    "obj\t1\t10\t1\tW\ta\t0\t9\t+",
    "obj\t1\t10\t1\tW\ta\t1\t10\t+\textra"
  })
  void rejectsInvalidStandardFields(String text) {
    assertThrows(Exception.class, () -> AGPProcessor.parseRecordsFromReader(new StringReader(text)));
  }

  @Test
  void outputGapConfigurationIsValidated() {
    assertEquals(1000, AssemblyExportSettings.parseGapLength(null));
    assertEquals(500, AssemblyExportSettings.parseGapLength("500"));
    assertEquals(2345, AssemblyExportSettings.parseGapLength("2345"));
    assertEquals(0, AssemblyExportSettings.parseGapLength("0"));
    assertThrows(IllegalArgumentException.class, () -> AssemblyExportSettings.parseGapLength("-1"));
    assertThrows(IllegalArgumentException.class, () -> AssemblyExportSettings.parseGapLength("NaN"));
  }
}
