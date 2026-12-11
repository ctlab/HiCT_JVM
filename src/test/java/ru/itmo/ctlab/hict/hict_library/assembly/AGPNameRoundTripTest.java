package ru.itmo.ctlab.hict.hict_library.assembly;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import ru.itmo.ctlab.hict.fixtures.ReinforcementHdf5Fixture;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.ChunkedFile;
import ru.itmo.ctlab.hict.hict_server.dto.response.assembly.AgpCheckDTO;

import java.io.StringReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

class AGPNameRoundTripTest {
  private static final String LAYOUT = "left\t1\t8\t1\tW\ttiny\t1\t8\t-\n"
    + "right\t1\t9\t1\tW\ttiny\t9\t17\t+\n";
  @TempDir Path scratch;

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void restoresNamesAndOriginalIntervalsInBothExportModes(boolean renamedComponents) throws Exception {
    final var path = ReinforcementHdf5Fixture.create(scratch, "map", List.of(4L, 10L));
    final var options = new ChunkedFile.ChunkedFileOptions(path, 1, 2);
    final var original = scratch.resolve("original.fa");
    Files.writeString(original, ">tiny\nAACGTTGCATATCCGGT\n");
    try (var source = new ChunkedFile(options); var fresh = new ChunkedFile(options)) {
      source.importAGP(new StringReader(LAYOUT));
      final var contigs = source.getAssemblyInfo().contigs();
      source.setContigNameOverride(contigs.get(0).descriptor().getContigId(), "B");
      source.setContigNameOverride(contigs.get(1).descriptor().getContigId(), "C");
      source.setScaffoldNameOverride(source.getScaffoldTree().getScaffoldList().getFirst().scaffoldDescriptor().scaffoldId(), "left_renamed");

      final var exported = source.getAgpProcessor().exportLayout(true, 1000, renamedComponents);
      assertEquals(List.of("# hict-names-version 1", "# hict-contig-name\ttiny\t1\t8\tB",
        "# hict-contig-name\ttiny\t9\t17\tC"), exported.header().stream()
        .filter(line -> !line.startsWith("# hict-contig-component")).toList());
      final var row = (AGPProcessor.ContigAGPRecord) exported.records().getFirst();
      assertEquals("left_renamed", row.getScaffoldName());
      assertEquals(renamedComponents ? "B" : "tiny", row.getContigName());
      assertEquals(AGPProcessor.AGPContigOrientation.MINUS, row.getContigOrientation());
      final var fasta = renamedComponents ? scratch.resolve("components.fa") : original;
      if (renamedComponents) {
        try (var output = Files.newOutputStream(fasta)) {
          source.getFastaProcessor().writeAgpComponents(original, output, exported.componentSequences());
        }
        assertEquals(">B\nAACGTTGC\n>C\nATATCCGGT\n", Files.readString(fasta));
        assertThrows(IllegalArgumentException.class, () -> FASTAProcessor.validateAgpComponents(original, exported.records()));
      } else {
        assertEquals(9, ((AGPProcessor.ContigAGPRecord) exported.records().getLast()).getIntraContigStartBpIncl());
      }
      FASTAProcessor.validateAgpComponents(fasta, exported.records());

      final String text = String.join("\n", exported.header()) + "\n"
        + exported.records().stream().map(Object::toString).collect(Collectors.joining("\n"));
      final var input = AGPInput.read(new StringReader(text)).prepare(fresh);
      final var check = AgpCheckDTO.inspect(input.input(), fresh, "fixture");
      assertTrue(check.canApply(), check::applyError);
      assertEquals(0, check.warningCount());
      final var previous = fresh.snapshotAssembly();
      fresh.importAGPRecords(input, AGPImportPlan.MissingComponentsPolicy.EXCLUDE);
      assertEquals(source.getAgpProcessor().getAssemblyAGPRecords(), fresh.getAgpProcessor().getAssemblyAGPRecords());
      assertEquals(List.of("B", "C"), fresh.getAssemblyInfo().contigs().stream()
        .map(contig -> fresh.getContigDisplayName(contig.descriptor().getContigId())).toList());
      assertEquals(source.getAllScaffoldDisplayNames(), fresh.getAllScaffoldDisplayNames());
      fresh.restoreAssembly(previous);
      assertTrue(fresh.getContigNameOverrides().isEmpty());
    }
  }

  @Test void warnsAboutUnmatchedNameAndKeepsApplyingNormalAgp() throws Exception {
    final var path = ReinforcementHdf5Fixture.create(scratch, "map", List.of(4L, 10L));
    try (var file = new ChunkedFile(new ChunkedFile.ChunkedFileOptions(path, 1, 2))) {
      final var input = AGPInput.read(new StringReader("# hict-names-version 1\n"
        + "# hict-contig-name\ttiny\t1\t7\tUnmatched\n"
        + "# hict-contig-name\ttiny\t9\t17\tRight\n" + LAYOUT)).prepare(file);
      final var check = AgpCheckDTO.inspect(input.input(), file, "fixture");
      assertTrue(check.canApply());
      assertEquals(1, check.warningCount());
      assertEquals(2, check.problems().getFirst().line());
      assertTrue(check.problems().getFirst().message().contains("Skipped contig name 'Unmatched'"));
      file.importAGPRecords(input, AGPImportPlan.MissingComponentsPolicy.EXCLUDE);
      assertFalse(file.getAllContigDisplayNames().contains("Unmatched"));
      assertTrue(file.getAllContigDisplayNames().contains("Right"));
      file.importAGP(new StringReader(LAYOUT));
      assertEquals(LAYOUT.strip(), file.getAgpProcessor().getAssemblyAGPRecords().stream()
        .map(Object::toString).collect(Collectors.joining("\n")));
      assertTrue(file.getAllContigDisplayNames().contains("Right"));
    }
  }
}
