package ru.itmo.ctlab.hict.hict_server.handlers.names;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import ru.itmo.ctlab.hict.fixtures.ReinforcementHdf5Fixture;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.ChunkedFile;
import ru.itmo.ctlab.hict.hict_server.MainVerticle;
import ru.itmo.ctlab.hict.hict_server.handlers.names.NameMappingHandlersHolder.DuplicateNameException;

import java.io.StringReader;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class NameMappingHandlersHolderTest {
  @TempDir Path directory;

  @Test void ignoresNamesOfReplacedContigsAndDescribesActiveConflicts() throws Exception {
    final var path = ReinforcementHdf5Fixture.create(directory, "rename-conflict", List.of(4L, 10L));
    try (var file = new ChunkedFile(new ChunkedFile.ChunkedFileOptions(path, 1, 2))) {
      file.importAGP(new StringReader("priorLeft\t1\t7\t1\tW\ttiny\t1\t7\t+\n"
        + "priorRight\t1\t10\t1\tW\ttiny\t8\t17\t+\n"));
      final var removed = file.getAssemblyInfo().contigs().getFirst().descriptor().getContigId();
      file.importAGP(new StringReader("left\t1\t8\t1\tW\ttiny\t1\t8\t+\n"
        + "right\t1\t9\t1\tW\ttiny\t9\t17\t-\n"));
      file.getContigNameOverrides().put(removed, "Taken");
      final var assembly = file.getAssemblyInfo();
      final var left = assembly.contigs().get(0).descriptor().getContigId();
      final var right = assembly.contigs().get(1).descriptor().getContigId();
      assertNotEquals(removed, left);
      assertDoesNotThrow(() -> NameMappingHandlersHolder.validateContigRename(file, right, "Taken"));
      file.setContigNameOverride(right, "Taken");

      final var contig = assertThrows(DuplicateNameException.class,
        () -> NameMappingHandlersHolder.validateContigRename(file, left, "Taken"));
      assertEquals("The name Taken is already used by another contig (tiny, 9–17 bp). "
        + "Rename that one first, for example to a temporary name.\n"
        + "Technical detail: Contig name must be unique. Name 'Taken' already exists.", contig.getMessage());

      file.setContigNameOverride(right, "Exception");
      final var literalName = assertThrows(DuplicateNameException.class,
        () -> NameMappingHandlersHolder.validateContigRename(file, left, "Exception"));
      assertEquals(literalName.getMessage(), MainVerticle.failureMessage(literalName));

      final var scaffolds = file.getScaffoldTree().getScaffoldList();
      final var scaffold = assertThrows(DuplicateNameException.class,
        () -> NameMappingHandlersHolder.validateScaffoldRename(file, scaffolds.getFirst().scaffoldDescriptor().scaffoldId(),
          scaffolds.getLast().scaffoldDescriptor().scaffoldName()));
      assertTrue(scaffold.getMessage().contains("already used by another scaffold (tiny, 9–17 bp)."));
    }
  }
}
