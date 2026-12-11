package ru.itmo.ctlab.hict.hict_server.handlers.conversion;

import io.vertx.core.json.JsonObject;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.io.IOException;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

class SequenceAnalysisOutputPathTest {
  @TempDir Path temporary;

  @Test
  void confinesDurableResultsToDataAndProtectsManagedSidecars() throws Exception {
    final var data = Files.createDirectory(temporary.resolve("data")).toRealPath();
    assertDoesNotThrow(() -> SequenceAnalysisHandlersHolder.validateOutputRequest(
      new JsonObject().put("outputFilename", "results/search.bed"), data, ".bed"));
    final var escape = assertThrows(IllegalArgumentException.class, () -> SequenceAnalysisHandlersHolder.validateOutputRequest(
      new JsonObject().put("outputFilename", "../outside.bed"), data, ".bed"));
    assertTrue(escape.getMessage().startsWith("Choose a location inside the data folder (" + data + ")."));
    assertTrue(escape.getMessage().contains("\nTechnical detail: "));
    final var reserved = assertThrows(IllegalArgumentException.class, () -> SequenceAnalysisHandlersHolder.validateOutputRequest(
      new JsonObject().put("outputFilename", "processed/sequence-analysis/result.bed"), data, ".bed"));
    assertTrue(reserved.getMessage().startsWith("This folder is reserved for HiCT's internal files."));
    assertThrows(IllegalArgumentException.class, () -> SequenceAnalysisHandlersHolder.validateOutputRequest(
      new JsonObject().put("outputFilename", "results/wrong.txt"), data, ".bed"));
  }

  @Test
  void normalizesAbsolutePathsInsideDataAndRejectsAbsolutePathsOutside() throws Exception {
    final var data = Files.createDirectory(temporary.resolve("data")).toRealPath();
    final var output = data.resolve("fasta/moddotplot/region.hict.hdf5");
    final var request = new JsonObject().put("outputFilename", output.toString());
    assertEquals(output, SequenceAnalysisHandlersHolder.validateOutputRequest(request, data, ".hict.hdf5"));
    assertEquals("fasta/moddotplot/region.hict.hdf5", request.getString("outputFilename"));
    final var outside = temporary.resolve("escape/new/output.hict.hdf5");
    final var rejected = assertThrows(IllegalArgumentException.class, () -> SequenceAnalysisHandlersHolder.validateOutputRequest(
      new JsonObject().put("outputFilename", outside.toString()), data, ".hict.hdf5"));
    assertTrue(rejected.getMessage().startsWith("Choose a location inside the data folder (" + data + ")."));
    assertFalse(Files.exists(outside.getParent()));
  }

  @Test
  void checksSymbolicLinksBeforeCreatingAnyNewFolders() throws IOException {
    final var data = Files.createDirectory(temporary.resolve("data")).toRealPath();
    final var outside = Files.createDirectory(temporary.resolve("outside"));
    final var managed = Files.createDirectories(data.resolve("processed/sequence-analysis"));
    final var legitimate = Files.createDirectory(data.resolve("legitimate"));
    try {
      Files.createSymbolicLink(data.resolve("escape"), outside);
      Files.createSymbolicLink(data.resolve("private"), managed);
      Files.createSymbolicLink(data.resolve("alias"), legitimate);
      Files.createSymbolicLink(data.resolve("result.bed"), outside.resolve("missing.bed"));
    } catch (UnsupportedOperationException | IOException unavailable) {
      Assumptions.assumeTrue(false, "This runner cannot create test symlinks: " + unavailable.getMessage());
    }
    final var escape = assertThrows(IllegalArgumentException.class, () -> SequenceAnalysisHandlersHolder.validateOutputRequest(
      new JsonObject().put("outputFilename", "escape/new/result.bed"), data, ".bed"));
    assertTrue(escape.getMessage().contains("unsafe symbolic link"));
    assertFalse(Files.exists(outside.resolve("new")));
    final var reserved = assertThrows(IllegalArgumentException.class, () -> SequenceAnalysisHandlersHolder.validateOutputRequest(
      new JsonObject().put("outputFilename", "private/new/result.bed"), data, ".bed"));
    assertTrue(reserved.getMessage().startsWith("This folder is reserved for HiCT's internal files."));
    assertFalse(Files.exists(managed.resolve("new")));
    assertThrows(IllegalArgumentException.class, () -> SequenceAnalysisHandlersHolder.validateOutputRequest(
      new JsonObject().put("outputFilename", "result.bed").put("overwrite", true), data, ".bed"));
    final var safe = new JsonObject().put("outputFilename", "alias/new/result.bed");
    assertEquals(legitimate.resolve("new/result.bed"), SequenceAnalysisHandlersHolder.validateOutputRequest(safe, data, ".bed"));
    assertEquals("legitimate/new/result.bed", safe.getString("outputFilename"));
  }

  @Test
  void requiresExplicitOverwriteForExistingResults() throws Exception {
    final var data = Files.createDirectory(temporary.resolve("data-existing")).toRealPath();
    final var target = data.resolve("results/search.bed");
    Files.createDirectories(target.getParent());
    Files.writeString(target, "existing");
    final var conflict = assertThrows(FileAlreadyExistsException.class, () -> SequenceAnalysisHandlersHolder.validateOutputRequest(
      new JsonObject().put("outputFilename", "results/search.bed"), data, ".bed"));
    assertTrue(conflict.getMessage().startsWith("A file with this name already exists. Tick Overwrite or choose another name."));
    assertDoesNotThrow(() -> SequenceAnalysisHandlersHolder.validateOutputRequest(
      new JsonObject().put("outputFilename", "results/search.bed").put("overwrite", true), data, ".bed"));
  }
}
