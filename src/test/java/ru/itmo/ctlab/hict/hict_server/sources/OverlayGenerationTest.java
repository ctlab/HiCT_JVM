package ru.itmo.ctlab.hict.hict_server.sources;

import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import ru.itmo.ctlab.hict.fixtures.ReinforcementHdf5Fixture;
import ru.itmo.ctlab.hict.hict_library.assembly.AssemblyAnalysisPlan;
import ru.itmo.ctlab.hict.hict_library.assembly.AssemblyAnalysisPlan.Region;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.ChunkedFile;
import ru.itmo.ctlab.hict.hict_server.dto.request.conversion.OverlayRegionScope;

import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OverlayGenerationTest {
  @TempDir Path directory;

  @Test void regenerationPreservesScopeAcrossReversalAndTranslocation() throws Exception {
    Path fixture = ReinforcementHdf5Fixture.zeroBin(directory);
    try (var map = new ChunkedFile(new ChunkedFile.ChunkedFileOptions(fixture, 1, 2))) {
      var first = new Region(30_000, 70_000);
      var original = OverlayRegionScope.rectangle(first, first);
      var options = new JsonObject().put("scope", "selection");
      original.write(options);
      var source = new JsonArray(map.sequenceDisplayAxis().sequence().fragments().stream().map(fragment ->
        new JsonObject().put("source", fragment.source()).put("start", fragment.start())
          .put("end", fragment.end()).put("reversed", fragment.reversed())).toList());
      Path sidecar = directory.resolve("overlay.hdf5");
      OverlayGeneration.write(sidecar, source, options);
      var generation = OverlayGeneration.read(sidecar);
      assertNotNull(generation);

      map.scaffoldingOperations().reverseSelectionRangeBp(25_000, 50_000, true);
      map.scaffoldingOperations().moveSelectionRangeBp(25_000, 50_000, 80_007, true);
      var status = generation.status(map.sequenceDisplayAxis());
      var projectedOptions = status.getJsonObject("options");
      assertFalse(projectedOptions.containsKey("region"));
      var projected = OverlayRegionScope.read(projectedOptions);
      var pieces = List.of(new Region(25_000, 45_000), new Region(55_007, 75_007));
      assertEquals(pieces, projected.rows());
      assertEquals(pieces, projected.columns());
      assertTrue(projected.rowLength() * projected.columnLength() <= 1.1 * first.length() * first.length());
      assertEquals(new JsonObject().put("rowBp", 40_000L).put("columnBp", 40_000L),
        projectedOptions.getJsonObject("originalRegionSpan"));

      var level = AssemblyAnalysisPlan.capture(map, List.of(50L), projected.rows(), projected.columns()).levels().getFirst();
      assertEquals(800, level.rows().size());
      assertEquals(level.rows(), level.columns());
      assertTrue(level.rows().stream().allMatch(window -> window.start() < 45_000 || window.start() >= 55_007));
    }
  }
}
