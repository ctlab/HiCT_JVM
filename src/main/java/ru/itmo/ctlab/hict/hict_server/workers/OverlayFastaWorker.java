package ru.itmo.ctlab.hict.hict_server.workers;

import io.vertx.core.json.Json;
import ru.itmo.ctlab.hict.hict_library.assembly.AssemblyAnalysisPlan;
import ru.itmo.ctlab.hict.hict_library.assembly.AssemblySequenceLayout;
import ru.itmo.ctlab.hict.hict_library.assembly.AssemblySequenceSnapshot;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.ChunkedFile;

import java.io.BufferedOutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;

public final class OverlayFastaWorker {
  private OverlayFastaWorker() { }

  public record Plan(Path fasta, Path template, Path output, List<AssemblySequenceSnapshot.Fragment> fragments,
                     List<AssemblySequenceLayout.Gap> gaps, List<AssemblyAnalysisPlan.Region> ranges, boolean fragmented) { }

  static void write(Path planPath, Path digestPath) throws Exception {
    final var plan = Json.decodeValue(Files.readString(planPath), Plan.class);
    final var layout = new AssemblySequenceLayout(new AssemblySequenceSnapshot(plan.fragments()), plan.gaps());
    final var digest = MessageDigest.getInstance("SHA-256");
    WorkerProgress.observeOutput(plan.output());
    try (var map = new ChunkedFile(new ChunkedFile.ChunkedFileOptions(plan.template(), 1, 2));
         var output = new DigestOutputStream(new BufferedOutputStream(Files.newOutputStream(plan.output(), StandardOpenOption.CREATE_NEW)), digest)) {
      for (int i = 0; i < plan.ranges().size(); i++) {
        final var range = plan.ranges().get(i);
        map.getFastaProcessor().writeLayout(plan.fasta(), output, layout,
          range.start(), range.end(), plan.fragmented() ? "analysis-" + (i + 1) : "analysis");
      }
    }
    Files.writeString(digestPath, HexFormat.of().formatHex(digest.digest()));
  }
}
