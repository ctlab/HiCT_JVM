package ru.itmo.ctlab.hict.hict_server.workers;

import io.vertx.core.json.Json;
import ru.itmo.ctlab.hict.hict_library.converters.FastaOnlyAssembly;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

public final class FastaAssemblyWorker {
  private FastaAssemblyWorker() { }

  public record Build(Path input, Path output, Path agp, int minimumGap, boolean reuseWhole, boolean reuseSplit) { }
  public record Result(int contigs, long bases, boolean split, boolean reused, List<String> warnings) { }
  public record Estimate(long bases, List<Long> lengths) { }

  public static Result build(Build request, Path directory, Consumer<String> logger, Consumer<WorkerProcess.Progress> observer,
                             Consumer<Process> process, BooleanSupplier cancelled) throws Exception {
    final var plan = directory.resolve("fasta-build.json");
    final var summary = directory.resolve("fasta-result.json");
    Files.writeString(plan, Json.encode(request));
    WorkerProcess.runTask("fasta-build", List.of(plan.toString(), summary.toString()), Long.MAX_VALUE, false,
      logger, observer, process, cancelled);
    return Json.decodeValue(Files.readString(summary), Result.class);
  }

  public static Estimate estimate(Path fasta, Path target) throws Exception {
    WorkerJobs.index("fasta_index", "fasta-estimate", fasta, List.of(fasta.toString(), target.toString()), false, message -> { });
    return Json.decodeValue(Files.readString(target), Estimate.class);
  }

  static void build(Path plan, Path summary) throws Exception {
    final var request = Json.decodeValue(Files.readString(plan), Build.class);
    final var scan = scan(request.input(), request.minimumGap());
    final var layout = request.agp() == null ? null : FastaOnlyAssembly.agpLayout(scan);
    final boolean reuse = layout == null ? request.reuseWhole() : request.reuseSplit();
    if (!reuse) {
      WorkerProgress.step("Building the assembly");
      WorkerProgress.observeOutput(request.output());
      FastaOnlyAssembly.write(scan, request.output(), () -> false, null);
      if (layout != null) Files.writeString(request.agp(), layout);
    }
    Files.writeString(summary, Json.encode(new Result(scan.records().size(), scan.totalBases(), layout != null, reuse, scan.warnings())));
  }

  static void writeEstimate(Path fasta, Path target) throws Exception {
    final var scan = scan(fasta, FastaOnlyAssembly.DEFAULT_MIN_N_RUN);
    final var lengths = scan.records().stream().flatMap(record -> FastaOnlyAssembly.segments(record, true).stream())
      .map(segment -> segment.end() - segment.start()).toList();
    Files.writeString(target, Json.encode(new Estimate(scan.totalBases(), lengths)));
  }

  private static FastaOnlyAssembly.Scan scan(Path input, int minimumGap) throws Exception {
    final long totalBytes = Files.size(input);
    final var previous = new java.util.concurrent.atomic.AtomicLong();
    return FastaOnlyAssembly.scan(input, minimumGap, () -> false, fraction -> {
      final long current = (long) (totalBytes * fraction);
      WorkerProgress.addBytes(current - previous.getAndSet(current));
    });
  }
}
