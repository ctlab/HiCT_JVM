package ru.itmo.ctlab.hict.hict_server.workers;

import io.vertx.core.json.Json;
import ru.itmo.ctlab.hict.hict_server.handlers.conversion.ConversionScratch;
import ru.itmo.ctlab.hict.hict_server.handlers.conversion.ExternalToolchainManager;
import ru.itmo.ctlab.hict.hict_server.handlers.conversion.SelfDotplotPipeline;
import ru.itmo.ctlab.hict.hict_server.tools.ConversionCliLauncher;
import ru.itmo.ctlab.hict.hict_library.assembly.FASTAProcessor;
import ru.itmo.ctlab.hict.hict_server.tracks.Track1DManager;
import ru.itmo.ctlab.hict.hict_server.normalization.CoverageNormalizationService;

import java.nio.file.Path;
import java.nio.file.Files;
import java.util.Arrays;

/** Internal entry point used by the server to dispatch a child JVM's one job. */
public final class WorkerCommand {
  private WorkerCommand() { }

  public static int run(String[] args) {
    if (args.length == 0) {
      System.err.println("ERROR: A HiCT worker needs an operation.");
      return 2;
    }
    final var parameters = Arrays.copyOfRange(args, 1, args.length);
    return switch (args[0]) {
      case "conversion" -> execute("Preparing conversion", () -> ConversionCliLauncher.run(parameters));
      case "fasta-index" -> execute("Indexing FASTA", () -> {
        requirePaths(parameters, 3);
        FASTAProcessor.writeWorkerIndex(Path.of(parameters[0]), Path.of(parameters[1]), Path.of(parameters[2]));
        return 0;
      });
      case "track-precompute" -> execute("Opening track for preparation", () -> {
        requirePaths(parameters, 2);
        Track1DManager.runPrecomputeWorker(Path.of(parameters[0]), Path.of(parameters[1]));
        return 0;
      });
      case "track-open" -> execute("Indexing track", () -> {
        requirePaths(parameters, 2);
        Track1DManager.runOpenWorker(Path.of(parameters[0]), Path.of(parameters[1]));
        return 0;
      });
      case "self-dotplot" -> execute("Preparing dotplot", () -> {
        requirePaths(parameters, 1);
        final var options = Json.decodeValue(Files.readString(Path.of(parameters[0])), SelfDotplotPipeline.Options.class);
        final var toolchain = new ExternalToolchainManager().requireDotplotToolchain(options.alignerPreference());
        try (var scratch = new ConversionScratch(System.out::println)) {
          new SelfDotplotPipeline().generate(options, toolchain, message -> {
            WorkerProgress.logStage(message);
            System.out.println(message);
          }, process -> { }, () -> false, scratch);
        }
        return 0;
      });
      case "overlay-tool" -> execute("Running the overlay tool", () -> {
        requirePaths(parameters, 2);
        return runOverlayTool(parameters[0], Path.of(parameters[1]));
      });
      case "overlay-fasta" -> execute("Writing the analysis FASTA", () -> {
        requirePaths(parameters, 2);
        OverlayFastaWorker.write(Path.of(parameters[0]), Path.of(parameters[1]));
        return 0;
      });
      case "fasta-build" -> execute("Reading the FASTA", () -> {
        requirePaths(parameters, 2);
        FastaAssemblyWorker.build(Path.of(parameters[0]), Path.of(parameters[1]));
        return 0;
      });
      case "fasta-estimate" -> execute("Estimating from FASTA", () -> {
        requirePaths(parameters, 2);
        FastaAssemblyWorker.writeEstimate(Path.of(parameters[0]), Path.of(parameters[1]));
        return 0;
      });
      case "coverage" -> execute("Reading contacts", () -> {
        requirePaths(parameters, 4);
        CoverageNormalizationService.runCoverageWorker(Path.of(parameters[0]), Path.of(parameters[1]),
          Long.parseLong(parameters[2]), parameters[3]);
        return 0;
      });
      default -> {
        System.err.println("ERROR: Unknown HiCT worker operation.");
        yield 2;
      }
    };
  }

  private static void requirePaths(String[] parameters, int count) {
    if (parameters.length != count) throw new IllegalArgumentException("The worker received an incomplete job request.");
  }

  private static int runOverlayTool(String executable, Path plan) throws Exception {
    final var request = new io.vertx.core.json.JsonObject(Files.readString(plan));
    if (request.getString("output") != null) WorkerProgress.observeOutput(Path.of(request.getString("output")));
    final var tool = new ProcessBuilder(executable, "--plan", plan.toString()).redirectErrorStream(true).start();
    String error = null;
    try (var output = tool.inputReader(java.nio.charset.StandardCharsets.UTF_8)) {
      for (String line; (line = output.readLine()) != null;) {
        System.out.println(line);
        if (line.startsWith("HiCT adapter error: ")) error = line.substring("HiCT adapter error: ".length()).strip();
        if (line.contains("MemoryError") || line.contains("std::bad_alloc") || line.contains("Cannot allocate memory")) {
          return WorkerProgress.OUT_OF_MEMORY;
        }
      }
      final int exit = tool.waitFor();
      if (exit == 0) return 0;
      System.err.println("ERROR: The overlay tool could not finish: " + (error == null ? "exit code " + exit : error));
      return exit;
    } finally {
      if (tool.isAlive()) ru.itmo.ctlab.hict.hict_server.util.ProcessTree.stop(tool);
    }
  }

  @FunctionalInterface
  interface Operation { int run() throws Exception; }

  static int execute(String initialStep, Operation operation) {
    try {
      WorkerPlatform.configureChild();
      if (System.getProperty("hict.import.maxMemoryBytes") == null) {
        System.setProperty("hict.import.maxMemoryBytes", Long.toString(Runtime.getRuntime().maxMemory() / 2));
      }
      try (var progress = new WorkerProgress(initialStep)) {
        return operation.run();
      }
    } catch (OutOfMemoryError outOfMemory) {
      return WorkerProgress.OUT_OF_MEMORY;
    } catch (Exception | LinkageError failure) {
      System.err.println("ERROR: " + ConversionScratch.describe(failure));
      return 1;
    }
  }
}
