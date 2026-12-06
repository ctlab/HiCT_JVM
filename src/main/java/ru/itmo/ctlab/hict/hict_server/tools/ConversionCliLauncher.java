package ru.itmo.ctlab.hict.hict_server.tools;

import io.vertx.core.json.JsonObject;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.hdf5.HDF5LibraryInitializer;
import ru.itmo.ctlab.hict.hict_library.converters.ConversionOptions;
import ru.itmo.ctlab.hict.hict_library.converters.McoolToHictConverter;
import ru.itmo.ctlab.hict.hict_server.handlers.conversion.ConversionDirection;
import ru.itmo.ctlab.hict.hict_server.handlers.conversion.ExternalToolchainManager;
import ru.itmo.ctlab.hict.hict_server.handlers.conversion.HictToMcoolExportPipeline;
import ru.itmo.ctlab.hict.hict_server.handlers.conversion.HictkConversionPipeline;
import ru.itmo.ctlab.hict.hict_server.handlers.conversion.HictkLoadOptions;
import ru.itmo.ctlab.hict.hict_server.util.ProcessTree;
import ru.itmo.ctlab.hict.hict_server.workers.WorkerProgress;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.regex.Pattern;

public class ConversionCliLauncher {
  public static final String JOB_TOOLCHAIN_PREFIX = "HICT_JOB_TOOLCHAIN ";
  private static final Pattern HICTK_VERSION = Pattern.compile("\\bv?(\\d+\\.\\d+\\.\\d+(?:[-+][a-zA-Z0-9.-]+)?)\\b");
  private static final Pattern OVERALL_PROGRESS_PATTERN = Pattern.compile("Overall progress:\\s*(\\d+)%");
  private static final Pattern LOCAL_PROGRESS_PATTERN = Pattern.compile("^[^\\n]*:\\s*(\\d+)%\\s*\\(");
  private static final long PROGRESS_REPEAT_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(30L);

  public static void main(String[] args) {
    final int exit = run(args);
    if (exit != 0) System.exit(exit);
  }

  public static int run(String[] args) {
    if (args.length == 0 || "help".equals(args[0])) {
      printHelp();
      return 0;
    }

    final boolean serverJob = "server-job".equals(args[0]);
    boolean verbose = false;
    try {
      HDF5LibraryInitializer.initializeHDF5Library();
      final var command = args[0];
      final var parser = new ArgParser(Arrays.copyOfRange(args, 1, args.length));
      verbose = parser.booleanOption("verbose", false);
      final boolean approximateRebin = parser.booleanOption("approximate-rebin", false);
      final var directionName = serverJob ? parser.require("direction") : command;
      if (approximateRebin && !directionName.equals("hict-to-mcool"))
        throw new IllegalArgumentException("Approximate rebinning is available only for hict-to-mcool export");
      final var options = new ConversionOptions(
        Path.of(parser.require("input")),
        Path.of(parser.require("output")),
        parser.listOfLong("resolutions"),
        parser.integer("chunk-size", 8192),
        parser.integer("compression", 6),
        ConversionOptions.CompressionAlgorithm.parse(parser.value("compression-algorithm", "deflate")),
        parser.value("agp", ConversionOptions.NO_AGP),
        parser.booleanOption("apply-agp", false),
        parser.integer("parallelism", -1),
        parser.booleanOption("all-resolutions", false),
        parser.booleanOption("build-resolution-pyramid", true),
        parser.booleanOption("balance-input-coolers", true),
        parser.booleanOption("balance-exported-coolers", !approximateRebin),
        ConversionOptions.ExportMode.parse(parser.value("export-mode", "auto")),
        approximateRebin,
        parser.value("converter-engine", "").isBlank() ? null : ConversionOptions.Engine.parse(parser.value("converter-engine", "")),
        new ConversionOptions.ExportSettings(
          parser.optionalLong("base-resolution"),
          parser.listOfLong("target-resolutions"),
          parser.value("balance", "").isBlank() ? null : ConversionOptions.Balancing.parse(parser.value("balance", "")),
          parser.booleanOption("rebalance", false), parser.optionalLong("memory-limit-bytes"))
      );

      switch (command) {
        case "server-job" -> runServerJob(ConversionDirection.fromRequestOrSource(directionName, options.inputPath()),
          options, parser);
        case "hict-to-mcool" -> new HictToMcoolExportPipeline(new ExternalToolchainManager()).convert(options, stdoutLogger(verbose));
        case "mcool-to-hict" -> new McoolToHictConverter().convert(options, stdoutLogger(verbose));
        case "hic-to-mcool" -> new HictkConversionPipeline(new ExternalToolchainManager()).convert(
          ConversionDirection.HIC_TO_MCOOL,
          options,
          new ExternalToolchainManager().requireHictkToolchain(),
          stdoutLogger(verbose),
          process -> {
          },
          () -> false
        );
        case "hic-to-hict" -> {
          HDF5LibraryInitializer.initializeHDF5Library();
          new HictkConversionPipeline(new ExternalToolchainManager()).convert(
          ConversionDirection.HIC_TO_HICT,
          options,
          new ExternalToolchainManager().requireHictkToolchain(),
          stdoutLogger(verbose),
          process -> {
          },
          () -> false
          );
        }
        default -> throw new IllegalArgumentException("Unknown command '" + command + "'.");
      }
    } catch (final IllegalArgumentException ex) {
      if (serverJob) {
        printJobError(ex);
      } else {
        System.err.println("HiCT conversion command line is invalid:");
        System.err.println("  " + ex.getMessage());
        System.err.println();
        printHelp();
      }
      return 2;
    } catch (final Exception ex) {
      if (serverJob) {
        printJobError(ex);
      } else {
        System.err.println("HiCT conversion failed:");
        System.err.println("  " + (ex.getMessage() == null || ex.getMessage().isBlank() ? ex.getClass().getSimpleName() : ex.getMessage()));
        if (verbose) {
          ex.printStackTrace(System.err);
        } else {
          System.err.println("Run again with --verbose for a stack trace.");
        }
      }
      return 1;
    } catch (LinkageError | OutOfMemoryError fatal) {
      if (!serverJob) throw fatal;
      printJobError(fatal);
      return fatal instanceof OutOfMemoryError ? ru.itmo.ctlab.hict.hict_server.workers.WorkerProgress.OUT_OF_MEMORY : 1;
    }
    return 0;
  }

  private static void printJobError(Throwable failure) {
    final var message = ru.itmo.ctlab.hict.hict_server.handlers.conversion.ConversionScratch.describe(failure);
    System.err.println("ERROR: " + message.replace('\n', ' ').replace('\r', ' '));
    System.err.flush();
  }

  private static void runServerJob(ConversionDirection direction, ConversionOptions options, ArgParser parser) throws Exception {
    WorkerProgress.observeOutput(options.outputPath());
    final Consumer<String> logger = message -> {
      WorkerProgress.logStage(message);
      System.out.println(message);
    };
    final var manager = new ExternalToolchainManager();
    if (direction == ConversionDirection.HICT_TO_MCOOL) {
      new HictToMcoolExportPipeline(manager).convert(options, logger);
      return;
    }
    final var pipeline = new HictkConversionPipeline(manager);
    if (direction == ConversionDirection.MCOOL_TO_HICT) {
      if (options.buildResolutionPyramid() || options.balanceInputCoolers()) {
        final ExternalToolchainManager.ResolvedToolchain toolchain;
        try {
          toolchain = pipeline.requireToolchain();
        } catch (IllegalStateException unavailable) {
          logger.accept("WARNING: hictk Cooler import preparation is enabled but hictk is unavailable; falling back to direct .mcool import. "
            + unavailable.getMessage());
          new McoolToHictConverter().convert(options, logger);
          return;
        }
        logJobToolchain(toolchain, logger);
        pipeline.convertCoolerToHictWithPyramid(options, toolchain, logger, process -> {}, () -> false);
      } else {
        new McoolToHictConverter().convert(options, logger);
      }
      return;
    }
    final var toolchain = pipeline.requireToolchain();
    logJobToolchain(toolchain, logger);
    final var binSize = parser.value("bin-size", null);
    final var loadOptions = new HictkLoadOptions(parser.optionalPath("bin-table"), parser.optionalPath("chrom-sizes"),
      binSize == null ? null : Long.valueOf(binSize), parser.booleanOption("one-based", false),
      parser.booleanOption("count-as-float", false));
    pipeline.convert(direction, options, toolchain, logger, process -> {}, () -> false, loadOptions);
  }

  private static void logJobToolchain(ExternalToolchainManager.ResolvedToolchain toolchain, Consumer<String> logger) {
    String summary = "Using " + (toolchain.source().equals("bundled") ? "bundled " : "") + "hictk";
    Process process = null;
    try {
      process = new ProcessBuilder(toolchain.hictkCommand().toString(), "--version").redirectErrorStream(true).start();
      if (process.waitFor(2, TimeUnit.SECONDS) && process.exitValue() == 0) {
        try (var stream = process.getInputStream()) {
          final var version = HICTK_VERSION.matcher(new String(stream.readNBytes(256), StandardCharsets.UTF_8));
          if (version.find()) summary += " " + version.group(1);
        }
      }
    } catch (IOException ignored) {
      // A missing version string does not prevent conversion.
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
    } finally {
      if (process != null && process.isAlive()) ProcessTree.stop(process);
    }
    logger.accept(JOB_TOOLCHAIN_PREFIX + new JsonObject().put("source", toolchain.source()).put("summary", summary)
      .put("notices", toolchain.notices()).put("citations", toolchain.citations()).encode());
    logger.accept(summary + " (" + toolchain.hictkCommand() + ")");
  }

  private static Consumer<String> stdoutLogger(final boolean verbose) {
    final Map<String, Integer> lastLocalProgressByPhase = new HashMap<>();
    final Map<String, Integer> lastOverallProgressByPhase = new HashMap<>();
    final Map<String, Long> lastLocalProgressLogNanosByPhase = new HashMap<>();
    final Map<String, Long> lastOverallProgressLogNanosByPhase = new HashMap<>();
    return message -> {
      synchronized (System.out) {
        final var overall = OVERALL_PROGRESS_PATTERN.matcher(message);
        final var local = LOCAL_PROGRESS_PATTERN.matcher(message);
        if (verbose) {
          if (overall.find()) {
            System.out.println("[TOTAL " + overall.group(1) + "%] " + message);
          } else if (local.find()) {
            System.out.println("[LOCAL " + local.group(1) + "%] " + message);
          } else {
            System.out.println(message);
          }
        } else if (overall.find()) {
          final int percent = Integer.parseInt(overall.group(1));
          final var phase = progressPhaseKey(message);
          final int previous = lastOverallProgressByPhase.getOrDefault(phase, -1);
          final long nowNanos = System.nanoTime();
          final long lastPrinted = lastOverallProgressLogNanosByPhase.getOrDefault(phase, 0L);
          if (percent != previous || nowNanos - lastPrinted >= PROGRESS_REPEAT_INTERVAL_NANOS) {
            lastOverallProgressByPhase.put(phase, percent);
            lastOverallProgressLogNanosByPhase.put(phase, nowNanos);
            System.out.println("[TOTAL " + percent + "%] " + message);
          } else {
            return;
          }
        } else if (local.find()) {
          final int percent = Integer.parseInt(local.group(1));
          final var phase = progressPhaseKey(message);
          final int previous = lastLocalProgressByPhase.getOrDefault(phase, -1);
          final long nowNanos = System.nanoTime();
          final long lastPrinted = lastLocalProgressLogNanosByPhase.getOrDefault(phase, 0L);
          if (percent != previous || nowNanos - lastPrinted >= PROGRESS_REPEAT_INTERVAL_NANOS) {
            lastLocalProgressByPhase.put(phase, percent);
            lastLocalProgressLogNanosByPhase.put(phase, nowNanos);
            System.out.println("[LOCAL " + percent + "%] " + message);
          } else {
            return;
          }
        } else if (isImportantConversionMessage(message)) {
          System.out.println(message);
        } else {
          return;
        }
        System.out.flush();
      }
    };
  }

  private static String progressPhaseKey(final String message) {
    final int colonIndex = message.indexOf(':');
    return colonIndex > 0 ? message.substring(0, colonIndex) : message;
  }

  private static boolean isImportantConversionMessage(final String message) {
    return message.startsWith("HICT_")
      || message.startsWith("WARNING:")
      || message.startsWith("ERROR:")
      || message.startsWith("Converting ")
      || message.startsWith("Preparing ")
      || message.startsWith("Applied AGP ")
      || message.startsWith("HiCT native processing:")
      || message.startsWith("HiCT tool threads:")
      || message.startsWith("HiCT tool command:")
      || message.startsWith("HiCT tool limitation:")
      || message.startsWith("Using HiCT -> Cooler temporary directory:")
      || message.startsWith("HiCT export COO")
      || message.startsWith("COO sort batch size=")
      || message.startsWith("Merging ")
      || message.startsWith("COO merge pass ")
      || message.startsWith("Merged sorted COO records complete:")
      || message.startsWith("Running hictk")
      || message.startsWith("Finished ")
      || message.startsWith("Created ")
      || message.contains("memory budget=")
      || message.contains("workers=")
      || message.contains("sortBatchSize=");
  }

  private static void printHelp() {
    System.out.println("Usage:");
    System.out.println("  hict-to-mcool --input=<in.hict> --output=<out.mcool|out.cool> [--export-mode=direct|hictk] [--base-resolution=10000] [--resolutions=10000,50000] [--balance=ice|scale|vc|none] [--rebalance] [--compression=0..9 (default: 6)] [--compression-algorithm=deflate|zstd|lzf] [--chunk-size=8192] [--agp=foo.agp --apply-agp] [--approximate-rebin] [--parallelism=N] [--verbose]");
    System.out.println("    Direct .mcool export includes all stored resolutions by default. A .cool file contains one resolution.");
    System.out.println("  mcool-to-hict --input=<in.mcool> --output=<out.hict> [--resolutions=10000,50000] [--compression=0..9 (default: 6)] [--compression-algorithm=deflate|zstd|lzf] [--chunk-size=8192] [--parallelism=N] [--no-build-resolution-pyramid] [--no-balance-input-coolers] [--verbose]");
    System.out.println("  hic-to-mcool --input=<in.hic> --output=<out.mcool> [--resolutions=10000,50000] [--compression=0..9 (default: 6)] [--compression-algorithm=deflate|zstd|lzf] [--chunk-size=8192] [--parallelism=N] [--verbose]");
    System.out.println("  hic-to-hict --input=<in.hic> --output=<out.hict.hdf5> [--resolutions=10000,50000] [--compression=0..9 (default: 6)] [--compression-algorithm=deflate|zstd|lzf] [--chunk-size=8192] [--parallelism=N] [--verbose]");
    System.out.println("Boolean options accept true/false, yes/no, y/n, or 1/0, for example --build-resolution-pyramid=false or --no-build-resolution-pyramid.");
  }

  private record ArgParser(String[] args) {
    Path optionalPath(String key) {
      final var raw = value(key, null);
      return raw == null || raw.isBlank() ? null : Path.of(raw);
    }

    String require(String key) {
      final var value = value(key, null);
      if (value == null || value.isBlank()) {
        throw new IllegalArgumentException("Missing required --" + key);
      }
      return value;
    }

    String value(String key, String defaultValue) {
      final var prefix = "--" + key + "=";
      for (int i = 0; i < args.length; i++) {
        final var arg = args[i];
        if (arg.startsWith(prefix)) {
          return arg.substring(prefix.length());
        }
        if (arg.equals("--" + key)) {
          if (i + 1 < args.length && !args[i + 1].startsWith("-")) {
            return args[i + 1];
          }
          return defaultValue;
        }
      }
      return defaultValue;
    }

    int integer(String key, int defaultValue) {
      final var value = value(key, String.valueOf(defaultValue));
      return Integer.parseInt(value);
    }

    Long optionalLong(String key) {
      final var raw = value(key, "");
      return raw.isBlank() ? null : Long.parseLong(raw);
    }

    boolean flag(String key) {
      final var prefix = "--" + key;
      return Arrays.stream(args).anyMatch(prefix::equals);
    }

    boolean booleanOption(String key, boolean defaultValue) {
      if (flag("no-" + key)) {
        return false;
      }
      final var value = value(key, null);
      if (value == null || value.isBlank()) {
        return flag(key) || defaultValue;
      }
      return parseBoolean(value);
    }

    private static boolean parseBoolean(final String raw) {
      return switch (raw.trim().toLowerCase(Locale.ROOT)) {
        case "true", "yes", "y", "1", "on" -> true;
        case "false", "no", "n", "0", "off" -> false;
        default -> throw new IllegalArgumentException(
          "Expected boolean value true/false, yes/no, y/n, or 1/0, but got '" + raw + "'"
        );
      };
    }

    List<Long> listOfLong(String key) {
      final var value = value(key, "");
      if (value.isBlank()) {
        return List.of();
      }
      return Arrays.stream(value.split(",")).map(String::trim).filter(s -> !s.isBlank()).map(Long::parseLong).toList();
    }
  }
}
