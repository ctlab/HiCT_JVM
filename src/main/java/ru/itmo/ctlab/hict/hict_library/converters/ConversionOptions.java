package ru.itmo.ctlab.hict.hict_library.converters;

import org.jetbrains.annotations.NotNull;

import java.nio.file.Path;
import java.util.List;
import java.util.Locale;

public record ConversionOptions(
  @NotNull Path inputPath,
  @NotNull Path outputPath,
  @NotNull List<@NotNull Long> resolutions,
  int chunkSize,
  int compressionLevel,
  @NotNull CompressionAlgorithm compressionAlgorithm,
  @NotNull String agpPath,
  boolean applyAgpBeforeExport,
  int parallelism,
  boolean exportAllResolutions,
  boolean buildResolutionPyramid,
  boolean balanceInputCoolers,
  boolean balanceExportedCoolers,
  @NotNull ExportMode exportMode,
  boolean approximateRebin,
  @NotNull Engine engine,
  @NotNull ExportSettings exportSettings
) {
  public static final String NO_AGP = "";

  public ConversionOptions(Path inputPath, Path outputPath, List<Long> resolutions, int chunkSize,
      int compressionLevel, CompressionAlgorithm compressionAlgorithm, String agpPath, boolean applyAgpBeforeExport,
      int parallelism, boolean exportAllResolutions, boolean buildResolutionPyramid, boolean balanceInputCoolers,
      boolean balanceExportedCoolers, ExportMode exportMode, boolean approximateRebin, Engine engine) {
    this(inputPath, outputPath, resolutions, chunkSize, compressionLevel, compressionAlgorithm, agpPath,
      applyAgpBeforeExport, parallelism, exportAllResolutions, buildResolutionPyramid, balanceInputCoolers,
      balanceExportedCoolers, exportMode, approximateRebin, engine, null);
  }

  public ConversionOptions(Path inputPath, Path outputPath, List<Long> resolutions, int chunkSize,
      int compressionLevel, CompressionAlgorithm compressionAlgorithm, String agpPath, boolean applyAgpBeforeExport,
      int parallelism, boolean exportAllResolutions, boolean buildResolutionPyramid, boolean balanceInputCoolers,
      boolean balanceExportedCoolers, ExportMode exportMode, boolean approximateRebin) {
    this(inputPath, outputPath, resolutions, chunkSize, compressionLevel, compressionAlgorithm, agpPath,
      applyAgpBeforeExport, parallelism, exportAllResolutions, buildResolutionPyramid, balanceInputCoolers,
      balanceExportedCoolers, exportMode, approximateRebin, null);
  }

  public ConversionOptions(Path inputPath, Path outputPath, List<Long> resolutions, int chunkSize,
      int compressionLevel, CompressionAlgorithm compressionAlgorithm, String agpPath, boolean applyAgpBeforeExport,
      int parallelism, boolean exportAllResolutions, boolean buildResolutionPyramid, boolean balanceInputCoolers,
      boolean balanceExportedCoolers, ExportMode exportMode) {
    this(inputPath, outputPath, resolutions, chunkSize, compressionLevel, compressionAlgorithm, agpPath,
      applyAgpBeforeExport, parallelism, exportAllResolutions, buildResolutionPyramid, balanceInputCoolers,
      balanceExportedCoolers, exportMode, false);
  }

  public ConversionOptions(
    final @NotNull Path inputPath,
    final @NotNull Path outputPath,
    final @NotNull List<@NotNull Long> resolutions,
    final int chunkSize,
    final int compressionLevel,
    final @NotNull CompressionAlgorithm compressionAlgorithm,
    final @NotNull String agpPath,
    final boolean applyAgpBeforeExport,
    final int parallelism,
    final boolean exportAllResolutions,
    final @NotNull ExportMode exportMode
  ) {
    this(
      inputPath,
      outputPath,
      resolutions,
      chunkSize,
      compressionLevel,
      compressionAlgorithm,
      agpPath,
      applyAgpBeforeExport,
      parallelism,
      exportAllResolutions,
      defaultBuildResolutionPyramid(),
      defaultBalanceInputCoolers(),
      defaultBalanceExportedCoolers(),
      exportMode
    );
  }

  public ConversionOptions(
    final @NotNull Path inputPath,
    final @NotNull Path outputPath,
    final @NotNull List<@NotNull Long> resolutions,
    final int chunkSize,
    final int compressionLevel,
    final @NotNull CompressionAlgorithm compressionAlgorithm,
    final @NotNull String agpPath,
    final boolean applyAgpBeforeExport,
    final int parallelism,
    final boolean exportAllResolutions,
    final boolean buildResolutionPyramid,
    final @NotNull ExportMode exportMode
  ) {
    this(
      inputPath,
      outputPath,
      resolutions,
      chunkSize,
      compressionLevel,
      compressionAlgorithm,
      agpPath,
      applyAgpBeforeExport,
      parallelism,
      exportAllResolutions,
      buildResolutionPyramid,
      defaultBalanceInputCoolers(),
      defaultBalanceExportedCoolers(),
      exportMode
    );
  }

  public ConversionOptions {
    if (chunkSize <= 0) {
      chunkSize = 8_192;
    }
    if (compressionLevel < 0 || compressionLevel > 9) {
      throw new IllegalArgumentException(
        "Compression level must be between 0 and 9 for HiCT HDF5/Cooler writing, got " + compressionLevel +
          ". Use --compression=6 for normal compressed output or --compression=0 only for explicit uncompressed debugging."
      );
    }
    if (compressionAlgorithm == null) {
      compressionAlgorithm = CompressionAlgorithm.DEFLATE;
    }
    if (agpPath == null) {
      agpPath = NO_AGP;
    }
    parallelism = ru.itmo.ctlab.hict.hict_library.util.ProcessingThreads.resolve(parallelism, "HICT_CONVERSION_THREADS");
    if (exportMode == null) {
      exportMode = ExportMode.AUTO;
    }
    if (engine == null) {
      final var configured = System.getenv("HICT_CONVERTER_ENGINE");
      engine = configured == null || configured.isBlank() ? Engine.AUTO : Engine.parse(configured);
    }
    if (exportSettings == null) {
      exportSettings = new ExportSettings(null, List.of(), null, false);
    }
    if (approximateRebin && (!applyAgpBeforeExport || agpPath.isBlank()))
      throw new IllegalArgumentException("Approximate rebinning requires an AGP assembly");
    if (approximateRebin && (balanceExportedCoolers || exportSettings.rebalanceDirect()))
      throw new IllegalArgumentException("Approximate rebinning exports unbalanced float64 values; disable export balancing");
  }

  public ConversionOptions withOutputPath(Path output) {
    return new ConversionOptions(inputPath, output, resolutions, chunkSize, compressionLevel, compressionAlgorithm,
      agpPath, applyAgpBeforeExport, parallelism, exportAllResolutions, buildResolutionPyramid, balanceInputCoolers,
      balanceExportedCoolers, exportMode, approximateRebin, engine, exportSettings);
  }

  public static boolean defaultBuildResolutionPyramid() {
    final var value = firstNonBlank(
      System.getProperty("hict.buildResolutionPyramid"),
      System.getenv("HICT_BUILD_RESOLUTION_PYRAMID"),
      System.getenv("HICT_IMPORT_BUILD_RESOLUTION_PYRAMID")
    );
    return value == null || isTruthy(value);
  }

  public static boolean defaultBalanceInputCoolers() {
    final var value = firstNonBlank(
      System.getProperty("hict.balanceInputCoolers"),
      System.getenv("HICT_BALANCE_INPUT_COOLERS"),
      System.getenv("HICT_IMPORT_BALANCE_COOLERS")
    );
    return value == null || isTruthy(value);
  }

  public static boolean defaultBalanceExportedCoolers() {
    final var value = firstNonBlank(
      System.getProperty("hict.balanceExportedCoolers"),
      System.getenv("HICT_BALANCE_EXPORTED_COOLERS"),
      System.getenv("HICT_EXPORT_BALANCE_COOLERS")
    );
    return value == null || isTruthy(value);
  }

  private static boolean isTruthy(final @NotNull String value) {
    final var normalized = value.trim().toLowerCase();
    return normalized.equals("1")
      || normalized.equals("true")
      || normalized.equals("yes")
      || normalized.equals("y")
      || normalized.equals("on");
  }

  private static String firstNonBlank(final String... values) {
    for (final var value : values) {
      if (value != null && !value.isBlank()) {
        return value;
      }
    }
    return null;
  }

  public enum Engine {
    AUTO,
    LEGACY;

    public static Engine parse(String value) {
      return switch (value.strip().toLowerCase(Locale.ROOT)) {
        case "auto" -> AUTO;
        case "legacy" -> LEGACY;
        default -> throw new IllegalArgumentException("Unknown converter engine: " + value + " (expected auto or legacy)");
      };
    }
  }

  public enum CompressionAlgorithm {
    DEFLATE,
    ZSTD,
    LZF;

    public static @NotNull CompressionAlgorithm parse(final @NotNull String value) {
      final var normalized = value.trim().toUpperCase();
      return switch (normalized) {
        case "DEFLATE" -> DEFLATE;
        case "ZSTD" -> ZSTD;
        case "LZF" -> LZF;
        default -> throw new IllegalArgumentException("Unknown compression algorithm: " + value + " (expected: deflate|zstd|lzf)");
      };
    }
  }

  public enum ExportMode {
    AUTO,
    INTERNAL,
    DIRECT,
    HICTK;

    public static @NotNull ExportMode parse(final @NotNull String value) {
      final var normalized = value.trim().toUpperCase();
      return switch (normalized) {
        case "AUTO" -> AUTO;
        case "INTERNAL" -> INTERNAL;
        case "DIRECT" -> DIRECT;
        case "HICTK", "TOOLCHAIN" -> HICTK;
        default -> throw new IllegalArgumentException("Unknown export mode: " + value + " (expected direct or hictk)");
      };
    }
  }

  public enum Balancing {
    ICE, SCALE, VC, NONE;

    public static Balancing parse(String value) {
      return switch (value.strip().toLowerCase(Locale.ROOT)) {
        case "ice" -> ICE;
        case "scale" -> SCALE;
        case "vc" -> VC;
        case "none" -> NONE;
        default -> throw new IllegalArgumentException("Unknown balancing method: " + value + " (expected ice, scale, vc or none)");
      };
    }
  }

  public record ExportSettings(Long baseResolution, List<Long> targetResolutions, Balancing balancing,
                               boolean rebalanceDirect, Long memoryLimitBytes) {
    public ExportSettings(Long baseResolution, List<Long> targetResolutions, Balancing balancing,
                          boolean rebalanceDirect) {
      this(baseResolution, targetResolutions, balancing, rebalanceDirect, null);
    }

    public ExportSettings {
      targetResolutions = targetResolutions == null ? List.of() : List.copyOf(targetResolutions);
      if (baseResolution != null && baseResolution <= 0) {
        throw new IllegalArgumentException("Base resolution must be positive");
      }
      if (targetResolutions.stream().anyMatch(resolution -> resolution <= 0)) {
        throw new IllegalArgumentException("Target resolutions must be positive");
      }
      if (memoryLimitBytes != null && (memoryLimitBytes < (256L << 20) || memoryLimitBytes > Long.MAX_VALUE - (768L << 20))) {
        throw new IllegalArgumentException("Export memory limit must be at least 256 MiB and leave room for the worker");
      }
    }
  }
}
