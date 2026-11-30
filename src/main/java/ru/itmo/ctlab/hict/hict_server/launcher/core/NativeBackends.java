package ru.itmo.ctlab.hict.hict_server.launcher.core;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;
import java.util.function.Function;

public final class NativeBackends {
  private NativeBackends() {}

  public static boolean hasNativeLibraryOverride(String libraryBaseName, Function<String, String> field) {
    final var explicitPath = firstNonBlank(
      field.apply("HICT_NATIVE_LIBRARY_PATH"),
      System.getenv("HICT_NATIVE_LIBRARY_PATH"),
      System.getProperty("hict.native.library.path")
    );
    if (explicitPath != null && isExpectedNativeLibraryFile(normalizePath(explicitPath), libraryBaseName)) {
      return true;
    }
    final var explicitDir = firstNonBlank(
      field.apply("HICT_NATIVE_LIBRARY_DIR"),
      System.getenv("HICT_NATIVE_LIBRARY_DIR"),
      System.getProperty("hict.native.library.dir")
    );
    return explicitDir != null && Files.isRegularFile(normalizePath(explicitDir).resolve(System.mapLibraryName(libraryBaseName)));
  }

  private static boolean isExpectedNativeLibraryFile(final Path path, final String libraryBaseName) {
    if (!Files.isRegularFile(path)) {
      return false;
    }
    final var fileName = path.getFileName();
    if (fileName == null) {
      return false;
    }
    final var normalizedFileName = fileName.toString().toLowerCase(Locale.ROOT);
    final var mappedName = System.mapLibraryName(libraryBaseName).toLowerCase(Locale.ROOT);
    final var normalizedBaseName = libraryBaseName.toLowerCase(Locale.ROOT);
    return normalizedFileName.equals(mappedName) || normalizedFileName.contains(normalizedBaseName);
  }

  public static boolean hasBundledNativeLibrary(final String libraryBaseName) {
    final var platformDirectory = nativeProcessingPlatformDirectory();
    if (platformDirectory == null) {
      return false;
    }
    final var mappedName = System.mapLibraryName(libraryBaseName);
    final var resourcePath = "/natives/" + platformDirectory + "/" + nativeProcessingVariantDirectory(libraryBaseName) + "/native/" + mappedName;
    if (NativeBackends.class.getResource(resourcePath) != null) {
      return true;
    }
    final var legacyResourcePath = "/natives/" + platformDirectory + "/" + mappedName;
    return NativeBackends.class.getResource(legacyResourcePath) != null;
  }

  private static String nativeProcessingVariantDirectory(final String libraryBaseName) {
    return switch (libraryBaseName) {
      case "hict_native_avx512" -> "avx512";
      case "hict_native" -> "avx2";
      case "hict_native_sse2" -> "generic";
      default -> "generic";
    };
  }

  private static Path normalizePath(final String path) {
    return Path.of(path).toAbsolutePath().normalize();
  }

  private static String firstNonBlank(final String... values) {
    for (final var value : values) {
      if (value != null && !value.isBlank()) {
        return value.trim();
      }
    }
    return null;
  }

  private static String nativeProcessingPlatformDirectory() {
    final var arch = System.getProperty("os.arch", "").toLowerCase(Locale.ROOT);
    final var is64Bit = arch.contains("64") || "amd64".equals(arch) || "x86_64".equals(arch);
    if (!is64Bit) {
      return null;
    }
    if (System.getProperty("os.name", "").toLowerCase(Locale.ROOT).contains("win")) {
      return "windows_64";
    }
    final var osName = System.getProperty("os.name", "").toLowerCase(Locale.ROOT);
    if (osName.contains("mac") || osName.contains("darwin")) {
      return "macos_64";
    }
    return "linux_64";
  }
}
