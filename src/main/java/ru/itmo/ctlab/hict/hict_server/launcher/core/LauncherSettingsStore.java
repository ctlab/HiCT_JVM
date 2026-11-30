package ru.itmo.ctlab.hict.hict_server.launcher.core;

import java.io.IOException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.nio.file.Path;
import java.util.Locale;
import java.util.Objects;
import java.util.Properties;

public final class LauncherSettingsStore {
  private LauncherSettingsStore() {}

  /**
   * One location for both load and save, independent of the DATA_DIR being edited:
   * HICT_LAUNCHER_CONFIG, else the default data folder when writable, else a per-user file.
   */
  public static Path path(Path dataDir) {
    final var explicit = System.getenv("HICT_LAUNCHER_CONFIG");
    if (explicit != null && !explicit.isBlank()) {
      return Path.of(explicit).toAbsolutePath().normalize();
    }
    if (canWriteDirectory(dataDir)) {
      return dataDir.resolve(".hict-launcher.properties");
    }
    return userConfigDirectory().resolve("HiCT").resolve("launcher.properties");
  }

  private static boolean canWriteDirectory(final Path directory) {
    Path candidate = directory;
    while (candidate != null && !Files.exists(candidate)) {
      candidate = candidate.getParent();
    }
    return candidate != null && Files.isDirectory(candidate) && Files.isWritable(candidate);
  }

  private static Path userConfigDirectory() {
    final var home = Path.of(System.getProperty("user.home", "."));
    final var osName = System.getProperty("os.name", "").toLowerCase(Locale.ROOT);
    if (osName.contains("win")) {
      final var appData = System.getenv("APPDATA");
      return appData != null && !appData.isBlank() ? Path.of(appData).toAbsolutePath().normalize() : home.resolve("AppData").resolve("Roaming");
    }
    if (osName.contains("mac") || osName.contains("darwin")) {
      return home.resolve("Library").resolve("Application Support");
    }
    final var xdg = System.getenv("XDG_CONFIG_HOME");
    return xdg != null && !xdg.isBlank() ? Path.of(xdg).toAbsolutePath().normalize() : home.resolve(".config");
  }

  private static boolean settingsFileMatches(Path configPath, Properties current) {
    if (!Files.isRegularFile(configPath)) {
      return false;
    }
    final var existing = new Properties();
    try (var in = Files.newInputStream(configPath)) {
      existing.load(in);
    } catch (final IOException ex) {
      return false;
    }
    return propertiesEqual(existing, current);
  }

  private static boolean propertiesEqual(final Properties left, final Properties right) {
    final var leftNames = left.stringPropertyNames();
    final var rightNames = right.stringPropertyNames();
    if (!leftNames.equals(rightNames)) {
      return false;
    }
    for (final var name : leftNames) {
      if (!Objects.equals(left.getProperty(name), right.getProperty(name))) {
        return false;
      }
    }
    return true;
  }

  public static void read(Path config, Properties settings) throws IOException {
    try (var stream = Files.newInputStream(config)) {
      settings.load(stream);
    }
  }

  public static void write(Path config, Properties settings) throws IOException {
    Path target = config.toAbsolutePath().normalize();
    if (Files.isSymbolicLink(target) && Files.exists(target)) target = target.toRealPath();
    var temporary = Files.createTempFile(target.getParent(), ".hict-settings-", ".tmp");
    try {
      try (var stream = Files.newOutputStream(temporary)) {
        settings.store(stream, "HiCT portable launcher settings");
      }
      try {
        Files.move(temporary, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
      } catch (AtomicMoveNotSupportedException unsupported) {
        Files.move(temporary, target, StandardCopyOption.REPLACE_EXISTING);
      }
    } finally {
      Files.deleteIfExists(temporary);
    }
  }

  public static void saveIfChanged(Path config, Properties settings) throws IOException {
    if (!settingsFileMatches(config, settings)) {
      write(config, settings);
    }
  }
}
