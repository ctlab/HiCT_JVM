package ru.itmo.ctlab.hict.hict_server.launcher.install;

import ru.itmo.ctlab.hict.hict_server.launcher.core.WindowsShell;

import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.util.Map;
import java.util.function.Predicate;

public final class WindowsInstallFolders {
  public record DataDefault(Path path, boolean redirectedDocuments) {}

  private WindowsInstallFolders() {}

  public static Path programRoot(Path payload) {
    Path known = WindowsShell.knownFolder(payload, true);
    if (known == null) {
      String fallback = System.getenv("ProgramFiles");
      if (fallback == null || fallback.isBlank()) return null;
      known = Path.of(fallback).toAbsolutePath().normalize();
    }
    return known.resolve("HiCT");
  }

  static DataDefault defaultData(Path payload, Path profile, Map<String, String> environment) {
    return defaultData(profile, WindowsShell.knownFolder(payload, false), environment,
      folder -> WindowsShell.cloudFolder(payload, folder));
  }

  static DataDefault defaultData(Path profile, Path documents, Map<String, String> environment,
                                 Predicate<Path> cloudAttributes) {
    boolean redirected = documents != null && synced(documents, environment, cloudAttributes);
    return new DataDefault((documents == null || redirected ? profile : documents).resolve("HiCT"), redirected);
  }

  static boolean synced(Path payload, Path path) {
    return synced(path, System.getenv(), folder -> WindowsShell.cloudFolder(payload, folder));
  }

  static boolean synced(Path path, Map<String, String> environment, Predicate<Path> cloudAttributes) {
    if (path == null) return false;
    Path absolute = path.toAbsolutePath().normalize();
    for (String name : new String[]{"OneDrive", "OneDriveConsumer", "OneDriveCommercial"}) {
      String value = environment.get(name);
      if (value == null || value.isBlank()) continue;
      try {
        Path root = Path.of(value);
        if (root.isAbsolute() && absolute.startsWith(root.normalize())) return true;
      } catch (InvalidPathException ignored) {
        // Another configured root or an actual cloud placeholder can still identify the folder.
      }
    }
    for (Path folder = absolute; folder != null; folder = folder.getParent()) {
      if (cloudAttributes.test(folder)) return true;
    }
    return false;
  }

  static Path existingParent(Path path) {
    for (Path folder = path.toAbsolutePath().normalize(); folder != null; folder = folder.getParent()) {
      if (Files.isDirectory(folder)) return folder;
    }
    return null;
  }
}
