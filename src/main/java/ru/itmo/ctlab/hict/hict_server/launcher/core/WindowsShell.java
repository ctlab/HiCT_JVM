package ru.itmo.ctlab.hict.hict_server.launcher.core;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

public final class WindowsShell {
  private static boolean loaded;

  private WindowsShell() {}

  public static void identifyLauncher(Path appHome) {
    try {
      if (load(appHome)) check(setAppUserModelId(), "identify the Launcher on the taskbar");
    } catch (IOException failure) {
      System.err.println(failure.getMessage());
    }
  }

  public static void identifyShortcut(Path appHome, Path link) throws IOException {
    if (load(appHome)) check(tagShortcut(link.toString()), "identify the shortcut on the taskbar");
  }

  public static Path knownFolder(Path appHome, boolean programFiles) {
    try {
      String value = load(appHome) ? knownFolder(programFiles) : null;
      return value == null ? null : Path.of(value).toAbsolutePath().normalize();
    } catch (IOException | UnsatisfiedLinkError unavailable) {
      return null;
    }
  }

  public static boolean cloudFolder(Path appHome, Path folder) {
    try {
      return load(appHome) && hasCloudFileAttributes(folder.toString());
    } catch (IOException | UnsatisfiedLinkError unavailable) {
      return false;
    }
  }

  public static boolean elevated(Path appHome) throws IOException {
    return load(appHome) && elevatedToken();
  }

  public static void elevate(Path appHome, Path starter, String... arguments) throws IOException {
    if (!load(appHome)) throw new IOException("Windows installation support is unavailable.");
    int result = runElevated(starter.toString(), arguments);
    if (result == -1223) throw new IOException("Administrator permission was declined.");
    if (result != 0) throw new IOException("The Windows installation helper returned " + result + ".");
  }

  private static synchronized boolean load(Path appHome) throws IOException {
    if (!System.getProperty("os.name", "").startsWith("Windows")) return false;
    if (loaded) return true;
    var library = appHome.resolve("bin/hict-launcher-shell.dll").toAbsolutePath();
    if (!Files.isRegularFile(library)) return false;
    try {
      System.load(library.toString());
      loaded = true;
      return true;
    } catch (UnsatisfiedLinkError failure) {
      throw new IOException("Could not load the Windows Launcher shell integration", failure);
    }
  }

  private static void check(int result, String operation) throws IOException {
    if (result < 0) throw new IOException("Windows could not " + operation + " (0x" + Integer.toHexString(result) + ").");
  }

  private static native int setAppUserModelId();
  private static native int tagShortcut(String path);
  private static native String knownFolder(boolean programFiles);
  private static native boolean hasCloudFileAttributes(String path);
  private static native boolean elevatedToken();
  private static native int runElevated(String executable, String[] arguments);
}
