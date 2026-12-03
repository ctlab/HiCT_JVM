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
}
