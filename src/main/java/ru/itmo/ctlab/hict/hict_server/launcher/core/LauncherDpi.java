package ru.itmo.ctlab.hict.hict_server.launcher.core;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

/** Resolves Linux desktop scaling before the launcher initializes AWT. */
public final class LauncherDpi {
  private static final String JAVA_SCALE = "sun.java2d.uiScale";
  private static final Pattern XFT_DPI = Pattern.compile("(?m)^Xft\\.dpi:\\s*([0-9.]+)\\s*$");
  private static final Pattern WINDOWS_TEXT_SIZE = Pattern.compile("(?i)TextScaleFactor\\s+REG_DWORD\\s+0x([0-9a-f]+)");

  private LauncherDpi() {}

  public static void configureBeforeAwt() {
    if (!os().contains("linux") || System.getProperty(JAVA_SCALE) != null
        || System.getenv("GDK_SCALE") != null || "true".equals(System.getProperty("java.awt.headless"))
        || (System.getenv("DISPLAY") == null && System.getenv("WAYLAND_DISPLAY") == null)) return;
    double scale = positive(System.getenv("QT_SCALE_FACTOR"));
    if (scale == 0) scale = positive(System.getenv("HICT_LINUX_DESKTOP_SCALE"));
    if (scale == 0 && System.getenv("DISPLAY") != null) {
      var xft = XFT_DPI.matcher(read("xrdb", "-query"));
      if (xft.find()) scale = positive(xft.group(1)) / 96;
    }
    if (scale == 0 && System.getenv("KDE_FULL_SESSION") != null) {
      for (var client : new String[]{"kreadconfig6", "kreadconfig5"}) {
        scale = positive(read(client, "--file", "kdeglobals", "--group", "KScreen", "--key", "ScaleFactor"));
        if (scale != 0) break;
      }
    }
    if (scale == 0) {
      scale = positive(read("gsettings", "get", "org.gnome.desktop.interface", "scaling-factor")
        .replaceFirst("^uint32\\s+", ""));
    }
    if (scale >= 1 && scale <= 4) {
      System.setProperty(JAVA_SCALE, Double.toString(scale));
      System.setProperty("hict.launcher.linuxDesktopScale", Double.toString(scale));
    }
  }

  public static float windowsTextScale() {
    if (!os().startsWith("windows")) return 1;
    var textScale = WINDOWS_TEXT_SIZE.matcher(read("reg", "query",
      "HKCU\\Software\\Microsoft\\Accessibility", "/v", "TextScaleFactor"));
    if (!textScale.find()) return 1;
    try {
      return Math.clamp(Integer.parseInt(textScale.group(1), 16), 100, 225) / 100.0f;
    } catch (NumberFormatException ignored) {
      return 1;
    }
  }

  private static String os() {
    return System.getProperty("os.name", "").toLowerCase(Locale.ROOT);
  }

  private static double positive(String value) {
    if (value == null || value.isBlank()) return 0;
    try {
      double parsed = Double.parseDouble(value.strip());
      return Double.isFinite(parsed) && parsed > 0 ? parsed : 0;
    } catch (NumberFormatException ignored) {
      return 0;
    }
  }

  private static String read(String... command) {
    Process process = null;
    try {
      process = new ProcessBuilder(command).redirectError(ProcessBuilder.Redirect.DISCARD).start();
      if (process.waitFor(750, TimeUnit.MILLISECONDS) && process.exitValue() == 0)
        return new String(process.getInputStream().readNBytes(16_384), StandardCharsets.UTF_8).strip();
    } catch (IOException ignored) {
      // Other desktop settings providers may be available.
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
    } finally {
      if (process != null && process.isAlive()) process.destroyForcibly();
    }
    return "";
  }
}
