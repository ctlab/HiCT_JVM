package ru.itmo.ctlab.hict.hict_server.launcher.ui;

import com.formdev.flatlaf.FlatDarkLaf;
import com.formdev.flatlaf.FlatLightLaf;

import java.io.IOException;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;

public enum Theme {
  SYSTEM, LIGHT, DARK;

  public void apply() {
    if (this == DARK || (this == SYSTEM && systemDark())) {
      FlatDarkLaf.setup();
    } else {
      FlatLightLaf.setup();
    }
  }

  public static Theme fromSetting(String setting) {
    if (setting != null) {
      for (Theme theme : values()) {
        if (theme.name().equalsIgnoreCase(setting)) {
          return theme;
        }
      }
    }
    return SYSTEM;
  }

  private static boolean systemDark() {
    String os = System.getProperty("os.name", "").toLowerCase(Locale.ROOT);
    List<String> command;
    if (os.contains("mac") || os.contains("darwin")) {
      command = List.of("defaults", "read", "-g", "AppleInterfaceStyle");
    } else if (os.contains("win")) {
      command = List.of("reg", "query",
        "HKCU\\Software\\Microsoft\\Windows\\CurrentVersion\\Themes\\Personalize", "/v", "AppsUseLightTheme");
    } else {
      command = List.of("gsettings", "get", "org.gnome.desktop.interface", "color-scheme");
    }
    Process process = null;
    try {
      process = new ProcessBuilder(command).redirectError(ProcessBuilder.Redirect.DISCARD).start();
      if (!process.waitFor(850, TimeUnit.MILLISECONDS) || process.exitValue() != 0) {
        return false;
      }
      String result = new String(process.getInputStream().readNBytes(1024), java.nio.charset.StandardCharsets.UTF_8)
        .strip().toLowerCase(Locale.ROOT);
      return (os.contains("win") && !os.contains("darwin")) ? result.endsWith("0x0") : result.contains("dark");
    } catch (IOException ignored) {
      return false;
    } catch (InterruptedException cancelled) {
      Thread.currentThread().interrupt();
      return false;
    } finally {
      if (process != null && process.isAlive()) {
        process.destroyForcibly();
      }
    }
  }
}
