package ru.itmo.ctlab.hict.hict_server.launcher.ui;

import com.formdev.flatlaf.FlatDarkLaf;
import com.formdev.flatlaf.FlatLightLaf;
import com.formdev.flatlaf.FlatLaf;
import com.formdev.flatlaf.util.UIScale;

import java.awt.Color;
import java.io.IOException;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import javax.swing.UIManager;
import javax.swing.plaf.FontUIResource;

public enum Theme {
  SYSTEM, LIGHT, DARK;

  public void apply() {
    boolean dark = this == DARK || (this == SYSTEM && systemDark());
    if (dark) {
      FlatDarkLaf.setup();
    } else {
      FlatLightLaf.setup();
    }
    // Keep the platform's font family while applying zoom to the Launcher base size.
    var defaults = UIManager.getLookAndFeelDefaults();
    var font = defaults.getFont("defaultFont");
    defaults.put("defaultFont", new FontUIResource(
      font.deriveFont(LauncherSizing.BASE_FONT_SIZE * UIScale.getZoomFactor())));
    UIManager.put("Panel.background", color(dark ? 0x1e2126 : 0xf6f7f9));
    UIManager.put("Label.foreground", color(dark ? 0xeef0f3 : 0x1f2937));
    UIManager.put("Label.disabledForeground", color(dark ? 0xaab2bf : 0x5b6472));
    UIManager.put("HiCT.card", color(dark ? 0x2a2e35 : 0xffffff));
    UIManager.put("HiCT.border", color(dark ? 0x3d434d : 0xd0d5dd));
    UIManager.put("HiCT.notice", color(dark ? 0x1e2a44 : 0xeef2ff));
    UIManager.put("HiCT.link", color(dark ? 0x8ab4ff : 0x1e55c5));
    UIManager.put("HiCT.primary", color(0x2563eb));
    UIManager.put("HiCT.error", color(dark ? 0xfca5a5 : 0xa52620));
    UIManager.put("HiCT.success", color(dark ? 0x86efac : 0x146c43));
    FlatLaf.updateUI();
  }

  private static Color color(int rgb) { return new Color(rgb); }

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
