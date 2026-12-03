package ru.itmo.ctlab.hict.hict_server.launcher.settings;

import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;
import java.util.function.Function;

public record SettingDescriptor(String key, Page page, String group, String label, String hint,
                                Kind type, String defaultValue, boolean advanced,
                                Function<String, String> validator) {
  public enum Page {
    GENERAL("General"), FOLDERS("Folders"), NETWORK("Network"), PERFORMANCE("Performance"),
    TOOLS("Tools"), UPDATES("Updates"), INSTALLATION("Installation"), ADVANCED("Advanced");

    private final String title;

    Page(String title) { this.title = title; }

    @Override public String toString() { return title; }
  }

  public enum Kind { DIR, FILE, PORT, HOST, INT, THREADS, MEMORY, ENUM, BOOL, TEXT }

  public SettingDescriptor(String key, Page page, String group, String label, String hint,
                           Kind type, String defaultValue, boolean advanced) {
    this(key, page, group, label, hint, type, defaultValue, advanced,
      value -> validate(key, type, value));
  }

  public boolean isEnvironmentSetting() { return key.equals(key.toUpperCase(Locale.ROOT)); }

  public boolean requiresServerRestart() {
    return isEnvironmentSetting() || key.equals("nativeProcessingMode") || key.equals("logLevel");
  }

  public boolean isPath() { return type == Kind.FILE || type == Kind.DIR; }

  public String error(String value) { return validator.apply(value); }

  private static String validate(String key, Kind type, String rawValue) {
    String value = rawValue.strip();
    if (value.isEmpty()) {
      return key.equals("HICT_PORT") ? "Enter a port from 1024 to 65535." : null;
    }
    try {
      return switch (type) {
        case DIR, FILE -> {
          Path.of(value);
          yield null;
        }
        case PORT -> {
          int port = Integer.parseInt(value);
          yield port >= 1024 && port <= 65535 ? null : "Enter a port from 1024 to 65535.";
        }
        case HOST -> value.chars().anyMatch(c -> Character.isWhitespace(c) || c == '/' || c == '\\')
          ? "Enter a hostname or IP address." : null;
        case INT -> Long.parseLong(value) >= 0 ? null : "Enter a non-negative whole number.";
        case THREADS -> {
          int count = Integer.parseInt(value);
          int min = SettingsCatalog.usesThreadSentinels(key) ? -1 : 1;
          yield count >= min ? null : "Choose Automatic, All, or a positive number of threads.";
        }
        case MEMORY -> {
          PerformancePresets.memoryBytes(value);
          yield null;
        }
        case BOOL -> List.of("true", "false", "1", "0", "yes", "no").contains(value.toLowerCase(Locale.ROOT))
          ? null : "Choose On or Off.";
        case ENUM, TEXT -> null;
      };
    } catch (InvalidPathException badPath) {
      return "Enter a valid path.";
    } catch (NumberFormatException badNumber) {
      return type == Kind.PORT ? "Enter a port from 1024 to 65535." : "Enter a whole number.";
    } catch (IllegalArgumentException badValue) {
      return badValue.getMessage();
    }
  }
}
