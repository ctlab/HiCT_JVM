package ru.itmo.ctlab.hict.hict_server.launcher.core;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class BrowserBundles {
  private BrowserBundles() {}

  private static final Pattern JSON_STRING_FIELD_PATTERN = Pattern.compile("\"%s\"\\s*:\\s*\"([^\"]*)\"");

  public record Bundle(String name, String engine, int priority, Path root, Path executable, List<String> arguments) {}

  public static List<Bundle> select(List<Bundle> bundles, String mode) {
    if ("system".equals(mode)) {
      return List.of();
    }
    final var selected = bundles.stream()
      .filter(bundle -> "tauri".equals(mode) ? isTauriBundle(bundle) : isElectronBundle(bundle))
      .toList();
    if (!"tauri".equals(mode) || selected.isEmpty()) {
      return selected;
    }
    final var withFallback = new ArrayList<>(selected);
    bundles.stream()
      .filter(BrowserBundles::isElectronBundle)
      .forEach(withFallback::add);
    return List.copyOf(withFallback);
  }

  public static List<Bundle> detectBrowserBundles(final Path root) {
    final var bundles = new ArrayList<Bundle>();
    final var rootBundle = detectBrowserBundle(root);
    if (rootBundle != null) {
      bundles.add(rootBundle);
    }
    if (Files.isDirectory(root)) {
      try (var children = Files.list(root)) {
        children
          .filter(Files::isDirectory)
          .sorted()
          .map(BrowserBundles::detectBrowserBundle)
          .filter(Objects::nonNull)
          .forEach(bundles::add);
      } catch (final IOException ignored) {
        // No bundled browser is still a valid portable configuration.
      }
    }
    bundles.sort(Comparator.comparingInt(Bundle::priority).thenComparing(Bundle::name));
    return List.copyOf(bundles);
  }

  private static Bundle detectBrowserBundle(final Path root) {
    final var manifest = root.resolve("manifest.json");
    if (!Files.isRegularFile(manifest)) {
      return null;
    }
    try {
      final var manifestText = Files.readString(manifest);
      final var name = Objects.requireNonNullElse(extractJsonString(manifestText, "name"), "Bundled browser");
      final var engine = Objects.requireNonNullElse(extractJsonString(manifestText, "engine"), "unknown");
      final var priority = extractJsonInt(manifestText, "priority", defaultBrowserPriority(engine));
      final var command = extractJsonString(manifestText, "command");
      if (command == null || command.isBlank()) {
        return null;
      }
      final var executable = root.resolve(command.replace('/', java.io.File.separatorChar)).normalize();
      if (!Files.isRegularFile(executable)) {
        return null;
      }
      return new Bundle(name, engine, priority, root, executable, extractJsonStringArray(manifestText, "arguments"));
    } catch (final IOException ignored) {
      return null;
    }
  }

  private static int defaultBrowserPriority(final String engine) {
    final var normalized = engine.toLowerCase(Locale.ROOT);
    if (normalized.contains("tauri")) {
      return 10;
    }
    if (normalized.contains("electron") || normalized.contains("chromium")) {
      return 50;
    }
    return 100;
  }

  public static boolean isTauriBundle(final Bundle bundle) {
    final var normalized = (bundle.engine() + " " + bundle.name()).toLowerCase(Locale.ROOT);
    return normalized.contains("tauri");
  }

  public static boolean isElectronBundle(final Bundle bundle) {
    final var normalized = (bundle.engine() + " " + bundle.name()).toLowerCase(Locale.ROOT);
    return normalized.contains("electron") || normalized.contains("chromium");
  }

  public static String browserBundleNames(final List<Bundle> bundles) {
    return bundles.stream()
      .map(bundle -> bundle.name() + " [" + bundle.engine() + "]")
      .reduce((left, right) -> left + ", " + right)
      .orElse("none");
  }

  private static String extractJsonString(final String text, final String key) {
    final var pattern = Pattern.compile(JSON_STRING_FIELD_PATTERN.pattern().formatted(Pattern.quote(key)));
    final Matcher matcher = pattern.matcher(text);
    if (!matcher.find()) {
      return null;
    }
    return matcher.group(1)
      .replace("\\\\", "\\")
      .replace("\\\"", "\"");
  }

  private static int extractJsonInt(final String text, final String key, final int fallback) {
    final var pattern = Pattern.compile("\"%s\"\\s*:\\s*(-?\\d+)".formatted(Pattern.quote(key)));
    final Matcher matcher = pattern.matcher(text);
    if (!matcher.find()) {
      return fallback;
    }
    try {
      return Integer.parseInt(matcher.group(1));
    } catch (final NumberFormatException ignored) {
      return fallback;
    }
  }

  private static List<String> extractJsonStringArray(final String text, final String key) {
    final var pattern = Pattern.compile("\"%s\"\\s*:\\s*\\[(.*?)]".formatted(Pattern.quote(key)), Pattern.DOTALL);
    final Matcher matcher = pattern.matcher(text);
    if (!matcher.find()) {
      return List.of();
    }
    final var values = new ArrayList<String>();
    final Matcher valueMatcher = Pattern.compile("\"((?:\\\\.|[^\"])*)\"").matcher(matcher.group(1));
    while (valueMatcher.find()) {
      values.add(unescapeJsonString(valueMatcher.group(1)));
    }
    return List.copyOf(values);
  }

  private static String unescapeJsonString(final String value) {
    final var result = new StringBuilder(value.length());
    boolean escaping = false;
    for (int i = 0; i < value.length(); i++) {
      final var ch = value.charAt(i);
      if (!escaping) {
        if (ch == '\\') {
          escaping = true;
        } else {
          result.append(ch);
        }
        continue;
      }
      result.append(switch (ch) {
        case '"', '\\', '/' -> ch;
        case 'b' -> '\b';
        case 'f' -> '\f';
        case 'n' -> '\n';
        case 'r' -> '\r';
        case 't' -> '\t';
        default -> ch;
      });
      escaping = false;
    }
    if (escaping) {
      result.append('\\');
    }
    return result.toString();
  }
}
