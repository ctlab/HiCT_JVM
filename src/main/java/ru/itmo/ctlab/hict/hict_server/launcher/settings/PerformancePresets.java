package ru.itmo.ctlab.hict.hict_server.launcher.settings;

import com.sun.management.OperatingSystemMXBean;

import java.lang.management.ManagementFactory;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;

public record PerformancePresets(int processors, long physicalBytes) {
  public enum Preset {
    AUTOMATIC("Automatic"), LIGHT("Light"), HEAVY("Heavy"), CUSTOM("Custom");

    private final String label;
    Preset(String label) { this.label = label; }
    @Override public String toString() { return label; }
  }

  private static final Pattern MEMORY = Pattern.compile("([0-9]+)\\s*([kmgt](?:i?b)?|b)?", Pattern.CASE_INSENSITIVE);

  public static PerformancePresets system() {
    var system = ManagementFactory.getOperatingSystemMXBean();
    long bytes = system instanceof OperatingSystemMXBean extended
      ? extended.getTotalMemorySize() : Runtime.getRuntime().maxMemory();
    return new PerformancePresets(Runtime.getRuntime().availableProcessors(), bytes);
  }

  public Map<String, String> values(Preset preset) {
    var settings = new LinkedHashMap<String, String>();
    if (preset == Preset.CUSTOM) return settings;
    int workers = preset == Preset.LIGHT ? Math.max(1, processors / 4) : processors;
    long memory = physicalBytes / (preset == Preset.LIGHT ? 4 : 2);
    for (var descriptor : SettingsCatalog.descriptors()) {
      if (descriptor.page() != SettingDescriptor.Page.PERFORMANCE) continue;
      boolean automatic = preset == Preset.AUTOMATIC;
      String value = switch (descriptor.type()) {
        case THREADS -> automatic ? "" : Integer.toString(workers);
        case MEMORY -> automatic || descriptor.key().equals(ru.itmo.ctlab.hict.hict_server.workers.WorkerMemoryBudget.SETTING)
          ? "" : Long.toString(memory);
        default -> null;
      };
      if (value != null) settings.put(descriptor.key(), value);
    }
    return settings;
  }

  public static long memoryBytes(String value) {
    var normalized = value.strip().toLowerCase(Locale.ROOT);
    if (java.util.Set.of("0", "-1", "false", "no", "none", "off", "unlimited").contains(normalized)) {
      return Long.MAX_VALUE;
    }
    var matcher = MEMORY.matcher(normalized);
    if (!matcher.matches()) throw new IllegalArgumentException("Enter a memory size such as 16 GB or 512 MB.");
    String suffix = matcher.group(2) == null ? "b" : matcher.group(2);
    int exponent = switch (suffix.charAt(0)) {
      case 'k' -> 1;
      case 'm' -> 2;
      case 'g' -> 3;
      case 't' -> 4;
      default -> 0;
    };
    try {
      long bytes = Math.multiplyExact(Long.parseLong(matcher.group(1)), 1L << (10 * exponent));
      if (bytes == 0) throw new ArithmeticException();
      return bytes;
    } catch (ArithmeticException | NumberFormatException invalid) {
      throw new IllegalArgumentException("Enter a positive memory size within the supported range.");
    }
  }

  public String summary(Preset preset) {
    String machine = "This computer: " + processors + " threads, " + (physicalBytes >> 30) + " GB memory.";
    return switch (preset) {
      case LIGHT -> machine + " Conversions: up to " + Math.max(1, processors / 4) + " threads, "
        + (physicalBytes >> 32) + " GB. Light leaves most of the computer free for other work.";
      case HEAVY -> machine + " Conversions: up to " + processors + " threads, " + (physicalBytes >> 31) + " GB.";
      case AUTOMATIC -> machine + " HiCT chooses the conversion limits.";
      case CUSTOM -> machine + " HiCT uses your custom conversion limits.";
    };
  }
}
