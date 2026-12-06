package ru.itmo.ctlab.hict.hict_server.launcher.settings;

import ru.itmo.ctlab.hict.hict_server.network.TlsTrust;
import ru.itmo.ctlab.hict.hict_server.workers.WorkerMemoryBudget;
import java.util.List;
import java.util.Set;

import static ru.itmo.ctlab.hict.hict_server.launcher.settings.SettingDescriptor.Kind.*;
import static ru.itmo.ctlab.hict.hict_server.launcher.settings.SettingDescriptor.Page.*;

public final class SettingsCatalog {
  private static final Set<String> TOOL_THREAD_KEYS = Set.of(
    "HICT_CONVERSION_THREADS", "HICT_HICTK_THREADS", "HICT_ALIGNMENT_THREADS",
    "HICT_SEQUENCE_THREADS", "HICT_MODDOTPLOT_THREADS"
  );
  private static final List<SettingDescriptor> DESCRIPTORS = List.of(
    setting("HICT_TEMP_DIR", FOLDERS, "Folders", "Temporary work folder", "", DIR, "", false),
    setting("PROCESSED_DIR", FOLDERS, "Folders", "Converted and cached files", "", DIR, "", false),
    setting("HICT_BIND_HOST", NETWORK, "Network", "Who can open HiCT", "Other computers on your network can open the session when HiCT listens on all interfaces.", HOST, "127.0.0.1", false),
    setting("HICT_PORT", NETWORK, "Network", "Port", "HiCT serves the map viewer and its API on this one port.", PORT, "8080", false),
    setting(TlsTrust.ENVIRONMENT_KEY, NETWORK, "Network", "Certificates", "", ENUM, "system", false),
    setting("MIN_DS_POOL", PERFORMANCE, "Server worker pools", "Min dataset pool", "", THREADS, "4", true),
    setting("MAX_DS_POOL", PERFORMANCE, "Server worker pools", "Max dataset pool", "", THREADS, "16", true),
    setting("HICT_WORKERS_TOTAL_MAX", PERFORMANCE, "Server worker pools", "Total worker limit", "", THREADS, "", true),
    setting("HICT_WORKERS_QUEUE_CAPACITY", PERFORMANCE, "Server worker pools", "Worker queue capacity", "", INT, "32", true),
    setting("HICT_WORKERS_KEEPALIVE_SECONDS", PERFORMANCE, "Server worker pools", "Worker keepalive, seconds", "", INT, "30", true),
    setting("HICT_WORKERS_UI_MIN", PERFORMANCE, "Server worker pools", "UI workers min", "", THREADS, "", true),
    setting("HICT_WORKERS_UI_MAX", PERFORMANCE, "Server worker pools", "UI workers max", "", THREADS, "", true),
    setting("HICT_WORKERS_ASSEMBLY_MIN", PERFORMANCE, "Server worker pools", "Assembly workers min", "", THREADS, "", true),
    setting("HICT_WORKERS_ASSEMBLY_MAX", PERFORMANCE, "Server worker pools", "Assembly workers max", "", THREADS, "", true),
    setting("HICT_WORKERS_TILE_MIN", PERFORMANCE, "Server worker pools", "Tile workers min", "", THREADS, "", true),
    setting("HICT_WORKERS_TILE_MAX", PERFORMANCE, "Server worker pools", "Tile workers max", "", THREADS, "", true),
    setting("HICT_WORKERS_TRACK_MIN", PERFORMANCE, "Server worker pools", "Track workers min", "", THREADS, "", true),
    setting("HICT_WORKERS_TRACK_MAX", PERFORMANCE, "Server worker pools", "Track workers max", "", THREADS, "", true),
    setting("HICT_WORKERS_EXPORT_MIN", PERFORMANCE, "Server worker pools", "Export workers min", "", THREADS, "", true),
    setting("HICT_WORKERS_EXPORT_MAX", PERFORMANCE, "Server worker pools", "Export workers max", "", THREADS, "", true),
    setting("HICT_CONVERSION_THREADS", PERFORMANCE, "Tool threads", "Threads for conversions", "", THREADS, "-1", true),
    setting("HICT_HICTK_THREADS", PERFORMANCE, "Tool threads", "Threads for hictk", "", THREADS, "-1", true),
    setting("HICT_ALIGNMENT_THREADS", PERFORMANCE, "Tool threads", "Threads for minimap2 and mm2-plus", "", THREADS, "-1", true),
    setting("HICT_SEQUENCE_THREADS", PERFORMANCE, "Tool threads", "Threads for SeqKit", "", THREADS, "-1", true),
    setting("HICT_MODDOTPLOT_THREADS", PERFORMANCE, "Tool threads", "Threads for ModDotPlot", "", THREADS, "-1", true),
    setting(WorkerMemoryBudget.SETTING, PERFORMANCE, "Memory budgets", "Worker memory limit",
      "Memory per worker. Automatic uses up to one quarter of system memory, capped at 4 GB.", MEMORY, "", false),
    setting("HICT_CONVERSION_MAX_MEMORY_BYTES", PERFORMANCE, "Memory budgets", "Memory for conversions", "Shared by import, export and conversion jobs.", MEMORY, "16g", true),
    setting("HICT_IMPORT_MAX_MEMORY_BYTES", PERFORMANCE, "Memory budgets", "Memory for imports", "", MEMORY, "16g", true),
    setting("HICT_EXPORT_MAX_MEMORY_BYTES", PERFORMANCE, "Memory budgets", "Memory for exports", "", MEMORY, "16g", true),
    setting("HICT_TRACK_PRECOMPUTE_JOB_THREADS", PERFORMANCE, "Tool threads", "Track precompute job threads", "", THREADS, "", true),
    setting("HICT_TRACK_PRECOMPUTE_WORKER_THREADS", PERFORMANCE, "Tool threads", "Concurrent track preparation workers", "", THREADS, "", true),
    setting("TILE_SIZE", ADVANCED, "Server tuning", "Tile size", "", INT, "256", true),
    setting("HICT_BUILD_RESOLUTION_PYRAMID", ADVANCED, "Server tuning", "Build resolution pyramid by default", "", BOOL, "true", true),
    setting("HICT_MATRIX_QUERY_MAX_ELEMENTS", ADVANCED, "Server tuning", "Max matrix query elements", "", INT, "", true),
    setting("HICT_BLOCK_DATA_CACHE_BYTES", ADVANCED, "Server tuning", "Block data cache bytes", "", INT, "", true),
    setting("HICT_BLOCK_META_ROW_CACHE_ROWS", ADVANCED, "Server tuning", "Block-meta row cache rows", "", INT, "", true),
    setting("HICT_EXPORT_GAP_LENGTH_BP", FOLDERS, "Exports", "AGP / FASTA output gap length, bp", "Gap length in base pairs for AGP and FASTA output.", INT, "1000", true),
    setting("WEBUI_ROOT", ADVANCED, "Overrides", "WebUI root override", "", DIR, "", true),
    setting("HICT_TOOLCHAIN_DIR", ADVANCED, "Overrides", "Toolchain directory", "", DIR, "", true),
    setting("HICT_HICTK_BIN", TOOLS, "Tools", "External hictk executable", "", FILE, "", false),
    setting("HICT_MINIMAP2_BIN", TOOLS, "Tools", "External minimap2 executable", "", FILE, "", false),
    setting("HICT_MM2PLUS_AVX2_BIN", TOOLS, "Tools", "External mm2-plus AVX2 executable", "", FILE, "", false),
    setting("HICT_MM2PLUS_AVX512_BIN", TOOLS, "Tools", "External mm2-plus AVX-512 executable", "", FILE, "", false),
    setting("HICT_DOTPLOT_ALIGNER", TOOLS, "Tools", "Dotplot aligner", "", ENUM, "auto", false),
    setting("HICT_COOLER_BIN", TOOLS, "Tools", "External cooler executable", "", FILE, "", false),
    setting("HICT_PYTHON_BIN", ADVANCED, "Overrides", "External Python executable", "", FILE, "", true),
    setting("HICT_SEQKIT_BIN", TOOLS, "Tools", "External SeqKit executable", "", FILE, "", false),
    setting("HICT_MODDOTPLOT_CLI_BIN", TOOLS, "Tools", "External upstream ModDotPlot executable", "", FILE, "", false),
    setting("HICT_MODDOTPLOT_BIN", TOOLS, "Tools", "External HiCT ModDotPlot adapter", "", FILE, "", false),
    setting("HICT_NATIVE_LIBRARY_DIR", ADVANCED, "Overrides", "Native library directory override", "", DIR, "", true),
    setting("HICT_NATIVE_LIBRARY_PATH", ADVANCED, "Overrides", "Native library file override", "", FILE, "", true),
    setting("HICT_JAVA_OPTS", ADVANCED, "Overrides", "Extra JVM options", "", TEXT, "", true),
    setting("HICT_BLASTN_BIN", TOOLS, "Tools", "BLAST+", "", FILE, "", false),
    setting("launcherSize", GENERAL, "General", "Text and window size", "", ENUM, "large", false),
    setting("theme", GENERAL, "General", "Appearance", "Applies to the Launcher. The map viewer has its own theme setting.", ENUM, "system", false),
    setting("browserMode", GENERAL, "General", "Open HiCT in", "If the HiCT window cannot start on this computer, the system browser is used.", ENUM, "tauri", false),
    setting("logLevel", GENERAL, "General", "Log detail", "Detailed and Debug make the log much longer. Use them when reporting a problem.", ENUM, "INFO", false),
    setting("openAfterStart", GENERAL, "General", "Open HiCT when the server has started", "", BOOL, "true", false),
    setting("DATA_DIR", GENERAL, "General", "Data folder (maps, sessions, results)", "", DIR, "", false),
    setting("HICT_AUTOSAVE_MINUTES", GENERAL, "General", "Autosave edits every",
      "Saved only when something changed. Kept in your data folder under HiCT\\autosave. Deleted when you save the session yourself, otherwise after 14 days.", ENUM, "5", false),
    setting("HICT_AUTOSAVE_KEEP", ADVANCED, "Overrides", "Autosave copies to keep per map", "", INT, "3", true),
    setting("joinRunningSessionOnOpen", GENERAL, "General", "Join the running session when HiCT opens", "", BOOL, "true", false),
    setting("updateCheckOnStart", UPDATES, "Updates", "Check for updates on start", "Automatic checks run at most once a day.", BOOL, "true", false),
    setting("verifyUpdateSignatures", UPDATES, "Updates", "Verify update signatures (recommended)", "", BOOL, "true", false),
    setting("updateChannel", UPDATES, "Updates", "Channel", "Development gets every test build from the jvm-sfx-native branch. It is signed with a separate development key.", ENUM, "stable", false),
    setting("nativeProcessingMode", PERFORMANCE, "Performance", "Native processing", "Choose Java only to diagnose a crash.", ENUM, "auto", false)
  );

  private SettingsCatalog() {}

  public static List<SettingDescriptor> descriptors() { return DESCRIPTORS; }

  public static boolean usesThreadSentinels(String key) { return TOOL_THREAD_KEYS.contains(key); }

  public static String environmentKey(String key) {
    return switch (key) {
      case "DATA_DIR" -> "HICT_DATA_DIR";
      case "browserMode" -> "HICT_BROWSER_MODE";
      case "logLevel" -> "HICT_LOG_LEVEL";
      case "nativeProcessingMode" -> "HICT_LAUNCHER_NATIVE_MODE";
      case "updateCheckOnStart" -> "HICT_UPDATE_DISABLE";
      default -> key;
    };
  }

  private static SettingDescriptor setting(String key, SettingDescriptor.Page page, String group,
                                           String label, String hint, SettingDescriptor.Kind type,
                                           String value, boolean advanced) {
    return new SettingDescriptor(key, page, group, label, hint, type, value, advanced);
  }
}
