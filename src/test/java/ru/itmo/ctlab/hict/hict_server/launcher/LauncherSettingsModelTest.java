package ru.itmo.ctlab.hict.hict_server.launcher;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import ru.itmo.ctlab.hict.hict_server.launcher.core.LauncherSettingsStore;
import ru.itmo.ctlab.hict.hict_server.launcher.settings.PerformancePresets;
import ru.itmo.ctlab.hict.hict_server.launcher.settings.PerformancePresets.Preset;
import ru.itmo.ctlab.hict.hict_server.launcher.settings.SettingDescriptor;
import ru.itmo.ctlab.hict.hict_server.launcher.settings.SettingsCatalog;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

class LauncherSettingsModelTest {
  @TempDir Path scratch;

  @Test
  void retainsEverySettingFromThePublishedLauncher() {
    // Environment keys declared by the 2.0.543 Launcher.
    var published = """
      DATA_DIR
      HICT_TEMP_DIR
      PROCESSED_DIR
      HICT_BIND_HOST
      HICT_PORT
      MIN_DS_POOL
      MAX_DS_POOL
      HICT_WORKERS_TOTAL_MAX
      HICT_WORKERS_QUEUE_CAPACITY
      HICT_WORKERS_KEEPALIVE_SECONDS
      HICT_WORKERS_UI_MIN
      HICT_WORKERS_UI_MAX
      HICT_WORKERS_ASSEMBLY_MIN
      HICT_WORKERS_ASSEMBLY_MAX
      HICT_WORKERS_TILE_MIN
      HICT_WORKERS_TILE_MAX
      HICT_WORKERS_TRACK_MIN
      HICT_WORKERS_TRACK_MAX
      HICT_WORKERS_EXPORT_MIN
      HICT_WORKERS_EXPORT_MAX
      HICT_CONVERSION_THREADS
      HICT_HICTK_THREADS
      HICT_ALIGNMENT_THREADS
      HICT_SEQUENCE_THREADS
      HICT_MODDOTPLOT_THREADS
      HICT_CONVERSION_MAX_MEMORY_BYTES
      HICT_IMPORT_MAX_MEMORY_BYTES
      HICT_EXPORT_MAX_MEMORY_BYTES
      HICT_TRACK_PRECOMPUTE_JOB_THREADS
      HICT_TRACK_PRECOMPUTE_WORKER_THREADS
      TILE_SIZE
      HICT_BUILD_RESOLUTION_PYRAMID
      HICT_MATRIX_QUERY_MAX_ELEMENTS
      HICT_BLOCK_DATA_CACHE_BYTES
      HICT_BLOCK_META_ROW_CACHE_ROWS
      HICT_EXPORT_GAP_LENGTH_BP
      WEBUI_ROOT
      HICT_TOOLCHAIN_DIR
      HICT_HICTK_BIN
      HICT_MINIMAP2_BIN
      HICT_MM2PLUS_AVX2_BIN
      HICT_MM2PLUS_AVX512_BIN
      HICT_DOTPLOT_ALIGNER
      HICT_COOLER_BIN
      HICT_PYTHON_BIN
      HICT_SEQKIT_BIN
      HICT_MODDOTPLOT_CLI_BIN
      HICT_MODDOTPLOT_BIN
      HICT_NATIVE_LIBRARY_DIR
      HICT_NATIVE_LIBRARY_PATH
      HICT_JAVA_OPTS
      """.lines().collect(Collectors.toSet());
    var environment = SettingsCatalog.descriptors().stream().filter(SettingDescriptor::isEnvironmentSetting)
      .map(SettingDescriptor::key).toList();
    var allKeys = SettingsCatalog.descriptors().stream().map(SettingDescriptor::key).toList();
    assertEquals(allKeys.size(), Set.copyOf(allKeys).size());
    assertTrue(environment.containsAll(published));
    assertEquals(51, published.size());
    assertTrue(environment.contains("HICT_BLASTN_BIN"));
  }

  @Test
  void readsAndSavesPublishedPropertiesWithoutRewritingAnUnchangedFile() throws Exception {
    Path file = scratch.resolve("launcher.properties");
    try (var source = getClass().getResourceAsStream("/launcher/launcher-2.0.543.properties")) {
      assertNotNull(source);
      Files.copy(source, file);
    }
    byte[] exact = Files.readAllBytes(file);
    var settings = new Properties();
    LauncherSettingsStore.read(file, settings);
    assertEquals("map collection", settings.getProperty("DATA_DIR"));
    assertEquals("map collection/processed", settings.getProperty("PROCESSED_DIR"));
    assertEquals("8791", settings.getProperty("HICT_PORT"));
    assertEquals("12g", settings.getProperty("HICT_IMPORT_MAX_MEMORY_BYTES"));
    assertEquals("-Xmx2g", settings.getProperty("HICT_JAVA_OPTS"));
    assertEquals("false", settings.getProperty("openAfterStart"));
    LauncherSettingsStore.saveIfChanged(file, settings);
    assertArrayEquals(exact, Files.readAllBytes(file));
    settings.setProperty("HICT_PORT", "8792");
    LauncherSettingsStore.saveIfChanged(file, settings);
    var loaded = new Properties();
    LauncherSettingsStore.read(file, loaded);
    assertEquals(settings, loaded);
  }

  @Test
  void presetsChangeConversionThreadsAndBudgetsWithTheHostBudget() {
    var hardware = new PerformancePresets(32, 64L << 30);
    for (var entry : Map.of(Preset.LIGHT, 8, Preset.HEAVY, 32).entrySet()) {
      var config = hardware.values(entry.getKey());
      assertEquals(entry.getValue().toString(), config.get("HICT_CONVERSION_THREADS"));
      assertEquals(entry.getValue().toString(), config.get("HICT_WORKERS_TOTAL_MAX"));
      long expectedBudget = (entry.getKey() == Preset.LIGHT ? 16L : 32L) << 30;
      for (String key : Arrays.asList("HICT_CONVERSION_MAX_MEMORY_BYTES", "HICT_IMPORT_MAX_MEMORY_BYTES",
        "HICT_EXPORT_MAX_MEMORY_BYTES")) {
        assertEquals(Long.toString(expectedBudget), config.get(key));
      }
    }
    assertTrue(hardware.values(Preset.AUTOMATIC).values().stream().allMatch(String::isEmpty));
    assertEquals("1", new PerformancePresets(2, 8L << 30).values(Preset.LIGHT).get("HICT_CONVERSION_THREADS"));
  }

  @Test
  void parsesMemoryUnitsAndChecksInvalidValues() {
    assertEquals(16L << 30, PerformancePresets.memoryBytes("16 GB"));
    assertEquals(16L << 30, PerformancePresets.memoryBytes("16g"));
    assertEquals(512L << 20, PerformancePresets.memoryBytes("512 MB"));
    assertEquals(1024L << 20, PerformancePresets.memoryBytes("1024m"));
    assertThrows(IllegalArgumentException.class, () -> PerformancePresets.memoryBytes("512 bananas"));
    assertThrows(IllegalArgumentException.class, () -> PerformancePresets.memoryBytes("99999999999999t"));
    var settings = SettingsCatalog.descriptors();
    var port = settings.stream().filter(setting -> setting.key().equals("HICT_PORT")).findFirst().orElseThrow();
    assertNull(port.error("8791"));
    assertNotNull(port.error("65536"));
  }
}
