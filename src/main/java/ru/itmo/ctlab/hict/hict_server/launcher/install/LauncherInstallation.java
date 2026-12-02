package ru.itmo.ctlab.hict.hict_server.launcher.install;

import io.vertx.core.json.JsonObject;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/** Installation preferences and Launcher-to-Launcher handoff. */
public final class LauncherInstallation {
  private static final String READY_FILE = "HICT_LAUNCHER_READY_FILE";
  private static final String READY_PREFIX = ".hict-launcher-ready-";

  public record Preferences(String mode, boolean portableNote) {}

  private final InstallManager manager;
  private final Path payload;

  public LauncherInstallation(Path payload) {
    this(new InstallManager(InstallPaths.system()), payload);
  }

  LauncherInstallation(InstallManager manager, Path payload) {
    this.manager = manager;
    this.payload = payload.toAbsolutePath().normalize();
  }

  public InstallManager manager() { return manager; }
  public Path payload() { return payload; }
  public boolean canInstall() { return Files.isRegularFile(payload.resolve("payload-files.sha256")); }

  public boolean installed() {
    try {
      Path versions = InstallManager.absoluteThroughExistingParents(manager.paths().root()).resolve("versions");
      Path source = payload.toRealPath();
      return versions.equals(source.getParent()) && PackageInventory.validVersion(source.getFileName().toString());
    } catch (IOException unavailable) {
      return false;
    }
  }

  public Preferences preferences() throws IOException {
    var saved = InstallManager.json(preferencesFile());
    String mode = saved.getString("mode");
    if (!"installed".equals(mode) && !"portable".equals(mode)) mode = null;
    return new Preferences(mode, saved.getBoolean("portableNote", true));
  }

  public void save(Preferences preferences) throws IOException {
    Path path = preferencesFile();
    Files.createDirectories(path.getParent());
    InstallManager.writeAtomic(path, new JsonObject().put("mode", preferences.mode())
      .put("portableNote", preferences.portableNote()).encodePrettily() + "\n");
  }

  private Path preferencesFile() { return manager.paths().config().resolve("launcher-state.json"); }

  public boolean shouldAsk(Preferences preference) throws IOException {
    if (!canInstall() || installed() || "1".equals(System.getenv("HICT_LAUNCHER_NO_FIRST_RUN"))
      || "1".equals(System.getenv("HICT_EXPLICIT_PORTABLE")) || Boolean.getBoolean("hict.launcher.explicitPortable")) {
      return false;
    }
    if (preference.mode() == null) return true;
    if ("installed".equals(preference.mode())) {
      return !PackageInventory.version(payload).equals(manager.status().current());
    }
    return false;
  }

  public Path defaultData(Path current, Path portableDefault, boolean installing) {
    return defaultData(current, portableDefault, installing, System.getenv());
  }

  Path defaultData(Path current, Path portableDefault, boolean installing, Map<String, String> environment) {
    Path configured = configuredMapsDirectory(environment);
    if (configured != null) return configured;
    if (current != null && Files.isDirectory(current)) {
      try (var files = Files.list(current)) {
        if (files.anyMatch(path -> Files.isRegularFile(path)
          && path.getFileName().toString().toLowerCase(Locale.ROOT).endsWith(".hict.hdf5"))) return current;
      } catch (IOException unavailable) {
        // Use the suggested folder if the previous folder cannot be inspected.
      }
    }
    return installing ? manager.paths().home().resolve("HiCT") : portableDefault;
  }

  public static Path configuredMapsDirectory() { return configuredMapsDirectory(System.getenv()); }

  private static Path configuredMapsDirectory(Map<String, String> environment) {
    String data = environment.get("DATA_DIR");
    if (data != null && !data.isBlank() && !"1".equals(environment.get("HICT_LAUNCHER_DEFAULT_DATA_DIR"))) {
      return Path.of(data.trim()).toAbsolutePath().normalize();
    }
    String home = environment.get("HICT_HOME");
    return home == null || home.isBlank() ? null : Path.of(home.trim()).toAbsolutePath().normalize().resolve("data");
  }

  public Path installedStarter(InstallManager.Status status) {
    Path version = status.root().resolve("versions").resolve(status.current());
    return switch (manager.paths().platform()) {
      case LINUX -> Files.isExecutable(status.root().resolve("hict"))
        ? status.root().resolve("hict") : version.resolve("bin/hict");
      case MAC -> {
        Path app = manager.paths().applications().resolve("HiCT.app/Contents/MacOS/HiCT");
        yield Files.isExecutable(app) ? app : version.resolve("bin/hict");
      }
      case WINDOWS -> Files.isRegularFile(status.root().resolve("HiCT.exe"))
        ? status.root().resolve("HiCT.exe") : version.resolve("bin/hict-cli.exe");
    };
  }

  public boolean startInstalled(InstallManager.Status status) throws IOException, InterruptedException {
    Path ready = Files.createTempFile(status.root(), READY_PREFIX, ".tmp");
    try {
      Process child = start(installedStarter(status), status.dataDirectory(), ready, false);
      long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
      while (System.nanoTime() < deadline) {
        if (Files.size(ready) != 0 && Files.readString(ready).equals("ready\n")) return true;
        if (!child.isAlive()) return false;
        Thread.sleep(100);
      }
      return false;
    } finally {
      Files.deleteIfExists(ready);
    }
  }

  public void announceReady() throws IOException {
    String requested = System.getenv(READY_FILE);
    if (requested == null || requested.isBlank() || !installed()) return;
    Path marker = Path.of(requested).toAbsolutePath().normalize();
    Path root = InstallManager.absoluteThroughExistingParents(manager.paths().root());
    if (marker.getParent().equals(root) && marker.getFileName().toString().startsWith(READY_PREFIX)
      && Files.isRegularFile(marker, LinkOption.NOFOLLOW_LINKS) && Files.size(marker) == 0) {
      Files.writeString(marker, "ready\n", StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
    }
  }

  public void startPortable(Path copy, Path data) throws IOException {
    Path command = copy.resolve(manager.paths().platform() == InstallPaths.Platform.WINDOWS
      ? "bin/hict-cli.exe" : "bin/hict");
    start(command, data, null, true);
  }

  public void restartUpdated(InstallManager.Status status) throws IOException {
    Path starter = manager.paths().platform() == InstallPaths.Platform.MAC
      ? manager.paths().versionDirectory(status.current()).resolve("HiCT.app/Contents/MacOS/HiCT")
      : installedStarter(status);
    if (!Files.isRegularFile(starter)) throw new IOException("The HiCT update starter is unavailable.");
    start(starter, status.dataDirectory(), null, false);
  }

  public void restartPortablePackage(Path packageFile, Path data) throws IOException {
    start(packageFile, data, null, true);
  }

  private Process start(Path command, Path data, Path ready, boolean portable) throws IOException {
    var arguments = new ArrayList<>(List.of(command.toString(), "launcher"));
    if (portable && command.getFileName().toString().endsWith(".run")) arguments.addFirst("/bin/sh");
    var process = new ProcessBuilder(arguments).directory(command.getParent().toFile());
    var environment = process.environment();
    for (String key : List.of("WEBUI_ROOT", "HICT_BROWSER_DIR", "HICT_TOOLCHAIN_DIR", "HICT_JHDF5_NATIVES_ARCHIVE")) {
      var value = environment.get(key);
      if (value != null && Path.of(value).toAbsolutePath().normalize().startsWith(payload)) environment.remove(key);
    }
    for (String key : List.of("HICT_APP_HOME", "HICT_JAR_PATH", "HICT_PORTABLE_DATA_DIR", "HICT_PORTABLE_PACKAGE_PATH",
      "HICT_PORTABLE_EXE_PATH", "HICT_UPDATE_PENDING_VERSION", READY_FILE, "HICT_EXPLICIT_PORTABLE",
      "HICT_WINDOWS_LAUNCHER_ARGV")) environment.remove(key);
    if (data != null) environment.put("DATA_DIR", data.toString());
    environment.put("HICT_LAUNCHER_DEFAULT_DATA_DIR", "1");
    environment.put("HICT_LAUNCHER_SELECTED_DATA_DIR", "1");
    if (ready != null) environment.put(READY_FILE, ready.toString());
    if (portable) environment.put("HICT_EXPLICIT_PORTABLE", "1");
    environment.putIfAbsent("HICT_LAUNCHER_CONFIG", manager.paths().config().resolve("launcher.properties").toString());
    return process.redirectOutput(ProcessBuilder.Redirect.DISCARD).redirectError(ProcessBuilder.Redirect.DISCARD).start();
  }
}
