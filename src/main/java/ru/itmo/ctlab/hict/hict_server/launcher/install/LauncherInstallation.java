package ru.itmo.ctlab.hict.hict_server.launcher.install;

import io.vertx.core.json.JsonObject;
import ru.itmo.ctlab.hict.hict_server.launcher.core.LauncherSettingsStore;
import ru.itmo.ctlab.hict.hict_server.launcher.core.WindowsShell;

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
  private static final String PORTABLE_UPDATE_VERSION = "HICT_PORTABLE_UPDATE_VERSION";
  private static final String PORTABLE_UPDATE_READY = "HICT_PORTABLE_UPDATE_READY";
  private static final String PORTABLE_UPDATE_PREFIX = "hict-portable-update-";

  public record Preferences(String mode, boolean portableNote) {}

  private final InstallManager manager;
  private final Path payload;

  public LauncherInstallation(Path payload) {
    this(new InstallManager(pathsForPayload(payload)), payload);
  }

  static InstallPaths pathsForPayload(Path payload) {
    var user = InstallPaths.system();
    if (user.platform() != InstallPaths.Platform.WINDOWS) return user;
    var systemRoot = WindowsInstallFolders.programRoot(payload);
    try {
      if (systemRoot != null && Files.isDirectory(systemRoot) &&
          payload.toRealPath().getParent().equals(systemRoot.toRealPath().resolve("versions"))) {
        return InstallPaths.windowsSystem(user, systemRoot);
      }
    } catch (IOException unavailable) {
      // A Launcher outside the installed version layout remains portable.
    }
    return user;
  }

  LauncherInstallation(InstallManager manager, Path payload) {
    this.manager = manager;
    this.payload = payload.toAbsolutePath().normalize();
  }

  public InstallManager manager() { return manager; }
  public Path payload() { return payload; }
  public boolean systemWide() { return manager.paths().systemWide(); }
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
    boolean windows = manager.paths().platform() == InstallPaths.Platform.WINDOWS;
    if (windows && installing) {
      Path saved = savedWindowsData(environment);
      if (saved != null) return saved;
    }
    if (current != null && Files.isDirectory(current)) {
      try (var files = Files.list(current)) {
        if (files.anyMatch(path -> Files.isRegularFile(path)
          && path.getFileName().toString().toLowerCase(Locale.ROOT).endsWith(".hict.hdf5"))) return current;
      } catch (IOException unavailable) {
        // Use the suggested folder if the previous folder cannot be inspected.
      }
    }
    if (!installing) return portableDefault;
    return windows ? WindowsInstallFolders.defaultData(payload, manager.paths().home(), environment).path()
      : manager.paths().home().resolve("HiCT");
  }

  private Path savedWindowsData(Map<String, String> environment) {
    String explicit = environment.get("HICT_LAUNCHER_CONFIG");
    Path config = explicit == null || explicit.isBlank() ? manager.paths().config().resolve("launcher.properties")
      : Path.of(explicit);
    if (!Files.isRegularFile(config)) return null;
    try {
      var saved = new java.util.Properties();
      LauncherSettingsStore.read(config, saved);
      String folder = saved.getProperty("DATA_DIR");
      return folder == null || folder.isBlank() ? null : Path.of(folder).toAbsolutePath().normalize();
    } catch (IOException | java.nio.file.InvalidPathException unavailable) {
      return null;
    }
  }

  public WindowsInstallFolders.DataDefault windowsDataDefault() {
    return WindowsInstallFolders.defaultData(payload, manager.paths().home(), System.getenv());
  }

  public Path portableFiles() {
    for (String key : List.of("HICT_PORTABLE_PACKAGE_PATH", "HICT_PORTABLE_EXE_PATH", "APPIMAGE")) {
      String value = System.getenv(key);
      if (value == null || value.isBlank()) continue;
      Path folder = Path.of(value).toAbsolutePath().normalize().getParent();
      if (folder != null && Files.isDirectory(folder)) return folder;
    }
    return payload;
  }

  public Path portableWindowsInstaller() {
    String executable = System.getenv("HICT_PORTABLE_EXE_PATH");
    if (executable == null || executable.isBlank()) return null;
    Path file = Path.of(executable).toAbsolutePath().normalize();
    return Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)
      && file.getFileName().toString().toLowerCase(Locale.ROOT).endsWith(".exe") ? file : null;
  }

  InstallManager.Status installForEveryone(InstallManager.Options options) throws IOException {
    Path starter = portableWindowsInstaller();
    Path root = WindowsInstallFolders.programRoot(payload);
    if (starter == null || root == null) throw new IOException("Open the downloaded HiCT executable to install for everyone.");
    InstallManager.validateDataLocation(options.dataDirectory(), root);
    WindowsShell.elevate(payload, starter, "--hict-install-for-everyone", options.desktop() ? "1" : "0",
      options.menu() ? "1" : "0");
    var shared = new InstallManager(InstallPaths.windowsSystem(manager.paths(), root)).status();
    if (shared.current() == null) throw new IOException("The system-wide HiCT installation is unavailable.");
    return new InstallManager.Status(shared.root(), shared.current(), shared.previous(), shared.versions(),
      options.dataDirectory(), shared.keptVersions());
  }

  public InstallManager.Status useVersion(String version) throws IOException {
    if (!systemWide()) return manager.useVersion(version);
    WindowsShell.elevate(payload, manager.paths().root().resolve("HiCT.exe"), "--hict-manage-system", "switch", version);
    return manager.status();
  }

  InstallManager.Status removeVersion(String version) throws IOException {
    if (!systemWide()) return manager.removeVersion(version);
    WindowsShell.elevate(payload, manager.paths().root().resolve("HiCT.exe"), "--hict-manage-system", "remove", version);
    return manager.status();
  }

  public void setKeepVersion(String version, boolean keep) throws IOException {
    if (!systemWide()) {
      manager.setKeepVersion(version, keep);
      return;
    }
    WindowsShell.elevate(payload, manager.paths().root().resolve("HiCT.exe"), "--hict-manage-system", "keep",
      version, keep ? "1" : "0");
  }

  void setShortcut(InstallManager.Shortcut kind, boolean enabled, java.util.function.Consumer<InstallManager.StepResult> progress)
    throws IOException {
    if (!systemWide()) {
      manager.setShortcut(kind, enabled, progress);
      return;
    }
    WindowsShell.elevate(payload, manager.paths().root().resolve("HiCT.exe"), "--hict-manage-system", "shortcut",
      kind.name(), enabled ? "1" : "0");
  }

  void uninstall(Path copy, boolean removeSettings) throws IOException {
    if (!systemWide()) {
      manager.uninstall(copy, removeSettings, ignored -> {});
      return;
    }
    if (copy != null) manager.makePortableCopy(copy);
    WindowsShell.elevate(payload, manager.paths().root().resolve("HiCT.exe"), "--hict-manage-system", "uninstall");
    if (removeSettings) manager.removeUserSettings();
  }

  public static Path configuredMapsDirectory() { return configuredMapsDirectory(System.getenv()); }

  private static Path configuredMapsDirectory(Map<String, String> environment) {
    String preferred = environment.get("HICT_DATA_DIR");
    if (preferred != null && !preferred.isBlank()) return Path.of(preferred.trim()).toAbsolutePath().normalize();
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
    Path sharedRoot = WindowsInstallFolders.programRoot(payload);
    boolean shared = manager.paths().platform() == InstallPaths.Platform.WINDOWS && status.root().equals(sharedRoot);
    Path ready = shared ? Files.createTempFile(READY_PREFIX, ".tmp").toRealPath()
      : Files.createTempFile(status.root(), READY_PREFIX, ".tmp");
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
    Path root = systemWide() ? Path.of(System.getProperty("java.io.tmpdir")).toRealPath()
      : InstallManager.absoluteThroughExistingParents(manager.paths().root());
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

  public void updateSystemPackage(Path archive, String version, String channel, String keyId, Path data,
                                  InstallManager.ExtractionProgress progress)
    throws IOException, InterruptedException {
    Path work = Files.createTempDirectory(PORTABLE_UPDATE_PREFIX).toRealPath();
    Path ready = Files.createFile(work.resolve("ready"));
    Process candidate = null;
    boolean healthy = false;
    var result = new java.util.concurrent.CompletableFuture<Void>();
    Thread.ofVirtual().start(() -> {
      try {
        WindowsShell.elevate(payload, manager.paths().root().resolve("HiCT.exe"), "--hict-manage-system", "update",
          archive.toString(), version, channel, keyId, ready.toString());
        result.complete(null);
      } catch (IOException | RuntimeException failure) {
        result.completeExceptionally(failure);
      }
    });
    try {
      while (!result.isDone() && candidate == null) {
        var status = manager.status();
        var pending = InstallManager.json(manager.paths().root().resolve("pending.json"));
        var counts = InstallManager.json(manager.paths().root().resolve(work.getFileName() + ".progress"));
        if (counts.containsKey("files")) progress.files(counts.getLong("files"), counts.getLong("total"));
        if (version.equals(status.current()) && work.getFileName().toString().equals(pending.getString("handoff"))) {
          progress.extracted();
          candidate = start(manager.paths().versionDirectory(version).resolve("bin/hict-cli.exe"), data, null,
            false, Map.of(PORTABLE_UPDATE_VERSION, version, PORTABLE_UPDATE_READY, ready.toString()));
        } else Thread.sleep(200);
      }
      while (!result.isDone()) {
        if (candidate != null && !candidate.isAlive() && Files.size(ready) == 0) {
          Files.deleteIfExists(ready);
          break;
        }
        Thread.sleep(200);
      }
      try {
        result.get();
      } catch (java.util.concurrent.ExecutionException failure) {
        throw new IOException(failure.getCause().getMessage(), failure.getCause());
      }
      healthy = candidate != null;
      if (!healthy) throw new IOException("The new HiCT Launcher did not start.");
    } finally {
      if (!healthy && candidate != null && candidate.isAlive()) {
        candidate.descendants().forEach(ProcessHandle::destroyForcibly);
        candidate.destroyForcibly();
      }
      Files.deleteIfExists(ready);
      Files.deleteIfExists(work);
    }
  }

  public void restartPortablePackage(Path packageFile, Path data, String version) throws IOException, InterruptedException {
    Path scratch = Files.createTempDirectory(PORTABLE_UPDATE_PREFIX).toRealPath();
    Path marker = scratch.resolve("ready");
    Process child = null;
    boolean healthy = false;
    try {
      Files.createFile(marker);
      child = start(packageFile, data, null, true, Map.of(PORTABLE_UPDATE_VERSION, version,
        PORTABLE_UPDATE_READY, marker.toString()));
      long deadline = System.nanoTime() + Duration.ofMinutes(3).toNanos();
      while (System.nanoTime() < deadline) {
        boolean running = child.isAlive();
        if (Files.size(marker) == 6 && Files.readString(marker).equals("ready\n")) {
          healthy = true;
          return;
        }
        if (!running) break;
        Thread.sleep(100);
      }
      throw new IOException("The new portable HiCT did not start. The previous version is still available.");
    } finally {
      if (!healthy && child != null && child.isAlive()) {
        child.descendants().forEach(ProcessHandle::destroyForcibly);
        child.destroyForcibly();
      }
      Files.deleteIfExists(marker);
      Files.deleteIfExists(scratch);
    }
  }

  public boolean isPortableUpdate(String version) throws IOException {
    return portableUpdateMarker(version) != null;
  }

  public boolean announcePortableUpdateReady(String version) throws IOException {
    Path marker = portableUpdateMarker(version);
    if (marker == null) return false;
    Files.writeString(marker, "ready\n", StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
    return true;
  }

  private Path portableUpdateMarker(String version) throws IOException {
    String ready = System.getenv(PORTABLE_UPDATE_READY);
    if ((installed() && !systemWide()) || !version.equals(System.getenv(PORTABLE_UPDATE_VERSION)) || ready == null) return null;
    Path marker = Path.of(ready).toAbsolutePath().normalize();
    Path folder = marker.getParent();
    Path temporary = Path.of(System.getProperty("java.io.tmpdir")).toRealPath();
    if (folder == null || folder.getParent() == null || !folder.getParent().equals(temporary)
      || !folder.getFileName().toString().startsWith(PORTABLE_UPDATE_PREFIX)
      || !marker.getFileName().toString().equals("ready") || !Files.isDirectory(folder, LinkOption.NOFOLLOW_LINKS)
      || !Files.isRegularFile(marker, LinkOption.NOFOLLOW_LINKS) || Files.size(marker) != 0) return null;
    return marker;
  }

  private Process start(Path command, Path data, Path ready, boolean portable) throws IOException {
    return start(command, data, ready, portable, Map.of());
  }

  private Process start(Path command, Path data, Path ready, boolean portable, Map<String, String> extra)
    throws IOException {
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
      "HICT_WINDOWS_LAUNCHER_ARGV", PORTABLE_UPDATE_VERSION, PORTABLE_UPDATE_READY)) environment.remove(key);
    if (data != null) environment.put("DATA_DIR", data.toString());
    environment.put("HICT_LAUNCHER_DEFAULT_DATA_DIR", "1");
    environment.put("HICT_LAUNCHER_SELECTED_DATA_DIR", "1");
    if (ready != null) environment.put(READY_FILE, ready.toString());
    if (portable) environment.put("HICT_EXPLICIT_PORTABLE", "1");
    environment.putIfAbsent("HICT_LAUNCHER_CONFIG", manager.paths().config().resolve("launcher.properties").toString());
    environment.putAll(extra);
    return process.redirectOutput(ProcessBuilder.Redirect.DISCARD).redirectError(ProcessBuilder.Redirect.DISCARD).start();
  }
}
