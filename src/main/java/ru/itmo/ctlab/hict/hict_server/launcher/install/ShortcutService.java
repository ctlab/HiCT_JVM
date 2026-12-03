package ru.itmo.ctlab.hict.hict_server.launcher.install;

import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import ru.itmo.ctlab.hict.hict_server.launcher.core.WindowsShell;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermission;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Predicate;

import static ru.itmo.ctlab.hict.hict_server.launcher.install.InstallManager.State;

final class ShortcutService {
  @FunctionalInterface
  interface Action { Path run() throws IOException; }

  private static final String WINDOWS_APPS_KEY = "Software\\Microsoft\\Windows\\CurrentVersion\\Uninstall\\HiCT";

  private final InstallPaths paths;

  ShortcutService(InstallPaths paths) { this.paths = paths; }

  List<String> create(Path root, Path versionDir, String version, Path data, InstallManager.Options options,
                      Consumer<InstallManager.StepResult> progress) {
    return create(root, versionDir, version, data, options, true, progress);
  }

  List<String> create(Path root, Path versionDir, String version, Path data, InstallManager.Options options,
                      boolean core, Consumer<InstallManager.StepResult> progress) {
    var pathsCreated = new ArrayList<String>();
    switch (paths.platform()) {
      case LINUX -> linux(root, data, options, core, progress, pathsCreated);
      case MAC -> mac(root, versionDir, data, options, progress, pathsCreated);
      case WINDOWS -> windows(root, versionDir, version, data, options, core, progress, pathsCreated);
    }
    return List.copyOf(pathsCreated);
  }

  private void linux(Path root, Path data, InstallManager.Options options, boolean core, Consumer<InstallManager.StepResult> progress,
                     List<String> recorded) {
    if (core) attempt("HiCT command", recorded, progress, () -> {
      Path launcher = root.resolve("hict");
      InstallManager.writeAtomic(launcher, linuxStarter());
      makeExecutable(launcher);
      if (intersectsData(paths.bin().resolve("hict"), data)) return null;
      Files.createDirectories(paths.bin());
      return link(paths.bin().resolve("hict"), launcher);
    });
    String desktopEntry = "[Desktop Entry]\nType=Application\nName=HiCT\nExec="
      + desktopQuote(root.resolve("hict")) + "\nIcon=hict\nTerminal=false\nCategories=Science;Education;\n";
    if (options.menu()) {
      attempt("Applications menu", recorded, progress, () -> {
        Path menu = paths.menu().resolve("hict.desktop");
        if (intersectsData(menu, data)) return null;
        Files.createDirectories(menu.getParent());
        writeDesktop(menu, desktopEntry);
        runOptional(List.of("update-desktop-database", menu.getParent().toString()), Map.of());
        return menu;
      });
      for (int size : new int[]{256, 512}) {
        attempt("Icon " + size + " px", recorded, progress, () -> writeIcon(size, false, data));
      }
      attempt("Scalable icon", recorded, progress, () -> writeIcon(0, true, data));
    }
    if (options.desktop()) {
      attempt("Desktop shortcut", recorded, progress, () -> {
        Path desktop = linuxDesktop();
        if (!isWritableDirectory(desktop) || InstallManager.absoluteThroughExistingParents(desktop).startsWith(data)) return null;
        Path entry = desktop.resolve("HiCT.desktop");
        writeDesktop(entry, desktopEntry);
        makeExecutable(entry);
        runOptional(List.of("gio", "set", entry.toString(), "metadata::trusted", "true"), Map.of());
        return entry;
      });
    }
  }

  private Path writeIcon(int size, boolean scalable, Path data) throws IOException {
    String resource = scalable ? "/icons/hict-icon.svg" : "/icons/hict-app-" + size + ".png";
    try (var source = ShortcutService.class.getResourceAsStream(resource)) {
      if (source == null) return null;
      Path directory = paths.icons().resolve(scalable ? "scalable/apps" : size + "x" + size + "/apps");
      Path icon = directory.resolve(scalable ? "hict.svg" : "hict.png");
      if (Files.isSymbolicLink(icon) || intersectsData(icon, data)) return null;
      Files.createDirectories(directory);
      Files.copy(source, icon, StandardCopyOption.REPLACE_EXISTING);
      return icon;
    }
  }

  private Path linuxDesktop() {
    if (paths.home().equals(Path.of(System.getProperty("user.home")).toAbsolutePath().normalize())) {
      String result = runOptional(List.of("xdg-user-dir", "DESKTOP"), Map.of());
      if (result != null && !result.isBlank()) {
        var candidate = Path.of(result.strip());
        if (candidate.isAbsolute() && !candidate.normalize().equals(paths.home())) return candidate.normalize();
      }
    }
    return paths.desktop();
  }

  private void mac(Path root, Path versionDir, Path data, InstallManager.Options options,
                   Consumer<InstallManager.StepResult> progress, List<String> recorded) {
    Path app = paths.applications().resolve("HiCT.app");
    Path owner = root.resolve(".mac-app-installed");
    if (options.menu()) attempt("Applications shortcut", recorded, progress, () -> {
      Path source = versionDir.resolve("HiCT.app");
      if (!Files.isDirectory(source) || intersectsData(app, data)) return null;
      Files.createDirectories(paths.applications());
      if (Files.exists(app, LinkOption.NOFOLLOW_LINKS)) {
        if (!Files.isRegularFile(owner) || !Files.readString(owner).strip().equals(app.toString())) return null;
        return app;
      }
      // ditto preserves executable modes, bundle structure and the ad-hoc signature.
      if (runOptional(List.of("/usr/bin/ditto", source.toString(), app.toString()), Map.of()) == null) {
        return null;
      }
      InstallManager.writeAtomic(owner, app + "\n");
      return app;
    });
    if (options.desktop() && Files.isDirectory(app)) {
      attempt("Desktop shortcut", recorded, progress, () -> isWritableDirectory(paths.desktop())
        && !InstallManager.absoluteThroughExistingParents(paths.desktop()).startsWith(data)
        ? link(paths.desktop().resolve("HiCT"), app) : null);
    }
    if (options.dock() && !Files.isDirectory(app)) {
      progress.accept(new InstallManager.StepResult(State.SKIPPED, "Add HiCT to Applications to keep it in the Dock."));
    }
    if (options.dock() && Files.isDirectory(app)) {
      String domain = dockDomain();
      String managed = runOptional(List.of("defaults", "read", domain, "contents-immutable"), Map.of());
      if (managed != null && managed.strip().equals("1")) {
        progress.accept(new InstallManager.StepResult(State.SKIPPED, "Dock is managed by your organisation."));
      } else {
        String current = runOptional(List.of("defaults", "read", domain, "persistent-apps"), Map.of());
        String uri = app.toUri().toASCIIString();
        if (current != null && current.contains(uri)) {
          progress.accept(new InstallManager.StepResult(State.SKIPPED, "HiCT is already in the Dock."));
        } else if (runOptional(List.of("defaults", "write", domain, "persistent-apps", "-array-add",
          "<dict><key>tile-data</key><dict><key>file-data</key><dict><key>_CFURLString</key><string>"
            + uri.replace("&", "&amp;") + "</string><key>_CFURLStringType</key><integer>15</integer>"
            + "</dict></dict></dict>"), Map.of()) != null) {
          recorded.add("dock:" + uri);
          restartDock();
          progress.accept(new InstallManager.StepResult(State.OK, "HiCT was added to the Dock."));
        } else {
          progress.accept(new InstallManager.StepResult(State.SKIPPED, "Dock shortcut could not be added."));
        }
      }
    }
  }

  private void windows(Path root, Path versionDir, String version, Path data, InstallManager.Options options, boolean core,
                       Consumer<InstallManager.StepResult> progress, List<String> recorded) {
    Path launcher = root.resolve("HiCT.exe");
    if (core) attempt("Windows starter", recorded, progress, () -> {
      Path source = versionDir.resolve("bin/HiCT-starter.exe");
      if (!Files.isRegularFile(source) || Files.isSymbolicLink(launcher)) return null;
      if (!Files.exists(launcher)) Files.copy(source, launcher);
      return launcher;
    });
    if (Files.isRegularFile(launcher)) {
      if (options.menu()) createWindowsLink("Start menu shortcut", paths.systemWide() ? "CommonPrograms" : "Programs",
        paths.menu(), launcher, versionDir, data, recorded, progress);
      if (options.desktop()) createWindowsLink("Desktop shortcut", paths.systemWide() ? "CommonDesktopDirectory" : "DesktopDirectory",
        paths.desktop(), launcher, versionDir, data, recorded, progress);
      if (!core) return;
      Path marker = root.resolve(".windows-uninstall");
      attempt("Windows Apps entry", recorded, progress, () -> {
        long sizeKiB = Math.min((InstallManager.packageSize(versionDir) + 1023) / 1024, 0x7fffffffL);
        String updated = runOptional(List.of("powershell.exe", "-NoProfile", "-NonInteractive", "-Command",
          "$ErrorActionPreference='Stop';"
            + "$key=[Microsoft.Win32.Registry]::" + (paths.systemWide() ? "LocalMachine" : "CurrentUser")
            + ".CreateSubKey($env:HICT_APPS_KEY);"
            + "try {"
            + "$key.SetValue('DisplayName','HiCT'); $key.SetValue('DisplayVersion',$env:HICT_APPS_VERSION);"
            + "$key.SetValue('Publisher','HiCT developers'); $key.SetValue('InstallLocation',$env:HICT_APPS_ROOT);"
            + "$quote=[string][char]34;"
            + "$key.SetValue('UninstallString',($quote + $env:HICT_APPS_STARTER + $quote + ' --uninstall'));"
            + "$key.SetValue('NoModify',1); $key.SetValue('NoRepair',1);"
            + "$key.SetValue('EstimatedSize',[int]$env:HICT_APPS_SIZE);"
            + "} finally { $key.Dispose() }"),
          Map.of("HICT_APPS_KEY", WINDOWS_APPS_KEY, "HICT_APPS_ROOT", root.toString(),
            "HICT_APPS_STARTER", launcher.toString(), "HICT_APPS_VERSION", version,
            "HICT_APPS_SIZE", Long.toString(sizeKiB)));
        if (updated == null) return null;
        Files.writeString(marker, root + "\n");
        return marker;
      });
    }
  }

  private void createWindowsLink(String label, String folder, Path fallback, Path launcher, Path versionDir,
                                 Path data, List<String> recorded, Consumer<InstallManager.StepResult> progress) {
    attempt(label, recorded, progress, () -> {
      var command = List.of("powershell.exe", "-NoProfile", "-NonInteractive", "-Command",
        "$ErrorActionPreference='Stop'; [Console]::OutputEncoding=[Text.UTF8Encoding]::new($false);"
          + "$dir=[Environment]::GetFolderPath($env:HICT_SHORTCUT_FOLDER,'DoNotVerify');"
          + "if (!$dir) { $dir=$env:HICT_SHORTCUT_FALLBACK };"
          + "$dir=[IO.Path]::GetFullPath($dir);"
          + "if ($env:HICT_SHORTCUT_DATA -and ($dir.StartsWith($env:HICT_SHORTCUT_DATA+[IO.Path]::DirectorySeparatorChar,"
          + "[StringComparison]::OrdinalIgnoreCase) -or "
          + "$dir.TrimEnd([IO.Path]::DirectorySeparatorChar) -eq $env:HICT_SHORTCUT_DATA)) { exit 3 };"
          + "[IO.Directory]::CreateDirectory($dir) | Out-Null;"
          + "$file=Join-Path $dir 'HiCT.lnk';"
          + "$shell=New-Object -ComObject WScript.Shell;"
          + "$link=$shell.CreateShortcut($file); $link.TargetPath=$env:HICT_SHORTCUT_TARGET;"
          + "$link.IconLocation=$env:HICT_SHORTCUT_TARGET + ',0';"
          + "$link.WorkingDirectory=(Split-Path -LiteralPath $env:HICT_SHORTCUT_TARGET); $link.Save(); $file");
      var environment = Map.of("HICT_SHORTCUT_FOLDER", folder, "HICT_SHORTCUT_TARGET", launcher.toString(),
        "HICT_SHORTCUT_FALLBACK", fallback.toString(), "HICT_SHORTCUT_DATA", data == null ? "" : data.toString());
      Path link;
      try {
        link = runWindowsLink(command, environment);
      } catch (IOException firstFailure) {
        if (Thread.currentThread().isInterrupted()) throw firstFailure;
        link = runWindowsLink(command, environment);
      }
      if (link != null) {
        try {
          WindowsShell.identifyShortcut(versionDir, link);
        } catch (IOException failure) {
          progress.accept(new InstallManager.StepResult(State.FAILED, label + ": " + failure.getMessage()));
        }
      }
      return link;
    });
  }

  private static Path runWindowsLink(List<String> command, Map<String, String> environment) throws IOException {
    var builder = new ProcessBuilder(command);
    builder.environment().putAll(environment);
    var process = builder.start();
    try {
      if (!process.waitFor(15, TimeUnit.SECONDS)) {
        throw new IOException("PowerShell timed out creating the shortcut");
      }
      if (process.exitValue() == 3) return null;
      if (process.exitValue() != 0) {
        String diagnostic = new String(process.getErrorStream().readNBytes(8192), StandardCharsets.UTF_8).strip();
        throw new IOException("PowerShell exited with " + process.exitValue() + ": " + diagnostic);
      }
      String output = new String(process.getInputStream().readNBytes(8192), StandardCharsets.UTF_8).strip();
      if (output.isEmpty()) throw new IOException("PowerShell returned no shortcut path");
      Path link = Path.of(output);
      if (!Files.isRegularFile(link)) {
        throw new IOException("PowerShell did not create the shortcut at " + link);
      }
      return link;
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IOException("Shortcut creation was interrupted", interrupted);
    } finally {
      if (process.isAlive()) process.destroyForcibly();
    }
  }

  static JsonArray mergeRecords(JsonObject first, JsonObject second) {
    var records = new LinkedHashSet<>();
    first.getJsonArray("shortcuts", new JsonArray()).forEach(records::add);
    second.getJsonArray("shortcuts", new JsonArray()).forEach(records::add);
    return new JsonArray(new ArrayList<>(records));
  }

  void remove(Path root, JsonObject registry, boolean deferred, Consumer<InstallManager.StepResult> progress) {
    remove(root, registry, deferred, ignored -> true, progress);
  }

  void remove(Path root, JsonObject registry, boolean deferred, Predicate<String> selection,
              Consumer<InstallManager.StepResult> progress) {
    var records = new LinkedHashSet<String>();
    var dataDirectories = new LinkedHashSet<Path>();
    for (String version : registry.fieldNames()) {
      var entry = registry.getJsonObject(version);
      if (entry == null) continue;
      String data = entry.getString("dataDir");
      if (data != null) dataDirectories.add(Path.of(data));
      for (Object path : entry.getJsonArray("shortcuts", new JsonArray())) {
        if (path instanceof String text) records.add(text);
      }
    }
    for (String record : records.stream().sorted(java.util.Comparator.reverseOrder()).toList()) {
      if (!selection.test(record)) continue;
      try {
        if (record.startsWith("dock:")) {
          removeDock(record.substring(5));
          continue;
        }
        Path target = Path.of(record).toAbsolutePath().normalize();
        if (deferred && target.equals(root.resolve("HiCT.exe"))) continue;
        Path resolved = InstallManager.absoluteThroughExistingParents(target);
        if (dataDirectories.stream().anyMatch(data -> resolved.startsWith(data) || data.startsWith(resolved))) continue;
        if (!isOwnedShortcut(root, target)) continue;
        if (target.equals(root.resolve(".windows-uninstall"))) {
          removeWindowsRegistration(root);
          Files.deleteIfExists(target);
        } else if (target.equals(paths.applications() == null ? null : paths.applications().resolve("HiCT.app"))) {
          InstallManager.removeTree(target);
          Files.deleteIfExists(root.resolve(".mac-app-installed"));
        } else {
          Files.deleteIfExists(target);
        }
      } catch (IOException | RuntimeException failure) {
        progress.accept(new InstallManager.StepResult(State.FAILED, "Could not remove a HiCT shortcut: " + failure.getMessage()));
      }
    }
  }

  boolean matches(String record, InstallManager.Shortcut shortcut) {
    if (record.startsWith("dock:")) return shortcut == InstallManager.Shortcut.DOCK;
    Path path = Path.of(record);
    return switch (paths.platform()) {
      case LINUX -> shortcut == InstallManager.Shortcut.DESKTOP ? path.getFileName().toString().equals("HiCT.desktop")
        : shortcut == InstallManager.Shortcut.MENU && (path.getFileName().toString().equals("hict.desktop") || path.startsWith(paths.icons()));
      case MAC -> shortcut == InstallManager.Shortcut.DESKTOP ? path.equals(paths.desktop().resolve("HiCT"))
        : shortcut == InstallManager.Shortcut.MENU && path.equals(paths.applications().resolve("HiCT.app"));
      case WINDOWS -> {
        if (!path.getFileName().toString().equalsIgnoreCase("HiCT.lnk") || shortcut == InstallManager.Shortcut.DOCK) yield false;
        boolean menu = path.startsWith(paths.menu()) || path.toString().toLowerCase(java.util.Locale.ROOT).contains("\\start menu\\");
        yield menu == (shortcut == InstallManager.Shortcut.MENU);
      }
    };
  }

  private static boolean intersectsData(Path path, Path data) throws IOException {
    Path resolved = InstallManager.absoluteThroughExistingParents(path);
    return resolved.startsWith(data) || data.startsWith(resolved);
  }

  private boolean isOwnedShortcut(Path root, Path file) throws IOException {
    if (!Files.exists(file, LinkOption.NOFOLLOW_LINKS)) return false;
    if (file.equals(root.resolve("hict")) || file.equals(root.resolve("HiCT.exe"))
      || file.equals(root.resolve(".windows-uninstall"))) return true;
    String name = file.getFileName().toString();
    if (paths.platform() == InstallPaths.Platform.LINUX) {
      if (Files.isSymbolicLink(file) && file.equals(paths.bin().resolve("hict"))) {
        return Files.readSymbolicLink(file).equals(root.resolve("hict"));
      }
      if (file.startsWith(paths.icons()) && (name.equals("hict.png") || name.equals("hict.svg"))) return true;
      return (file.equals(paths.menu().resolve("hict.desktop")) || file.equals(linuxDesktop().resolve("HiCT.desktop")))
        && Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS) && Files.size(file) < 8192
        && Files.readString(file).contains("Exec=" + desktopQuote(root.resolve("hict")));
    }
    if (paths.platform() == InstallPaths.Platform.MAC) {
      Path app = paths.applications().resolve("HiCT.app");
      if (Files.isSymbolicLink(file) && file.equals(paths.desktop().resolve("HiCT"))) {
        return Files.readSymbolicLink(file).equals(app);
      }
      Path owner = root.resolve(".mac-app-installed");
      return file.equals(app) && Files.isDirectory(file, LinkOption.NOFOLLOW_LINKS) && Files.isRegularFile(owner)
        && Files.size(owner) < 4096 && Files.readString(owner).strip().equals(app.toString());
    }
    if (name.equals("HiCT.lnk") && Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) {
      String resolved = runOptional(List.of("powershell.exe", "-NoProfile", "-NonInteractive", "-Command",
        "[Console]::OutputEncoding=[Text.UTF8Encoding]::new($false);"
          + "(New-Object -ComObject WScript.Shell).CreateShortcut($env:HICT_SHORTCUT).TargetPath"),
        Map.of("HICT_SHORTCUT", file.toString()));
      return resolved != null && Path.of(resolved.strip()).equals(root.resolve("HiCT.exe"));
    }
    return false;
  }

  private void removeDock(String uri) {
    if (paths.platform() != InstallPaths.Platform.MAC || !uri.equals(paths.applications().resolve("HiCT.app").toUri().toASCIIString())) return;
    String script = "ObjC.import('Foundation'); const env=$.NSProcessInfo.processInfo.environment;"
      + "const path=$.NSUserDefaults.alloc.initWithSuiteName(env.objectForKey('HICT_DOCK_DOMAIN'));"
      + "const old=path.objectForKey('persistent-apps'); if(old.isNil()) { 0 } else {"
      + "const uri=env.objectForKey('HICT_DOCK_URI').js;"
      + "const revised=$.NSMutableArray.alloc.init; for(let i=0;i<old.count;i++){"
      + "const item=old.objectAtIndex(i); const tile=item.objectForKey('tile-data');"
      + "const file=tile.isNil() ? tile : tile.objectForKey('file-data');"
      + "if(file.isNil() || ObjC.unwrap(file.objectForKey('_CFURLString'))!==uri) revised.addObject(item); }"
      + "if(revised.count!==old.count){path.setObjectForKey(revised,'persistent-apps');path.synchronize;} }";
    if (runOptional(List.of("osascript", "-l", "JavaScript", "-e", script),
      Map.of("HICT_DOCK_URI", uri, "HICT_DOCK_DOMAIN", dockDomain())) != null) {
      restartDock();
    }
  }

  private static String dockDomain() {
    return System.getProperty("hict.install.dockDomain", "com.apple.dock");
  }

  private static void restartDock() {
    if (dockDomain().equals("com.apple.dock")) runOptional(List.of("killall", "Dock"), Map.of());
  }

  private void removeWindowsRegistration(Path root) {
    runOptional(List.of("powershell.exe", "-NoProfile", "-NonInteractive", "-Command",
      "$ErrorActionPreference='Stop'; $hive=[Microsoft.Win32.Registry]::"
        + (paths.systemWide() ? "LocalMachine" : "CurrentUser") + ";"
        + "$key=$hive.OpenSubKey($env:HICT_APPS_KEY); if ($null -eq $key) { exit 0 };"
        + "try { $root=$key.GetValue('InstallLocation') } finally { $key.Dispose() };"
        + "if ($root -eq $env:HICT_APPS_ROOT) { $hive.DeleteSubKeyTree($env:HICT_APPS_KEY,$false) }"),
      Map.of("HICT_APPS_KEY", WINDOWS_APPS_KEY, "HICT_APPS_ROOT", root.toString()));
  }

  private static void attempt(String name, List<String> recorded, Consumer<InstallManager.StepResult> progress, Action action) {
    try {
      Path path = action.run();
      if (path != null) recorded.add(path.toString());
      progress.accept(new InstallManager.StepResult(path == null ? State.SKIPPED : State.OK,
        path == null ? name + " unavailable." : name + " created."));
    } catch (IOException | RuntimeException failure) {
      progress.accept(new InstallManager.StepResult(State.SKIPPED, name + ": " + failure.getMessage()));
    }
  }

  private static Path link(Path file, Path target) throws IOException {
    if (Files.isSymbolicLink(file) && Files.readSymbolicLink(file).equals(target)) return file;
    if (Files.exists(file, LinkOption.NOFOLLOW_LINKS)) return null;
    return Files.createSymbolicLink(file, target);
  }

  private static void makeExecutable(Path file) throws IOException {
    Files.setPosixFilePermissions(file, Set.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE,
      PosixFilePermission.OWNER_EXECUTE, PosixFilePermission.GROUP_READ, PosixFilePermission.GROUP_EXECUTE,
      PosixFilePermission.OTHERS_READ, PosixFilePermission.OTHERS_EXECUTE));
  }

  private static void writeDesktop(Path entry, String contents) throws IOException {
    if (Files.exists(entry, LinkOption.NOFOLLOW_LINKS)
      && (!Files.isRegularFile(entry, LinkOption.NOFOLLOW_LINKS) || Files.size(entry) > 8192
      || !Files.readString(entry).equals(contents))) throw new IOException("An existing shortcut was kept");
    InstallManager.writeAtomic(entry, contents);
  }

  private static boolean isWritableDirectory(Path directory) {
    return Files.isDirectory(directory) && Files.isWritable(directory);
  }

  private static String desktopQuote(Path path) {
    return "\"" + path.toString().replace("\\", "\\\\").replace("\"", "\\\"")
      .replace("$", "\\$").replace("`", "\\`").replace("%", "%%") + "\"";
  }

  private static String runOptional(List<String> command, Map<String, String> environment) {
    Process process = null;
    try {
      var builder = new ProcessBuilder(command).redirectError(ProcessBuilder.Redirect.DISCARD);
      builder.environment().putAll(environment);
      process = builder.start();
      if (!process.waitFor(4, TimeUnit.SECONDS) || process.exitValue() != 0) return null;
      return new String(process.getInputStream().readNBytes(8192), StandardCharsets.UTF_8);
    } catch (IOException ignored) {
      return null;
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      return null;
    } finally {
      if (process != null && process.isAlive()) process.destroyForcibly();
    }
  }

  private static String linuxStarter() {
    return """
      #!/bin/sh
      set -eu
      root=${XDG_DATA_HOME:-"$HOME/.local/share"}/hict
      if ! IFS= read -r version < "$root/current"; then
          printf '%s\\n' 'HiCT is not installed. Run the downloaded file again.' >&2
          exit 8
      fi
      case $version in
          ''|.*|*[!A-Za-z0-9._+-]*) exit 8 ;;
      esac
      launcher="$root/versions/$version/bin/hict"
      if [ "${1:-}" = '--dry-run' ]; then
          printf '%s\\n' "$launcher"
          exit 0
      fi
      if [ -z "${DATA_DIR:-}" ] && [ -f "$root/data/$version" ]; then
          IFS= read -r DATA_DIR < "$root/data/$version"
          HICT_LAUNCHER_DEFAULT_DATA_DIR=1
          export DATA_DIR HICT_LAUNCHER_DEFAULT_DATA_DIR
      fi
      HICT_LAUNCHER_CONFIG=${HICT_LAUNCHER_CONFIG:-"${XDG_CONFIG_HOME:-"$HOME/.config"}/HiCT/launcher.properties"}
      export HICT_LAUNCHER_CONFIG
      pending="$root/pending.json"
      case ${1:-launcher} in
          launcher) ;;
          *) exec "$launcher" "$@" ;;
      esac
      if [ ! -f "$pending" ] || [ -L "$pending" ]; then exec "$launcher" "$@"; fi
      IFS= read -r record < "$pending"
      next=$(printf '%s\\n' "$record" | sed -En 's/^[{]"version":"([^"]*)","previous".*$/\\1/p')
      fallback=$(printf '%s\\n' "$record" | sed -En 's/^[{]"version":"[^"]*","previous":"([^"]*)","since":[0-9]+[}]$/\\1/p')
      case $fallback in
          [0-9]*) ;;
          *) exec "$launcher" "$@" ;;
      esac
      case $fallback in
          *[!A-Za-z0-9._+-]*) exec "$launcher" "$@" ;;
      esac
      if [ "$next" != "$version" ] || [ "$fallback" = "$version" ] \
          || [ ! -x "$root/versions/$fallback/bin/hict" ]; then exec "$launcher" "$@"; fi
      started=$(date +%s)
      result=0
      HICT_UPDATE_PENDING_VERSION="$version" "$launcher" "$@" || result=$?
      if [ "$result" = 0 ] || [ "$(($(date +%s) - started))" -ge 120 ] \
          || [ ! -f "$pending" ] || [ "$(cat "$pending")" != "$record" ] \
          || [ "$(cat "$root/current")" != "$version" ]; then exit "$result"; fi
      pointer=$(mktemp "$root/.hict-rollback.XXXXXX")
      if ! printf '%s\\n' "$fallback" > "$pointer" || ! mv -f "$pointer" "$root/current"; then
          rm -f "$pointer"
          exit "$result"
      fi
      mv -f "$pending" "$root/last-update-failed.json"
      if [ "${HICT_LAUNCHER_DEFAULT_DATA_DIR:-}" = 1 ] && [ -f "$root/data/$fallback" ]; then
          IFS= read -r DATA_DIR < "$root/data/$fallback"
          export DATA_DIR
      fi
      exec "$root/versions/$fallback/bin/hict" "$@"
      """;
  }
}
