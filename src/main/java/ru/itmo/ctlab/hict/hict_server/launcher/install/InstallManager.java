package ru.itmo.ctlab.hict.hict_server.launcher.install;

import io.vertx.core.json.JsonObject;
import io.vertx.core.json.JsonArray;
import ru.itmo.ctlab.hict.hict_server.launcher.update.KeyringVerifier;
import ru.itmo.ctlab.hict.hict_server.launcher.update.SignatureVerifier;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AccessDeniedException;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.FileStore;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.security.GeneralSecurityException;
import java.time.Instant;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;

public final class InstallManager {
  public enum State { OK, SKIPPED, FAILED }
  public enum Shortcut { MENU, DOCK, DESKTOP }

  public record StepResult(State state, String message) {}

  public interface ExtractionProgress {
    default void files(long completed, long total) {}
    default void extracted() throws IOException {}
  }

  static final ExtractionProgress NO_EXTRACTION_PROGRESS = new ExtractionProgress() {};

  public record Options(Path dataDirectory, boolean dock, boolean desktop, boolean menu, boolean confirmed) {
    public static Options defaults(Path data, boolean confirmed) {
      return new Options(data, true, true, true, confirmed);
    }
  }

  public record Status(Path root, String current, String previous, List<String> versions, Path dataDirectory,
                       Set<String> keptVersions) {}
  public record VersionDetails(String version, Instant installedAt) {}
  public record Details(Status status, List<VersionDetails> versions, Set<Shortcut> shortcuts, long currentBytes) {}
  private record UpdateActivation(String version, String current, String channel, String keyId,
                                  KeyringVerifier.Keyring keys, String handoff) {}

  public static final class Failure extends IOException {
    private final int exitCode;

    public Failure(int exitCode, String message) { super(message); this.exitCode = exitCode; }

    public Failure(int exitCode, String message, Throwable cause) {
      super(message, cause);
      this.exitCode = exitCode;
    }

    public int exitCode() { return exitCode; }
  }

  @FunctionalInterface
  interface FileCopier {
    void copy(Path source, Path destination) throws IOException;
  }

  @FunctionalInterface
  interface KeyringSource {
    KeyringVerifier.Keyring load() throws IOException, GeneralSecurityException;
  }

  @FunctionalInterface
  private interface Operation<T> {
    T run(Path root) throws IOException;
  }

  private static final java.util.concurrent.locks.ReentrantLock JVM_INSTALL_LOCK =
    new java.util.concurrent.locks.ReentrantLock();
  private final InstallPaths paths;
  private final ShortcutService shortcuts;
  private final FileCopier copier;
  private final KeyringSource keyrings;

  public InstallManager(InstallPaths paths) {
    this(paths, new ShortcutService(paths), InstallManager::copyFile);
  }

  InstallManager(InstallPaths paths, ShortcutService shortcuts, FileCopier copier) {
    this(paths, shortcuts, copier, KeyringVerifier::testOrEmbedded);
  }

  InstallManager(InstallPaths paths, ShortcutService shortcuts, FileCopier copier, KeyringSource keyrings) {
    this.paths = paths;
    this.shortcuts = shortcuts;
    this.copier = copier;
    this.keyrings = keyrings;
  }

  public InstallPaths paths() { return paths; }

  public Status status() throws IOException {
    if (!Files.isDirectory(paths.root().resolve("versions"), LinkOption.NOFOLLOW_LINKS)) {
      return new Status(paths.root(), null, null, List.of(), null, Set.of());
    }
    return inspect(InstallManager::snapshot);
  }

  public Details details() throws IOException {
    if (!Files.isDirectory(paths.root().resolve("versions"), LinkOption.NOFOLLOW_LINKS)) {
      return new Details(status(), List.of(), Set.of(), 0);
    }
    return inspect(root -> {
      Status status = snapshot(root);
      var registry = json(root.resolve("install-state.json"));
      var versions = status.versions().stream().map(version -> {
        String date = registry.getJsonObject(version, new JsonObject()).getString("installedAt");
        return new VersionDetails(version, date == null ? null : Instant.parse(date));
      }).toList();
      var present = EnumSet.noneOf(Shortcut.class);
      for (String version : registry.fieldNames()) {
        for (Object value : registry.getJsonObject(version).getJsonArray("shortcuts", new JsonArray())) {
          if (value instanceof String record) {
            for (Shortcut shortcut : Shortcut.values()) {
              if (shortcuts.matches(record, shortcut)) present.add(shortcut);
            }
          }
        }
      }
      long bytes = status.current() == null ? 0 : packageSize(versionPath(root, status.current()));
      return new Details(status, versions, Set.copyOf(present), bytes);
    });
  }

  public void setShortcut(Shortcut shortcut, boolean enabled, Consumer<StepResult> progress) throws IOException {
    locked(root -> {
      Status status = snapshot(root);
      String version = status.current();
      if (version == null) throw new Failure(8, "HiCT is not installed for this user.");
      Path registry = root.resolve("install-state.json");
      JsonObject state = json(registry);
      if (enabled) {
        var options = new Options(status.dataDirectory(), shortcut == Shortcut.DOCK, shortcut == Shortcut.DESKTOP,
          shortcut == Shortcut.MENU, true);
        var records = shortcuts.create(root, versionPath(root, version), version, status.dataDirectory(), options, false, progress);
        var entry = state.getJsonObject(version);
        entry.put("shortcuts", ShortcutService.mergeRecords(entry, new JsonObject().put("shortcuts", new JsonArray(records))));
      } else {
        var failed = new java.util.concurrent.atomic.AtomicBoolean();
        shortcuts.remove(root, state, false, record -> shortcuts.matches(record, shortcut), result -> {
          if (result.state() == State.FAILED) failed.set(true);
          progress.accept(result);
        });
        if (failed.get()) return null;
        for (String installed : state.fieldNames()) {
          JsonObject entry = state.getJsonObject(installed);
          var retained = entry.getJsonArray("shortcuts", new JsonArray()).stream()
            .filter(value -> !(value instanceof String record) || !shortcuts.matches(record, shortcut)).toList();
          entry.put("shortcuts", new JsonArray(retained));
        }
        progress.accept(new StepResult(State.OK, "Shortcut removed."));
      }
      writeAtomic(registry, state.encodePrettily() + "\n");
      return null;
    });
  }

  public Status install(Path source, Options options, Consumer<StepResult> progress) throws IOException {
    return install(source, options, null, progress);
  }

  public Status install(Path source, Options options, String releaseTag, Consumer<StepResult> progress) throws IOException {
    Path data = dataDirectory(options.dataDirectory());
    validateDataLocation(data, absoluteThroughExistingParents(paths.root()));
    if (!Files.isDirectory(source, LinkOption.NOFOLLOW_LINKS)) {
      return installArchive(source, data, options, releaseTag, null, progress);
    }
    return locked(root -> installDirectory(root, source.toRealPath(), data, options, null, progress));
  }

  public Status installUpdate(Path source, String version, String current, String channel, String keyId,
                              KeyringVerifier.Keyring keys, Consumer<StepResult> progress) throws IOException {
    return installUpdate(source, version, current, channel, keyId, keys, progress, NO_EXTRACTION_PROGRESS);
  }

  public Status installUpdate(Path source, String version, String current, String channel, String keyId,
                              KeyringVerifier.Keyring keys, Consumer<StepResult> progress,
                              ExtractionProgress extraction) throws IOException {
    return installUpdate(source, version, current, channel, keyId, keys, progress, extraction, null);
  }

  Status installUpdate(Path source, String version, String current, String channel, String keyId,
                       KeyringVerifier.Keyring keys, Consumer<StepResult> progress,
                       ExtractionProgress extraction, String handoff) throws IOException {
    requireVersion(version);
    requireVersion(current);
    Details details = details();
    Set<Shortcut> existing = details.shortcuts();
    var options = new Options(details.status().dataDirectory(), existing.contains(Shortcut.DOCK),
      existing.contains(Shortcut.DESKTOP), existing.contains(Shortcut.MENU), false);
    Path data = dataDirectory(options.dataDirectory());
    validateDataLocation(data, absoluteThroughExistingParents(paths.root()));
    return installArchive(source, data, options, null, new UpdateActivation(version, current, channel, keyId, keys, handoff),
      progress, extraction);
  }

  public Status installVerifiedForUser(Path source, String version, String channel, String keyId,
                                       KeyringVerifier.Keyring keys, Options options, Consumer<StepResult> progress)
    throws IOException {
    return installVerifiedForUser(source, version, channel, keyId, keys, options, progress, NO_EXTRACTION_PROGRESS);
  }

  public Status installVerifiedForUser(Path source, String version, String channel, String keyId,
                                       KeyringVerifier.Keyring keys, Options options, Consumer<StepResult> progress,
                                       ExtractionProgress extraction) throws IOException {
    requireVersion(version);
    var status = status();
    Path data = dataDirectory(options.dataDirectory());
    validateDataLocation(data, absoluteThroughExistingParents(paths.root()));
    return installArchive(source, data, options, null,
      new UpdateActivation(version, status.current(), channel, keyId, keys, null), progress, extraction);
  }

  public void cancelPendingUpdate(String version) throws IOException {
    locked(root -> {
      Path marker = root.resolve("pending.json");
      JsonObject pending = json(marker);
      if (version.equals(pointer(root, "current")) && version.equals(pending.getString("version"))) {
        String previous = pending.getString("previous");
        requireVersion(previous);
        requireInstalled(root, previous);
        writeAtomic(root.resolve("current"), previous + "\n");
        move(marker, root.resolve("last-update-failed.json"));
      }
      return null;
    });
  }

  public boolean markUpdateHealthy(String version) throws IOException {
    Path pending = paths.root().resolve("pending.json");
    if (!Files.isRegularFile(pending, LinkOption.NOFOLLOW_LINKS)) return false;
    return locked(root -> {
      var state = json(pending);
      if (!version.equals(pointer(root, "current")) || !version.equals(state.getString("version"))) return false;
      writeAtomic(root.resolve("last-update.json"), state.put("status", "installed").encode() + "\n");
      return Files.deleteIfExists(pending);
    });
  }

  public Status useVersion(String version) throws IOException {
    requireVersion(version);
    return locked(root -> {
      requireInstalled(root, version);
      switchVersion(root, version);
      return snapshot(root);
    });
  }

  public Status removeVersion(String version) throws IOException {
    requireVersion(version);
    return locked(root -> {
      removeVersionLocked(root, version);
      return snapshot(root);
    });
  }

  private static void removeVersionLocked(Path root, String version) throws IOException {
    requireInstalled(root, version);
    String current = pointer(root, "current");
    if (version.equals(current)) throw new Failure(8, "Choose another version before removing this one.");
    Path registry = root.resolve("install-state.json");
    var state = json(registry);
    if (current != null) {
      var currentEntry = state.getJsonObject(current, new JsonObject());
      var removedEntry = state.getJsonObject(version, new JsonObject());
      currentEntry.put("shortcuts", ShortcutService.mergeRecords(currentEntry, removedEntry));
      state.put(current, currentEntry);
    }
    state.remove(version);
    removeTree(versionPath(root, version));
    Files.deleteIfExists(root.resolve("data").resolve(version));
    writeAtomic(registry, state.encodePrettily() + "\n");
    if (version.equals(pointer(root, "previous"))) Files.deleteIfExists(root.resolve("previous"));
  }

  public void setKeepVersion(String version, boolean keep) throws IOException {
    requireVersion(version);
    locked(root -> {
      requireInstalled(root, version);
      Path registry = root.resolve("install-state.json");
      var state = json(registry);
      var entry = state.getJsonObject(version, new JsonObject());
      if (keep) entry.put("keep", true); else entry.remove("keep");
      state.put(version, entry);
      writeAtomic(registry, state.encodePrettily() + "\n");
      return null;
    });
  }

  public void keepThreeVersions() throws IOException {
    if (!Files.isDirectory(paths.root().resolve("versions"), LinkOption.NOFOLLOW_LINKS)) return;
    locked(root -> {
      Status state = snapshot(root);
      var retained = new java.util.LinkedHashSet<String>();
      if (state.current() != null) retained.add(state.current());
      if (state.previous() != null && state.versions().contains(state.previous())) retained.add(state.previous());
      for (String version : state.versions()) {
        if (retained.size() == 3) break;
        retained.add(version);
      }
      retained.addAll(state.keptVersions());
      for (String version : state.versions()) {
        if (!retained.contains(version)) removeVersionLocked(root, version);
      }
      return null;
    });
  }

  public void uninstall(Path keepPortableCopy, boolean removeSettings, Consumer<StepResult> progress) throws IOException {
    if (!Files.isDirectory(paths.root())) throw new Failure(8, "HiCT is not installed for this user.");
    locked(root -> {
      Status installation = snapshot(root);
      if (installation.current() == null) throw new Failure(8, "HiCT is not installed for this user.");
      if (installation.dataDirectory() != null) validateDataLocation(installation.dataDirectory(), root);
      if (keepPortableCopy != null) keepCopy(root, installation, keepPortableCopy, progress);

      var registry = json(root.resolve("install-state.json"));
      for (var version : installation.versions()) {
        var entry = registry.getJsonObject(version, new JsonObject());
        var data = entry.getString("dataDir");
        if (data != null) validateDataLocation(Path.of(data), root);
      }

      boolean deferred = paths.platform() == InstallPaths.Platform.WINDOWS && runningFrom(root);
      if (deferred) scheduleWindowsUninstall(root, paths.systemWide());
      shortcuts.remove(root, registry, deferred, progress);
      if (removeSettings) removeSettings(installation.dataDirectory());
      if (deferred) {
        progress.accept(new StepResult(State.OK, "HiCT will be removed when the Launcher closes. Your data folder was kept."));
        return null;
      }
      removeTree(root.resolve("versions"));
      removeTree(root.resolve("data"));
      removeTree(root.resolve("updates"));
      removeTree(root.resolve("update-keyrings"));
      for (String managed : List.of("current", "previous", "pending.json", "last-update.json",
        "last-update-failed.json", "install-state.json", "hict", "HiCT.exe")) {
        Files.deleteIfExists(root.resolve(managed));
      }
      try {
        Files.delete(root);
      } catch (DirectoryNotEmptyException retained) {
        // Files outside HiCT's managed layout belong to the user.
      }
      progress.accept(new StepResult(State.OK, "HiCT was removed. Your data folder was kept."));
      return null;
    });
  }

  void makePortableCopy(Path destination) throws IOException {
    inspect(root -> {
      keepCopy(root, snapshot(root), destination, ignored -> {});
      return null;
    });
  }

  void removeUserSettings() throws IOException {
    removeSettings(null);
  }

  private static boolean runningFrom(Path root) throws IOException {
    String application = System.getenv("HICT_APP_HOME");
    return application != null && !application.isBlank() && Path.of(application).toRealPath().startsWith(root);
  }

  private static void scheduleWindowsUninstall(Path root, boolean systemWide) throws IOException {
    Path marker = root.resolve(".pending-uninstall");
    Path helper = systemWide ? Files.createTempFile(root.getParent(), "hict-uninstall-", ".exe")
      : Files.createTempFile("hict-uninstall-", ".exe");
    try {
      Files.copy(root.resolve("HiCT.exe"), helper, StandardCopyOption.REPLACE_EXISTING);
      writeAtomic(marker, root + "\n");
      new ProcessBuilder(helper.toString(), systemWide ? "--finish-uninstall-system" : "--finish-uninstall",
        Long.toString(ProcessHandle.current().pid()))
        .directory(helper.getParent().toFile()).redirectOutput(ProcessBuilder.Redirect.DISCARD)
        .redirectError(ProcessBuilder.Redirect.DISCARD).start();
    } catch (IOException failure) {
      Files.deleteIfExists(marker);
      Files.deleteIfExists(helper);
      throw new Failure(4, "Could not schedule HiCT removal after the Launcher closes.", failure);
    }
  }

  private Status installArchive(Path source, Path data, Options options, String releaseTag, UpdateActivation update,
                                Consumer<StepResult> progress) throws IOException {
    return installArchive(source, data, options, releaseTag, update, progress, NO_EXTRACTION_PROGRESS);
  }

  private Status installArchive(Path source, Path data, Options options, String releaseTag, UpdateActivation update,
                                Consumer<StepResult> progress, ExtractionProgress extraction) throws IOException {
    if (!Files.isRegularFile(source, LinkOption.NOFOLLOW_LINKS)) throw new Failure(2, "Choose a HiCT package.");
    var keyring = update == null ? keyring() : update.keys();
    if (keyring.keys().isEmpty()) throw new Failure(3, KeyringVerifier.NO_INSTALL_KEYS);
    String name = source.getFileName().toString();
    if (!name.matches("HiCT-[A-Za-z0-9._+-]+")) throw new Failure(5, "Choose a named HiCT release package.");
    Path signature = source.resolveSibling(name + ".sig");
    byte[] signatureBytes;
    if (Files.isRegularFile(signature, LinkOption.NOFOLLOW_LINKS)) {
      try (InputStream input = Files.newInputStream(signature)) {
        signatureBytes = input.readNBytes(73);
      }
    } else if (releaseTag != null) {
      signatureBytes = ReleaseSignatures.download(releaseTag, name);
    } else {
      throw new Failure(3, "No signature was found for this file. Download the signature for this file from GitHub "
        + "with --download-signature <release-tag>.");
    }
    return locked(root -> {
      Path privateCopy = Files.createTempDirectory(root, ".verified-package-");
      try {
        Path copied = privateCopy.resolve(name);
        Files.copy(source, copied);
        int signedMajor;
        if (update == null) signedMajor = verifyFile(keyring, copied, signatureBytes);
        else {
          signedMajor = majorOf(update.version());
          try {
            if (SignatureVerifier.verify(keyring, update.channel(), signedMajor, copied, signatureBytes, update.keyId())
                != SignatureVerifier.Result.VERIFIED) throw new Failure(3, "Update blocked: the download is not signed by HiCT");
          } catch (GeneralSecurityException invalid) {
            throw new Failure(3, "Update blocked: the download is not signed by HiCT", invalid);
          }
        }
        Path destination = privateCopy.resolve("content");
        Files.createDirectory(destination);
        Path extracted = PackageExtraction.unpack(copied, destination, paths.platform(), extraction);
        String extractedVersion;
        try {
          extractedVersion = PackageInventory.version(extracted);
        } catch (IOException damaged) {
          throw new Failure(2, "The HiCT package is damaged: " + damaged.getMessage(), damaged);
        }
        if (!extractedVersion.startsWith(signedMajor + ".") || (update != null && !update.version().equals(extractedVersion))) {
          throw new Failure(3, "The package version does not match the signing key.");
        }
        extraction.extracted();
        return installDirectory(root, extracted, data, options, update, progress);
      } finally {
        removeTree(privateCopy);
      }
    });
  }

  private KeyringVerifier.Keyring keyring() throws Failure {
    try {
      return keyrings.load();
    } catch (IOException | GeneralSecurityException failure) {
      throw new Failure(3, "Could not load the HiCT release keys.", failure);
    }
  }

  KeyringVerifier.Keyring embeddedKeys() throws Failure {
    try {
      return KeyringVerifier.embedded();
    } catch (IOException | GeneralSecurityException failure) {
      throw new Failure(3, "Could not load the HiCT release keys.", failure);
    }
  }

  private static int verifyFile(KeyringVerifier.Keyring keyring, Path file, byte[] signature) throws IOException {
    int major;
    try {
      String name = file.getFileName().toString();
      major = majorOf(name.substring(5));
    } catch (IllegalArgumentException | IndexOutOfBoundsException failure) {
      throw new Failure(3, "The package filename does not identify its HiCT major version.", failure);
    }
    try {
      for (String channel : List.of("stable", "development")) {
        var result = SignatureVerifier.verify(keyring, channel, major, file, signature, null);
        if (result == SignatureVerifier.Result.VERIFIED) return major;
        if (result == SignatureVerifier.Result.WITHDRAWN) throw new Failure(3, "This HiCT signing key has been withdrawn.");
      }
    } catch (GeneralSecurityException failure) {
      throw new Failure(3, "HiCT could not check the package signature.", failure);
    }
    throw new Failure(3, "HiCT could not verify this file. Download HiCT again from the release page.");
  }

  private static int majorOf(String version) {
    return Integer.parseInt(version.substring(0, version.indexOf('.')));
  }

  private Status installDirectory(Path root, Path source, Path data, Options options, UpdateActivation update,
                                  Consumer<StepResult> progress) throws IOException {
    if (root.startsWith(source)) throw new Failure(8, "Choose a package outside the installation's parent folders.");
    String version;
    PackageInventory.Verified inventory;
    try {
      version = PackageInventory.version(source);
      inventory = PackageInventory.verify(source, false);
    } catch (IOException failure) {
      throw new Failure(2, "The HiCT package is damaged: " + failure.getMessage(), failure);
    }
    String current = pointer(root, "current");
    if (update != null && (!java.util.Objects.equals(update.current(), current) || version.equals(current))) {
      throw new Failure(8, "The installed HiCT version changed while the update was downloading.");
    }
    if (!options.confirmed() && current != null && compareVersions(version, current) < 0) {
      throw new Failure(8, "Confirm this downgrade before continuing.");
    }
    Path target = versionPath(root, version);
    Path backup = target.resolveSibling(version + ".previous-copy");
    Path partial = target.resolveSibling(version + ".partial");
    recoverReinstall(target, backup);
    removeTree(partial);
    boolean onDisk = Files.isDirectory(target, LinkOption.NOFOLLOW_LINKS);
    if (onDisk && matchesInstalledInventory(target, inventory.digest())) {
      progress.accept(new StepResult(State.SKIPPED, "HiCT " + version + " is already installed."));
      if (current == null || options.confirmed() || update != null) activate(root, version, current, update);
      return snapshot(root);
    }
    if (!options.confirmed() && onDisk) {
      throw new Failure(8, "Confirm this reinstallation before continuing.");
    }

    FileStore space = Files.getFileStore(root);
    if (space.getUsableSpace() < inventory.bytes()) {
      throw new Failure(4, "There is not enough free space to install HiCT.");
    }
    Path registry = root.resolve("install-state.json");
    var metadata = json(registry);
    String oldMetadata = Files.isRegularFile(registry) ? Files.readString(registry) : null;
    Path dataPointer = root.resolve("data").resolve(version);
    String oldData = Files.isRegularFile(dataPointer) ? Files.readString(dataPointer) : null;
    boolean backupCreated = false;
    boolean targetCreated = false;
    try {
      copyTree(source, partial, inventory);
      try {
        if (!inventory.digest().equals(PackageInventory.verify(partial))) {
          throw new IOException("Package inventory changed while copying");
        }
      } catch (IOException failure) {
        throw new Failure(2, "The installed files did not match the package checksum.", failure);
      }
      if (onDisk) {
        move(target, backup);
        backupCreated = true;
      }
      move(partial, target);
      targetCreated = true;
      var previousEntry = metadata.getJsonObject(version, new JsonObject());
      var record = previousEntry.copy().put("mode", "installed").put("installedAt", Instant.now().toString())
        .put("shortcuts", ShortcutService.mergeRecords(previousEntry, new JsonObject()));
      if (data != null) record.put("dataDir", data.toString());
      metadata.put(version, record);
      writeAtomic(registry, metadata.encodePrettily() + "\n");
      if (data != null) writeAtomic(dataPointer, data + "\n");
      activate(root, version, current, update);
    } catch (IOException failure) {
      try {
        if (targetCreated) {
          removeTree(target);
          if (oldMetadata == null) Files.deleteIfExists(registry);
          else writeAtomic(registry, oldMetadata);
          if (oldData == null) Files.deleteIfExists(dataPointer);
          else writeAtomic(dataPointer, oldData);
        }
        if (backupCreated) move(backup, target);
      } catch (IOException restore) {
        failure.addSuppressed(restore);
      }
      if (failure instanceof Failure known) throw known;
      throw new Failure(4, "Could not copy this version: " + failure.getMessage(), failure);
    } finally {
      removeTree(partial);
    }

    if (backupCreated) {
      try {
        removeTree(backup);
      } catch (IOException failure) {
        progress.accept(new StepResult(State.FAILED, "Could not delete the previous backup: " + failure.getMessage()));
      }
    }
    progress.accept(new StepResult(State.OK, "HiCT " + version + " copied to " + target));
    var installed = shortcuts.create(root, target, version, data, options, progress);
    var entry = metadata.getJsonObject(version);
    entry.put("shortcuts", ShortcutService.mergeRecords(entry,
      new JsonObject().put("shortcuts", new io.vertx.core.json.JsonArray(installed))));
    try {
      writeAtomic(registry, metadata.encodePrettily() + "\n");
    } catch (IOException failure) {
      progress.accept(new StepResult(State.FAILED, "Could not record the installed shortcuts: " + failure.getMessage()));
    }
    return snapshot(root);
  }

  private static boolean matchesInstalledInventory(Path target, String expected) {
    try {
      return expected.equals(PackageInventory.verify(target, false).digest());
    } catch (IOException damaged) {
      return false;
    }
  }

  private static void recoverReinstall(Path target, Path backup) throws IOException {
    if (!Files.exists(backup, LinkOption.NOFOLLOW_LINKS)) return;
    if (!Files.isDirectory(backup, LinkOption.NOFOLLOW_LINKS)) {
      throw new Failure(4, "Could not recover the previous HiCT installation.");
    }
    if (Files.isDirectory(target, LinkOption.NOFOLLOW_LINKS)) {
      try {
        PackageInventory.verify(target, false);
      } catch (IOException damaged) {
        PackageInventory.verify(backup, false);
        removeTree(target);
        move(backup, target);
        return;
      }
      removeTree(backup);
    } else {
      PackageInventory.verify(backup, false);
      move(backup, target);
    }
  }

  private void keepCopy(Path root, Status status, Path destination, Consumer<StepResult> progress) throws IOException {
    Path output = absoluteThroughExistingParents(destination);
    if (output.startsWith(root) || root.startsWith(output) || Files.exists(output, LinkOption.NOFOLLOW_LINKS)
      || status.dataDirectory() != null && output.startsWith(status.dataDirectory())) {
      throw new Failure(8, "Choose a new portable copy folder outside the installation and data folders.");
    }
    Path source = versionPath(root, status.current());
    var parent = output.getParent();
    Files.createDirectories(parent);
    Path partial = Files.createTempDirectory(parent, ".hict-portable-copy-");
    try {
      copyTree(source, partial, PackageInventory.verify(source, false));
      PackageInventory.verify(partial);
      move(partial, output);
    } finally {
      removeTree(partial);
    }
    progress.accept(new StepResult(State.OK, "Portable copy kept at " + output));
  }

  private void removeSettings(Path data) throws IOException {
    Path config = absoluteThroughExistingParents(paths.config());
    if (data == null || (!config.startsWith(data) && !data.startsWith(config))) {
      for (String file : List.of("launcher.properties", "launcher-state.json")) {
        Files.deleteIfExists(config.resolve(file));
      }
    }
  }

  private Path dataDirectory(Path requested) throws IOException {
    if (paths.systemWide()) return null;
    String preferred = System.getenv("HICT_DATA_DIR");
    if (requested == null && preferred != null && !preferred.isBlank()) requested = Path.of(preferred);
    String configured = System.getenv("DATA_DIR");
    if (requested == null && configured != null && !configured.isBlank()
      && !"1".equals(System.getenv("HICT_LAUNCHER_DEFAULT_DATA_DIR"))) {
      requested = Path.of(configured);
    }
    if (requested == null && Files.isRegularFile(paths.root().resolve("current"), LinkOption.NOFOLLOW_LINKS)) {
      requested = status().dataDirectory();
    }
    if (requested == null && paths.platform() == InstallPaths.Platform.WINDOWS) {
      requested = WindowsInstallFolders.defaultData(InstallationCommands.portableRoot(), paths.home(), System.getenv()).path();
    }
    return absoluteThroughExistingParents(requested == null ? paths.home().resolve("HiCT") : requested);
  }

  static void validateDataLocation(Path data, Path root) throws IOException {
    if (data == null) return;
    Path resolved = absoluteThroughExistingParents(data);
    if (resolved.toString().indexOf('\n') >= 0 || resolved.toString().indexOf('\r') >= 0) {
      throw new Failure(8, "Choose a data folder without a line break in its path.");
    }
    if (resolved.startsWith(root) || root.startsWith(resolved)) {
      throw new Failure(8, "Choose a data folder outside the HiCT installation folder. HiCT keeps your data separate.");
    }
  }

  private <T> T inspect(Operation<T> operation) throws IOException {
    return paths.systemWide() ? operation.run(paths.root()) : locked(operation);
  }

  private <T> T locked(Operation<T> operation) throws IOException {
    JVM_INSTALL_LOCK.lock();
    try {
      Path root = absoluteThroughExistingParents(paths.root());
      Files.createDirectories(root.getParent());
      Path lockFile = root.resolveSibling(".hict-installation.lock");
      if (Files.isSymbolicLink(lockFile)) throw new Failure(4, "Invalid HiCT installation lock.");
      try (FileChannel lock = FileChannel.open(lockFile, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
             LinkOption.NOFOLLOW_LINKS); var ignored = lock.lock()) {
        if (Files.exists(root.resolve(".pending-uninstall"), LinkOption.NOFOLLOW_LINKS)) {
          throw new Failure(8, "Close the Launcher to finish removing HiCT.");
        }
        Files.createDirectories(root);
        for (String name : List.of("versions", "data")) {
          Path directory = root.resolve(name);
          if (Files.isSymbolicLink(directory)) throw new Failure(4, "Invalid HiCT " + name + " folder.");
          Files.createDirectories(directory);
        }
        return operation.run(root);
      }
    } catch (AccessDeniedException denied) {
      throw new Failure(4, "The HiCT installation folder is not writable.", denied);
    } finally {
      JVM_INSTALL_LOCK.unlock();
    }
  }

  private static Status snapshot(Path root) throws IOException {
    String current = pointer(root, "current");
    String previous = pointer(root, "previous");
    List<String> versions;
    try (var dirs = Files.list(root.resolve("versions"))) {
      versions = dirs.filter(path -> Files.isDirectory(path, LinkOption.NOFOLLOW_LINKS))
        .filter(path -> Files.isRegularFile(path.resolve("install-version.txt"), LinkOption.NOFOLLOW_LINKS))
        .map(path -> path.getFileName().toString()).filter(PackageInventory::validVersion)
        .filter(version -> !version.endsWith(".partial") && !version.endsWith(".previous-copy"))
        .sorted((left, right) -> compareVersions(right, left)).toList();
    }
    var metadata = json(root.resolve("install-state.json"));
    String data = current == null ? null : metadata.getJsonObject(current, new JsonObject()).getString("dataDir");
    var kept = versions.stream().filter(version -> Boolean.TRUE.equals(metadata.getJsonObject(version, new JsonObject()).getValue("keep")))
      .collect(java.util.stream.Collectors.toUnmodifiableSet());
    return new Status(root, current, previous, versions, data == null ? null : Path.of(data), kept);
  }

  private static void requireInstalled(Path root, String version) throws IOException {
    if (!Files.isDirectory(versionPath(root, version), LinkOption.NOFOLLOW_LINKS)) {
      throw new Failure(8, "HiCT " + version + " is not installed.");
    }
  }

  private static Path versionPath(Path root, String version) throws Failure {
    requireVersion(version);
    return root.resolve("versions").resolve(version);
  }

  private static void requireVersion(String version) throws Failure {
    if (!PackageInventory.validVersion(version)) throw new Failure(5, "Invalid HiCT version.");
  }

  private static String pointer(Path root, String name) throws IOException {
    Path file = root.resolve(name);
    if (!Files.exists(file, LinkOption.NOFOLLOW_LINKS)) return null;
    if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS) || Files.size(file) > 121) {
      throw new Failure(2, "Invalid HiCT version pointer.");
    }
    String value = Files.readString(file, StandardCharsets.US_ASCII).strip();
    if (!PackageInventory.validVersion(value)) throw new Failure(2, "Invalid HiCT version pointer.");
    return value;
  }

  private static void switchVersion(Path root, String next) throws IOException {
    String current = pointer(root, "current");
    if (next.equals(current)) return;
    Path previousFile = root.resolve("previous");
    String previous = pointer(root, "previous");
    if (current != null) writeAtomic(previousFile, current + "\n");
    try {
      writeAtomic(root.resolve("current"), next + "\n");
    } catch (IOException failure) {
      if (previous == null) Files.deleteIfExists(previousFile);
      else writeAtomic(previousFile, previous + "\n");
      throw failure;
    }
  }

  private static void activate(Path root, String next, String current, UpdateActivation update) throws IOException {
    if (update == null || current == null) {
      switchVersion(root, next);
      return;
    }
    Path pending = root.resolve("pending.json");
    if (Files.exists(pending, LinkOption.NOFOLLOW_LINKS)) {
      if (current.equals(json(pending).getString("version"))) {
        throw new Failure(8, "Finish starting the pending HiCT update before switching versions again.");
      }
      Files.delete(pending);
    }
    var activation = new JsonObject().put("version", next).put("previous", current)
      .put("since", Instant.now().getEpochSecond());
    if (update.handoff() != null) activation.put("handoff", update.handoff());
    writeAtomic(pending, activation.encode() + "\n");
    try {
      switchVersion(root, next);
    } catch (IOException failure) {
      Files.deleteIfExists(pending);
      throw failure;
    }
  }

  static void writeAtomic(Path target, String text) throws IOException {
    Path temporary = Files.createTempFile(target.getParent(), ".hict-write-", ".tmp");
    try {
      try (FileChannel output = FileChannel.open(temporary, StandardOpenOption.WRITE)) {
        ByteBuffer bytes = StandardCharsets.UTF_8.encode(text);
        while (bytes.hasRemaining()) output.write(bytes);
        output.force(true);
      }
      Files.move(temporary, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    } finally {
      Files.deleteIfExists(temporary);
    }
  }

  static Path absoluteThroughExistingParents(Path raw) throws IOException {
    Path absolute = raw.toAbsolutePath().normalize();
    if (Files.exists(absolute, LinkOption.NOFOLLOW_LINKS)) return absolute.toRealPath();
    Path parent = absolute.getParent();
    return parent == null ? absolute : absoluteThroughExistingParents(parent).resolve(absolute.getFileName());
  }

  static JsonObject json(Path file) throws IOException {
    if (!Files.exists(file, LinkOption.NOFOLLOW_LINKS)) return new JsonObject();
    if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS) || Files.size(file) > 1024 * 1024) {
      throw new Failure(2, "Invalid HiCT installation record.");
    }
    try {
      return new JsonObject(Files.readString(file));
    } catch (io.vertx.core.json.DecodeException failure) {
      throw new Failure(2, "Invalid HiCT installation record.", failure);
    }
  }

  private static void move(Path source, Path target) throws IOException {
    Files.move(source, target, StandardCopyOption.ATOMIC_MOVE);
  }

  static long packageSize(Path root) throws IOException {
    long bytes = 0;
    try (var tree = Files.walk(root)) {
      for (Path file : (Iterable<Path>) tree::iterator) {
        if (Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) bytes = Math.addExact(bytes, Files.size(file));
      }
    }
    return bytes;
  }

  private void copyTree(Path source, Path target, PackageInventory.Verified inventory) throws IOException {
    Files.walkFileTree(source, new SimpleFileVisitor<>() {
      @Override public FileVisitResult preVisitDirectory(Path directory, BasicFileAttributes attrs) throws IOException {
        if (!inventory.directories().contains(directory)) return FileVisitResult.SKIP_SUBTREE;
        Files.createDirectories(target.resolve(source.relativize(directory)));
        return FileVisitResult.CONTINUE;
      }

      @Override public FileVisitResult postVisitDirectory(Path directory, IOException failure) throws IOException {
        if (failure != null) throw failure;
        Path copied = target.resolve(source.relativize(directory));
        if (Files.getFileStore(copied).supportsFileAttributeView("posix")) {
          Files.setPosixFilePermissions(copied, Files.getPosixFilePermissions(directory));
        }
        return FileVisitResult.CONTINUE;
      }

      @Override public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
        if (!inventory.files().contains(file)) return FileVisitResult.CONTINUE;
        if (!(attrs.isRegularFile() || attrs.isSymbolicLink())) throw new IOException("Invalid package file: " + file);
        copier.copy(file, target.resolve(source.relativize(file)));
        return FileVisitResult.CONTINUE;
      }
    });
  }

  static void copyFile(Path source, Path destination) throws IOException {
    Files.copy(source, destination, StandardCopyOption.COPY_ATTRIBUTES, LinkOption.NOFOLLOW_LINKS);
  }

  static void removeTree(Path directory) throws IOException {
    if (!Files.exists(directory, LinkOption.NOFOLLOW_LINKS)) return;
    List<Path> paths;
    try (var tree = Files.walk(directory)) {
      paths = tree.sorted(Comparator.reverseOrder()).toList();
    }
    for (Path path : paths) {
      if (!path.normalize().startsWith(directory.normalize())) throw new IOException("Could not verify deletion location");
      Files.deleteIfExists(path);
    }
  }

  static int compareVersions(String left, String right) {
    String[] a = left.split("[^0-9]+");
    String[] b = right.split("[^0-9]+");
    for (int index = 0; index < Math.max(a.length, b.length); index++) {
      var x = index < a.length && !a[index].isEmpty() ? new java.math.BigInteger(a[index]) : java.math.BigInteger.ZERO;
      var y = index < b.length && !b[index].isEmpty() ? new java.math.BigInteger(b[index]) : java.math.BigInteger.ZERO;
      if (!x.equals(y)) return x.compareTo(y);
    }
    return 0;
  }
}
