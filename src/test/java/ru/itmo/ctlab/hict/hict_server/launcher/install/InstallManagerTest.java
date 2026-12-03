package ru.itmo.ctlab.hict.hict_server.launcher.install;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import ru.itmo.ctlab.hict.hict_server.launcher.update.KeyringVerifier;
import ru.itmo.ctlab.hict.hict_server.launcher.update.SignatureVerifier;

import java.io.IOException;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.security.spec.ECGenParameterSpec;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

class InstallManagerTest {
  @TempDir Path scratch;

  @Test
  void installUpgradeSwitchAndRemoveWithConfirmedDowngrade() throws Exception {
    var paths = paths();
    var manager = new InstallManager(paths);
    var data = scratch.resolve("maps");
    var options = new InstallManager.Options(data, false, false, false, false);
    var first = fixture("3.0.1", "build one");
    var second = fixture("3.0.2", "build two");
    assertNull(manager.status().current());
    assertEquals("3.0.1", manager.install(first, options, ignored -> {}).current());
    var events = new ArrayList<InstallManager.StepResult>();
    manager.install(first, options, events::add);
    assertEquals(InstallManager.State.SKIPPED, events.getFirst().state());
    var newer = manager.install(second, new InstallManager.Options(null, false, false, false, false), ignored -> {});
    assertEquals("3.0.2", newer.current());
    assertEquals("3.0.1", newer.previous());
    assertEquals(scratch.toRealPath().resolve("maps"), newer.dataDirectory());
    assertEquals(8, assertThrows(InstallManager.Failure.class, () ->
      manager.install(first, options, ignored -> {})).exitCode());
    assertEquals(8, assertThrows(InstallManager.Failure.class, () -> manager.removeVersion("3.0.2")).exitCode());
    assertEquals("3.0.1", manager.useVersion("3.0.1").current());
    assertEquals(List.of("3.0.1"), manager.removeVersion("3.0.2").versions());
    assertFalse(Files.exists(data), "Installation must not create or modify the data directory");
  }

  @Test
  void installedLinuxIconMatchesTheScalableProductAsset() throws Exception {
    var paths = paths();
    var manager = new InstallManager(paths);
    manager.install(fixture("3.0.1", "first package"),
      new InstallManager.Options(scratch.resolve("maps"), false, false, true, true), ignored -> {});
    var installed = paths.icons().resolve("scalable/apps/hict.svg");
    try (var resource = InstallManagerTest.class.getResourceAsStream("/icons/hict-icon.svg")) {
      assertNotNull(resource);
      assertArrayEquals(resource.readAllBytes(), Files.readAllBytes(installed));
    }
  }

  @Test
  void copyFailureAndDamagedPackageLeaveCurrentUntouched() throws Exception {
    var paths = paths();
    var first = fixture("3.0.1", "build one");
    var second = fixture("3.0.2", "build two");
    var data = Files.createDirectory(scratch.resolve("maps"));
    var originalData = Files.writeString(data.resolve("map.hict.hdf5"), "original bytes");
    var options = new InstallManager.Options(data, false, false, false, false);
    var manager = new InstallManager(paths);
    manager.install(first, options, ignored -> {});
    var badDisk = new InstallManager(paths, new ShortcutService(paths), (input, output) -> {
      if (input.getFileName().toString().equals("hict.jar")) throw new IOException("disk full");
      Files.copy(input, output, StandardCopyOption.COPY_ATTRIBUTES, LinkOption.NOFOLLOW_LINKS);
    });
    assertEquals(4, assertThrows(InstallManager.Failure.class, () ->
      badDisk.install(second, options, ignored -> {})).exitCode());
    assertEquals("3.0.1", manager.status().current());
    assertFalse(Files.exists(paths.root().resolve("versions/3.0.2.partial")));
    Files.writeString(second.resolve("lib/hict.jar"), "tampered");
    assertEquals(2, assertThrows(InstallManager.Failure.class, () ->
      manager.install(second, options, ignored -> {})).exitCode());
    assertEquals("3.0.1", manager.status().current());
    assertEquals("original bytes", Files.readString(originalData));
  }

  @Test
  void firstStartHonoursAnEmptyConfiguredMapsFolderInBothModes() throws Exception {
    var paths = paths();
    var launcher = new LauncherInstallation(new InstallManager(paths), scratch.resolve("package"));
    var current = Files.createDirectory(scratch.resolve("current"));
    Files.writeString(current.resolve("prior-map.hict.hdf5"), "map");
    var chosen = scratch.resolve("custom maps");
    var home = scratch.resolve("workspace");
    var env = Map.of("DATA_DIR", chosen.toString(), "HICT_HOME", home.toString());
    for (boolean installing : List.of(false, true)) {
      assertEquals(chosen, launcher.defaultData(current, scratch, installing, env));
      assertEquals(home.resolve("data"), launcher.defaultData(current, scratch, installing,
        Map.of("HICT_HOME", home.toString(), "DATA_DIR", current.toString(), "HICT_LAUNCHER_DEFAULT_DATA_DIR", "1")));
      assertEquals(current, launcher.defaultData(current, scratch, installing, Map.of()));
    }
    assertFalse(Files.exists(chosen));
    assertFalse(Files.exists(home));
  }

  @Test
  void windowsDataUsesKnownDocumentsUnlessSyncedAndHonoursExistingChoices() throws Exception {
    Path profile = scratch.resolve("profile");
    Path onedrive = profile.resolve("Business OneDrive");
    Path documents = profile.resolve("My Documents");
    var environment = Map.of("OneDriveCommercial", onedrive.toString(),
      "LOCALAPPDATA", profile.resolve("local").toString(), "APPDATA", profile.resolve("roaming").toString());
    var paths = InstallPaths.resolve(InstallPaths.Platform.WINDOWS, profile, environment);
    assertEquals(profile.resolve("local/Programs/HiCT"), paths.root());
    var shared = InstallPaths.windowsSystem(paths, scratch.resolve("Program Files/HiCT"));
    assertTrue(shared.systemWide());
    assertEquals(paths.config(), shared.config());

    assertEquals(new WindowsInstallFolders.DataDefault(documents.resolve("HiCT"), false),
      WindowsInstallFolders.defaultData(profile, documents, environment, ignored -> false));
    assertEquals(new WindowsInstallFolders.DataDefault(profile.resolve("HiCT"), true),
      WindowsInstallFolders.defaultData(profile, onedrive.resolve("Documents"), environment, ignored -> false));
    assertEquals(new WindowsInstallFolders.DataDefault(profile.resolve("HiCT"), true),
      WindowsInstallFolders.defaultData(profile, documents, environment, documents::equals));
    assertTrue(WindowsInstallFolders.synced(onedrive.resolve("My HiCT/maps"), environment, ignored -> false));
    assertFalse(WindowsInstallFolders.synced(profile.resolve("Business OneDrive copy"), environment, ignored -> false));

    var launcher = new LauncherInstallation(new InstallManager(paths), scratch.resolve("portable"));
    var saved = Files.createDirectory(scratch.resolve("chosen data"));
    Files.createDirectories(paths.config());
    var settings = new java.util.Properties();
    settings.setProperty("DATA_DIR", saved.toString());
    try (var writer = Files.newBufferedWriter(paths.config().resolve("launcher.properties"))) {
      settings.store(writer, null);
    }
    assertEquals(saved, launcher.defaultData(null, scratch, true, environment));
    var configured = scratch.resolve("explicit data");
    assertEquals(configured, launcher.defaultData(null, scratch, true,
      Map.of("HICT_DATA_DIR", configured.toString(), "DATA_DIR", saved.toString())));
  }

  @Test
  void aKeptVersionSurvivesFourUpdatesAndCanBeStartedAgain() throws Exception {
    var paths = paths();
    var manager = new InstallManager(paths);
    var options = new InstallManager.Options(scratch.resolve("maps"), false, false, false, true);
    String stronghold = "3.0.440-ci1-d19b912";
    manager.install(fixture(stronghold, "tested version"), options, ignored -> {});
    manager.setKeepVersion(stronghold, true);
    for (int patch = 441; patch <= 444; patch++) {
      String version = "3.0." + patch;
      manager.install(fixture(version, "preview " + patch), options, ignored -> {});
      manager.keepThreeVersions();
      assertTrue(manager.status().versions().contains(stronghold));
      assertEquals(Set.of(stronghold), manager.status().keptVersions());
    }
    var restarted = new InstallManager(paths);
    assertEquals(List.of("3.0.444", "3.0.443", "3.0.442", stronghold), restarted.status().versions());
    assertEquals(stronghold, restarted.useVersion(stronghold).current());
    assertEquals("tested version", Files.readString(paths.versionDirectory(stronghold).resolve("lib/hict.jar")));
    restarted.setKeepVersion(stronghold, false);
    restarted.useVersion("3.0.443");
    restarted.useVersion("3.0.444");
    restarted.keepThreeVersions();
    assertEquals(List.of("3.0.444", "3.0.443", "3.0.442"), restarted.status().versions());
  }

  @Test
  void uninstallPreservesMapDataWithAndWithoutPortableCopy() throws Exception {
    var paths = paths();
    var packageRoot = fixture("3.0.1", "build one");
    Files.writeString(packageRoot.resolve("local-map.hict.hdf5"), "portable map");
    var data = Files.createDirectory(scratch.resolve("maps"));
    var map = Files.writeString(data.resolve("map.hict.hdf5"), "keep this map");
    var options = new InstallManager.Options(data, false, false, false, false);
    var manager = new InstallManager(paths);
    manager.install(packageRoot, options, ignored -> {});
    var portable = scratch.resolve("HiCT Portable Copy");
    manager.uninstall(portable, false, ignored -> {});
    assertEquals("build one", Files.readString(portable.resolve("lib/hict.jar")));
    assertFalse(Files.exists(portable.resolve("local-map.hict.hdf5")));
    assertEquals("portable map", Files.readString(packageRoot.resolve("local-map.hict.hdf5")));
    assertEquals("keep this map", Files.readString(map));
    assertNull(manager.status().current());

    manager.install(packageRoot, options, ignored -> {});
    manager.uninstall(null, true, ignored -> {});
    assertFalse(Files.exists(paths.root().resolve("current")));
    assertEquals("keep this map", Files.readString(map));
    assertTrue(Files.exists(portable.resolve("payload-files.sha256")));
  }

  @Test
  void rejectsNestedDataAndUnsafeVersionsAndManifestPaths() throws Exception {
    var paths = paths();
    var manager = new InstallManager(paths);
    var packageRoot = fixture("3.0.1", "only");
    for (Path data : List.of(paths.root().resolve("maps"), paths.root().getParent())) {
      var options = new InstallManager.Options(data, false, false, false, true);
      assertEquals(8, assertThrows(InstallManager.Failure.class,
        () -> manager.install(packageRoot, options, ignored -> {})).exitCode());
    }
    assertEquals(5, assertThrows(InstallManager.Failure.class, () -> manager.useVersion("../../other")).exitCode());
    Files.writeString(packageRoot.resolve("payload-files.sha256"),
      "F\t" + "0".repeat(64) + "\t../outside.txt\n", java.nio.file.StandardOpenOption.APPEND);
    assertEquals(2, assertThrows(InstallManager.Failure.class, () ->
      manager.install(packageRoot, new InstallManager.Options(scratch.resolve("maps"), false, false, false, true),
        ignored -> {})).exitCode());
  }

  @Test
  void skipsDesktopShortcutIfUnwritableAndKeepsExecutableMode() throws Exception {
    assumeTrue(FileSystems.getDefault().supportedFileAttributeViews().contains("posix"));
    var paths = paths();
    Files.createDirectory(paths.desktop());
    Files.setPosixFilePermissions(paths.desktop(), PosixFilePermissions.fromString("r-x------"));
    try {
      var packageRoot = fixture("3.0.1", "build one");
      Files.setPosixFilePermissions(packageRoot.resolve("bin/hict"), PosixFilePermissions.fromString("rwxr-xr-x"));
      var events = new ArrayList<InstallManager.StepResult>();
      var manager = new InstallManager(paths);
      manager.install(packageRoot, new InstallManager.Options(scratch.resolve("maps"), false, true, false, true),
        events::add);
      assertTrue(events.stream().anyMatch(step -> step.state() == InstallManager.State.SKIPPED
        && step.message().contains("Desktop")));
      assertTrue(Files.isExecutable(paths.versionDirectory("3.0.1").resolve("bin/hict")));
      assertFalse(Files.exists(paths.desktop().resolve("HiCT.desktop")));
    } finally {
      Files.setPosixFilePermissions(paths.desktop(), PosixFilePermissions.fromString("rwx------"));
    }
  }

  @Test
  void concurrentInstallsPublishOneState() throws Exception {
    var paths = paths();
    var payload = fixture("3.0.1", "build one");
    var pretendMaps = scratch.resolve("maps");
    var settings = new InstallManager.Options(pretendMaps, false, false, false, true);
    var attempts = List.of(installAsynchronously(paths, payload, settings), installAsynchronously(paths, payload, settings));
    for (var attempt : attempts) {
      assertEquals("3.0.1", attempt.get().current());
    }
    assertEquals(List.of("3.0.1"), new InstallManager(paths).status().versions());
  }

  @Test
  void retryRecoversAnInterruptedReinstallation() throws Exception {
    var paths = paths();
    var manager = new InstallManager(paths);
    var payload = fixture("3.0.1", "same build");
    var options = new InstallManager.Options(scratch.resolve("maps"), false, false, false, true);
    manager.install(payload, options, ignored -> {});
    Path version = paths.versionDirectory("3.0.1");
    var backup = version.resolveSibling("3.0.1.previous-copy");
    Files.move(version, backup);
    var partial = Files.createDirectory(version.resolveSibling("3.0.1.partial"));
    Files.writeString(partial.resolve("install-version.txt"), "3.0.1\n");
    assertEquals(List.of(), manager.status().versions());
    var result = manager.install(payload, options, ignored -> {});
    assertEquals("3.0.1", result.current());
    assertEquals(List.of("3.0.1"), result.versions());
    assertFalse(Files.exists(backup));
    assertFalse(Files.exists(partial));
    assertEquals("same build", Files.readString(version.resolve("lib/hict.jar")));
  }

  @Test
  void verifiesTheDetachedSignatureBeforeUnpackingTheRelease() throws Exception {
    var paths = paths();
    var keys = KeyPairGenerator.getInstance("EC");
    keys.initialize(new ECGenParameterSpec("secp256r1"));
    var pair = keys.generateKeyPair();
    var key = new KeyringVerifier.Key("hict3-release-A", "release", Set.of(3), Set.of("stable"),
      SignatureVerifier.ECDSA, pair.getPublic().getEncoded());
    var trusted = new KeyringVerifier.Keyring(1, List.of(key), Set.of());
    var manager = new InstallManager(paths, new ShortcutService(paths), InstallManager::copyFile, () -> trusted);
    var options = new InstallManager.Options(scratch.resolve("maps"), false, false, false, false);
    var input = fixture("3.0.1", "signed build");
    var archive = scratch.resolve("HiCT-3.0.1-linux-x86_64.zip");
    var signature = archive.resolveSibling(archive.getFileName() + ".sig");

    // An archive that could not be unpacked must fail at the signature check first.
    Files.writeString(archive, "not a ZIP file");
    assertEquals(3, assertThrows(InstallManager.Failure.class, () -> manager.install(archive, options, ignored -> {})).exitCode());
    Files.write(signature, new byte[]{1, 2, 3});
    assertEquals(3, assertThrows(InstallManager.Failure.class, () -> manager.install(archive, options, ignored -> {})).exitCode());
    assertNull(manager.status().current());

    try (var zip = new ZipOutputStream(Files.newOutputStream(archive)); var files = Files.walk(input)) {
      for (Path file : files.filter(Files::isRegularFile).toList()) {
        zip.putNextEntry(new ZipEntry("HiCT/" + PackageInventory.slash(input.relativize(file))));
        Files.copy(file, zip);
        zip.closeEntry();
      }
    }
    var signer = Signature.getInstance("SHA256withECDSA");
    signer.initSign(pair.getPrivate());
    signer.update(Files.readAllBytes(archive));
    Files.write(signature, signer.sign());
    assertEquals("3.0.1", manager.install(archive, options, ignored -> {}).current());
  }

  @Test
  void portableUpdateRequiresConfirmationAndKeepsBothPackages() throws Exception {
    assumeTrue(FileSystems.getDefault().supportedFileAttributeViews().contains("posix"));
    var paths = paths();
    var install = new LauncherInstallation(new InstallManager(paths), fixture("3.0.1", "previous"));
    var current = Files.writeString(scratch.resolve("HiCT-3.0.1-linux-x86_64.run"), "previous portable");
    var candidate = Files.writeString(scratch.resolve("HiCT-3.0.2-linux-x86_64.run"), """
      test "$HICT_PORTABLE_UPDATE_VERSION" = 3.0.2 || exit 1
      test "$HICT_EXPLICIT_PORTABLE" = 1 || exit 1
      printf '%s\\n' ready > "$HICT_PORTABLE_UPDATE_READY"
      """);
    install.restartPortablePackage(candidate, scratch, "3.0.2");
    Files.writeString(candidate, "exit 1\n");
    var failure = assertThrows(IOException.class, () -> install.restartPortablePackage(candidate, scratch, "3.0.2"));
    assertTrue(failure.getMessage().contains("previous version is still available"));
    assertEquals("previous portable", Files.readString(current));
    assertEquals("exit 1\n", Files.readString(candidate));
    assertFalse(Files.exists(paths.root()));
  }

  @Test
  void verifiesUpdateAndRestoresPreviousVersionWhenStarterExitsQuickly() throws Exception {
    assumeTrue(FileSystems.getDefault().supportedFileAttributeViews().contains("posix"));
    var paths = paths();
    var manager = new InstallManager(paths);
    Path maps = Files.createDirectory(scratch.resolve("maps"));
    Path map = Files.writeString(maps.resolve("example.hict.hdf5"), "keep this map");
    var options = new InstallManager.Options(maps, false, false, false, false);
    manager.install(fixture("3.0.1", "previous build"), options, ignored -> {});
    var keys = KeyPairGenerator.getInstance("EC");
    keys.initialize(new ECGenParameterSpec("secp256r1"));
    var pair = keys.generateKeyPair();
    var key = new KeyringVerifier.Key("hict3-release-A", "release", Set.of(3), Set.of("stable"),
      SignatureVerifier.ECDSA, pair.getPublic().getEncoded());
    var trusted = new KeyringVerifier.Keyring(1, List.of(key), Set.of());
    Path input = fixture("3.0.2", "candidate build");
    Path archive = scratch.resolve("HiCT-3.0.2-linux-x86_64.zip");
    Path signature = archive.resolveSibling(archive.getFileName() + ".sig");
    try (var zip = new ZipOutputStream(Files.newOutputStream(archive)); var files = Files.walk(input)) {
      for (Path file : files.filter(Files::isRegularFile).toList()) {
        zip.putNextEntry(new ZipEntry("HiCT/" + PackageInventory.slash(input.relativize(file))));
        Files.copy(file, zip);
        zip.closeEntry();
      }
    }
    var signer = Signature.getInstance("SHA256withECDSA");
    signer.initSign(pair.getPrivate());
    signer.update(Files.readAllBytes(archive));
    Files.write(signature, signer.sign());
    var completed = new java.util.ArrayList<Long>();
    var interrupted = assertThrows(IOException.class, () -> manager.installUpdate(archive, "3.0.2", "3.0.1",
      "stable", key.id(), trusted, ignored -> {}, new InstallManager.ExtractionProgress() {
        @Override public void files(long count, long total) {
          assertTrue(count <= total);
          completed.add(count);
        }

        @Override public void extracted() throws IOException {
          assertEquals(List.of(1L, 2L, 3L), completed.subList(0, 3));
          throw new java.io.InterruptedIOException("Cancelled before switching versions");
        }
      }));
    assertEquals("Cancelled before switching versions", interrupted.getMessage());
    assertEquals("3.0.1", manager.status().current());
    assertFalse(Files.exists(paths.root().resolve("pending.json")));
    assertEquals("3.0.2", manager.installUpdate(archive, "3.0.2", "3.0.1", "stable", key.id(), trusted,
      ignored -> {}).current());
    var updates = new ru.itmo.ctlab.hict.hict_server.launcher.update.LauncherUpdates(
      new LauncherInstallation(manager, paths.versionDirectory("3.0.2")));
    checkSessionHandoffAndHealth(updates);
    assertFalse(Files.exists(paths.root().resolve("pending.json")));
    manager.useVersion("3.0.1");
    assertEquals("3.0.2", manager.installUpdate(archive, "3.0.2", "3.0.1", "stable", key.id(), trusted,
      ignored -> {}).current());

    Path previous = paths.versionDirectory("3.0.1").resolve("bin/hict");
    Path candidate = paths.versionDirectory("3.0.2").resolve("bin/hict");
    Files.writeString(previous, "#!/bin/sh\nprintf '%s\\n' previous\n");
    Files.writeString(candidate, "#!/bin/sh\n[ \"$HICT_UPDATE_PENDING_VERSION\" = 3.0.2 ] || exit 2\nexit 1\n");
    for (Path file : List.of(previous, candidate)) {
      Files.setPosixFilePermissions(file, PosixFilePermissions.fromString("rwx------"));
    }
    var command = new ProcessBuilder(paths.root().resolve("hict").toString(), "launcher").redirectErrorStream(true);
    command.environment().put("HOME", paths.home().toString());
    command.environment().put("XDG_DATA_HOME", paths.root().getParent().toString());
    command.environment().put("DATA_DIR", maps.toString());
    var process = command.start();
    String log = new String(process.getInputStream().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
    assertEquals(0, process.waitFor(), log);
    assertEquals("previous", log.strip());
    assertEquals("3.0.1", manager.status().current());
    assertTrue(Files.isRegularFile(paths.root().resolve("last-update-failed.json")));
    assertTrue(Files.isDirectory(paths.versionDirectory("3.0.2")));
    assertEquals("keep this map", Files.readString(map));
  }

  private static void checkSessionHandoffAndHealth(
    ru.itmo.ctlab.hict.hict_server.launcher.update.LauncherUpdates updates) throws Exception {
    var local = com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1", 0), 0);
    var version = new java.util.concurrent.atomic.AtomicReference<>("3.0.1");
    byte[] snapshot = "{\"schemaVersion\":2,\"primary\":{\"filename\":\"example.hict.hdf5\"}}"
      .getBytes(java.nio.charset.StandardCharsets.UTF_8);
    var restored = new java.util.concurrent.atomic.AtomicReference<byte[]>();
    local.createContext("/version", exchange -> {
      byte[] reply = ("{\"version\":\"" + version.get() + "\"}").getBytes(java.nio.charset.StandardCharsets.UTF_8);
      exchange.sendResponseHeaders(200, reply.length);
      try (var out = exchange.getResponseBody()) { out.write(reply); }
    });
    local.createContext("/session/snapshot", exchange -> {
      exchange.getRequestBody().readAllBytes();
      exchange.sendResponseHeaders(200, snapshot.length);
      try (var out = exchange.getResponseBody()) { out.write(snapshot); }
    });
    local.createContext("/session/restore", exchange -> {
      restored.set(exchange.getRequestBody().readAllBytes());
      exchange.sendResponseHeaders(200, -1);
      exchange.close();
    });
    local.start();
    try (var client = java.net.http.HttpClient.newHttpClient()) {
      var server = java.net.URI.create("http://127.0.0.1:" + local.getAddress().getPort());
      updates.saveOpenSession(client, server);
      assertTrue(updates.hasSavedSession());
      assertFalse(updates.healthy(client, server, "3.0.2"));
      version.set("3.0.2");
      assertTrue(updates.healthy(client, server, "3.0.2"));
      updates.restoreSavedSession(client, server);
      assertArrayEquals(snapshot, restored.get());
      assertFalse(updates.hasSavedSession());
    } finally {
      local.stop(0);
    }
  }

  @Test
  void refusesUnsafeTarZipAndWindowsDeviceNames() throws Exception {
    for (String entry : List.of("../outside.txt", "/absolute", "HiCT/.. /outside",
        "C:/outside", "HiCT/COM1.txt", "HiCT/file.txt:stream", "HiCT/dir\\file")) {
      Path archive = Files.createTempFile(scratch, "unsafe-", ".zip");
      try (var zip = new ZipOutputStream(Files.newOutputStream(archive))) {
        zip.putNextEntry(new ZipEntry(entry));
        zip.write(1);
      }
      Path dest = Files.createTempDirectory(scratch, "zip-");
      assertThrows(InstallManager.Failure.class, () ->
        PackageExtraction.unpack(archive, dest, InstallPaths.Platform.WINDOWS), entry);
    }
    Path archive = scratch.resolve("unsafe-link.tar.gz");
    try (var tar = new org.apache.commons.compress.archivers.tar.TarArchiveOutputStream(
        new java.util.zip.GZIPOutputStream(Files.newOutputStream(archive)))) {
      var entry = new org.apache.commons.compress.archivers.tar.TarArchiveEntry(
        "HiCT/unsafe-link", org.apache.commons.compress.archivers.tar.TarConstants.LF_SYMLINK);
      entry.setLinkName("../../outside.txt");
      tar.putArchiveEntry(entry);
      tar.closeArchiveEntry();
    }
    Path dest = Files.createTempDirectory(scratch, "tar-");
    var refusal = assertThrows(InstallManager.Failure.class, () ->
      PackageExtraction.unpack(archive, dest, InstallPaths.Platform.LINUX));
    assertTrue(refusal.getMessage().contains("link goes outside"));
    assertFalse(Files.exists(scratch.resolve("outside.txt")));
  }

  private static CompletableFuture<InstallManager.Status> installAsynchronously(InstallPaths paths, Path payload,
                                                                               InstallManager.Options settings) {
    return CompletableFuture.supplyAsync(() -> {
      try {
        return new InstallManager(paths).install(payload, settings, ignored -> {});
      } catch (IOException failure) {
        throw new java.io.UncheckedIOException(failure);
      }
    });
  }

  private InstallPaths paths() throws IOException {
    return InstallPaths.resolve(InstallPaths.Platform.LINUX, Files.createDirectory(scratch.resolve("user")), Map.of());
  }

  private Path fixture(String version, String content) throws IOException {
    var root = Files.createDirectory(scratch.resolve("package-" + version));
    Files.createDirectory(root.resolve("lib"));
    Files.createDirectory(root.resolve("bin"));
    Files.writeString(root.resolve("lib/hict.jar"), content);
    Files.writeString(root.resolve("bin/hict"), "#!/bin/sh\nprintf '%s\\n' placeholder\n");
    Files.writeString(root.resolve("install-version.txt"), version + "\n");
    var manifest = new StringBuilder();
    for (String name : List.of("install-version.txt", "lib/hict.jar", "bin/hict")) {
      manifest.append("F\t").append(PackageInventory.sha256(root.resolve(name))).append("\t").append(name).append("\n");
    }
    Files.writeString(root.resolve("payload-files.sha256"), manifest.toString());
    return root;
  }
}
