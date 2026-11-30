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
    assertEquals(data, newer.dataDirectory());
    assertEquals(8, assertThrows(InstallManager.Failure.class, () ->
      manager.install(first, options, ignored -> {})).exitCode());
    assertEquals(8, assertThrows(InstallManager.Failure.class, () -> manager.removeVersion("3.0.2")).exitCode());
    assertEquals("3.0.1", manager.useVersion("3.0.1").current());
    assertEquals(List.of("3.0.1"), manager.removeVersion("3.0.2").versions());
    assertFalse(Files.exists(data), "Installation must not create or modify the data directory");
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
