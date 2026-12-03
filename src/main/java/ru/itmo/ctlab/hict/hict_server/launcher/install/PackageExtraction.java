package ru.itmo.ctlab.hict.hict_server.launcher.install;

import org.apache.commons.compress.archivers.tar.TarArchiveInputStream;
import org.apache.commons.compress.archivers.zip.ZipFile;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.zip.GZIPInputStream;

final class PackageExtraction {
  private static final long MAX_EXPANDED = 32L << 30;
  private static final int MAX_ENTRIES = 300_000;

  private record Link(Path path, String target) {}

  private PackageExtraction() {}

  static Path unpack(Path file, Path destination, InstallPaths.Platform platform) throws IOException {
    return unpack(file, destination, platform, InstallManager.NO_EXTRACTION_PROGRESS);
  }

  static Path unpack(Path file, Path destination, InstallPaths.Platform platform,
                     InstallManager.ExtractionProgress progress) throws IOException {
    String name = file.getFileName().toString().toLowerCase(Locale.ROOT);
    try {
      if (name.endsWith(".zip")) {
        extractZip(file, destination, platform, progress);
        Path portable = destination.resolve("HiCT.app/Contents/Resources/portable-payload.tar.gz");
        if (Files.isRegularFile(portable, LinkOption.NOFOLLOW_LINKS)) {
          Path payload = Files.createDirectory(destination.resolve("portable-package"));
          extractTar(portable, payload, progress);
          return locateRoot(payload);
        }
      } else if (name.endsWith(".tar.gz")) extractTar(file, destination, progress);
      else if (name.endsWith(".run") && platform != InstallPaths.Platform.WINDOWS) {
        run(List.of("sh", file.toString(), "--hict-extract-only", destination.toString()), null, destination, progress);
      } else if (name.endsWith(".exe") && platform == InstallPaths.Platform.WINDOWS) {
        run(List.of(file.toString(), "--hict-extract-only", destination.toString()), null, destination, progress);
      } else if (name.endsWith(".appimage") && platform == InstallPaths.Platform.LINUX) {
        if (!file.toFile().setExecutable(true, true)) throw new IOException("Could not run the AppImage extractor");
        run(List.of(file.toString(), "--appimage-extract"), destination, destination.resolve("squashfs-root"), progress);
        return locateRoot(destination.resolve("squashfs-root/usr/lib/hict"));
      } else {
        throw new InstallManager.Failure(6, "This HiCT package is for another platform.");
      }
      return locateRoot(destination);
    } catch (InstallManager.Failure failure) {
      throw failure;
    } catch (IOException failure) {
      throw new InstallManager.Failure(2, "Could not unpack the HiCT package: " + failure.getMessage(), failure);
    }
  }

  private static void extractZip(Path file, Path destination, InstallPaths.Platform platform,
                                 InstallManager.ExtractionProgress progress) throws IOException {
    var pendingLinks = new ArrayList<Link>();
    try (var zip = ZipFile.builder().setPath(file).get()) {
      long bytes = 0;
      int entries = 0;
      int files = 0;
      int total = 0;
      if (progress != InstallManager.NO_EXTRACTION_PROGRESS) {
        for (var archive = zip.getEntries(); archive.hasMoreElements();) {
          if (!archive.nextElement().isDirectory()) total++;
        }
      }
      for (var archive = zip.getEntries(); archive.hasMoreElements();) {
        checkInterrupted();
        var entry = archive.nextElement();
        if (++entries > MAX_ENTRIES) throw new IOException("Too many package files");
        if (platform == InstallPaths.Platform.WINDOWS) requireWindowsZipPath(entry.getName());
        Path path = createPath(destination, entry.getName(), entry.isDirectory());
        if (entry.isDirectory()) continue;
        if (!zip.canReadEntryData(entry)) throw new IOException("Unsupported archive entry");
        try (var contents = zip.getInputStream(entry)) {
          if (entry.isUnixSymlink()) {
            byte[] target = contents.readNBytes(4097);
            if (target.length > 4096) throw new IOException("Package link target is too long");
            pendingLinks.add(new Link(path, new String(target, StandardCharsets.UTF_8)));
          } else {
            bytes += extractFile(contents, path, MAX_EXPANDED - bytes);
            setMode(path, entry.getUnixMode());
          }
        }
        progress.files(++files, total);
      }
    }
    createLinks(destination, pendingLinks);
  }

  private static void requireWindowsZipPath(String name) throws IOException {
    for (String part : name.split("/")) {
      String stem = part.split("\\.", 2)[0].stripTrailing().toUpperCase(Locale.ROOT);
      if (part.endsWith(".") || part.endsWith(" ") || part.matches(".*[<>:\"|?*\\\\].*")
        || stem.matches("CON|PRN|AUX|NUL|COM[1-9¹²³]|LPT[1-9¹²³]")) {
        throw new IOException("Invalid Windows package path: " + name);
      }
    }
  }

  private static void extractTar(Path file, Path destination, InstallManager.ExtractionProgress progress)
    throws IOException {
    var pendingLinks = new ArrayList<Link>();
    try (var tar = new TarArchiveInputStream(new GZIPInputStream(Files.newInputStream(file)))) {
      long bytes = 0;
      int entries = 0;
      int files = 0;
      for (var entry = tar.getNextEntry(); entry != null; entry = tar.getNextEntry()) {
        checkInterrupted();
        if (++entries > MAX_ENTRIES) throw new IOException("Too many package files");
        Path path = createPath(destination, entry.getName(), entry.isDirectory());
        if (entry.isSymbolicLink()) {
          pendingLinks.add(new Link(path, entry.getLinkName()));
        } else if (entry.isFile() && !entry.isLink()) {
          bytes += extractFile(tar, path, MAX_EXPANDED - bytes);
          setMode(path, entry.getMode());
        } else if (!entry.isDirectory()) {
          throw new IOException("Unsupported archive entry: " + entry.getName());
        }
        if (!entry.isDirectory()) progress.files(++files, 0);
      }
    }
    createLinks(destination, pendingLinks);
  }

  private static Path createPath(Path root, String name, boolean directory) throws IOException {
    if (directory && name.endsWith("/")) name = name.substring(0, name.length() - 1);
    var path = PackageInventory.safeRelative(root, name);
    Files.createDirectories(directory ? path : path.getParent());
    return path;
  }

  private static long extractFile(InputStream input, Path path, long available) throws IOException {
    long written = 0;
    try (var output = Files.newOutputStream(path, java.nio.file.StandardOpenOption.CREATE_NEW)) {
      byte[] buffer = new byte[65536];
      for (int count; (count = input.read(buffer)) != -1;) {
        checkInterrupted();
        if (count > available - written) throw new IOException("Expanded package exceeds the size limit");
        output.write(buffer, 0, count);
        written += count;
      }
    }
    return written;
  }

  private static void createLinks(Path root, List<Link> links) throws IOException {
    for (Link link : links) {
      if (link.target().isBlank() || link.target().indexOf('\\') >= 0 || link.target().indexOf(':') >= 0) {
        throw new IOException("Invalid package link target");
      }
      Path target = Path.of(link.target());
      if (target.isAbsolute() || !link.path().getParent().resolve(target).normalize().startsWith(root)) {
        throw new IOException("Package link goes outside the payload");
      }
      Files.createSymbolicLink(link.path(), target);
    }
    for (Link link : links) {
      if (!link.path().toRealPath().startsWith(root.toRealPath())) throw new IOException("Package link escapes the payload");
    }
  }

  private static void setMode(Path path, int mode) throws IOException {
    if (mode == 0 || !Files.getFileStore(path).supportsFileAttributeView("posix")) return;
    var permissions = EnumSet.noneOf(PosixFilePermission.class);
    var values = PosixFilePermission.values();
    for (int bit = 0; bit < values.length; bit++) {
      if ((mode & (1 << (8 - bit))) != 0) permissions.add(values[bit]);
    }
    Files.setPosixFilePermissions(path, permissions);
  }

  private static void checkInterrupted() throws IOException {
    if (Thread.currentThread().isInterrupted()) throw new java.io.InterruptedIOException("Update unpacking cancelled");
  }

  private static void run(List<String> command, Path workingDirectory, Path destination,
                          InstallManager.ExtractionProgress progress) throws IOException {
    var builder = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD);
    if (workingDirectory != null) builder.directory(workingDirectory.toFile());
    var process = builder.start();
    try {
      long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(3);
      while (!process.waitFor(1, TimeUnit.SECONDS)) {
        if (System.nanoTime() >= deadline) throw new IOException("Package extraction did not finish in three minutes");
        if (progress != InstallManager.NO_EXTRACTION_PROGRESS) {
          Path staging = destination.resolveSibling(destination.getFileName() + ".partial");
          progress.files(Math.max(countExtractedFiles(staging), countExtractedFiles(destination)), 0);
        }
      }
      if (process.exitValue() != 0) throw new IOException("Package extractor returned " + process.exitValue());
      if (progress != InstallManager.NO_EXTRACTION_PROGRESS) {
        long extracted = countExtractedFiles(destination);
        progress.files(extracted, extracted);
      }
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IOException("Package extraction was interrupted", interrupted);
    } finally {
      if (process.isAlive()) {
        process.descendants().forEach(ProcessHandle::destroyForcibly);
        process.destroyForcibly();
      }
    }
  }

  private static long countExtractedFiles(Path directory) {
    // The extractor can rename its staging directory while we sample it.
    try (var paths = Files.walk(directory)) {
      return paths.filter(path -> Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)).count();
    } catch (IOException | java.io.UncheckedIOException moving) {
      return 0;
    }
  }

  private static Path locateRoot(Path destination) throws IOException {
    if (Files.isRegularFile(destination.resolve("install-version.txt"), LinkOption.NOFOLLOW_LINKS)) return destination;
    try (var subfolders = Files.list(destination)) {
      var candidates = subfolders.filter(path -> Files.isDirectory(path, LinkOption.NOFOLLOW_LINKS)
        && Files.isRegularFile(path.resolve("install-version.txt"), LinkOption.NOFOLLOW_LINKS)).toList();
      if (candidates.size() == 1) return candidates.getFirst();
    }
    throw new IOException("Package has no HiCT installation root");
  }
}
