package ru.itmo.ctlab.hict.hict_server.handlers.conversion;

import lombok.extern.slf4j.Slf4j;
import ru.itmo.ctlab.hict.hict_server.jobs.JobArtifacts;

import java.io.IOException;
import java.nio.file.AccessDeniedException;
import java.nio.file.FileSystemException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/** Retires a job's private files after publication or failure. */
@Slf4j
public final class ConversionScratch implements AutoCloseable {
  private static final String RETIRED = ".cleanup";
  private static final Pattern MARKER = Pattern.compile("hict-(conversion|export)-[0-9]+\\.cleanup");
  private final List<Path> paths = new ArrayList<>();
  private final Consumer<String> notices;
  private final Removal remove;

  @FunctionalInterface
  interface Removal {
    void delete(Path path) throws IOException;
  }

  public ConversionScratch(Consumer<String> notices) {
    this(notices, JobArtifacts::remove);
  }

  ConversionScratch(Consumer<String> notices, Removal remove) {
    this.notices = notices;
    this.remove = remove;
  }

  Path create(Path root, String prefix) throws IOException {
    var path = Files.createTempDirectory(Files.createDirectories(root), prefix);
    paths.add(path);
    return path;
  }

  public Path createRuntimeDirectory() throws IOException {
    return create(runtimeRoot(), "hict-conversion-");
  }

  static Path runtimeRoot() {
    return Path.of(System.getProperty("java.io.tmpdir")).toAbsolutePath().normalize();
  }

  static Path exportRoot() {
    return Stream.of(System.getProperty("hict.export.tmpdir"), System.getProperty("hict.export.tmpDir"),
      System.getenv("HICT_EXPORT_TMPDIR"), System.getenv("TMPDIR"))
      .filter(value -> value != null && !value.isBlank()).findFirst()
      .map(value -> Path.of(value).toAbsolutePath().normalize()).orElse(null);
  }

  @Override
  public void close() {
    for (var path : paths.reversed()) {
      try {
        remove.delete(path);
      } catch (IOException | RuntimeException failure) {
        log.warn("Could not remove temporary conversion files in {}. Retrying in the background.", path, failure);
        try {
          notices.accept("Warning: temporary conversion files are still in use. Cleanup will retry in the background.");
        } catch (RuntimeException noticeFailure) {
          log.debug("Could not add the cleanup warning to the job log", noticeFailure);
        }
        try {
          Files.createFile(marker(path));
        } catch (IOException | RuntimeException markFailure) {
          log.warn("Could not record temporary conversion files for the next startup: {}", path, markFailure);
        }
        retry(path, remove);
      }
    }
  }

  private static Path marker(Path path) {
    return path.resolveSibling(path.getFileName() + RETIRED);
  }

  private static void retry(Path path, Removal remove) {
    Thread.startVirtualThread(() -> {
      for (int attempt = 0; attempt < 60; attempt++) {
        try {
          Thread.sleep(1000);
          remove.delete(path);
          Files.deleteIfExists(marker(path));
          return;
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          return;
        } catch (IOException | RuntimeException failure) {
          if (attempt == 59) log.warn("Temporary conversion files will be retried at startup: {}", path, failure);
        }
      }
    });
  }

  static void sweep() {
    sweep(runtimeRoot());
    var export = exportRoot();
    if (export != null && !export.equals(runtimeRoot())) sweep(export);
  }

  static void sweep(Path root) {
    if (!Files.isDirectory(root)) return;
    try (var files = Files.list(root)) {
      files.filter(path -> MARKER.matcher(path.getFileName().toString()).matches()
        && Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)).forEach(record -> {
          String name = record.getFileName().toString();
          Path retired = root.resolve(name.substring(0, name.length() - RETIRED.length()));
          try {
            JobArtifacts.remove(retired);
            Files.deleteIfExists(record);
          } catch (IOException | RuntimeException failure) {
            retry(retired, JobArtifacts::remove);
          }
        });
    } catch (IOException | RuntimeException failure) {
      log.warn("Could not scan temporary conversion files in {}", root, failure);
    }
  }

  public static String describe(Throwable error) {
    if (error instanceof AccessDeniedException denied) {
      return "Access denied while using " + denied.getFile() + ". Check file permissions and close programs using the file.";
    }
    if (error instanceof FileSystemException fileError) {
      var reason = fileError.getReason();
      return "Could not complete the file operation: " + fileError.getFile()
        + (reason == null || reason.isBlank() ? " (" + error.getClass().getSimpleName() + ")." : ". " + reason);
    }
    return error.getMessage() == null || error.getMessage().isBlank() ? error.getClass().getSimpleName() : error.getMessage();
  }
}
