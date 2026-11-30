package ru.itmo.ctlab.hict.hict_server.launcher.settings;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

public final class ToolVersionProbe {
  public record Result(boolean usable, String message) {}
  private record Command(Path path, String flag) {}
  private final Map<Command, Result> receipts = new ConcurrentHashMap<>();

  public Result version(Path path, String flag) {
    return receipts.computeIfAbsent(new Command(path.toAbsolutePath().normalize(), flag), ToolVersionProbe::probe);
  }

  private static Result probe(Command command) {
    if (!Files.isRegularFile(command.path())) return new Result(false, "This file does not exist.");
    Process process = null;
    try {
      process = new ProcessBuilder(List.of(command.path().toString(), command.flag()))
        .redirectErrorStream(true).start();
      final var output = process.getInputStream();
      var firstLine = new FutureTask<>(() -> {
        try (output) {
          return new String(output.readNBytes(4096), StandardCharsets.UTF_8).lines()
            .map(String::strip).filter(line -> !line.isBlank()).findFirst().orElse("");
        }
      });
      Thread.startVirtualThread(firstLine);
      if (!process.waitFor(1850, TimeUnit.MILLISECONDS)) {
        return new Result(false, "This file did not respond within two seconds.");
      }
      if (process.exitValue() != 0) return new Result(false, "This file did not run: exit " + process.exitValue());
      return new Result(true, firstLine.get(100, TimeUnit.MILLISECONDS));
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      return new Result(false, "Version check cancelled.");
    } catch (IOException | java.util.concurrent.TimeoutException | java.util.concurrent.ExecutionException error) {
      return new Result(false, "This file did not run: " + error.getMessage());
    } finally {
      if (process != null) {
        process.descendants().forEach(ProcessHandle::destroyForcibly);
        if (process.isAlive()) process.destroyForcibly();
      }
    }
  }
}
