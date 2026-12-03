package ru.itmo.ctlab.hict.hict_server.launcher.install;

import io.vertx.core.json.JsonObject;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.InvalidPathException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.Locale;
import java.util.List;
import java.util.concurrent.Callable;

public final class InstallationCommands {
  private InstallationCommands() {}

  @FunctionalInterface
  private interface Operation { void run() throws IOException; }

  private static int execute(Operation operation) {
    try {
      operation.run();
      return 0;
    } catch (InstallManager.Failure failure) {
      System.err.println(failure.getMessage());
      return failure.exitCode();
    } catch (InvalidPathException invalid) {
      System.err.println(invalid.getMessage());
      return 5;
    } catch (IOException failure) {
      System.err.println("Could not complete the installation operation: " + failure.getMessage());
      return 4;
    }
  }

  private static void progress(InstallManager.StepResult result) {
    String prefix = switch (result.state()) {
      case OK -> "✓";
      case SKIPPED -> "—";
      case FAILED -> "!";
    };
    out(prefix + " " + result.message());
  }

  private static void out(String line) {
    System.out.writeBytes((line + System.lineSeparator()).getBytes(StandardCharsets.UTF_8));
  }

  static Path portableRoot() {
    String appHome = System.getenv("HICT_APP_HOME");
    return appHome == null || appHome.isBlank() ? Path.of(".").toAbsolutePath().normalize() : Path.of(appHome);
  }

  @Command(name = "system-install", hidden = true)
  public static final class SystemInstall implements Callable<Integer> {
    @Parameters(arity = "1..6")
    private List<String> arguments;

    @Override public Integer call() {
      return execute(() -> {
        var user = InstallPaths.system();
        var payload = portableRoot().toRealPath();
        var root = ru.itmo.ctlab.hict.hict_server.launcher.core.WindowsShell.knownFolder(payload, true);
        if (user.platform() != InstallPaths.Platform.WINDOWS || root == null
          || !ru.itmo.ctlab.hict.hict_server.launcher.core.WindowsShell.elevated(payload)) {
          throw new InstallManager.Failure(4, "Administrator permission is required.");
        }
        root = root.toRealPath().resolve("HiCT");
        var manager = new InstallManager(InstallPaths.windowsSystem(user, root));
        String action = arguments.getFirst();
        if ("install".equals(action) && arguments.size() == 3) {
          var stage = payload.getParent();
          if (!root.getParent().equals(stage.getParent())
            || !stage.getFileName().toString().startsWith(".hict-setup-")) throw invalidSystemOperation();
          boolean desktop = flag(arguments.get(1));
          boolean menu = flag(arguments.get(2));
          manager.install(payload, new InstallManager.Options(null, false, desktop, menu, false), InstallationCommands::progress);
          return;
        }
        if (!root.resolve("versions").equals(payload.getParent())) throw invalidSystemOperation();
        switch (action) {
          case "uninstall" -> {
            if (arguments.size() != 1) throw invalidSystemOperation();
            manager.uninstall(null, false, InstallationCommands::progress);
          }
          case "switch" -> {
            if (arguments.size() != 2) throw invalidSystemOperation();
            manager.useVersion(arguments.get(1));
          }
          case "remove" -> {
            if (arguments.size() != 2) throw invalidSystemOperation();
            manager.removeVersion(arguments.get(1));
          }
          case "keep" -> {
            if (arguments.size() != 3) throw invalidSystemOperation();
            manager.setKeepVersion(arguments.get(1), flag(arguments.get(2)));
          }
          case "shortcut" -> {
            if (arguments.size() != 3 || !List.of("DESKTOP", "MENU").contains(arguments.get(1))) {
              throw invalidSystemOperation();
            }
            manager.setShortcut(InstallManager.Shortcut.valueOf(arguments.get(1)), flag(arguments.get(2)),
              InstallationCommands::progress);
          }
          case "update" -> finishSystemUpdate(manager);
          default -> throw invalidSystemOperation();
        }
      });
    }

    private void finishSystemUpdate(InstallManager manager) throws IOException {
      if (arguments.size() != 6) throw invalidSystemOperation();
      Path archive = Path.of(arguments.get(1)).toAbsolutePath().normalize();
      String version = arguments.get(2);
      String channel = arguments.get(3);
      String keyId = arguments.get(4);
      Path ready = Path.of(arguments.get(5)).toAbsolutePath().normalize();
      if (!ready.getFileName().toString().equals("ready") || ready.getParent() == null
        || !ready.getParent().getFileName().toString().matches("hict-portable-update-[0-9]+")
        || !Files.isRegularFile(ready, LinkOption.NOFOLLOW_LINKS)
        || Files.size(ready) != 0 || !List.of("stable", "development").contains(channel)) throw invalidSystemOperation();
      String current = manager.status().current();
      var keys = manager.embeddedKeys();
      String handoff = ready.getParent().getFileName().toString();
      Path counts = manager.paths().root().resolve(handoff + ".progress");
      var observer = new InstallManager.ExtractionProgress() {
        private long lastReport;
        @Override public void files(long count, long total) {
          long now = System.nanoTime();
          if (now - lastReport < 250_000_000 && count != total) return;
          lastReport = now;
          try {
            InstallManager.writeAtomic(counts, new JsonObject().put("files", count).put("total", total).encode());
          } catch (IOException failure) {
            System.err.println("Could not report extracted files: " + failure.getMessage());
          }
        }
        @Override public void extracted() throws IOException {
          if (!Files.isRegularFile(ready, LinkOption.NOFOLLOW_LINKS)) throw new IOException("Update cancelled.");
        }
      };
      boolean healthy = false;
      try {
        manager.installUpdate(archive, version, current, channel, keyId, keys, InstallationCommands::progress,
          observer, handoff);
        long deadline = System.nanoTime() + java.time.Duration.ofMinutes(2).toNanos();
        while (System.nanoTime() < deadline) {
          if (!Files.isRegularFile(ready, LinkOption.NOFOLLOW_LINKS)) break;
          try (var input = Files.newInputStream(ready, LinkOption.NOFOLLOW_LINKS)) {
            if (java.util.Arrays.equals(input.readNBytes(7), "ready\n".getBytes(StandardCharsets.UTF_8))) {
              healthy = manager.markUpdateHealthy(version);
              if (!healthy) throw invalidSystemOperation();
              try {
                manager.keepThreeVersions();
              } catch (IOException unavailable) {
                System.err.println("Could not prune older HiCT versions: " + unavailable.getMessage());
              }
              return;
            }
          }
          try {
            Thread.sleep(150);
          } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("Startup check was interrupted.", interrupted);
          }
        }
        throw new IOException("The new version did not start. The previous version was restored.");
      } finally {
        var pending = InstallManager.json(manager.paths().root().resolve("pending.json"));
        if (!healthy && handoff.equals(pending.getString("handoff"))) manager.cancelPendingUpdate(version);
        try {
          Files.deleteIfExists(counts);
        } catch (IOException failure) {
          System.err.println("Could not remove the update progress file: " + failure.getMessage());
        }
      }
    }

    private static boolean flag(String value) throws IOException {
      if (!value.equals("0") && !value.equals("1")) throw invalidSystemOperation();
      return value.equals("1");
    }

    private static IOException invalidSystemOperation() {
      return new InstallManager.Failure(5, "Invalid Windows installation request.");
    }
  }

  @Command(name = "install", description = "Install HiCT for this user.", mixinStandardHelpOptions = true)
  public static final class Install implements Callable<Integer> {
    @Option(names = "--from", description = "Extracted HiCT folder or signed release file.")
    private Path source;
    @Option(names = "--data", description = "Keep maps and sessions in this separate folder.")
    private Path data;
    @Option(names = "--download-signature", paramLabel = "RELEASE-TAG",
      description = "Download a missing detached signature from the named GitHub release.")
    private String releaseTag;
    @Option(names = "--no-dock")
    private boolean noDock;
    @Option(names = "--no-desktop")
    private boolean noDesktop;
    @Option(names = "--desktop")
    private boolean desktop;
    @Option(names = "--no-menu")
    private boolean noMenu;
    @Option(names = "--yes", description = "Confirm reinstalling or downgrading.")
    private boolean confirmed;

    @Override public Integer call() {
      return execute(() -> {
        var paths = InstallPaths.system();
        var manager = new InstallManager(paths);
        boolean createDesktop = !noDesktop && (desktop || paths.platform() != InstallPaths.Platform.MAC);
        var options = new InstallManager.Options(data, !noDock, createDesktop, !noMenu, confirmed);
        manager.install(source == null ? portableRoot() : source, options, releaseTag, InstallationCommands::progress);
      });
    }
  }

  @Command(name = "uninstall", description = "Remove HiCT for this user and keep map data.", mixinStandardHelpOptions = true)
  public static final class Uninstall implements Callable<Integer> {
    @Option(names = "--keep-portable")
    private Path portable;
    @Option(names = "--remove-settings")
    private boolean removeSettings;
    @Option(names = "--yes")
    private boolean confirmed;

    @Override public Integer call() {
      return execute(() -> {
        if (!confirmed) {
          var terminal = System.console();
          String answer = terminal == null ? null : terminal.readLine("Uninstall HiCT for this user? [y/N] ");
          if (answer == null || !answer.strip().toLowerCase(Locale.ROOT).matches("y(es)?")) {
            throw new InstallManager.Failure(8, "Uninstall cancelled. Use --yes to confirm.");
          }
        }
        var installation = new LauncherInstallation(portableRoot());
        if (installation.systemWide()) installation.uninstall(portable, removeSettings);
        else installation.manager().uninstall(portable, removeSettings, InstallationCommands::progress);
      });
    }
  }

  @Command(name = "use-version", description = "Start a different installed version next time.", mixinStandardHelpOptions = true)
  public static final class UseVersion implements Callable<Integer> {
    @Parameters(index = "0", paramLabel = "VERSION")
    private String version;

    @Override public Integer call() {
      return execute(() -> {
        new LauncherInstallation(portableRoot()).useVersion(version);
        out("✓ HiCT " + version + " is now the current version.");
      });
    }
  }

  @Command(name = "list-versions", description = "List versions installed for this user.", mixinStandardHelpOptions = true)
  public static final class ListVersions implements Callable<Integer> {
    @Override public Integer call() {
      return execute(() -> {
        var status = new LauncherInstallation(portableRoot()).manager().status();
        for (var version : status.versions()) {
          out(version + (version.equals(status.current()) ? " (current)" : ""));
        }
      });
    }
  }

  @Command(name = "install-status", description = "Show this user's HiCT installation.", mixinStandardHelpOptions = true)
  public static final class InstallStatus implements Callable<Integer> {
    @Option(names = "--json")
    private boolean json;

    @Override public Integer call() {
      return execute(() -> {
        var status = new LauncherInstallation(portableRoot()).manager().status();
        if (json) {
          out(new JsonObject().put("root", status.root().toString()).put("current", status.current())
            .put("previous", status.previous()).put("versions", status.versions())
            .put("dataDirectory", status.dataDirectory() == null ? null : status.dataDirectory().toString()).encode());
        } else {
          out(status.current() == null ? "HiCT is not installed for this user."
            : "HiCT " + status.current() + " is installed at " + status.root());
        }
      });
    }
  }
}
