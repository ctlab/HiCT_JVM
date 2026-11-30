package ru.itmo.ctlab.hict.hict_server.launcher.install;

import io.vertx.core.json.JsonObject;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.util.Locale;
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
        new InstallManager(InstallPaths.system()).uninstall(portable, removeSettings, InstallationCommands::progress);
      });
    }
  }

  @Command(name = "use-version", description = "Start a different installed version next time.", mixinStandardHelpOptions = true)
  public static final class UseVersion implements Callable<Integer> {
    @Parameters(index = "0", paramLabel = "VERSION")
    private String version;

    @Override public Integer call() {
      return execute(() -> {
        new InstallManager(InstallPaths.system()).useVersion(version);
        out("✓ HiCT " + version + " is now the current version.");
      });
    }
  }

  @Command(name = "list-versions", description = "List versions installed for this user.", mixinStandardHelpOptions = true)
  public static final class ListVersions implements Callable<Integer> {
    @Override public Integer call() {
      return execute(() -> {
        var status = new InstallManager(InstallPaths.system()).status();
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
        var status = new InstallManager(InstallPaths.system()).status();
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
