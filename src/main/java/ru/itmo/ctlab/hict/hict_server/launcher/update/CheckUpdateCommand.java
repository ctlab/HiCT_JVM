package ru.itmo.ctlab.hict.hict_server.launcher.update;

import io.vertx.core.json.JsonObject;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import ru.itmo.ctlab.hict.hict_server.launcher.install.LauncherInstallation;
import ru.itmo.ctlab.hict.hict_server.util.BuildVersion;

import java.io.IOException;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.concurrent.Callable;

@Command(name = "check-update", description = "Check for signed updates without opening the Launcher.",
  mixinStandardHelpOptions = true)
public final class CheckUpdateCommand implements Callable<Integer> {
  @Option(names = "--channel", defaultValue = "STABLE", description = "${COMPLETION-CANDIDATES}.")
  private UpdateClient.Channel channel;

  @Option(names = "--apply-version",
    description = "Download this exact signed version and stage it for the next launch.")
  private String apply;

  @Override public Integer call() throws InterruptedException {
    String current = BuildVersion.version();
    var reply = new JsonObject().put("current", current);
    try {
      String home = System.getenv("HICT_APP_HOME");
      var installation = new LauncherInstallation(home == null || home.isBlank() ? Path.of(".") : Path.of(home));
      var operations = new LauncherUpdates(installation);
      reply.put("mode", installation.installed() ? "installed" : operations.preferWindowsExe() ? "portable-exe" : "portable");
      var client = new UpdateClient(installation.manager().paths(), current);
      var check = client.check(channel, current, UpdateClient.installedBuildNumber(), operations.preferWindowsExe());
      writeCheck(reply, check);
      if (apply != null) {
        if (check.state() != UpdateClient.State.AVAILABLE || !apply.equals(check.version())) {
          reply.put("error", "The requested version was not offered as a signed update.");
          return 1;
        }
        try (var download = client.download(check.offer(), operations.downloadDirectory(), ignored -> {})) {
          if (installation.installed()) {
            operations.install(download, step -> System.err.println(step.message()));
            reply.put("applied", apply);
          } else {
            reply.put("saved", download.saveBeside(operations.portablePackage()).toString());
          }
        }
        return 0;
      }
      return switch (check.state()) {
        case CURRENT, AVAILABLE, OLDER_STABLE -> 0;
        default -> 1;
      };
    } catch (IOException | GeneralSecurityException | RuntimeException failure) {
      if (reply.containsKey("state")) {
        reply.put("error", failure.toString());
        failure.printStackTrace(System.err);
      } else {
        writeCheck(reply, UpdateCheckFailure.classify(failure));
      }
      return 1;
    } finally {
      System.out.println(reply.encode());
    }
  }

  private static void writeCheck(JsonObject reply, UpdateClient.Check check) {
    reply.put("state", check.state().name()).put("version", check.version()).put("message", check.message())
      .put("detail", check.detail());
    if (check.offer() != null) reply.put("asset", check.offer().assetName()).put("keyId", check.offer().keyId());
  }
}
