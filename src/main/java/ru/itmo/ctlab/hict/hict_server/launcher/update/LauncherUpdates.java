package ru.itmo.ctlab.hict.hict_server.launcher.update;

import io.vertx.core.json.JsonObject;
import ru.itmo.ctlab.hict.hict_server.launcher.install.InstallManager;
import ru.itmo.ctlab.hict.hict_server.launcher.install.LauncherInstallation;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.Locale;
import java.util.Set;
import java.util.function.Consumer;

public final class LauncherUpdates {
  private static final int MAX_SESSION = ru.itmo.ctlab.hict.hict_server.handlers.fileop.SessionSnapshotDecoder.MAX_BYTES;
  private final LauncherInstallation installation;

  public LauncherUpdates(LauncherInstallation installation) {
    this.installation = installation;
  }

  public Path downloadDirectory() {
    return installation.installed() ? updateDirectory() : portablePackage().getParent();
  }

  public Path portablePackage() {
    for (String key : new String[]{"HICT_PORTABLE_PACKAGE_PATH", "HICT_PORTABLE_EXE_PATH", "APPIMAGE"}) {
      String value = System.getenv(key);
      if (value != null && !value.isBlank()) {
        Path path = Path.of(value).toAbsolutePath().normalize();
        if (Files.exists(path) && path.getParent() != null) return path;
      }
    }
    return installation.payload();
  }

  public boolean preferWindowsExe() {
    return !installation.installed() && Files.isRegularFile(portablePackage())
      && portablePackage().getFileName().toString().toLowerCase(Locale.ROOT).endsWith(".exe");
  }

  public InstallManager.Status install(UpdateClient.Download download, Consumer<InstallManager.StepResult> progress)
    throws IOException {
    return install(download, progress, new InstallManager.ExtractionProgress() {});
  }

  InstallManager.Status install(UpdateClient.Download download, Consumer<InstallManager.StepResult> progress,
                                InstallManager.ExtractionProgress extraction) throws IOException {
    var offer = download.offer();
    return installation.manager().installUpdate(download.file(), offer.version(), offer.installedVersion(),
      offer.channelId(), offer.keyId(), download.keys(), progress, extraction);
  }

  public InstallManager.Status installForUser(UpdateClient.Download download, Path currentData,
                                             Consumer<InstallManager.StepResult> progress) throws IOException {
    return installForUser(download, currentData, progress, new InstallManager.ExtractionProgress() {});
  }

  InstallManager.Status installForUser(UpdateClient.Download download, Path currentData,
                                       Consumer<InstallManager.StepResult> progress,
                                       InstallManager.ExtractionProgress extraction) throws IOException {
    var offer = download.offer();
    var data = installation.defaultData(currentData, portablePackage().getParent(), true);
    return installation.manager().installVerifiedForUser(download.file(), offer.version(), offer.channelId(),
      offer.keyId(), download.keys(), InstallManager.Options.defaults(data, false), progress, extraction);
  }

  public boolean pendingLaunch(String version) throws IOException {
    if (!installation.installed() || !version.equals(System.getenv("HICT_UPDATE_PENDING_VERSION"))) return false;
    Path marker = installation.manager().paths().root().resolve("pending.json");
    return Files.isRegularFile(marker, LinkOption.NOFOLLOW_LINKS) && Files.size(marker) <= 1024
      && version.equals(new JsonObject(Files.readString(marker)).getString("version"));
  }

  public boolean healthy(HttpClient local, URI versionUrl, String expected)
    throws IOException, InterruptedException {
    if (!serverMatchesVersion(local, versionUrl, expected)) return false;
    if (!installation.manager().markUpdateHealthy(expected)) return false;
    try {
      installation.manager().keepThreeVersions();
    } catch (IOException cleanup) {
      java.util.logging.Logger.getLogger(getClass().getName()).warning("Could not prune older HiCT versions: " + cleanup.getMessage());
    }
    return true;
  }

  public boolean healthyPortable(HttpClient local, URI versionUrl, String expected)
    throws IOException, InterruptedException {
    return serverMatchesVersion(local, versionUrl, expected) && installation.announcePortableUpdateReady(expected);
  }

  private static boolean serverMatchesVersion(HttpClient local, URI versionUrl, String expected)
    throws IOException, InterruptedException {
    var request = HttpRequest.newBuilder(localEndpoint(versionUrl, "/version")).timeout(Duration.ofSeconds(2)).GET();
    byte[] response = readLocal(local, request.build(), 8192);
    return expected.equals(new JsonObject(new String(response, StandardCharsets.UTF_8)).getString("version"));
  }

  public void saveOpenSession(HttpClient local, URI server) throws IOException, InterruptedException {
    var options = new JsonObject().put("verifyAssemblyRoundTrip", true).put("fingerprintFiles", true)
      .put("verifyTrackDefinitions", true);
    var request = post(server, "/session/snapshot", HttpRequest.BodyPublishers.ofString(options.encode()));
    atomicallyWrite(resumeFile(), readLocal(local, request, MAX_SESSION));
  }

  public void saveOpenSessionTo(HttpClient local, URI server,
      ru.itmo.ctlab.hict.hict_server.launcher.core.ServerProcess.SessionStatus status, Path destination)
      throws IOException, InterruptedException {
    var options = new JsonObject().put("verifyAssemblyRoundTrip", true).put("fingerprintFiles", true)
      .put("verifyTrackDefinitions", true);
    var request = HttpRequest.newBuilder(post(server, "/session/snapshot",
      HttpRequest.BodyPublishers.ofString(options.encode())), (name, value) -> true);
    if (status.session() != null) {
      request.header("X-HiCT-History-Session", status.session())
        .header("X-HiCT-History-Revision", Long.toString(status.revision()));
    }
    var snapshot = new JsonObject(new String(readLocal(local, request.build(), MAX_SESSION), StandardCharsets.UTF_8));
    var client = status.clientState() == null ? new JsonObject() : status.clientState();
    var figures = client.getJsonArray("figureSnapshots");
    int version = figures != null && !figures.isEmpty() ? 5 : snapshot.getInteger("snapshotVersion") == 2 ? 4 : 3;
    var savedAt = java.time.Instant.now().toString();
    var document = new JsonObject().put("format", "hict-session").put("version", version)
      .put("savedAt", savedAt).put("snapshot", snapshot).put("client", client).encode()
      .getBytes(StandardCharsets.UTF_8);
    if (document.length > MAX_SESSION) throw new IOException("This session exceeds the 32 MiB limit.");
    atomicallyWrite(destination, document);
    if (status.session() != null) {
      var saved = new JsonObject().put("session", status.session()).put("revision", status.revision())
        .put("figuresSaved", true).put("map", status.filename()).put("savedAt", savedAt);
      var workspace = snapshot.getJsonObject("workspace");
      if (workspace != null) saved.put("workspaceVersion", workspace.getJsonObject("workspaceVersion"));
      readLocal(local, post(server, "/session/saved", HttpRequest.BodyPublishers.ofString(saved.encode())), 8192);
    }
  }

  public boolean hasSavedSession() {
    Path path = resumeFile();
    return Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS);
  }

  public void restoreSavedSession(HttpClient local, URI server) throws IOException, InterruptedException {
    Path snapshot = resumeFile();
    if (!Files.isRegularFile(snapshot, LinkOption.NOFOLLOW_LINKS) || Files.size(snapshot) > MAX_SESSION) {
      throw new IOException("No valid HiCT session was saved for this update.");
    }
    readLocal(local, post(server, "/session/restore", HttpRequest.BodyPublishers.ofFile(snapshot)), MAX_SESSION);
    Files.deleteIfExists(snapshot);
  }

  public void discardSavedSession() throws IOException {
    Files.deleteIfExists(resumeFile());
  }

  public void recordStartupLog(String version, String content) throws IOException {
    UpdateVersion.parse(version);
    atomicallyWrite(updateDirectory().resolve("startup-" + version + ".log"), content.getBytes(StandardCharsets.UTF_8));
  }

  public Path updateDirectory() {
    var paths = installation.manager().paths();
    return (paths.systemWide() ? paths.config() : paths.root()).resolve("updates");
  }

  private Path resumeFile() {
    return updateDirectory().resolve("resume-session.json");
  }

  private static HttpRequest post(URI server, String route, HttpRequest.BodyPublisher body) throws IOException {
    return HttpRequest.newBuilder(localEndpoint(server, route)).timeout(Duration.ofMinutes(2))
      .header("Content-Type", "application/json").POST(body).build();
  }

  private static URI localEndpoint(URI origin, String route) throws IOException {
    if (!"http".equals(origin.getScheme()) || origin.getRawUserInfo() != null || origin.getHost() == null
      || !Set.of("127.0.0.1", "[::1]", "localhost").contains(origin.getHost().toLowerCase(Locale.ROOT))) {
      throw new IOException("An update can save a session only from the local HiCT server.");
    }
    return origin.resolve(route);
  }

  private static byte[] readLocal(HttpClient local, HttpRequest request, int limit) throws IOException, InterruptedException {
    if (local.followRedirects() != HttpClient.Redirect.NEVER) throw new IOException("HiCT session requests cannot redirect.");
    var response = local.send(request, HttpResponse.BodyHandlers.ofInputStream());
    try (var input = response.body()) {
      if (response.statusCode() != 200) throw new IOException("The HiCT server returned HTTP " + response.statusCode());
      byte[] body = input.readNBytes(limit + 1);
      if (body.length > limit) throw new IOException("The HiCT server response exceeds the allowed size.");
      return body;
    }
  }

  private static void atomicallyWrite(Path dest, byte[] contents) throws IOException {
    Files.createDirectories(dest.getParent());
    Path scratch = Files.createTempFile(dest.getParent(), ".session-", ".tmp");
    try {
      Files.write(scratch, contents);
      Files.move(scratch, dest, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    } finally {
      Files.deleteIfExists(scratch);
    }
  }
}
