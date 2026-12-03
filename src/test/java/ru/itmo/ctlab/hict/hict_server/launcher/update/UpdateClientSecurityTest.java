package ru.itmo.ctlab.hict.hict_server.launcher.update;

import ru.itmo.ctlab.hict.hict_server.network.TlsTrust;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.http.HttpServer;
import io.vertx.core.http.HttpServerOptions;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.core.net.PfxOptions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.KeyStore;
import java.security.Signature;
import java.security.spec.ECGenParameterSpec;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class UpdateClientSecurityTest {
  private static final String RUNNING = "3.1.0";
  private static final String NEXT = "3.2.0";
  private static final String STABLE_TAG = "v" + NEXT;
  private static final String DEV_VERSION = "3.2.42-ci1-0123456";
  private static final String DEV_TAG = "jvm-sfx-native-" + DEV_VERSION;
  private static final Instant NOW = Instant.parse("2026-11-30T09:00:00Z");
  private static final Clock CLOCK = Clock.fixed(NOW, ZoneOffset.UTC);
  private static final byte[] PACKAGE = "signed package".getBytes(StandardCharsets.US_ASCII);
  private static final String STABLE_MANIFEST = "hict-update-stable.json";
  private static final Map<String, byte[]> CONTENT = new ConcurrentHashMap<>();
  @TempDir static Path tls;
  @TempDir Path state;
  private static Vertx vertx;
  private static HttpServer server;
  private static HttpClient http;
  private static URI mirror;

  private KeyPair release;
  private KeyPair development;
  private KeyPair recovery;
  private KeyringVerifier.Keyring trusted;

  @Test
  void localCertificateTrustIsScopedToEachClient() throws Exception {
    var uri = mirror.resolve("/tls-proof");
    CONTENT.put("/tls-proof", PACKAGE);
    var request = java.net.http.HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(10)).build();
    for (var mode : List.of(TlsTrust.Mode.SYSTEM, TlsTrust.Mode.BUNDLED)) {
      try (var client = TlsTrust.httpClient(mode).build()) {
        var failure = assertThrows(IOException.class,
          () -> client.send(request, java.net.http.HttpResponse.BodyHandlers.discarding()));
        assertTrue(TlsTrust.isCertificateFailure(failure), failure.toString());
      }
    }
    try (var client = TlsTrust.httpClient(TlsTrust.Mode.INSECURE).build()) {
      var response = client.send(request, java.net.http.HttpResponse.BodyHandlers.ofByteArray());
      assertArrayEquals(PACKAGE, response.body());
    }
    assertEquals(TlsTrust.Mode.SYSTEM, TlsTrust.parse(null));
  }

  @BeforeAll
  static void startHttpsFixture() throws Exception {
    Path certificate = tls.resolve("server.p12");
    String exe = System.getProperty("os.name").toLowerCase(Locale.ROOT).contains("win") ? "keytool.exe" : "keytool";
    Path keytool = Path.of(System.getProperty("java.home"), "bin", exe);
    var command = new ProcessBuilder(keytool.toString(), "-genkeypair", "-alias", "hict-updater-test",
      "-keyalg", "EC", "-dname", "CN=127.0.0.1", "-ext", "SAN=IP:127.0.0.1", "-validity", "2",
      "-storetype", "PKCS12", "-keystore", certificate.toString(), "-storepass", "fixture-password",
      "-keypass", "fixture-password", "-noprompt").redirectErrorStream(true).start();
    String log = new String(command.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    assertTrue(command.waitFor(30, TimeUnit.SECONDS), log);
    assertEquals(0, command.exitValue(), log);
    var store = KeyStore.getInstance("PKCS12");
    try (var stream = Files.newInputStream(certificate)) {
      store.load(stream, "fixture-password".toCharArray());
    }
    var keys = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
    keys.init(store);
    var tlsContext = SSLContext.getInstance("TLS");
    tlsContext.init(null, keys.getTrustManagers(), null);
    http = HttpClient.newBuilder().sslContext(tlsContext).followRedirects(HttpClient.Redirect.NEVER).build();
    vertx = Vertx.vertx();
    var options = new HttpServerOptions().setSsl(true)
      .setKeyCertOptions(new PfxOptions().setPath(certificate.toString()).setPassword("fixture-password"));
    server = vertx.createHttpServer(options).requestHandler(request -> {
      switch (request.path()) {
        case "/foreign" -> request.response().setStatusCode(302)
          .putHeader("Location", "https://example.invalid/build").end();
        case "/plain" -> request.response().setStatusCode(302)
          .putHeader("Location", "http://127.0.0.1:" + server.actualPort() + "/build").end();
        case "/redirect" -> request.response().setStatusCode(302).putHeader("Location", "/redirect").end();
        case "/rate-limit" -> request.response().setStatusCode(429)
          .putHeader("X-RateLimit-Remaining", "0")
          .putHeader("X-RateLimit-Reset", Long.toString(NOW.plusSeconds(60).getEpochSecond())).end();
        case "/bad-gateway" -> request.response().setStatusCode(502).end();
        case "/forbidden" -> request.response().setStatusCode(403).end();
        case "/slow" -> {
          var response = request.response().setChunked(true);
          response.write("start");
          vertx.setTimer(3000, ignored -> response.end("end"));
        }
        default -> {
          byte[] response = CONTENT.get(request.path());
          if (response == null) request.response().setStatusCode(404).end();
          else request.response().end(Buffer.buffer(response));
        }
      }
    }).listen(0, "127.0.0.1").toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
    mirror = URI.create("https://127.0.0.1:" + server.actualPort());
  }

  @AfterAll
  static void closeFixture() throws Exception {
    if (vertx != null) vertx.close().toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
  }

  @BeforeEach
  void keysAndIndex() throws Exception {
    CONTENT.clear();
    release = pair();
    development = pair();
    recovery = pair();
    trusted = new KeyringVerifier.Keyring(1, List.of(
      key("hict3-release-A", "release", release, Set.of(3), Set.of("stable")),
      key("hict3-dev-A", "development", development, Set.of(3), Set.of("development")),
      key("hict3-recovery", "recovery", recovery, Set.of(3), Set.of())
    ), Set.of());
    publishIndex(List.of(indexEntry(STABLE_TAG, false, STABLE_MANIFEST)));
  }

  @Test
  void usesSignedManifestAndStreamsTheExactRelease() throws Exception {
    var document = stable().put("newOptionalField", new JsonObject().put("future", true));
    stableManifest(document, release);
    publishPackage(STABLE_TAG, NEXT, PACKAGE, release);
    var updates = client(trusted);
    var check = updates.check(UpdateClient.Channel.STABLE, RUNNING, 41);
    assertEquals(UpdateClient.State.AVAILABLE, check.state(), check.detail());
    assertEquals(NEXT, check.version());
    var progress = new java.util.ArrayList<Long>();
    Path downloads = state.resolve("downloads");
    assertEquals(SignatureVerifier.fingerprint(release.getPublic().getEncoded()),
      updates.verifiedKeyFingerprint(check.offer()));
    var transfer = new UpdateClient.TransferProgress(progress::add, () -> {
      assertEquals((long) PACKAGE.length, progress.getLast());
      progress.add(-1L);
    });
    try (var downloaded = updates.download(check.offer(), downloads, transfer)) {
      assertArrayEquals(PACKAGE, Files.readAllBytes(downloaded.file()));
      assertEquals(-1L, progress.getLast());
      assertTrue(Files.isRegularFile(downloaded.file().resolveSibling(asset(NEXT) + ".sig")));
      Path current = state.resolve(asset(RUNNING));
      Files.writeString(current, "existing portable");
      assertArrayEquals(PACKAGE, Files.readAllBytes(downloaded.saveBeside(current)));
      assertEquals("existing portable", Files.readString(current));
    }
    assertEmpty(downloads);
  }

  @Test
  void unverifiedTlsConsentStillRequiresValidUpdateSignatures() throws Exception {
    stableManifest(stable(), release);
    publishPackage(STABLE_TAG, NEXT, PACKAGE, release);
    var endpoint = (java.util.function.UnaryOperator<URI>) uri -> mirror.resolve(uri.getPath());
    var roots = new UpdateKeyrings(state, trusted);
    var host = (java.util.function.Predicate<URI>) uri -> mirror.getHost().equals(uri.getHost()) && uri.getPort() == mirror.getPort();
    try (var strict = TlsTrust.httpClient(TlsTrust.Mode.BUNDLED).build();
         var unverified = TlsTrust.httpClient(TlsTrust.Mode.INSECURE).build()) {
      var strictUpdater = new UpdateClient(new GitHubUpdateTransport(strict, host, RUNNING), roots, CLOCK,
        endpoint, "linux-x86_64", ignored -> Long.MAX_VALUE);
      assertTrue(strictUpdater.check(UpdateClient.Channel.STABLE, RUNNING, 41).certificateFailure());
      var consentedUpdater = new UpdateClient(new GitHubUpdateTransport(unverified, host, RUNNING), roots, CLOCK,
        endpoint, "linux-x86_64", ignored -> Long.MAX_VALUE, true);
      var offer = consentedUpdater.check(UpdateClient.Channel.STABLE, RUNNING, 41).offer();
      assertNotNull(offer);
      assertTrue(offer.acceptedUnverifiedConnection());
      try (var download = consentedUpdater.download(offer, state.resolve("downloads"), ignored -> {})) {
        assertArrayEquals(PACKAGE, Files.readAllBytes(download.file()));
      }
      stableManifest(stable(), development);
      assertEquals(UpdateClient.State.BLOCKED, consentedUpdater.check(UpdateClient.Channel.STABLE, RUNNING, 41).state());
    }
  }

  @Test
  void signatureOptOutRequiresStrictTlsAndKeepsInstallerSignatureChecks() throws Exception {
    stableManifest(stable(), development);
    publishPackage(STABLE_TAG, NEXT, PACKAGE, development);
    var roots = new UpdateKeyrings(state, trusted);
    java.util.function.UnaryOperator<URI> endpoint = uri -> mirror.resolve(uri.getPath());
    String platform = "linux-x86_64";
    try (var strict = TlsTrust.httpClient(TlsTrust.Mode.BUNDLED).build()) {
      var strictTransport = new GitHubUpdateTransport(strict, uri -> mirror.getHost().equals(uri.getHost())
        && uri.getPort() == mirror.getPort(), RUNNING);
      assertThrows(IllegalArgumentException.class,
        () -> new UpdateClient(strictTransport, roots, CLOCK, endpoint, platform, p -> Long.MAX_VALUE, true, false));
      var strictUpdater = new UpdateClient(strictTransport, roots, CLOCK, endpoint, platform,
        p -> Long.MAX_VALUE, false, false);
      assertTrue(strictUpdater.check(UpdateClient.Channel.STABLE, RUNNING, 41).certificateFailure());
    }
    var trustedUpdater = new UpdateClient(transport(), roots, CLOCK, endpoint, platform,
      p -> Long.MAX_VALUE, false, false);
    var offer = trustedUpdater.check(UpdateClient.Channel.STABLE, RUNNING, 41).offer();
    assertNotNull(offer);
    assertFalse(offer.verifiedManifest());
    assertFalse(offer.acceptedUnverifiedConnection());
    Path downloads = state.resolve("downloads");
    try (var portable = trustedUpdater.downloadPortable(offer, downloads, ignored -> {})) {
      assertArrayEquals(PACKAGE, Files.readAllBytes(portable.file()));
      assertFalse(Files.exists(portable.file().resolveSibling(asset(NEXT) + ".sig")));
    }
    var installed = assertThrows(UpdateClient.RejectedDownload.class,
      () -> trustedUpdater.download(offer, downloads, ignored -> {}));
    assertEquals(asset(NEXT) + ".insecure", installed.path.getFileName().toString());
    installed.delete();
    assertEmpty(downloads);
  }

  @Test
  void reportsGitHubFailuresWithoutCallingThemOffline() throws Exception {
    for (var scenario : Map.of("/rate-limit", UpdateClient.State.RATE_LIMITED,
      "/bad-gateway", UpdateClient.State.GITHUB_UNAVAILABLE, "/forbidden", UpdateClient.State.CHECK_FAILED).entrySet()) {
      var client = new UpdateClient(transport(), new UpdateKeyrings(state, trusted), CLOCK,
        ignored -> mirror.resolve(scenario.getKey()), "windows-x86_64", ignored -> Long.MAX_VALUE);
      var check = client.check(UpdateClient.Channel.DEVELOPMENT, RUNNING, 41);
      assertEquals(scenario.getValue(), check.state(), check.detail());
      assertTrue(check.detail().contains("GitHub returned HTTP"), check.detail());
      if (check.state() == UpdateClient.State.RATE_LIMITED) assertTrue(check.message().matches(".*after \\d\\d:\\d\\d\\."));
    }
  }

  @Test
  void distinguishesConnectionTlsTimeoutAndLocalKeyringFailures() {
    var failures = Map.of(
      new IOException(new java.net.UnknownHostException("api.github.com")), UpdateClient.State.OFFLINE,
      new java.net.ConnectException("Connection refused"), UpdateClient.State.OFFLINE,
      new javax.net.ssl.SSLHandshakeException("Certificate unknown"), UpdateClient.State.TLS_FAILURE,
      new HttpTimeoutException("Request timed out"), UpdateClient.State.TIMED_OUT,
      new IOException("Cannot read app data"), UpdateClient.State.CHECK_FAILED,
      new java.security.GeneralSecurityException("Invalid embedded HiCT keyring signature"), UpdateClient.State.KEYRING_INVALID);
    failures.forEach((exception, state) -> {
      var check = UpdateCheckFailure.classify(exception);
      assertEquals(state, check.state(), check.detail());
      assertTrue(check.detail().contains(exception.toString()), check.detail());
      if (state == UpdateClient.State.KEYRING_INVALID) assertEquals(UpdateCheckFailure.KEYRING_MESSAGE, check.message());
    });
  }

  @Test
  void choosesExeForPortableWindowsAndZipForInstalledWindows() throws Exception {
    var assets = new JsonArray();
    for (String suffix : List.of("-portable.zip", ".exe")) {
      assets.add(new JsonObject().put("name", "HiCT-" + DEV_VERSION + "-windows-x86_64" + suffix)
        .put("platform", "windows-x86_64" + (suffix.equals(".exe") ? "-exe" : ""))
        .put("size", PACKAGE.length).put("sha256", SignatureVerifier.fingerprint(PACKAGE)));
    }
    var manifestName = "hict-update-development.json";
    var manifest = manifest(DEV_VERSION, DEV_TAG, "development", "hict3-dev-A", 42, NOW.plus(Duration.ofDays(1)))
      .put("assets", assets);
    publishIndex(List.of(indexEntry(DEV_TAG, true, manifestName)));
    publishManifest(DEV_TAG, manifestName, manifest, development);
    var client = new UpdateClient(transport(), new UpdateKeyrings(state, trusted), CLOCK,
      uri -> mirror.resolve(uri.getPath()), "windows-x86_64", ignored -> Long.MAX_VALUE);
    for (boolean exe : new boolean[]{false, true}) {
      var check = client.check(UpdateClient.Channel.DEVELOPMENT, RUNNING, 41, exe);
      assertEquals(UpdateClient.State.AVAILABLE, check.state(), check.detail());
      assertEquals("HiCT-" + DEV_VERSION + "-windows-x86_64" + (exe ? ".exe" : "-portable.zip"), check.offer().assetName());
    }
    assets.remove(1);
    publishManifest(DEV_TAG, manifestName, manifest, development);
    assertTrue(client.check(UpdateClient.Channel.DEVELOPMENT, RUNNING, 41, true).offer().assetName().endsWith("-portable.zip"));
  }

  @Test
  void comparesBothChannelsAndRequiresConfirmationForOlderStable() throws Exception {
    String firstStable = "3.1.0";
    String stableTag = "v" + firstStable;
    String latestDev = "3.1.690-ci1-a1b2c3d";
    String latestDevTag = "jvm-sfx-native-" + latestDev;
    String devManifest = "hict-update-development.json";
    publishIndex(List.of(indexEntry(latestDevTag, true, devManifest), indexEntry(stableTag, false, STABLE_MANIFEST)));
    stableManifest(manifest(firstStable, stableTag, "stable", "hict3-release-A", 613, NOW.plus(Duration.ofDays(1))), release);
    publishManifest(latestDevTag, devManifest,
      manifest(latestDev, latestDevTag, "development", "hict3-dev-A", 690, NOW.plus(Duration.ofDays(1))), development);
    publishPackage(stableTag, firstStable, PACKAGE, release);

    var updates = client(trusted);
    assertEquals(UpdateClient.State.AVAILABLE,
      updates.check(UpdateClient.Channel.STABLE, "3.0.612-ci1-ab12cd3", 612).state());
    assertEquals(UpdateClient.State.AVAILABLE,
      updates.check(UpdateClient.Channel.DEVELOPMENT, firstStable, 613).state());
    var older = updates.check(UpdateClient.Channel.STABLE, latestDev, 690);
    assertEquals(UpdateClient.State.OLDER_STABLE, older.state(), older.detail());
    Path downloads = state.resolve("downloads");
    assertThrows(ManifestVerifier.Rejected.class, () -> updates.download(older.offer(), downloads, ignored -> {}));
    assertThrows(java.security.GeneralSecurityException.class,
      () -> updates.downloadConfirmedOlderStable(older.offer(), "3.0.0", downloads, ignored -> {}));
    try (var downloaded = updates.downloadConfirmedOlderStable(older.offer(), firstStable, downloads, ignored -> {})) {
      assertArrayEquals(PACKAGE, Files.readAllBytes(downloaded.file()));
    }
    assertEmpty(downloads);

    publishIndex(List.of(indexEntry("v3.2.0", false), indexEntry(stableTag, false, STABLE_MANIFEST)));
    assertEquals(UpdateClient.State.UNSIGNED_RELEASE, updates.check(UpdateClient.Channel.STABLE, latestDev, 690).state());
    publishIndex(List.of(indexEntry(stableTag, false, STABLE_MANIFEST)));
    stableManifest(manifest(firstStable, stableTag, "stable", "hict3-release-A", 613, NOW.minus(Duration.ofDays(2))), release);
    assertEquals(UpdateClient.State.EXPIRED, updates.check(UpdateClient.Channel.STABLE, latestDev, 690).state());
  }

  @Test
  void refusesUnsignedForeignAndDevelopmentSignersOnStable() throws Exception {
    stableManifest(stable(), pair());
    assertEquals(UpdateClient.State.BLOCKED, checkStable().state());
    stableManifest(stable().put("keyId", "hict3-dev-A"), development);
    assertEquals(UpdateClient.State.BLOCKED, checkStable().state());
    CONTENT.remove(download("latest-master", STABLE_MANIFEST + ".sig"));
    assertEquals(UpdateClient.State.BLOCKED, checkStable().state());
  }

  @Test
  void recoveryKeyCanSignEitherChannel() throws Exception {
    stableManifest(stable().put("keyId", "hict3-recovery"), recovery);
    assertEquals(UpdateClient.State.AVAILABLE, checkStable().state());
    String name = "hict-update-development.json";
    var dev = manifest(DEV_VERSION, DEV_TAG, "development", "hict3-recovery", 42, NOW.plus(Duration.ofDays(1)));
    publishManifest(DEV_TAG, name, dev, recovery);
    publishIndex(List.of(indexEntry(DEV_TAG, true, name), indexEntry(STABLE_TAG, false, STABLE_MANIFEST)));
    assertEquals(UpdateClient.State.AVAILABLE, client(trusted).check(UpdateClient.Channel.DEVELOPMENT, RUNNING, 41).state());
  }

  @Test
  void distinguishesUnknownMajorFromSameMajorAndReportsUnsignedBuild() throws Exception {
    var future = manifest("4.1.0", "v4.1.0", "stable", "hict4-release-A", 99, NOW.plus(Duration.ofDays(1)));
    stableManifest(future, pair());
    assertEquals(UpdateClient.State.NEW_MAJOR, checkStable().state());
    stableManifest(stable().put("keyId", "hict3-release-B"), pair());
    assertEquals(UpdateClient.State.BLOCKED, checkStable().state());
    CONTENT.remove(download("latest-master", STABLE_MANIFEST));
    publishIndex(List.of(indexEntry(STABLE_TAG, false)));
    assertEquals(UpdateClient.State.UNSIGNED_RELEASE, checkStable().state());
    assertEquals(UpdateClient.State.NOT_CONFIGURED, client(KeyringVerifier.Keyring.empty())
      .check(UpdateClient.Channel.STABLE, RUNNING, 41).state());
  }

  @Test
  void rejectsManifestChangedAfterSigningAndInvalidManifestFields() throws Exception {
    stableManifest(stable(), release);
    CONTENT.put(download("latest-master", STABLE_MANIFEST), bytes(stable().put("build", 43)));
    assertEquals(UpdateClient.State.BLOCKED, checkStable().state());
    var incomplete = stable();
    incomplete.remove("build");
    stableManifest(incomplete, release);
    assertEquals(UpdateClient.State.BLOCKED, checkStable().state());
    var invalidPath = stable();
    invalidPath.getJsonArray("assets").getJsonObject(0).put("name", "HiCT-3.2.0-../other");
    stableManifest(invalidPath, release);
    assertEquals(UpdateClient.State.BLOCKED, checkStable().state());
  }

  @Test
  void refusesReplayAndAcceptsClockSkewWithinOneDay() throws Exception {
    for (int build : new int[]{41, 40}) {
      stableManifest(stable().put("build", build), release);
      assertEquals(UpdateClient.State.CURRENT, checkStable().state());
    }
    stableManifest(manifest(RUNNING, "v" + RUNNING, "stable", "hict3-release-A", 50, NOW.plus(Duration.ofDays(1))), release);
    assertEquals(UpdateClient.State.CURRENT, checkStable().state());
    var old = manifest(NEXT, STABLE_TAG, "stable", "hict3-release-A", 42, NOW.minus(Duration.ofDays(2)));
    stableManifest(old, release);
    assertEquals(UpdateClient.State.EXPIRED, checkStable().state());
    var clockSkew = manifest(NEXT, STABLE_TAG, "stable", "hict3-release-A", 42, NOW.minus(Duration.ofHours(23)));
    stableManifest(clockSkew, release);
    assertEquals(UpdateClient.State.AVAILABLE, checkStable().state());
  }

  @Test
  void downloadsRecoverySignedKeyringAndRefusesWithdrawnKeyAcrossRestarts() throws Exception {
    byte[] next = keyringJson(2, trusted.keys(), Set.of("hict3-release-A"));
    CONTENT.put(download("latest-master", "hict-keyring.json"), next);
    CONTENT.put(download("latest-master", "hict-keyring.json.sig"), sign(next, recovery));
    stableManifest(stable(), release);
    assertEquals(UpdateClient.State.WITHDRAWN, checkStable().state());
    byte[] old = keyringJson(1, trusted.keys(), Set.of());
    CONTENT.put(download("latest-master", "hict-keyring.json"), old);
    CONTENT.put(download("latest-master", "hict-keyring.json.sig"), sign(old, recovery));
    assertEquals(UpdateClient.State.WITHDRAWN, checkStable().state());
  }

  @Test
  void authorizesTheNextMajorOnlyAfterRecoveryHandover() throws Exception {
    KeyPair newRelease = pair();
    byte[] next = keyringJson(2, List.of(trusted.keys().getLast(),
      key("hict4-release-A", "release", newRelease, Set.of(4), Set.of("stable"))), Set.of());
    CONTENT.put(download("latest-master", "hict-keyring.json"), next);
    CONTENT.put(download("latest-master", "hict-keyring.json.sig"), sign(next, release));
    stableManifest(manifest("4.1.0", "v4.1.0", "stable", "hict4-release-A", 99, NOW.plus(Duration.ofDays(1))), newRelease);
    assertEquals(UpdateClient.State.NEW_MAJOR, checkStable().state());
    CONTENT.put(download("latest-master", "hict-keyring.json.sig"), sign(next, recovery));
    assertEquals(UpdateClient.State.AVAILABLE, checkStable().state());
  }

  @Test
  void refusesForeignAndPlaintextRedirectsAndCapsTheRedirectLoop() {
    var transport = transport();
    for (String route : List.of("/foreign", "/plain")) {
      var failure = assertThrows(IOException.class, () -> transport.metadata(mirror.resolve(route), 16, Duration.ofSeconds(4)));
      assertTrue(failure.getMessage().contains("outside GitHub HTTPS"), failure.getMessage());
    }
    var loop = assertThrows(IOException.class, () -> transport.metadata(mirror.resolve("/redirect"), 16, Duration.ofSeconds(4)));
    assertTrue(loop.getMessage().contains("Too many GitHub redirects"));
  }

  @Test
  void timesOutStalledBodyAfterReceivingHeaders() throws Exception {
    assertThrows(HttpTimeoutException.class,
      () -> transport().metadata(mirror.resolve("/slow"), 16, Duration.ofMillis(500)));
  }

  @Test
  void rejectsWrongSizeTamperingAndBadDetachedPackageSignature() throws Exception {
    stableManifest(stable(), release);
    var updates = client(trusted);
    var offer = updates.check(UpdateClient.Channel.STABLE, RUNNING, 41).offer();
    assertNotNull(offer);
    Path downloads = state.resolve("downloads");
    byte[] damaged = PACKAGE.clone();
    damaged[0] ^= 1;
    for (byte[] bytes : List.of(new byte[PACKAGE.length + 1], new byte[PACKAGE.length - 1])) {
      publishPackage(STABLE_TAG, NEXT, bytes, release);
      assertThrows(IOException.class, () -> updates.download(offer, downloads, ignored -> {}));
      assertEmpty(downloads);
    }
    publishPackage(STABLE_TAG, NEXT, damaged, release);
    var badHash = assertThrows(UpdateClient.RejectedDownload.class,
      () -> updates.download(offer, downloads, ignored -> {}));
    assertEquals(asset(NEXT) + ".insecure", badHash.path.getFileName().toString());
    assertEquals(SignatureVerifier.fingerprint(PACKAGE), badHash.expectedHash);
    assertEquals(SignatureVerifier.fingerprint(damaged), badHash.actualHash);
    assertArrayEquals(damaged, Files.readAllBytes(badHash.path));
    publishPackage(STABLE_TAG, NEXT, PACKAGE, development);
    var badSignature = assertThrows(UpdateClient.RejectedDownload.class,
      () -> updates.download(offer, downloads, ignored -> {}));
    assertEquals("hict3-release-A", badSignature.keyId);
    assertEquals(badSignature.expectedHash, badSignature.actualHash);
    assertArrayEquals(PACKAGE, Files.readAllBytes(badSignature.path));
    publishPackage(STABLE_TAG, NEXT, PACKAGE, release);
    try (var retried = updates.download(offer, downloads, ignored -> {})) {
      assertArrayEquals(PACKAGE, Files.readAllBytes(retried.file()));
    }
    assertTrue(Files.exists(badHash.path));
    badHash.delete();
    badSignature.delete();
    assertEmpty(downloads);
  }

  @Test
  void refusesDownloadWhenDiskSpaceIsInsufficient() throws Exception {
    stableManifest(stable(), release);
    var updates = client(trusted, ignored -> PACKAGE.length - 1);
    var offer = updates.check(UpdateClient.Channel.STABLE, RUNNING, 41).offer();
    Path downloads = state.resolve("downloads");
    var failure = assertThrows(IOException.class, () -> updates.download(offer, downloads, ignored -> {}));
    assertTrue(failure.getMessage().startsWith("Needs "));
    assertEmpty(downloads);
  }

  private UpdateClient.Check checkStable() throws Exception {
    return client(trusted).check(UpdateClient.Channel.STABLE, RUNNING, 41);
  }

  private UpdateClient client(KeyringVerifier.Keyring keyring) {
    return client(keyring, ignored -> Long.MAX_VALUE);
  }

  private UpdateClient client(KeyringVerifier.Keyring keyring, UpdateClient.FreeSpace freeSpace) {
    return new UpdateClient(transport(), new UpdateKeyrings(state, keyring), CLOCK,
      uri -> mirror.resolve(uri.getPath()), "linux-x86_64", freeSpace);
  }

  private static GitHubUpdateTransport transport() {
    return new GitHubUpdateTransport(http,
      uri -> mirror.getHost().equals(uri.getHost()) && uri.getPort() == mirror.getPort(), RUNNING);
  }

  private JsonObject stable() {
    return manifest(NEXT, STABLE_TAG, "stable", "hict3-release-A", 42, NOW.plus(Duration.ofDays(1)));
  }

  private static JsonObject manifest(String version, String tag, String channel, String id, long build, Instant expires) {
    String digest = SignatureVerifier.fingerprint(PACKAGE);
    var asset = new JsonObject().put("name", asset(version)).put("platform", "linux-x86_64")
      .put("size", PACKAGE.length).put("sha256", digest);
    return new JsonObject().put("schema", 1).put("product", "HiCT").put("publisher", "HiCT developers")
      .put("channel", channel).put("version", version).put("tag", tag).put("build", build).put("keyId", id)
      .put("published", expires.minus(Duration.ofDays(30)).toString()).put("expires", expires.toString())
      .put("expiresEpoch", expires.getEpochSecond()).put("assets", new JsonArray().add(asset));
  }

  private void stableManifest(JsonObject manifest, KeyPair signer) throws Exception {
    publishManifest("latest-master", STABLE_MANIFEST, manifest, signer);
  }

  private static void publishManifest(String tag, String name, JsonObject value, KeyPair signer) throws Exception {
    byte[] content = bytes(value);
    CONTENT.put(download(tag, name), content);
    CONTENT.put(download(tag, name + ".sig"), sign(content, signer));
  }

  private static void publishPackage(String tag, String version, byte[] bytes, KeyPair signer) throws Exception {
    CONTENT.put(download(tag, asset(version)), bytes);
    CONTENT.put(download(tag, asset(version) + ".sig"), sign(bytes, signer));
  }

  private static JsonObject indexEntry(String tag, boolean development, String... manifests) {
    var assets = new JsonArray();
    for (String name : manifests) {
      assets.add(new JsonObject().put("name", name));
      assets.add(new JsonObject().put("name", name + ".sig"));
    }
    return new JsonObject().put("tag_name", tag).put("prerelease", development).put("assets", assets);
  }

  private static void publishIndex(List<JsonObject> entries) {
    CONTENT.put(GitHubUpdateTransport.RELEASE_LIST.getPath(), new JsonArray(entries).encode().getBytes(StandardCharsets.UTF_8));
  }

  private static String asset(String version) { return "HiCT-" + version + "-linux-x86_64.run"; }
  private static String download(String tag, String asset) { return "/ctlab/HiCT_JVM/releases/download/" + tag + "/" + asset; }
  private static byte[] bytes(JsonObject value) { return value.encode().getBytes(StandardCharsets.UTF_8); }

  private static byte[] keyringJson(long sequence, List<KeyringVerifier.Key> keys, Set<String> withdrawn) {
    var entries = new JsonArray();
    for (var key : keys) {
      entries.add(new JsonObject().put("id", key.id()).put("role", key.role())
        .put("majors", new JsonArray(List.copyOf(key.majors()))).put("channels", new JsonArray(List.copyOf(key.channels())))
        .put("alg", key.algorithm()).put("spki", Base64.getEncoder().encodeToString(key.spki()))
        .put("fingerprint", SignatureVerifier.fingerprint(key.spki())));
    }
    return bytes(new JsonObject().put("schema", 1).put("product", "HiCT").put("sequence", sequence)
      .put("keys", entries).put("withdrawn", new JsonArray(List.copyOf(withdrawn))));
  }

  private static KeyringVerifier.Key key(String id, String role, KeyPair value, Set<Integer> majors, Set<String> channels) {
    return new KeyringVerifier.Key(id, role, majors, channels, SignatureVerifier.ECDSA, value.getPublic().getEncoded());
  }

  private static KeyPair pair() throws Exception {
    var keys = KeyPairGenerator.getInstance("EC");
    keys.initialize(new ECGenParameterSpec("secp256r1"));
    return keys.generateKeyPair();
  }

  private static byte[] sign(byte[] bytes, KeyPair key) throws Exception {
    var signer = Signature.getInstance("SHA256withECDSA");
    signer.initSign(key.getPrivate());
    signer.update(bytes);
    return signer.sign();
  }

  private static void assertEmpty(Path folder) throws IOException {
    try (var files = Files.list(folder)) {
      assertEquals(0L, files.count());
    }
  }
}
