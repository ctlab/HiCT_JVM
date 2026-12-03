package ru.itmo.ctlab.hict.hict_server.launcher.update;

import ru.itmo.ctlab.hict.hict_server.network.TlsTrust;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import ru.itmo.ctlab.hict.hict_server.launcher.install.InstallPaths;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.function.LongConsumer;
import java.util.function.UnaryOperator;
import java.util.logging.Logger;

public final class UpdateClient {
  public enum Channel { STABLE, DEVELOPMENT }
  public enum State {
    AVAILABLE, OLDER_STABLE, CURRENT, NOT_CONFIGURED, OFFLINE, EXPIRED, UNSIGNED_RELEASE, NEW_MAJOR, WITHDRAWN, BLOCKED,
    KEYRING_INVALID, TLS_FAILURE, RATE_LIMITED, GITHUB_UNAVAILABLE, TIMED_OUT, CHECK_FAILED
  }

  public static final URI RELEASE_PAGE = GitHubUpdateTransport.RELEASES;
  private static final String STABLE_ALIAS = "latest-master";
  private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(30);
  private static final Duration DOWNLOAD_TIMEOUT = Duration.ofMinutes(30);
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final Logger LOG = Logger.getLogger(UpdateClient.class.getName());

  public record Check(State state, String version, String detail, Offer offer, String message,
                      boolean certificateFailure) {
    public Check(State state, String version, String detail, Offer offer, String message) {
      this(state, version, detail, offer, message, false);
    }

    public Check(State state, String version, String detail, Offer offer) {
      this(state, version, detail, offer, "");
    }
  }

  public static final class Offer {
    private final ManifestVerifier.Manifest manifest;
    private final ManifestVerifier.Asset asset;
    private final Channel channel;
    private final String installedVersion;
    private final boolean olderStable;
    private final byte[] content;
    private final byte[] signature;
    private final boolean acceptedUnverifiedConnection;
    private final boolean verifiedManifest;

    private Offer(ManifestVerifier.Manifest manifest, ManifestVerifier.Asset asset, Channel channel,
                  String installedVersion, boolean olderStable, byte[] content, byte[] signature,
                  boolean acceptedUnverifiedConnection, boolean verifiedManifest) {
      this.manifest = manifest;
      this.asset = asset;
      this.channel = channel;
      this.installedVersion = installedVersion;
      this.olderStable = olderStable;
      this.content = content;
      this.signature = signature;
      this.acceptedUnverifiedConnection = acceptedUnverifiedConnection;
      this.verifiedManifest = verifiedManifest;
    }

    public String version() { return manifest.version(); }
    public String assetName() { return asset.name(); }
    public long bytes() { return asset.size(); }
    public List<String> notes() { return manifest.notes(); }
    public URI releasePage() { return URI.create(RELEASE_PAGE + "/tag/" + manifest.tag()); }
    String channelId() { return channelName(channel); }
    public String keyId() { return manifest.keyId(); }
    String installedVersion() { return installedVersion; }
    boolean acceptedUnverifiedConnection() { return acceptedUnverifiedConnection; }
    boolean verifiedManifest() { return verifiedManifest; }

    void verifySavedCopy(Path path) throws IOException, GeneralSecurityException {
      if (!path.getFileName().toString().equals(asset.name())
          || !Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS) || Files.size(path) != asset.size()) {
        throw damaged();
      }
      var digest = java.security.MessageDigest.getInstance("SHA-256");
      try (var stream = Files.newInputStream(path, LinkOption.NOFOLLOW_LINKS);
           var hashing = new java.security.DigestInputStream(stream, digest)) {
        hashing.transferTo(java.io.OutputStream.nullOutputStream());
      }
      if (!HexFormat.of().formatHex(digest.digest()).equals(asset.sha256())) throw damaged();
    }
  }

  public static final class Download implements AutoCloseable {
    private final Path directory;
    private final Path file;
    private final KeyringVerifier.Keyring keys;
    private final Offer offer;

    private Download(Path directory, Path file, KeyringVerifier.Keyring keys, Offer offer) {
      this.directory = directory;
      this.file = file;
      this.keys = keys;
      this.offer = offer;
    }

    public Path file() { return file; }
    public Offer offer() { return offer; }
    KeyringVerifier.Keyring keys() { return keys; }

    public Path saveBeside(Path portable) throws IOException {
      Path folder = portable.toAbsolutePath().getParent();
      Path destination = folder.resolve(file.getFileName());
      Path signature = destination.resolveSibling(destination.getFileName() + ".sig");
      if (Files.exists(destination, LinkOption.NOFOLLOW_LINKS) || Files.exists(signature, LinkOption.NOFOLLOW_LINKS)) {
        throw new IOException("A file with this HiCT release name already exists in " + folder);
      }
      Path sourceSignature = file.resolveSibling(file.getFileName() + ".sig");
      boolean hasSignature = Files.exists(sourceSignature, LinkOption.NOFOLLOW_LINKS);
      if (hasSignature) Files.move(sourceSignature, signature);
      try {
        return Files.move(file, destination);
      } catch (IOException failure) {
        if (hasSignature) Files.deleteIfExists(signature);
        throw failure;
      }
    }

    @Override
    public void close() throws IOException {
      removeDownload(directory);
    }
  }

  static final class RejectedDownload extends IOException {
    final Path path;
    final String keyId;
    final String expectedHash;
    final String actualHash;

    private RejectedDownload(Path path, String reason, String keyId, String expectedHash, String actualHash) {
      super(reason);
      this.path = path;
      this.keyId = keyId;
      this.expectedHash = expectedHash;
      this.actualHash = actualHash;
    }

    void delete() throws IOException {
      Files.deleteIfExists(path);
      Files.delete(path.getParent());
    }
  }

  private record Release(String tag, String version, UpdateVersion number, boolean hasManifest) {}

  @FunctionalInterface
  interface FreeSpace {
    long usable(Path path) throws IOException;
  }

  private final GitHubUpdateTransport transport;
  private final UpdateKeyrings keyrings;
  private final Clock clock;
  private final UnaryOperator<URI> endpoint;
  private final String platform;
  private final FreeSpace space;
  private final boolean acceptedUnverifiedConnection;
  private final boolean verifySignatures;

  public UpdateClient(InstallPaths paths, String runningVersion) throws IOException, GeneralSecurityException {
    this(paths, runningVersion, TlsTrust.configured());
  }

  public UpdateClient(InstallPaths paths, String runningVersion, TlsTrust.Mode trust)
      throws IOException, GeneralSecurityException {
    this(paths, runningVersion, trust, true);
  }

  public UpdateClient(InstallPaths paths, String runningVersion, TlsTrust.Mode trust, boolean verifySignatures)
      throws IOException, GeneralSecurityException {
    this(updateEndpoint(), paths, runningVersion, trust == TlsTrust.Mode.INSECURE ? TlsTrust.Mode.SYSTEM : trust,
      verifySignatures);
  }

  /** Used only after the Launcher obtains consent for this signed update check. */
  static UpdateClient withUnverifiedConnection(InstallPaths paths, String runningVersion)
      throws IOException, GeneralSecurityException {
    return new UpdateClient(updateEndpoint(), paths, runningVersion, TlsTrust.Mode.INSECURE, true);
  }

  private UpdateClient(URI origin, InstallPaths paths, String runningVersion, TlsTrust.Mode trust, boolean verifySignatures)
      throws IOException, GeneralSecurityException {
    this(transport(origin, runningVersion, trust), new UpdateKeyrings(paths.systemWide() ? paths.config() : paths.root(), loadEmbeddedKeys()),
      Clock.systemUTC(), origin == null ? UnaryOperator.identity() : url -> origin.resolve(url.getRawPath()
        + (url.getRawQuery() == null ? "" : "?" + url.getRawQuery())),
      platform(paths.platform()), path -> Files.getFileStore(path).getUsableSpace(), trust == TlsTrust.Mode.INSECURE,
      verifySignatures);
  }

  private static KeyringVerifier.Keyring loadEmbeddedKeys() throws GeneralSecurityException {
    try {
      return KeyringVerifier.testOrEmbedded();
    } catch (IOException | RuntimeException invalid) {
      throw new GeneralSecurityException("Could not read the embedded HiCT update keys", invalid);
    }
  }

  private static URI updateEndpoint() throws IOException {
    String override = System.getenv("HICT_UPDATE_BASE_URL");
    if (override == null || override.isBlank()) return null;
    if (!Boolean.getBoolean("hict.update.allowTestEndpoint")) {
      throw new IOException("A test update endpoint was refused.");
    }
    try {
      URI base = URI.create(override);
      if (!"https".equals(base.getScheme()) || base.getHost() == null
          || !Set.of("127.0.0.1", "[::1]", "localhost").contains(base.getHost())
          || base.getPort() < 1 || base.getRawUserInfo() != null || base.getRawQuery() != null
          || base.getFragment() != null || !Set.of("", "/").contains(base.getRawPath())) {
        throw new IOException("The test update endpoint must be loopback HTTPS.");
      }
      System.err.println("\033[31mTEST UPDATE ENDPOINT\033[0m");
      return base;
    } catch (IllegalArgumentException failure) {
      throw new IOException("Invalid test update endpoint.", failure);
    }
  }

  private static GitHubUpdateTransport transport(URI origin, String version, TlsTrust.Mode trust) {
    if (origin == null) return new GitHubUpdateTransport(version, trust);
    var http = TlsTrust.httpClient(trust).connectTimeout(Duration.ofSeconds(10))
      .followRedirects(java.net.http.HttpClient.Redirect.NEVER).build();
    return new GitHubUpdateTransport(http,
      uri -> origin.getHost().equals(uri.getHost()) && origin.getPort() == uri.getPort(), version);
  }

  public KeyringVerifier.Keyring currentKeys(String runningVersion) throws IOException {
    return keyrings.load(UpdateVersion.parse(runningVersion).major());
  }

  public static long installedBuildNumber() throws IOException {
    try (var input = UpdateClient.class.getResourceAsStream("/update-build-number.txt")) {
      if (input == null) return 0;
      String number = new String(input.readNBytes(24), java.nio.charset.StandardCharsets.US_ASCII).strip();
      long build = Long.parseLong(number);
      if (build < 0) throw new NumberFormatException();
      return build;
    } catch (NumberFormatException invalid) {
      throw new IOException("Invalid HiCT update build number", invalid);
    }
  }

  UpdateClient(GitHubUpdateTransport transport, UpdateKeyrings keyrings, Clock clock,
               UnaryOperator<URI> endpoint, String platform, FreeSpace space) {
    this(transport, keyrings, clock, endpoint, platform, space, false);
  }

  UpdateClient(GitHubUpdateTransport transport, UpdateKeyrings keyrings, Clock clock,
               UnaryOperator<URI> endpoint, String platform, FreeSpace space,
               boolean acceptedUnverifiedConnection) {
    this(transport, keyrings, clock, endpoint, platform, space, acceptedUnverifiedConnection, true);
  }

  UpdateClient(GitHubUpdateTransport transport, UpdateKeyrings keyrings, Clock clock,
               UnaryOperator<URI> endpoint, String platform, FreeSpace space,
               boolean acceptedUnverifiedConnection, boolean verifySignatures) {
    if (acceptedUnverifiedConnection && !verifySignatures) {
      throw new IllegalArgumentException("Updates require verified HTTPS or verified signatures");
    }
    this.transport = transport;
    this.keyrings = keyrings;
    this.clock = clock;
    this.endpoint = endpoint;
    this.platform = platform;
    this.space = space;
    this.acceptedUnverifiedConnection = acceptedUnverifiedConnection;
    this.verifySignatures = verifySignatures;
  }

  public Check check(Channel channel, String installed, long installedBuild) throws InterruptedException {
    return check(channel, installed, installedBuild, false);
  }

  public Check check(Channel channel, String installed, long installedBuild, boolean preferWindowsExe)
    throws InterruptedException {
    var running = UpdateVersion.parse(installed);
    try {
      var keys = keyrings.load(running.major());
      if (keys.keys().isEmpty()) return result(State.NOT_CONFIGURED, null, KeyringVerifier.UNCONFIGURED);
      keys = refreshKeys(keys, running.major());
      List<Release> releases;
      try {
        releases = releaseList(channel);
      } catch (IOException unavailable) {
        if (channel == Channel.DEVELOPMENT) throw unavailable;
        LOG.fine("Could not check unsigned Stable releases: " + unavailable.getMessage());
        releases = List.of();
      }
      var newestUnsigned = releases.stream().filter(release -> !release.hasManifest() && release.number().compareTo(running) > 0)
        .findFirst();
      Release candidate = releases.stream().filter(Release::hasManifest).findFirst().orElse(null);
      String tag = channel == Channel.STABLE ? STABLE_ALIAS : candidate == null ? null : candidate.tag();
      if (tag == null) return newestUnsigned.map(this::unsigned).orElseGet(() -> result(State.CURRENT, null, ""));
      String name = manifestName(channel);
      byte[] document;
      byte[] signature = null;
      try {
        document = metadata(tag, name, ManifestVerifier.MAX_BYTES);
      } catch (GitHubUpdateTransport.ResponseError unavailable) {
        if (unavailable.status == 404 && newestUnsigned.isPresent()) return unsigned(newestUnsigned.get());
        if (unavailable.status == 404 && candidate == null) return result(State.CURRENT, null, "");
        throw unavailable;
      }
      try {
        if (verifySignatures) signature = metadata(tag, name + ".sig", 72);
      } catch (GitHubUpdateTransport.ResponseError unavailable) {
        if (unavailable.status == 404) return result(State.BLOCKED, null, "No signature was published for the update manifest.");
        throw unavailable;
      }
      try {
        String olderStableTag = null;
        if (channel == Channel.STABLE && candidate != null && releases.getFirst() == candidate
          && ManifestVerifier.isDevelopmentBuild(installed) && candidate.tag().equals("v" + candidate.version())
          && candidate.number().major() == running.major() && candidate.number().compareTo(running) < 0) {
          olderStableTag = candidate.tag();
        }
        var manifest = ManifestVerifier.read(document, signature, keys, signatureChannel(channel), tag, installed,
          installedBuild, clock, olderStableTag, verifySignatures);
        var asset = manifest.assets().stream()
          .filter(item -> item.platform().equals(platform) && item.name().equals(expectedPackage(manifest.version())))
          .findFirst();
        if (preferWindowsExe && platform.equals("windows-x86_64")) {
          var exe = manifest.assets().stream().filter(item -> item.platform().equals("windows-x86_64-exe")
            && item.name().equals("HiCT-" + manifest.version() + "-windows-x86_64.exe")).findFirst();
          if (exe.isPresent()) asset = exe;
        }
        if (asset.isEmpty()) return result(State.CURRENT, null, "No package was published for this platform.");
        boolean olderStable = manifest.tag().equals(olderStableTag)
          && UpdateVersion.parse(manifest.version()).compareTo(running) < 0;
        return new Check(olderStable ? State.OLDER_STABLE : State.AVAILABLE, manifest.version(), "",
          new Offer(manifest, asset.get(), channel, installed, olderStable, document, signature,
            acceptedUnverifiedConnection, verifySignatures));
      } catch (ManifestVerifier.Rejected rejected) {
        if (rejected.reason == ManifestVerifier.Rejection.NOT_NEWER && newestUnsigned.isPresent()) {
          return unsigned(newestUnsigned.get());
        }
        return switch (rejected.reason) {
          case NOT_NEWER -> result(State.CURRENT, null, rejected.getMessage());
          case EXPIRED -> result(State.EXPIRED, rejected.version, rejected.getMessage());
          case NEW_MAJOR -> result(State.NEW_MAJOR, rejected.version, rejected.getMessage());
          case WITHDRAWN -> result(State.WITHDRAWN, rejected.version, rejected.getMessage());
          default -> result(State.BLOCKED, rejected.version, rejected.getMessage());
        };
      } catch (com.fasterxml.jackson.core.JacksonException invalid) {
        return result(State.BLOCKED, null, "The update information is invalid.");
      }
    } catch (GeneralSecurityException invalid) {
      return result(State.BLOCKED, null, invalid.getMessage());
    } catch (IOException failure) {
      return UpdateCheckFailure.classify(failure);
    }
  }

  public Download download(Offer offer, Path directory, LongConsumer progress)
    throws IOException, InterruptedException, GeneralSecurityException {
    return download(offer, directory, new TransferProgress(progress, () -> {}), null, true);
  }

  record TransferProgress(LongConsumer downloaded, Runnable verifying) {}

  String verifiedKeyFingerprint(Offer offer) throws IOException, GeneralSecurityException {
    if (!offer.verifiedManifest()) return "";
    return keyrings.load(UpdateVersion.parse(offer.installedVersion()).major()).keys().stream()
      .filter(key -> key.id().equals(offer.keyId()))
      .map(key -> SignatureVerifier.fingerprint(key.spki()))
      .findFirst().orElse("");
  }

  Download download(Offer offer, Path directory, TransferProgress progress)
    throws IOException, InterruptedException, GeneralSecurityException {
    return download(offer, directory, progress, null, true);
  }

  Download downloadPortable(Offer offer, Path directory, LongConsumer progress)
    throws IOException, InterruptedException, GeneralSecurityException {
    return downloadPortable(offer, directory, new TransferProgress(progress, () -> {}));
  }

  Download downloadPortable(Offer offer, Path directory, TransferProgress progress)
    throws IOException, InterruptedException, GeneralSecurityException {
    return download(offer, directory, progress, null, verifySignatures);
  }

  Download downloadConfirmedOlderStable(Offer offer, String confirmedVersion, Path directory, LongConsumer progress)
    throws IOException, InterruptedException, GeneralSecurityException {
    return downloadConfirmedOlderStable(offer, confirmedVersion, directory, new TransferProgress(progress, () -> {}));
  }

  Download downloadConfirmedOlderStable(Offer offer, String confirmedVersion, Path directory, TransferProgress progress)
    throws IOException, InterruptedException, GeneralSecurityException {
    if (!offer.olderStable || !offer.version().equals(confirmedVersion)) {
      throw new GeneralSecurityException("The confirmed Stable version has changed. Check for updates again.");
    }
    return download(offer, directory, progress, offer.manifest.tag(), true);
  }

  private Download download(Offer offer, Path directory, TransferProgress progress, String olderStableTag,
                            boolean requirePackageSignature)
    throws IOException, InterruptedException, GeneralSecurityException {
    var keys = keyrings.load(UpdateVersion.parse(offer.installedVersion).major());
    if (offer.verifiedManifest != verifySignatures || offer.acceptedUnverifiedConnection != acceptedUnverifiedConnection) {
      throw new GeneralSecurityException("Update settings changed. Check for updates again.");
    }
    ManifestVerifier.read(offer.content, offer.signature, keys, signatureChannel(offer.channel), offer.manifest.tag(),
      offer.installedVersion, 0, clock, olderStableTag, verifySignatures);
    Files.createDirectories(directory);
    if (space.usable(directory) < offer.bytes()) {
      throw new IOException("Needs " + offer.bytes() + " bytes free in " + directory);
    }
    Path scratch = Files.createTempDirectory(directory, ".hict-update-");
    try {
      Path partial = scratch.resolve(offer.version() + ".part");
      URI url = endpoint.apply(GitHubUpdateTransport.download(offer.manifest.tag(), offer.asset.name()));
      transport.read(url, DOWNLOAD_TIMEOUT, (input, size) -> {
        if (size != -1 && size != offer.bytes()) throw damaged();
        String actualHash = writeDownloaded(input, partial, offer.asset, progress.downloaded());
        progress.verifying().run();
        if (!actualHash.equals(offer.asset.sha256())) {
          throw quarantine(partial, offer, actualHash, "The downloaded file failed its SHA-256 check.");
        }
        return null;
      });
      byte[] signature = requirePackageSignature ? verifiedPackageSignature(offer, partial, keys) : null;
      Path complete = Files.move(partial, scratch.resolve(offer.asset.name()), StandardCopyOption.ATOMIC_MOVE);
      if (signature != null) {
        Files.write(complete.resolveSibling(offer.asset.name() + ".sig"), signature, StandardOpenOption.CREATE_NEW);
      }
      return new Download(scratch, complete, keys, offer);
    } catch (RejectedDownload kept) {
      throw kept;
    } catch (IOException | InterruptedException | RuntimeException failure) {
      try {
        removeDownload(scratch);
      } catch (IOException cleanup) {
        failure.addSuppressed(cleanup);
      }
      throw failure;
    }
  }

  private byte[] verifiedPackageSignature(Offer offer, Path partial, KeyringVerifier.Keyring keys)
    throws IOException, InterruptedException {
    try {
      byte[] signature = metadata(offer.manifest.tag(), offer.asset.name() + ".sig", 72);
      if (SignatureVerifier.verify(keys, channelName(offer.channel), UpdateVersion.parse(offer.version()).major(),
        partial, signature, offer.manifest.keyId()) == SignatureVerifier.Result.VERIFIED) {
        return signature;
      }
    } catch (GitHubUpdateTransport.ResponseError missing) {
      if (missing.status != 404) throw missing;
    } catch (GeneralSecurityException invalid) {
      LOG.fine("The update signature could not be read: " + invalid.getMessage());
    }
    throw quarantine(partial, offer, offer.asset.sha256(), "The downloaded file failed its signature check.");
  }

  private static RejectedDownload quarantine(Path partial, Offer offer, String actualHash, String reason)
    throws IOException {
    Path path = Files.move(partial, partial.resolveSibling(offer.asset.name() + ".insecure"));
    return new RejectedDownload(path, reason, offer.keyId(), offer.asset.sha256(), actualHash);
  }

  private KeyringVerifier.Keyring refreshKeys(KeyringVerifier.Keyring current, int major) throws InterruptedException {
    try {
      byte[] keyring = metadata(STABLE_ALIAS, "hict-keyring.json", KeyringVerifier.MAX_KEYRING_BYTES);
      byte[] signature = metadata(STABLE_ALIAS, "hict-keyring.json.sig", 72);
      return keyrings.advance(major, keyring, signature);
    } catch (IOException | GeneralSecurityException unavailable) {
      LOG.fine("HiCT keyring was not advanced: " + unavailable.getMessage());
      return current;
    }
  }

  private List<Release> releaseList(Channel channel) throws IOException, InterruptedException {
    byte[] content = transport.metadata(endpoint.apply(GitHubUpdateTransport.RELEASE_LIST), 4 * 1024 * 1024, REQUEST_TIMEOUT);
    JsonNode root = JSON.readTree(content);
    if (root == null || !root.isArray()) throw new IOException("Unexpected release list from GitHub");
    var candidates = new ArrayList<Release>();
    String name = manifestName(channel);
    for (JsonNode item : root) {
      if (item.path("draft").asBoolean(false) || item.path("prerelease").asBoolean(false) != (channel == Channel.DEVELOPMENT)) continue;
      String tag = item.path("tag_name").asText("");
      String version = versionFromTag(channel, tag);
      if (version == null) continue;
      var names = new java.util.HashSet<String>();
      item.path("assets").forEach(asset -> names.add(asset.path("name").asText("")));
      try {
        candidates.add(new Release(tag, version, UpdateVersion.parse(version),
          names.contains(name) && (!verifySignatures || names.contains(name + ".sig"))));
      } catch (IllegalArgumentException invalid) {
        LOG.fine("Ignored a non-versioned GitHub release");
      }
    }
    return candidates.stream().sorted(Comparator.comparing(Release::number).reversed()).toList();
  }

  private static String versionFromTag(Channel channel, String tag) {
    if (channel == Channel.STABLE && tag.startsWith("v")) return tag.substring(1);
    String prefix = channel == Channel.STABLE ? "main-" : "jvm-sfx-native-";
    return tag.startsWith(prefix) ? tag.substring(prefix.length()) : null;
  }

  private byte[] metadata(String tag, String file, int cap) throws IOException, InterruptedException {
    return transport.metadata(endpoint.apply(GitHubUpdateTransport.download(tag, file)), cap, REQUEST_TIMEOUT);
  }

  private Check unsigned(Release release) {
    return result(State.UNSIGNED_RELEASE, release.version(), "A newer build exists but is unsigned.");
  }

  private static Check result(State state, String version, String detail) {
    return new Check(state, version, detail, null);
  }

  private static String writeDownloaded(InputStream input, Path target, ManifestVerifier.Asset asset, LongConsumer progress)
    throws IOException {
    MessageDigest digest;
    try {
      digest = MessageDigest.getInstance("SHA-256");
    } catch (java.security.NoSuchAlgorithmException unavailable) {
      throw new IllegalStateException(unavailable);
    }
    long total = 0;
    try (var output = Files.newOutputStream(target, StandardOpenOption.CREATE_NEW)) {
      byte[] buffer = new byte[128 * 1024];
      for (int count; (count = input.read(buffer)) != -1;) {
        if (Thread.currentThread().isInterrupted()) throw new java.io.InterruptedIOException("Update download cancelled");
        if (count > asset.size() - total) throw damaged();
        output.write(buffer, 0, count);
        digest.update(buffer, 0, count);
        total += count;
        progress.accept(total);
      }
    }
    if (total != asset.size()) throw damaged();
    return HexFormat.of().formatHex(digest.digest());
  }

  private String expectedPackage(String version) {
    return "HiCT-" + version + "-" + platform + (platform.equals("windows-x86_64") ? "-portable.zip" : ".run");
  }

  private static String platform(InstallPaths.Platform platform) {
    return switch (platform) {
      case WINDOWS -> "windows-x86_64";
      case LINUX -> "linux-x86_64";
      case MAC -> Set.of("aarch64", "arm64").contains(System.getProperty("os.arch")) ? "darwin-arm64" : "darwin-x86_64";
    };
  }

  private static String channelName(Channel channel) {
    return channel.name().toLowerCase(Locale.ROOT);
  }

  private static SignatureVerifier.Channel signatureChannel(Channel channel) {
    return SignatureVerifier.Channel.valueOf(channel.name());
  }

  private static String manifestName(Channel channel) {
    return "hict-update-" + channelName(channel) + ".json";
  }

  private static IOException damaged() {
    return new IOException("Update stopped: the downloaded file is damaged");
  }

  private static void removeDownload(Path scratch) throws IOException {
    try (var files = Files.list(scratch)) {
      for (Path file : files.toList()) Files.deleteIfExists(file);
    }
    Files.deleteIfExists(scratch);
  }
}
