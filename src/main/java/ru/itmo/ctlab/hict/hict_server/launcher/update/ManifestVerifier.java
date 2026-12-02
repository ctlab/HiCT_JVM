package ru.itmo.ctlab.hict.hict_server.launcher.update;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.security.GeneralSecurityException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

final class ManifestVerifier {
  static final int MAX_BYTES = 65536;
  static final long MAX_ASSET_BYTES = 4L * 1024 * 1024 * 1024;
  static final Pattern TAG = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._+-]{0,119}");
  private static final Pattern PACKAGE = Pattern.compile("HiCT-[A-Za-z0-9._+-]{1,180}");
  private static final Pattern PLATFORM = Pattern.compile("[a-z0-9][a-z0-9_-]{0,63}");
  private static final Pattern DIGEST = Pattern.compile("[a-f0-9]{64}");
  private static final Pattern KEY = Pattern.compile("hict[1-9][0-9]{0,5}-(?:release-[A-Z]+|dev-[A-Z]+|recovery)");
  private static final Set<String> FIXED_ASSETS = Set.of("install-hict.sh", "install-hict.ps1", "hict-unpack-linux-x86_64");
  private static final Duration CLOCK_SKEW = Duration.ofDays(1);
  private static final ObjectMapper JSON = new ObjectMapper()
    .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

  enum Rejection { UNSIGNED, WITHDRAWN, NEW_MAJOR, INVALID, EXPIRED, NOT_NEWER }

  static final class Rejected extends GeneralSecurityException {
    final Rejection reason;
    final String version;

    Rejected(Rejection reason, String version, String message) {
      super(message);
      this.reason = reason;
      this.version = version;
    }
  }

  record Asset(String platform, String name, long size, String sha256) {}
  record Manifest(String version, long build, String tag, String keyId, Instant expires, List<Asset> assets,
                  List<String> notes) {
    Manifest {
      assets = List.copyOf(assets);
      notes = List.copyOf(notes);
    }
  }

  private ManifestVerifier() {}

  static Manifest verify(byte[] content, byte[] signature, KeyringVerifier.Keyring keys,
                         SignatureVerifier.Channel channel, String expectedTag, String installed,
                         long installedBuild, Clock clock) throws IOException, GeneralSecurityException {
    return verify(content, signature, keys, channel, expectedTag, installed, installedBuild, clock, null);
  }

  static Manifest verify(byte[] content, byte[] signature, KeyringVerifier.Keyring keys,
                         SignatureVerifier.Channel channel, String expectedTag, String installed,
                         long installedBuild, Clock clock, String olderStableTag) throws IOException, GeneralSecurityException {
    return read(content, signature, keys, channel, expectedTag, installed, installedBuild, clock, olderStableTag, true);
  }

  static Manifest read(byte[] content, byte[] signature, KeyringVerifier.Keyring keys,
                       SignatureVerifier.Channel channel, String expectedTag, String installed,
                       long installedBuild, Clock clock, String olderStableTag, boolean verifySignature)
      throws IOException, GeneralSecurityException {
    if (content.length == 0 || content.length > MAX_BYTES) throw invalid(null);
    JsonNode root = JSON.readTree(content);
    if (root == null || !root.isObject()) throw invalid(null);
    String version = root.path("version").textValue();
    String keyId = root.path("keyId").textValue();
    UpdateVersion candidate;
    try {
      candidate = UpdateVersion.parse(version);
    } catch (IllegalArgumentException failure) {
      throw invalid(null);
    }
    UpdateVersion running = UpdateVersion.parse(installed);
    // Until signature verification succeeds, version and key ID only select
    // a verification scope. The new-major notice can link to the fixed release page.
    if (keyId == null || !KEY.matcher(keyId).matches()) throw invalid(version);
    if (!verifySignature && candidate.major() > running.major()) {
      throw new Rejected(Rejection.NEW_MAJOR, version, "A manual update is required for this major version.");
    }
    if (keys.withdrawn().contains(keyId)) {
      throw new Rejected(Rejection.WITHDRAWN, version, "Update blocked: signed with a withdrawn key");
    }
    if (verifySignature &&
        SignatureVerifier.verify(keys, channel, candidate.major(), content, signature, keyId) != SignatureVerifier.Result.VERIFIED) {
      var reason = channel == SignatureVerifier.Channel.STABLE && candidate.major() > running.major()
        ? Rejection.NEW_MAJOR : Rejection.UNSIGNED;
      throw new Rejected(reason, version, "Update blocked: the download is not signed by HiCT");
    }

    String channelName = channel.name().toLowerCase(Locale.ROOT);
    String tag = root.path("tag").textValue();
    boolean stableAlias = channel == SignatureVerifier.Channel.STABLE && expectedTag.equals("latest-master");
    if (number(root, "schema") != 1 || !"HiCT".equals(root.path("product").textValue())
      || !"HiCT developers".equals(root.path("publisher").textValue())
      || !channelName.equals(root.path("channel").textValue()) || tag == null || !TAG.matcher(tag).matches()
      || (!stableAlias && !tag.equals(expectedTag))
      || (channel == SignatureVerifier.Channel.DEVELOPMENT && !tag.equals("jvm-sfx-native-" + version))
      || (channel == SignatureVerifier.Channel.STABLE && !tag.equals("v" + version)
      && !tag.equals("main-" + version) && !tag.equals("latest-master"))
      || (root.has("minLauncherSchema") && number(root, "minLauncherSchema") != 1)) {
      throw invalid(version);
    }

    long build = number(root, "build");
    if (build <= 0) throw invalid(version);
    Instant expires;
    Instant published;
    try {
      expires = Instant.parse(root.path("expires").asText(""));
      published = Instant.parse(root.path("published").asText(""));
    } catch (java.time.format.DateTimeParseException malformed) {
      throw invalid(version);
    }
    if (number(root, "expiresEpoch") != expires.getEpochSecond() || !expires.isAfter(published)
      || published.isAfter(clock.instant().plus(CLOCK_SKEW))) throw invalid(version);
    if (!expires.plus(CLOCK_SKEW).isAfter(clock.instant())) {
      throw new Rejected(Rejection.EXPIRED, version, verifySignature ? "The signed update information expired."
        : "The update information expired.");
    }
    boolean olderStable = tag.equals(olderStableTag) && tag.equals("v" + version)
      && channel == SignatureVerifier.Channel.STABLE && isDevelopmentBuild(installed)
      && candidate.major() == running.major() && candidate.patch() == 0 && candidate.compareTo(running) < 0;
    if (!olderStable && (candidate.compareTo(running) <= 0 || build <= installedBuild)) {
      throw new Rejected(Rejection.NOT_NEWER, version, verifySignature ? "The signed update is no newer than this installation."
        : "The update is no newer than this installation.");
    }

    List<Asset> assets = assets(root.path("assets"), version);
    var notes = new ArrayList<String>();
    if (root.has("notes")) {
      var values = root.path("notes");
      if (!values.isArray() || values.size() > 6) throw invalid(version);
      for (JsonNode note : values) {
        if (!note.isTextual() || note.textValue().length() > 300) throw invalid(version);
        notes.add(note.textValue());
      }
    }
    return new Manifest(version, build, tag, keyId, expires, assets, notes);
  }

  static boolean isDevelopmentBuild(String version) {
    return version.matches("\\d+\\.\\d+\\.\\d+-ci1-[a-f0-9]{7}");
  }

  private static List<Asset> assets(JsonNode value, String version) throws Rejected {
    if (!value.isArray() || value.isEmpty() || value.size() > 64) throw invalid(version);
    var platforms = new HashSet<String>();
    var filenames = new HashSet<String>();
    var assets = new ArrayList<Asset>();
    for (JsonNode node : value) {
      String platform = node.path("platform").textValue();
      String name = node.path("name").textValue();
      String digest = node.path("sha256").textValue();
      long size = number(node, "size");
      if (platform == null || name == null || digest == null
        || !PLATFORM.matcher(platform).matches() || !platforms.add(platform) || !filenames.add(name)
        || (!FIXED_ASSETS.contains(name) && (!PACKAGE.matcher(name).matches() || !name.startsWith("HiCT-" + version + "-")))
        || !DIGEST.matcher(digest).matches() || size < 1 || size > MAX_ASSET_BYTES) throw invalid(version);
      assets.add(new Asset(platform, name, size, digest));
    }
    return assets;
  }

  private static long number(JsonNode node, String field) {
    JsonNode value = node.path(field);
    return value.isIntegralNumber() && value.canConvertToLong() ? value.longValue() : -1;
  }

  private static Rejected invalid(String version) {
    return new Rejected(Rejection.INVALID, version, "The signed update information is invalid.");
  }
}
