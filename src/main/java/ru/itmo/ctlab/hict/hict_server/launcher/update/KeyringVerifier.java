package ru.itmo.ctlab.hict.hict_server.launcher.update;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;

public final class KeyringVerifier {
  public static final String UNCONFIGURED = "Updates are not set up for this build";
  public static final String NO_INSTALL_KEYS = "This build has no release keys. Download HiCT from the release page.";
  public static final int MAX_KEYRING_BYTES = 65536;
  private static final ObjectMapper JSON = new ObjectMapper()
    .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
  private static final Pattern KEY_ID = Pattern.compile("hict([1-9][0-9]{0,5})-(release-[A-Z]+|dev-[A-Z]+|recovery)");
  private static final Pattern ALGORITHM = Pattern.compile("[a-z][a-z0-9-]{0,39}");

  public record Key(String id, String role, Set<Integer> majors, Set<String> channels, String algorithm, byte[] spki) {
    public Key {
      majors = Set.copyOf(majors);
      channels = Set.copyOf(channels);
      spki = spki.clone();
    }

    @Override
    public byte[] spki() {
      return spki.clone();
    }

    boolean allows(SignatureVerifier.Channel channel, int major) {
      if (!majors.contains(major)) {
        return false;
      }
      return role.equals("recovery") || switch (channel) {
        case STABLE -> role.equals("release") && channels.contains("stable");
        case DEVELOPMENT -> role.equals("development") && channels.contains("development");
      };
    }
  }

  public record Keyring(long sequence, List<Key> keys, Set<String> withdrawn) {
    public Keyring {
      keys = List.copyOf(keys);
      withdrawn = Set.copyOf(withdrawn);
    }

    public static Keyring empty() {
      return new Keyring(0, List.of(), Set.of());
    }
  }

  private KeyringVerifier() {}

  public static Keyring embedded() throws IOException, GeneralSecurityException {
    try (InputStream keyring = resource("hict-keyring.json");
         InputStream signature = resource("hict-keyring.json.sig");
         InputStream anchor = resource("hict-recovery.spki")) {
      if (keyring == null && signature == null && anchor == null) {
        return Keyring.empty();
      }
      if (keyring == null || signature == null || anchor == null) {
        throw new GeneralSecurityException("Incomplete embedded HiCT keyring");
      }
      byte[] spki = decodeSpki(new String(anchor.readNBytes(128), StandardCharsets.US_ASCII).strip());
      return verifyEmbedded(spki, keyring.readNBytes(MAX_KEYRING_BYTES + 1), signature.readNBytes(73));
    }
  }

  static Keyring verifyEmbedded(byte[] anchor, byte[] json, byte[] signature)
    throws IOException, GeneralSecurityException {
    if (json.length > MAX_KEYRING_BYTES ||
      !SignatureVerifier.verifyP256(new ByteArrayInputStream(json), signature, anchor)) {
      throw new GeneralSecurityException("Invalid embedded HiCT keyring signature");
    }
    return parse(json);
  }

  public static Keyring testOrEmbedded() throws IOException, GeneralSecurityException {
    String testFile = System.getenv("HICT_TRUSTED_KEYS_FILE");
    if (Boolean.getBoolean("hict.update.allowTestKeys") && testFile != null && !testFile.isBlank()) {
      System.err.println("\033[31mTEST KEYS\033[0m");
      try (InputStream input = Files.newInputStream(Path.of(testFile))) {
        return parse(input.readNBytes(MAX_KEYRING_BYTES + 1));
      }
    }
    return embedded();
  }

  public static Keyring advance(Keyring current, int runningMajor, byte[] json, byte[] signature)
    throws IOException, GeneralSecurityException {
    if (json.length > MAX_KEYRING_BYTES) {
      throw new GeneralSecurityException("HiCT keyring exceeds the size limit");
    }
    for (var key : current.keys()) {
      if (key.role().equals("recovery") && key.majors().contains(runningMajor)
        && key.algorithm().equals(SignatureVerifier.ECDSA) && !current.withdrawn().contains(key.id())
        && SignatureVerifier.verifyP256(new ByteArrayInputStream(json), signature, key.spki())) {
        Keyring next = parse(json);
        if (next.sequence() <= current.sequence() || !next.withdrawn().containsAll(current.withdrawn())) {
          throw new GeneralSecurityException("HiCT keyring rolls back trusted state");
        }
        return next;
      }
    }
    throw new GeneralSecurityException("HiCT keyring requires a trusted recovery signature");
  }

  static Keyring parse(byte[] json) throws IOException, GeneralSecurityException {
    if (json.length > MAX_KEYRING_BYTES) {
      throw new GeneralSecurityException("HiCT keyring exceeds the size limit");
    }
    JsonNode root = JSON.readTree(json);
    if (root == null || !root.isObject() || !root.path("schema").isIntegralNumber()
      || root.path("schema").asLong() != 1 || !"HiCT".equals(root.path("product").textValue())
      || !root.path("sequence").isIntegralNumber() || !root.path("sequence").canConvertToLong()
      || root.path("sequence").longValue() < 1 || !root.path("keys").isArray()) {
      throw new GeneralSecurityException("Invalid HiCT keyring");
    }
    var keys = new ArrayList<Key>();
    var ids = new HashSet<String>();
    var fingerprints = new HashSet<String>();
    for (JsonNode node : root.path("keys")) {
      Key key = readKey(node);
      if (!ids.add(key.id()) || !fingerprints.add(SignatureVerifier.fingerprint(key.spki()))) {
        throw new GeneralSecurityException("Duplicate key in HiCT keyring");
      }
      keys.add(key);
    }
    var withdrawn = strings(root.path("withdrawn"));
    if (withdrawn.stream().anyMatch(id -> !KEY_ID.matcher(id).matches())) {
      throw new GeneralSecurityException("Invalid withdrawn key ID");
    }
    return new Keyring(root.path("sequence").longValue(), keys, withdrawn);
  }

  private static Key readKey(JsonNode node) throws GeneralSecurityException {
    String id = node.path("id").asText("");
    var identifier = KEY_ID.matcher(id);
    if (!identifier.matches() || !node.path("majors").isArray()) {
      throw new GeneralSecurityException("Invalid HiCT key ID or major scope");
    }
    String kind = identifier.group(2);
    String role = kind.startsWith("dev-") ? "development" : kind.startsWith("release-") ? "release" : "recovery";
    Set<String> expectedChannels = switch (role) {
      case "release" -> Set.of("stable");
      case "development" -> Set.of("development");
      default -> Set.of();
    };
    Set<String> channels = node.has("channels") ? strings(node.path("channels")) : Set.of();
    if (!role.equals(node.path("role").textValue()) || !channels.equals(expectedChannels)) {
      throw new GeneralSecurityException("Invalid role or channel for HiCT key " + id);
    }

    var majors = new HashSet<Integer>();
    for (JsonNode major : node.path("majors")) {
      if (!major.isIntegralNumber() || !major.canConvertToInt() || major.intValue() < 1
        || !majors.add(major.intValue())) {
        throw new GeneralSecurityException("Invalid major scope for HiCT key " + id);
      }
    }
    if (!majors.contains(Integer.parseInt(identifier.group(1)))) {
      throw new GeneralSecurityException("HiCT key is missing its own major scope: " + id);
    }

    String algorithm = node.path("alg").asText("");
    byte[] spki = decodeSpki(node.path("spki").asText(""));
    if (!ALGORITHM.matcher(algorithm).matches() || spki.length == 0
      || !SignatureVerifier.fingerprint(spki).equals(node.path("fingerprint").textValue())) {
      throw new GeneralSecurityException("Invalid algorithm or fingerprint for HiCT key " + id);
    }
    if (SignatureVerifier.ECDSA.equals(algorithm)) {
      SignatureVerifier.p256Key(spki);
    }
    return new Key(id, role, majors, channels, algorithm, spki);
  }

  private static byte[] decodeSpki(String value) throws GeneralSecurityException {
    try {
      return Base64.getDecoder().decode(value);
    } catch (IllegalArgumentException invalid) {
      throw new GeneralSecurityException("Invalid HiCT public key encoding", invalid);
    }
  }

  private static Set<String> strings(JsonNode array) throws GeneralSecurityException {
    if (!array.isArray()) {
      throw new GeneralSecurityException("Expected a HiCT keyring array");
    }
    var values = new HashSet<String>();
    for (JsonNode value : array) {
      if (!value.isTextual() || !values.add(value.textValue())) {
        throw new GeneralSecurityException("Invalid or duplicate HiCT keyring value");
      }
    }
    return values;
  }

  private static InputStream resource(String filename) {
    return KeyringVerifier.class.getResourceAsStream("/update/" + filename);
  }
}
