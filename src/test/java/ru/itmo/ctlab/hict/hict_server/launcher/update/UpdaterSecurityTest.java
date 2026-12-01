package ru.itmo.ctlab.hict.hict_server.launcher.update;

import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.security.spec.ECGenParameterSpec;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class UpdaterSecurityTest {
  @TempDir Path scratch;

  @Test
  void releaseKeyringVerifiesFromItsEmbeddedBytesAndRejectsLineEndingChanges() throws Exception {
    var embedded = KeyringVerifier.embedded();
    assertTrue(embedded.sequence() > 0);
    var recovery = embedded.keys().stream().filter(key -> key.role().equals("recovery")).findFirst().orElseThrow();
    try (var keyring = KeyringVerifier.class.getResourceAsStream("/update/hict-keyring.json");
         var signature = KeyringVerifier.class.getResourceAsStream("/update/hict-keyring.json.sig")) {
      assertNotNull(keyring);
      assertNotNull(signature);
      var changed = new String(keyring.readAllBytes(), StandardCharsets.UTF_8).replace("\n", "\r\n")
        .getBytes(StandardCharsets.UTF_8);
      var detached = signature.readAllBytes();
      assertThrows(GeneralSecurityException.class,
        () -> KeyringVerifier.verifyEmbedded(recovery.spki(), changed, detached));
    }
  }
  @Test
  void comparesHiCt3VersionsAcrossChannelsNumerically() {
    var beforeStable = UpdateVersion.parse("3.0.612-ci1-ab12cd3");
    var stable = UpdateVersion.parse("3.1.0");
    var afterStable = UpdateVersion.parse("3.1.690-ci1-a1b2c3d");
    assertTrue(stable.compareTo(beforeStable) > 0);
    assertTrue(afterStable.compareTo(stable) > 0);
    assertTrue(stable.compareTo(afterStable) < 0);
    assertEquals(afterStable, UpdateVersion.parse("3.1.690-ci1-1234567"));
  }

  @Test
  void recoveryCanAdvanceAndDelegateAcrossMajors() throws Exception {
    var recovery = keyPair();
    var release = keyPair();
    var replacementRecovery = keyPair();
    var release4 = keyPair();
    var initialJson = keyring(1, List.of(key("hict3-recovery", recovery, 3),
      key("hict3-release-A", release, 3)), List.of());
    var initial = KeyringVerifier.verifyEmbedded(recovery.getPublic().getEncoded(), initialJson, sign(recovery, initialJson));
    var nextJson = keyring(2, List.of(key("hict4-recovery", replacementRecovery, 3, 4),
      key("hict4-release-A", release4, 4)), List.of("hict3-release-A"));
    assertThrows(GeneralSecurityException.class, () ->
      KeyringVerifier.advance(initial, 3, nextJson, sign(release, nextJson)));
    var next = KeyringVerifier.advance(initial, 3, nextJson, sign(recovery, nextJson));
    assertEquals(2, next.sequence());
    assertThrows(GeneralSecurityException.class, () ->
      KeyringVerifier.advance(next, 3, initialJson, sign(replacementRecovery, initialJson)));

    var file = Files.writeString(scratch.resolve("4.0-manifest"), "4.0");
    byte[] signature = sign(release4, Files.readAllBytes(file));
    assertEquals(SignatureVerifier.Result.VERIFIED,
      SignatureVerifier.verify(next, "stable", 4, file, signature, "hict4-release-A"));
    assertEquals(SignatureVerifier.Result.UNVERIFIABLE,
      SignatureVerifier.verify(initial, "stable", 4, file, signature, "hict4-release-A"));
    var laterJson = keyring(3, List.of(key("hict4-recovery", replacementRecovery, 3, 4),
      key("hict4-release-A", release4, 4)), List.of("hict3-release-A"));
    assertEquals(3, KeyringVerifier.advance(next, 3, laterJson, sign(replacementRecovery, laterJson)).sequence());
  }

  @Test
  void signedKeyIdAndChannelMustMatchAndRevocationCannotBeUndone() throws Exception {
    var recovery = keyPair();
    var development = keyPair();
    var release = keyPair();
    var keys = List.of(key("hict3-recovery", recovery, 3),
      key("hict3-dev-A", development, 3), key("hict3-release-A", release, 3));
    var current = KeyringVerifier.parse(keyring(5, keys, List.of("hict3-release-A")));
    var file = Files.writeString(scratch.resolve("manifest"), "release");
    byte[] bytes = Files.readAllBytes(file);
    assertEquals(SignatureVerifier.Result.WITHDRAWN,
      SignatureVerifier.verify(current, "stable", 3, file, sign(release, bytes), "hict3-release-A"));
    assertEquals(SignatureVerifier.Result.UNVERIFIABLE,
      SignatureVerifier.verify(current, "stable", 3, file, sign(development, bytes), null));
    assertEquals(SignatureVerifier.Result.UNVERIFIABLE,
      SignatureVerifier.verify(current, "development", 3, file, sign(development, bytes), "hict3-dev-B"));
    assertEquals(SignatureVerifier.Result.VERIFIED,
      SignatureVerifier.verify(current, "development", 3, file, sign(development, bytes), "hict3-dev-A"));
    for (String channel : List.of("stable", "development")) {
      assertEquals(SignatureVerifier.Result.VERIFIED,
        SignatureVerifier.verify(current, channel, 3, file, sign(recovery, bytes), "hict3-recovery"));
    }
    assertEquals(SignatureVerifier.Result.NO_KEYS, SignatureVerifier.verify(KeyringVerifier.Keyring.empty(),
      "stable", 3, file, sign(recovery, bytes), "hict3-recovery"));

    var reintroduced = keyring(6, keys, List.of());
    assertThrows(GeneralSecurityException.class, () ->
      KeyringVerifier.advance(current, 3, reintroduced, sign(recovery, reintroduced)));
    var sameSequence = keyring(5, keys, List.of("hict3-release-A"));
    assertThrows(GeneralSecurityException.class, () ->
      KeyringVerifier.advance(current, 3, sameSequence, sign(recovery, sameSequence)));
    byte[] wrongProduct = new String(sameSequence, StandardCharsets.UTF_8).replace("HiCT", "other")
      .getBytes(StandardCharsets.UTF_8);
    assertThrows(GeneralSecurityException.class, () ->
      KeyringVerifier.verifyEmbedded(recovery.getPublic().getEncoded(), wrongProduct, sign(recovery, wrongProduct)));
  }

  @Test
  void aClientRequiresEachSupportedAlgorithmWithEligibleKeys() throws Exception {
    var ecdsa = keyPair();
    var file = Files.writeString(scratch.resolve("manifest"), "real payload");
    byte[] first = sign(ecdsa, Files.readAllBytes(file));
    byte[] second = {42};
    var fakeKey = new KeyringVerifier.Key("hict3-release-B", "release", Set.of(3), Set.of("stable"),
      "fake", new byte[]{23});
    var current = new KeyringVerifier.Keyring(1, List.of(
      new KeyringVerifier.Key("hict3-release-A", "release", Set.of(3), Set.of("stable"),
        SignatureVerifier.ECDSA, ecdsa.getPublic().getEncoded()), fakeKey), Set.of());
    Map<String, SignatureVerifier.AlgorithmVerifier> support = Map.of(
      SignatureVerifier.ECDSA, SignatureVerifier::verifyP256,
      "fake", (path, signature, spki) -> signature.length == 1 && signature[0] == 42 && spki[0] == 23);
    assertEquals(SignatureVerifier.Result.VERIFIED, SignatureVerifier.verify(current,
      SignatureVerifier.Channel.STABLE, 3, file, Map.of(SignatureVerifier.ECDSA, first, "fake", second),
      support, "hict3-release-A"));
    assertEquals(SignatureVerifier.Result.UNVERIFIABLE, SignatureVerifier.verify(current,
      SignatureVerifier.Channel.STABLE, 3, file, Map.of(SignatureVerifier.ECDSA, first),
      support, "hict3-release-A"));
    assertEquals(SignatureVerifier.Result.VERIFIED, SignatureVerifier.verify(current,
      "stable", 3, file, first, "hict3-release-A"));
  }

  private static KeyPair keyPair() throws Exception {
    var generator = KeyPairGenerator.getInstance("EC");
    generator.initialize(new ECGenParameterSpec("secp256r1"));
    return generator.generateKeyPair();
  }

  private static byte[] sign(KeyPair pair, byte[] data) throws Exception {
    Signature signer = Signature.getInstance("SHA256withECDSA");
    signer.initSign(pair.getPrivate());
    signer.update(data);
    return signer.sign();
  }

  private static JsonObject key(String id, KeyPair pair, Integer... majors) throws Exception {
    byte[] spki = pair.getPublic().getEncoded();
    var entry = new JsonObject().put("id", id).put("majors", new JsonArray(List.of(majors)))
      .put("alg", SignatureVerifier.ECDSA).put("spki", Base64.getEncoder().encodeToString(spki))
      .put("fingerprint", SignatureVerifier.fingerprint(spki));
    if (id.contains("-release-")) {
      entry.put("role", "release").put("channels", new JsonArray(List.of("stable")));
    } else if (id.contains("-dev-")) {
      entry.put("role", "development").put("channels", new JsonArray(List.of("development")));
    } else {
      entry.put("role", "recovery");
    }
    return entry;
  }

  private static byte[] keyring(int sequence, List<JsonObject> keys, List<String> withdrawn) {
    return new JsonObject().put("schema", 1).put("product", "HiCT").put("sequence", sequence)
      .put("keys", new JsonArray(keys)).put("withdrawn", new JsonArray(withdrawn)).encode()
      .getBytes(StandardCharsets.UTF_8);
  }
}
