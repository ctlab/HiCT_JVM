package ru.itmo.ctlab.hict.hict_server.launcher.update;

import java.io.IOException;
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.MessageDigest;
import java.security.PublicKey;
import java.security.Signature;
import java.security.SignatureException;
import java.security.spec.X509EncodedKeySpec;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;

public final class SignatureVerifier {
  public static final String ECDSA = "ecdsa-p256-sha256";
  private static final byte[] P256_PREFIX =
    HexFormat.of().parseHex("3059301306072a8648ce3d020106082a8648ce3d03010703420004");

  @FunctionalInterface
  interface AlgorithmVerifier {
    boolean verify(Path file, byte[] signature, byte[] publicKey) throws IOException, GeneralSecurityException;
  }

  public enum Result {
    VERIFIED, UNVERIFIABLE, WITHDRAWN, NO_KEYS
  }

  enum Channel {
    STABLE, DEVELOPMENT
  }

  private record Match(KeyringVerifier.Key key, boolean withdrawn) {}

  private SignatureVerifier() {}

  public static Result verify(KeyringVerifier.Keyring keyring, String channel, int major,
                              Path file, byte[] signature, String claimedKeyId)
    throws IOException, GeneralSecurityException {
    return verify(keyring, Channel.valueOf(channel.toUpperCase(java.util.Locale.ROOT)), major,
      file, Map.of(ECDSA, signature), Map.of(ECDSA, SignatureVerifier::verifyP256), claimedKeyId);
  }

  static Result verify(KeyringVerifier.Keyring keyring, Channel channel, int major,
                       byte[] content, byte[] signature, String claimedKeyId)
    throws IOException, GeneralSecurityException {
    return verify(keyring, channel, major, null, Map.of(ECDSA, signature),
      Map.of(ECDSA, (ignored, bytes, spki) -> verifyP256(new ByteArrayInputStream(content), bytes, spki)),
      claimedKeyId);
  }

  static Result verify(KeyringVerifier.Keyring keyring, Channel channel, int major,
                       Path file, Map<String, byte[]> signatures, Map<String, AlgorithmVerifier> supported,
                       String claimedKeyId) throws IOException, GeneralSecurityException {
    if (keyring.keys().isEmpty()) {
      return Result.NO_KEYS;
    }
    boolean checked = false;
    for (var algorithm : supported.entrySet()) {
      List<KeyringVerifier.Key> keys = keyring.keys().stream()
        .filter(key -> key.algorithm().equals(algorithm.getKey()) && key.allows(channel, major))
        .toList();
      // A withdrawn key still lets us identify and report a revoked signature. It cannot satisfy policy.
      if (keys.isEmpty()) {
        continue;
      }
      checked = true;
      byte[] signature = signatures.get(algorithm.getKey());
      Match match = signature == null ? null : findSigner(keyring, file, keys, signature, algorithm.getValue());
      if (match == null) {
        return Result.UNVERIFIABLE;
      }
      if (match.withdrawn()) {
        return Result.WITHDRAWN;
      }
      // keyId names the primary ECDSA signer. Other algorithms have their own keys.
      if (ECDSA.equals(algorithm.getKey()) && claimedKeyId != null && !claimedKeyId.equals(match.key().id())) {
        return Result.UNVERIFIABLE;
      }
    }
    return checked ? Result.VERIFIED : Result.UNVERIFIABLE;
  }

  private static Match findSigner(KeyringVerifier.Keyring keyring, Path file, List<KeyringVerifier.Key> keys,
                                  byte[] signature, AlgorithmVerifier verifier)
    throws IOException, GeneralSecurityException {
    for (var key : keys) {
      if (verifier.verify(file, signature, key.spki())) {
        return new Match(key, keyring.withdrawn().contains(key.id()));
      }
    }
    return null;
  }

  static PublicKey p256Key(byte[] spki) throws GeneralSecurityException {
    if (spki.length != P256_PREFIX.length + 64 || !Arrays.equals(P256_PREFIX, 0, P256_PREFIX.length,
      spki, 0, P256_PREFIX.length)) {
      throw new GeneralSecurityException("Expected an uncompressed P-256 public key");
    }
    return KeyFactory.getInstance("EC").generatePublic(new X509EncodedKeySpec(spki));
  }

  static boolean verifyP256(Path file, byte[] signature, byte[] spki) throws IOException, GeneralSecurityException {
    try (InputStream input = Files.newInputStream(file)) {
      return verifyP256(input, signature, spki);
    }
  }

  static boolean verifyP256(InputStream input, byte[] signature, byte[] spki)
    throws IOException, GeneralSecurityException {
    if (signature.length < 8 || signature.length > 72) {
      return false;
    }
    Signature verifier = Signature.getInstance("SHA256withECDSA");
    verifier.initVerify(p256Key(spki));
    byte[] buffer = new byte[65536];
    for (int count; (count = input.read(buffer)) != -1;) {
      verifier.update(buffer, 0, count);
    }
    try {
      return verifier.verify(signature);
    } catch (SignatureException malformedDer) {
      return false;
    }
  }

  public static String fingerprint(byte[] spki) {
    try {
      return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(spki));
    } catch (java.security.NoSuchAlgorithmException unavailable) {
      throw new IllegalStateException("The Java runtime has no SHA-256 provider", unavailable);
    }
  }
}
