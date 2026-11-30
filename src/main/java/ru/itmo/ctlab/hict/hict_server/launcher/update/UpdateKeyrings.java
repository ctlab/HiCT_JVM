package ru.itmo.ctlab.hict.hict_server.launcher.update;

import io.vertx.core.json.JsonObject;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.GeneralSecurityException;
import java.util.Base64;
import java.util.logging.Logger;

final class UpdateKeyrings {
  private static final Logger LOG = Logger.getLogger(UpdateKeyrings.class.getName());
  private static final int MAX_RECEIPT_BYTES = 90000;
  private final Path directory;
  private final KeyringVerifier.Keyring embedded;

  UpdateKeyrings(Path root, KeyringVerifier.Keyring embedded) {
    this.directory = root.resolve("update-keyrings");
    this.embedded = embedded;
  }

  KeyringVerifier.Keyring load(int major) throws IOException {
    var current = embedded;
    if (current.keys().isEmpty() || !Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS)) return current;
    try (var files = Files.list(directory)) {
      for (Path file : files.filter(path -> path.getFileName().toString().matches("[0-9]{19}\\.json")).sorted().toList()) {
        if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) continue;
        try {
          long sequence = Long.parseLong(file.getFileName().toString().substring(0, 19));
          if (sequence <= current.sequence()) continue;
          if (Files.size(file) > MAX_RECEIPT_BYTES) throw new IOException("Cached HiCT keyring too large");
          var receipt = new JsonObject(Files.readString(file));
          var decoder = Base64.getDecoder();
          var candidate = KeyringVerifier.advance(current, major, decoder.decode(receipt.getString("keyring")),
            decoder.decode(receipt.getString("signature")));
          if (candidate.sequence() == sequence) current = candidate;
        } catch (GeneralSecurityException | IOException | RuntimeException refused) {
          LOG.warning("Ignored unverified cached HiCT keyring " + file.getFileName());
        }
      }
    }
    return current;
  }

  KeyringVerifier.Keyring advance(int major, byte[] keyring, byte[] signature)
    throws IOException, GeneralSecurityException {
    var current = load(major);
    var candidate = KeyringVerifier.advance(current, major, keyring, signature);
    Files.createDirectories(directory);
    if (!Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS)) {
      throw new IOException("HiCT keyring storage is unavailable");
    }
    Path target = directory.resolve("%019d.json".formatted(candidate.sequence()));
    Path temporary = Files.createTempFile(directory, ".keyring-", ".tmp");
    try {
      var encoder = Base64.getEncoder();
      Files.writeString(temporary, new JsonObject().put("keyring", encoder.encodeToString(keyring))
        .put("signature", encoder.encodeToString(signature)).encode() + "\n");
      Files.move(temporary, target, StandardCopyOption.ATOMIC_MOVE);
    } finally {
      Files.deleteIfExists(temporary);
    }
    return candidate;
  }
}
