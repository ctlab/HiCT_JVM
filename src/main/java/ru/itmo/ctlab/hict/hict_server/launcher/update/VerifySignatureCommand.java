package ru.itmo.ctlab.hict.hict_server.launcher.update;

import picocli.CommandLine.Command;
import picocli.CommandLine.Option;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.concurrent.Callable;

@Command(name = "verify-signature", description = "Verify a detached HiCT release signature.")
public final class VerifySignatureCommand implements Callable<Integer> {
  @Option(names = "--file", required = true)
  private Path file;

  @Option(names = "--signature", required = true)
  private Path signature;

  @Option(names = "--channel", required = true)
  private SignatureVerifier.Channel channel;

  @Option(names = "--major", required = true)
  private int major;

  @Option(names = "--key-id", description = "Key ID declared in the signed manifest.")
  private String keyId;

  @Override
  public Integer call() {
    try {
      var keyring = KeyringVerifier.testOrEmbedded();
      if (keyring.keys().isEmpty()) {
        System.err.println(KeyringVerifier.NO_INSTALL_KEYS);
        return 3;
      }
      try (InputStream input = Files.newInputStream(signature)) {
        var result = SignatureVerifier.verify(keyring, channel.name(), major, file, input.readNBytes(73), keyId);
        if (result == SignatureVerifier.Result.VERIFIED) {
          return 0;
        }
        System.err.println(result == SignatureVerifier.Result.WITHDRAWN
          ? "HiCT signing key has been withdrawn." : "HiCT signature verification failed.");
      }
    } catch (IOException | GeneralSecurityException failure) {
      System.err.println("HiCT signature verification failed: " + failure.getMessage());
    }
    return 3;
  }
}
