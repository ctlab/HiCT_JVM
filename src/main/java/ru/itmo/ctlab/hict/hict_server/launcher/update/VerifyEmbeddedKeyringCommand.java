package ru.itmo.ctlab.hict.hict_server.launcher.update;

import picocli.CommandLine.Command;

import java.io.IOException;
import java.security.GeneralSecurityException;
import java.util.concurrent.Callable;

@Command(name = "verify-update-keyring", description = "Verify the signed update keyring embedded in this HiCT build.")
public final class VerifyEmbeddedKeyringCommand implements Callable<Integer> {
  @Override
  public Integer call() {
    try {
      var keyring = KeyringVerifier.embedded();
      if (keyring.keys().isEmpty()) {
        System.err.println(KeyringVerifier.NO_INSTALL_KEYS);
        return 3;
      }
      System.out.println("Verified embedded HiCT update keyring " + keyring.sequence());
      return 0;
    } catch (IOException | GeneralSecurityException failure) {
      System.err.println("Could not verify the embedded HiCT update keyring: " + failure.getMessage());
      return 3;
    }
  }
}
