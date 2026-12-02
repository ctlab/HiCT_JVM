package ru.itmo.ctlab.hict.hict_server.launcher.install;

import java.io.IOException;
import java.net.URI;
import java.net.URLConnection;
import javax.net.ssl.HttpsURLConnection;
import ru.itmo.ctlab.hict.hict_server.network.TlsTrust;

final class ReleaseSignatures {
  private ReleaseSignatures() {}

  static byte[] download(String tag, String asset) throws InstallManager.Failure {
    if (!tag.matches("[A-Za-z0-9][A-Za-z0-9._+-]{0,119}")) {
      throw new InstallManager.Failure(5, "Enter a valid GitHub release tag.");
    }
    URI url = URI.create("https://github.com/ctlab/HiCT_JVM/releases/download/" + tag + "/" + asset + ".sig");
    try {
      for (int redirects = 0; redirects <= 5; redirects++) {
        if (!allowed(url)) throw new IOException("The release redirected outside GitHub");
        URLConnection request = url.toURL().openConnection();
        var connection = (HttpsURLConnection) request;
        TlsTrust.configure(connection, TlsTrust.configured());
        connection.setInstanceFollowRedirects(false);
        connection.setConnectTimeout(10000);
        connection.setReadTimeout(10000);
        try {
          int status = connection.getResponseCode();
          if (status >= 300 && status < 400 && connection.getHeaderField("Location") != null) {
            url = url.resolve(connection.getHeaderField("Location"));
            continue;
          }
          if (status != 200) throw new IOException("GitHub returned HTTP " + status);
          try (var input = connection.getInputStream()) {
            return input.readNBytes(73);
          }
        } finally {
          connection.disconnect();
        }
      }
      throw new IOException("Too many GitHub redirects");
    } catch (IOException | IllegalArgumentException failure) {
      throw new InstallManager.Failure(3, "Could not download the signature for this file from GitHub.", failure);
    }
  }

  private static boolean allowed(URI url) {
    return "https".equals(url.getScheme()) && url.getRawUserInfo() == null
      && (url.getPort() == -1 || url.getPort() == 443)
      && ("github.com".equals(url.getHost()) || "release-assets.githubusercontent.com".equals(url.getHost())
        || "objects.githubusercontent.com".equals(url.getHost()));
  }
}
