package ru.itmo.ctlab.hict.hict_server.network;

import io.vertx.core.http.HttpClientOptions;
import io.vertx.core.net.TrustOptions;

import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLPeerUnverifiedException;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509ExtendedTrustManager;
import javax.net.ssl.X509TrustManager;
import java.io.IOException;
import java.net.Socket;
import java.net.http.HttpClient;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.logging.Logger;

/** Selects trust per client. The JVM-wide trust manager and hostname policy are never modified. */
public final class TlsTrust {
  public static final String ENVIRONMENT_KEY = "HICT_TLS_TRUST";
  public enum Mode {
    SYSTEM("system", "System certificates (default)"),
    BUNDLED("bundled", "HiCT's built-in certificates"),
    INSECURE("insecure", "Don't verify (not secure)");

    private final String value;
    private final String label;

    Mode(String value, String label) {
      this.value = value;
      this.label = label;
    }

    public String value() { return value; }
    public String label() { return label; }
  }

  private static final Logger LOG = Logger.getLogger(TlsTrust.class.getName());
  private static final List<Path> LINUX_BUNDLES = List.of(
    Path.of("/etc/ssl/certs/ca-certificates.crt"),
    Path.of("/etc/pki/tls/certs/ca-bundle.crt"),
    Path.of("/etc/ssl/ca-bundle.pem"),
    Path.of("/etc/pki/ca-trust/extracted/pem/tls-ca-bundle.pem"));
  private static final long MAX_BUNDLE_BYTES = 32L * 1024 * 1024;

  private TlsTrust() {}

  public static Mode parse(String value) {
    if (value != null) {
      for (Mode mode : Mode.values()) {
        if (mode.value().equalsIgnoreCase(value.strip())) return mode;
      }
    }
    return Mode.SYSTEM;
  }

  public static Mode configured() {
    return parse(System.getenv(ENVIRONMENT_KEY));
  }

  public static HttpClient.Builder httpClient(Mode mode) {
    return HttpClient.newBuilder().sslContext(context(mode));
  }

  public static void configure(HttpsURLConnection connection, Mode mode) {
    connection.setSSLSocketFactory(context(mode).getSocketFactory());
    if (mode == Mode.INSECURE) connection.setHostnameVerifier((host, session) -> true);
  }

  public static HttpClientOptions configure(HttpClientOptions options, Mode mode) {
    if (mode == Mode.INSECURE) return options.setTrustAll(true).setVerifyHost(false);
    return options.setTrustOptions(TrustOptions.wrap(factory(mode))).setVerifyHost(true);
  }

  public static boolean isCertificateFailure(Throwable failure) {
    for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
      if (cause instanceof CertificateException || cause instanceof SSLPeerUnverifiedException) return true;
    }
    return false;
  }

  private static SSLContext context(Mode mode) {
    return switch (mode) {
      case SYSTEM -> SystemTrust.CONTEXT;
      case BUNDLED -> BundledTrust.CONTEXT;
      case INSECURE -> InsecureTrust.CONTEXT;
    };
  }

  private static TrustManagerFactory factory(Mode mode) {
    return mode == Mode.BUNDLED ? BundledTrust.FACTORY : SystemTrust.FACTORY;
  }

  private static final class BundledTrust {
    static final TrustManagerFactory FACTORY = bundledFactory();
    static final SSLContext CONTEXT = initialize(FACTORY.getTrustManagers());

    private static TrustManagerFactory bundledFactory() {
      try {
        var file = Path.of(System.getProperty("java.home"), "lib", "security", "cacerts");
        return buildFactory(KeyStore.getInstance(file.toFile(), "changeit".toCharArray()));
      } catch (GeneralSecurityException | IOException unavailable) {
        throw new IllegalStateException("Could not read HiCT's built-in certificates", unavailable);
      }
    }
  }

  private static final class SystemTrust {
    static final TrustManagerFactory FACTORY = systemFactory();
    static final SSLContext CONTEXT = initialize(FACTORY.getTrustManagers());

    private static TrustManagerFactory systemFactory() {
      var bundled = BundledTrust.FACTORY;
      var roots = new LinkedHashSet<Certificate>();
      String os = System.getProperty("os.name", "").toLowerCase(Locale.ROOT);
      if (os.startsWith("windows")) {
        addKeyStore(roots, "Windows-ROOT");
        addKeyStore(roots, "Windows-ROOT-LOCALMACHINE");
      } else if (os.contains("mac") || os.contains("darwin")) {
        addKeyStore(roots, "KeychainStore");
        readMacKeychain(roots, "/Library/Keychains/System.keychain");
        readMacKeychain(roots, "/System/Library/Keychains/SystemRootCertificates.keychain");
      } else {
        readLinuxRoots(roots, System.getenv());
      }
      if (roots.isEmpty()) {
        LOG.warning("Could not read system certificates. HiCT is using its built-in certificates.");
      }
      // A JVM-level trust store is an explicit local override in System mode.
      if (System.getProperty("javax.net.ssl.trustStore") != null) {
        try {
          for (TrustManager manager : buildFactory(null).getTrustManagers()) {
            if (manager instanceof X509TrustManager trust) roots.addAll(List.of(trust.getAcceptedIssuers()));
          }
        } catch (GeneralSecurityException | RuntimeException unavailable) {
          LOG.fine("Could not read the configured Java trust store: " + unavailable);
        }
      }
      if (!roots.isEmpty()) {
        try {
          var store = KeyStore.getInstance(KeyStore.getDefaultType());
          store.load(null, null);
          for (var manager : bundled.getTrustManagers()) {
            if (manager instanceof X509TrustManager trust) roots.addAll(List.of(trust.getAcceptedIssuers()));
          }
          int index = 0;
          for (var root : roots) store.setCertificateEntry("ca-" + index++, root);
          return buildFactory(store);
        } catch (GeneralSecurityException | IOException unavailable) {
          LOG.warning("Could not initialise system certificates. HiCT is using its built-in certificates.");
        }
      }
      return bundled;
    }
  }

  private static final class InsecureTrust {
    static final SSLContext CONTEXT = initialize(new TrustManager[]{ new X509ExtendedTrustManager() {
      @Override public void checkClientTrusted(X509Certificate[] chain, String authType) {}
      @Override public void checkClientTrusted(X509Certificate[] chain, String authType, Socket socket) {}
      @Override public void checkClientTrusted(X509Certificate[] chain, String authType, javax.net.ssl.SSLEngine engine) {}
      @Override public void checkServerTrusted(X509Certificate[] chain, String authType) {}
      @Override public void checkServerTrusted(X509Certificate[] chain, String authType, Socket socket) {}
      @Override public void checkServerTrusted(X509Certificate[] chain, String authType, javax.net.ssl.SSLEngine engine) {}
      @Override public X509Certificate[] getAcceptedIssuers() { return new X509Certificate[0]; }
    } });
  }

  private static TrustManagerFactory buildFactory(KeyStore store) throws GeneralSecurityException {
    var factory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
    factory.init(store);
    return factory;
  }

  private static SSLContext initialize(TrustManager[] managers) {
    try {
      var context = SSLContext.getInstance("TLS");
      context.init(null, managers, null);
      return context;
    } catch (GeneralSecurityException failure) {
      throw new IllegalStateException("Could not initialise TLS certificates", failure);
    }
  }

  private static void addKeyStore(Set<Certificate> roots, String name) {
    try {
      var store = KeyStore.getInstance(name);
      store.load(null, null);
      for (var aliases = store.aliases(); aliases.hasMoreElements();) {
        var alias = aliases.nextElement();
        if (store.isCertificateEntry(alias) && store.getCertificate(alias) instanceof X509Certificate root) {
          roots.add(root);
        }
      }
    } catch (GeneralSecurityException | IOException unavailable) {
      LOG.fine("Could not read " + name + ": " + unavailable);
    }
  }

  private static void readLinuxRoots(Set<Certificate> roots, Map<String, String> env) {
    var file = env.get("SSL_CERT_FILE");
    if (file != null && !file.isBlank()) readBundle(roots, file);
    var dirs = env.get("SSL_CERT_DIR");
    if (dirs != null && !dirs.isBlank()) {
      for (var directory : dirs.split(java.io.File.pathSeparator)) {
        if (directory.isBlank()) continue;
        try (var entries = Files.list(Path.of(directory))) {
          entries.forEach(path -> readBundle(roots, path.toString()));
        } catch (IOException | RuntimeException unavailable) {
          LOG.fine("Could not read a certificate directory: " + unavailable);
        }
      }
    }
    for (var bundled : LINUX_BUNDLES) readBundle(roots, bundled.toString());
  }

  private static void readMacKeychain(Set<Certificate> roots, String keychain) {
    Path output = null;
    try {
      output = Files.createTempFile("hict-system-ca-", ".pem");
      var process = new ProcessBuilder("/usr/bin/security", "find-certificate", "-a", "-p", keychain)
        .redirectOutput(output.toFile()).redirectError(ProcessBuilder.Redirect.DISCARD).start();
      try {
        if (process.waitFor(5, TimeUnit.SECONDS) && process.exitValue() == 0) readBundle(roots, output.toString());
      } finally {
        if (process.isAlive()) process.destroyForcibly();
      }
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
    } catch (IOException unavailable) {
      LOG.fine("Could not read a system keychain: " + unavailable);
    } finally {
      if (output != null) {
        try {
          Files.deleteIfExists(output);
        } catch (IOException unavailable) {
          LOG.fine("Could not remove the certificate probe output: " + unavailable);
        }
      }
    }
  }

  private static void readBundle(Set<Certificate> roots, String value) {
    try {
      var file = Path.of(value);
      if (!Files.isRegularFile(file) || Files.size(file) > MAX_BUNDLE_BYTES) return;
      try (var input = new java.io.BufferedInputStream(Files.newInputStream(file))) {
        roots.addAll(CertificateFactory.getInstance("X.509").generateCertificates(input));
      }
    } catch (GeneralSecurityException | IOException | RuntimeException unavailable) {
      LOG.fine("Could not use the certificate bundle: " + unavailable);
    }
  }
}
