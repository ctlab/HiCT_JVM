package ru.itmo.ctlab.hict.hict_server.launcher.update;

import ru.itmo.ctlab.hict.hict_server.network.TlsTrust;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpHeaders;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;

final class GitHubUpdateTransport {
  static final String REPOSITORY = "https://github.com/ctlab/HiCT_JVM";
  static final URI RELEASES = URI.create(REPOSITORY + "/releases");
  static final URI RELEASE_LIST = URI.create("https://api.github.com/repos/ctlab/HiCT_JVM/releases?per_page=20");
  private static final Set<String> HOSTS = Set.of("github.com", "objects.githubusercontent.com",
    "release-assets.githubusercontent.com");
  private static final Set<Integer> REDIRECTS = Set.of(301, 302, 303, 307, 308);
  private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(10);
  private static final java.util.concurrent.ScheduledExecutorService DEADLINES =
    Executors.newSingleThreadScheduledExecutor(Thread.ofPlatform().daemon().name("hict-update-deadline").factory());

  static final class ResponseError extends IOException {
    final int status;
    final HttpHeaders headers;

    ResponseError(int status, HttpHeaders headers) {
      super("GitHub returned HTTP " + status);
      this.status = status;
      this.headers = headers;
    }
  }

  @FunctionalInterface
  interface Reader<T> {
    T read(InputStream input, long contentLength) throws IOException;
  }

  private final HttpClient client;
  private final Predicate<URI> hosts;
  private final String userAgent;

  GitHubUpdateTransport(String version, TlsTrust.Mode trust) {
    this(TlsTrust.httpClient(trust).connectTimeout(CONNECT_TIMEOUT).followRedirects(HttpClient.Redirect.NEVER).build(),
      GitHubUpdateTransport::isGitHubHost, version);
  }

  GitHubUpdateTransport(HttpClient client, Predicate<URI> hosts, String version) {
    if (client.followRedirects() != HttpClient.Redirect.NEVER || client.cookieHandler().isPresent()) {
      throw new IllegalArgumentException("Update requests require manual redirects and no cookie store");
    }
    this.client = client;
    this.hosts = hosts;
    this.userAgent = "HiCT-Launcher/" + version;
  }

  static URI download(String tag, String name) {
    if (!ManifestVerifier.TAG.matcher(tag).matches() || !name.matches("[A-Za-z0-9][A-Za-z0-9._+-]{0,239}")) {
      throw new IllegalArgumentException("Unsafe GitHub release tag or asset");
    }
    return URI.create(REPOSITORY + "/releases/download/" + tag + "/" + name);
  }

  static boolean isGitHubHost(URI uri) {
    return (uri.getPort() == -1 || uri.getPort() == 443) && uri.getHost() != null
      && (HOSTS.contains(uri.getHost()) || "api.github.com".equals(uri.getHost()));
  }

  byte[] metadata(URI uri, int limit, Duration timeout) throws IOException, InterruptedException {
    return read(uri, timeout, (input, size) -> {
      if (size > limit) throw new IOException("Update information exceeds its size limit");
      byte[] bytes = input.readNBytes(limit + 1);
      if (bytes.length > limit) throw new IOException("Update information exceeds its size limit");
      return bytes;
    });
  }

  <T> T read(URI uri, Duration timeout, Reader<T> reader) throws IOException, InterruptedException {
    long deadline = System.nanoTime() + timeout.toNanos();
    for (int redirects = 0; redirects <= 5; redirects++) {
      if (!"https".equals(uri.getScheme()) || uri.getRawUserInfo() != null || uri.getFragment() != null
        || !hosts.test(uri)) {
        throw new IOException("The update redirected outside GitHub HTTPS");
      }
      var request = HttpRequest.newBuilder(uri).timeout(remaining(deadline))
        .header("User-Agent", userAgent).GET().build();
      HttpResponse<InputStream> response = client.send(request, HttpResponse.BodyHandlers.ofInputStream());
      try (var input = response.body()) {
        int status = response.statusCode();
        if (REDIRECTS.contains(status)) {
          if (redirects == 5) throw new IOException("Too many GitHub redirects");
          String location = response.headers().firstValue("Location")
            .orElseThrow(() -> new IOException("The update redirect is missing its destination"));
          try {
            uri = uri.resolve(location);
          } catch (IllegalArgumentException invalid) {
            throw new IOException("Invalid update redirect", invalid);
          }
          continue;
        }
        if (status != 200) throw new ResponseError(status, response.headers());
        // With ofInputStream the request timeout ends at the headers. Close
        // the body at the deadline so a peer cannot keep the reader blocked.
        var expired = new AtomicBoolean();
        var stop = DEADLINES.schedule(() -> {
          expired.set(true);
          try {
            input.close();
          } catch (IOException ignored) {
            // The reader or finally block handles a stream that already closed.
          }
        }, remaining(deadline).toNanos(), TimeUnit.NANOSECONDS);
        try {
          T value = reader.read(input, response.headers().firstValueAsLong("Content-Length").orElse(-1L));
          if (expired.get()) throw new HttpTimeoutException("The HiCT update request timed out");
          return value;
        } catch (IOException failure) {
          if (expired.get()) throw new HttpTimeoutException("The HiCT update request timed out");
          throw failure;
        } finally {
          stop.cancel(false);
        }
      }
    }
    throw new IOException("Too many GitHub redirects");
  }

  private static Duration remaining(long deadline) throws HttpTimeoutException {
    long nanos = deadline - System.nanoTime();
    if (nanos <= 0) throw new HttpTimeoutException("The HiCT update request timed out");
    return Duration.ofNanos(nanos);
  }
}
