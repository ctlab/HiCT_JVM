import io.vertx.core.Vertx;
import io.vertx.core.http.HttpClientOptions;
import io.vertx.core.http.HttpMethod;
import ru.itmo.ctlab.hict.hict_server.network.TlsTrust;

import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.concurrent.TimeUnit;

/** Exercise both outbound TLS implementations in a fresh process for each store mode. */
class TlsTrustProbe {
  public static void main(String[] args) throws Exception {
    var uri = URI.create(args[0]);
    var mode = TlsTrust.parse(args[1]);
    boolean expected = Boolean.parseBoolean(args[2]);
    try (var client = TlsTrust.httpClient(mode).connectTimeout(Duration.ofSeconds(5)).build()) {
      check("JDK", expected, () -> client.send(HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(5)).build(),
        HttpResponse.BodyHandlers.discarding()).statusCode());
    }
    var vertx = Vertx.vertx();
    var client = vertx.createHttpClient(TlsTrust.configure(new HttpClientOptions()
      .setConnectTimeout(5000).setDefaultHost(uri.getHost()).setDefaultPort(uri.getPort()).setSsl(true), mode));
    try {
      check("Vert.x", expected, () -> client.request(HttpMethod.GET, "/")
        .compose(request -> request.send()).map(response -> response.statusCode())
        .toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS));
    } finally {
      client.close();
      vertx.close().toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
    }
    System.out.printf("%s verified status %s%n", mode.value(), expected);
  }

  private static void check(String client, boolean expected, CheckedRequest request) throws Exception {
    int status;
    try {
      status = request.status();
    } catch (Exception failure) {
      if (!expected && TlsTrust.isCertificateFailure(failure)) return;
      throw failure;
    }
    if (!expected || status != 200) throw new AssertionError(client + " received HTTP " + status);
  }

  @FunctionalInterface
  interface CheckedRequest {
    int status() throws Exception;
  }
}
