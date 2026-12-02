package ru.itmo.ctlab.hict.hict_server.launcher.update;

import ru.itmo.ctlab.hict.hict_server.network.TlsTrust;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.net.ConnectException;
import java.net.NoRouteToHostException;
import java.net.UnknownHostException;
import java.net.http.HttpTimeoutException;
import java.nio.channels.UnresolvedAddressException;
import java.security.GeneralSecurityException;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import javax.net.ssl.SSLException;

import static ru.itmo.ctlab.hict.hict_server.launcher.update.UpdateClient.State.*;

final class UpdateCheckFailure {
  static final String KEYRING_MESSAGE =
    "This HiCT build can't verify its update keys. Download the latest version from the HiCT releases page.";
  private static final DateTimeFormatter RESET_TIME =
    DateTimeFormatter.ofPattern("HH:mm").withZone(ZoneId.systemDefault());

  private UpdateCheckFailure() {}

  static UpdateClient.Check classify(Throwable failure) {
    var details = new StringWriter();
    failure.printStackTrace(new PrintWriter(details));
    if (cause(failure, SSLException.class) != null) {
      return new UpdateClient.Check(TLS_FAILURE, null, details.toString(), null,
        "A secure connection to GitHub was blocked. Antivirus HTTPS scanning or a proxy may be interfering.",
        TlsTrust.isCertificateFailure(failure));
    }
    if (cause(failure, GeneralSecurityException.class) != null) {
      return result(KEYRING_INVALID, KEYRING_MESSAGE, details);
    }
    if (cause(failure, HttpTimeoutException.class) != null || cause(failure, java.net.SocketTimeoutException.class) != null) {
      return result(TIMED_OUT, "The update check timed out. Try again.", details);
    }
    if (cause(failure, ConnectException.class) != null || cause(failure, UnknownHostException.class) != null
      || cause(failure, NoRouteToHostException.class) != null || cause(failure, UnresolvedAddressException.class) != null) {
      return result(OFFLINE, "You're offline", details);
    }
    var response = cause(failure, GitHubUpdateTransport.ResponseError.class);
    if (response != null) {
      if ((response.status == 403 || response.status == 429)
        && response.headers.firstValue("X-RateLimit-Remaining").filter("0"::equals).isPresent()) {
        String suffix;
        try {
          var reset = response.headers.firstValueAsLong("X-RateLimit-Reset");
          suffix = reset.isPresent() ? " Try again after " + RESET_TIME.format(Instant.ofEpochSecond(reset.getAsLong())) + "." : "";
        } catch (java.time.DateTimeException | NumberFormatException invalid) {
          suffix = "";
        }
        return result(RATE_LIMITED, "GitHub's limit for update checks was reached." + suffix, details);
      }
      if (response.status >= 500 && response.status <= 599) {
        return result(GITHUB_UNAVAILABLE, "GitHub is having problems", details);
      }
    }
    return result(CHECK_FAILED, "Couldn't check for updates. Copy details for more information.", details);
  }

  private static <T extends Throwable> T cause(Throwable failure, Class<T> type) {
    for (Throwable current = failure; current != null; current = current.getCause()) {
      if (type.isInstance(current)) return type.cast(current);
    }
    return null;
  }

  private static UpdateClient.Check result(UpdateClient.State state, String message, StringWriter details) {
    return new UpdateClient.Check(state, null, details.toString(), null, message);
  }
}
