package ru.itmo.ctlab.hict.hict_server.handlers.conversion;

import io.vertx.core.Vertx;
import ru.itmo.ctlab.hict.hict_server.jobs.JobArtifacts;

import java.nio.file.AccessDeniedException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertTrue;

public final class LockedScratchConversionHandler extends ConversionHandlersHolder {
  private final BooleanSupplier published;
  private final BooleanSupplier inject;

  public LockedScratchConversionHandler(Vertx vertx, BooleanSupplier published, BooleanSupplier inject) {
    super(vertx);
    this.published = published;
    this.inject = inject;
  }

  @Override
  ConversionScratch createScratch(Consumer<String> logger) {
    var firstAttempt = new AtomicBoolean(true);
    return new ConversionScratch(logger, path -> {
      if (inject.getAsBoolean() && firstAttempt.getAndSet(false)) {
        assertTrue(published.getAsBoolean(), "The map must be published before scratch cleanup");
        throw new AccessDeniedException(path.resolve("hict_native_avx512.dll").toString());
      }
      JobArtifacts.remove(path);
    });
  }
}
