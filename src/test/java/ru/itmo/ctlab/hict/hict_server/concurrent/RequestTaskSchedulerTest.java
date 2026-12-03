package ru.itmo.ctlab.hict.hict_server.concurrent;

import io.vertx.core.Vertx;
import io.vertx.ext.web.Router;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;
import static ru.itmo.ctlab.hict.hict_server.concurrent.RequestTaskScheduler.*;

class RequestTaskSchedulerTest {
  private final Vertx vertx = Vertx.vertx();
  private final RequestTaskScheduler scheduler = new RequestTaskScheduler(vertx,
    new SchedulerConfig(10, 1, 30, Map.of()));
  private final CountDownLatch release = new CountDownLatch(1);
  private final CountDownLatch active = new CountDownLatch(2);
  private final AtomicInteger queuedCalls = new AtomicInteger();
  private final AtomicInteger cancelledResponses = new AtomicInteger();
  private final AtomicInteger successfulResponses = new AtomicInteger();
  private final HttpClient client = HttpClient.newHttpClient();
  private int port;

  @AfterEach
  void close() throws Exception {
    release.countDown();
    scheduler.close();
    vertx.close().toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
    client.close();
  }

  private void start() throws Exception {
    var router = Router.router(vertx);
    router.get("/:kind").handler(ctx -> scheduler.submit(ctx, RequestPriority.TILE,
      CancellationDomain.TILE, () -> {
        if (ctx.pathParam("kind").equals("block")) {
          active.countDown();
          // Deliberately model a native call that cannot be interrupted safely.
          while (release.getCount() != 0) {
            try { release.await(); } catch (InterruptedException ignored) { }
          }
        } else if (ctx.pathParam("kind").equals("fail")) {
          throw new IllegalStateException("expected failure");
        } else queuedCalls.incrementAndGet();
        return "ready";
      }, value -> {
        successfulResponses.incrementAndGet();
        ctx.response().end(value);
      }, () -> {
        cancelledResponses.incrementAndGet();
        ctx.response().setStatusCode(409).end("cancelled");
      }));
    var server = vertx.createHttpServer().requestHandler(router).listen(0)
      .toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
    port = server.actualPort();
  }

  private CompletableFuture<HttpResponse<String>> request(String kind) {
    return client.sendAsync(HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+port+"/"+kind))
      .timeout(Duration.ofSeconds(8)).build(), HttpResponse.BodyHandlers.ofString());
  }

  private void until(BooleanSupplier ready) throws Exception {
    long deadline = System.nanoTime()+TimeUnit.SECONDS.toNanos(3);
    while (!ready.getAsBoolean() && System.nanoTime()<deadline) Thread.sleep(2);
    assertTrue(ready.getAsBoolean(), "Timed out waiting for scheduler state");
  }

  private java.util.List<CompletableFuture<HttpResponse<String>>> startBlockingRequests() throws Exception {
    start();
    var first = request("block");
    // The pool has two prestarted workers but only one queue slot. Submitting
    // both requests before a worker dequeues the first can legitimately reject
    // the second. Establish the running state before testing cancellation.
    until(() -> active.getCount() == 1);
    var second = request("block");
    assertTrue(active.await(3, TimeUnit.SECONDS));
    return java.util.List.of(first, second);
  }

  @Test
  void autosaveSkipsAnActiveAssemblyCommand() throws Exception {
    var started = new CountDownLatch(1);
    var router = Router.router(vertx);
    router.post("/edit").handler(ctx -> scheduler.submit(ctx, RequestPriority.ASSEMBLY, null, () -> {
      started.countDown();
      return release.await(3, TimeUnit.SECONDS);
    }, ctx::json));
    var server = vertx.createHttpServer().requestHandler(router).listen(0, "127.0.0.1")
      .toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
    var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + server.actualPort() + "/edit"))
      .POST(HttpRequest.BodyPublishers.noBody()).build();
    var edit = client.sendAsync(request, HttpResponse.BodyHandlers.ofString());
    assertTrue(started.await(3, TimeUnit.SECONDS));
    var calls = new AtomicInteger();
    assertNull(scheduler.captureIdleAssembly(calls::incrementAndGet).get(1, TimeUnit.SECONDS));
    assertEquals(0, calls.get());
    release.countDown();
    assertEquals(200, edit.get(1, TimeUnit.SECONDS).statusCode());
    assertEquals(1, scheduler.captureIdleAssembly(calls::incrementAndGet).get(1, TimeUnit.SECONDS));
  }

  @Test
  void disconnectedQueuedExportsAreRemovedWithoutCancellingOtherExports() throws Exception {
    var router = Router.router(vertx);
    router.get("/:kind").handler(ctx -> scheduler.submit(ctx, RequestPriority.EXPORT,
      CancellationDomain.EXPORT, () -> {
        if (ctx.pathParam("kind").equals("block")) {
          active.countDown();
          release.await();
        } else queuedCalls.incrementAndGet();
        return "ready";
      }, value -> ctx.response().end(value)));
    var server = vertx.createHttpServer().requestHandler(router).listen(0)
      .toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    port = server.actualPort();
    var first = request("block");
    until(() -> active.getCount() == 1);
    var second = request("block");
    assertTrue(active.await(3, TimeUnit.SECONDS));
    try (var socket = new java.net.Socket("127.0.0.1", port)) {
      socket.getOutputStream().write("GET /queued HTTP/1.1\r\nHost: localhost\r\n\r\n"
        .getBytes(java.nio.charset.StandardCharsets.US_ASCII));
      socket.getOutputStream().flush();
      until(() -> scheduler.diagnosticsSnapshot().pools().get(RequestPriority.EXPORT).queueSize() == 1);
    }
    until(() -> scheduler.diagnosticsSnapshot().pools().get(RequestPriority.EXPORT).queueSize() == 0);
    assertEquals(0, queuedCalls.get());
    assertEquals(2, scheduler.diagnosticsSnapshot().pools().get(RequestPriority.EXPORT).activeCount());
    release.countDown();
    assertEquals(200, first.get(3, TimeUnit.SECONDS).statusCode());
    assertEquals(200, second.get(3, TimeUnit.SECONDS).statusCode());
    assertEquals(0, queuedCalls.get());
  }

  @Test
  void anExportSubmittedAfterItsClientDisconnectedNeverRuns() throws Exception {
    var submitted = new CountDownLatch(1);
    var router = Router.router(vertx);
    router.get("/late").handler(ctx -> ctx.response().closeHandler(ignored -> {
      assertTrue(ctx.response().closed());
      scheduler.submit(ctx, RequestPriority.EXPORT, CancellationDomain.EXPORT,
        () -> { queuedCalls.incrementAndGet(); return "obsolete"; }, value -> ctx.response().end(value));
      submitted.countDown();
    }));
    router.get("/health").handler(ctx -> scheduler.submit(ctx, RequestPriority.EXPORT,
      CancellationDomain.EXPORT, () -> "ready", value -> ctx.response().end(value)));
    var server = vertx.createHttpServer().requestHandler(router).listen(0)
      .toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    port = server.actualPort();
    try (var socket = new java.net.Socket("127.0.0.1", port)) {
      socket.getOutputStream().write("GET /late HTTP/1.1\r\nHost: localhost\r\n\r\n"
        .getBytes(java.nio.charset.StandardCharsets.US_ASCII));
      socket.getOutputStream().flush();
    }
    assertTrue(submitted.await(3, TimeUnit.SECONDS));
    assertEquals(200, request("health").get(3, TimeUnit.SECONDS).statusCode());
    assertEquals(0, queuedCalls.get());
  }

  @Test
  void assemblyCommandsCannotOverlapAndKeepFifoOrder() throws Exception {
    var calls = new java.util.concurrent.CopyOnWriteArrayList<String>();
    var entered = new CountDownLatch(1);
    var router = Router.router(vertx);
    router.get("/:kind").handler(ctx -> scheduler.submit(ctx, RequestPriority.ASSEMBLY, null, () -> {
      String kind = ctx.pathParam("kind"); calls.add(kind + "-start");
      if (kind.equals("first")) { entered.countDown(); release.await(5, TimeUnit.SECONDS); }
      calls.add(kind + "-end"); return kind;
    }, value -> ctx.response().end(value)));
    var server = vertx.createHttpServer().requestHandler(router).listen(0).toCompletionStage().toCompletableFuture().get(5,TimeUnit.SECONDS);
    port=server.actualPort();
    var first=request("first");assertTrue(entered.await(3,TimeUnit.SECONDS));var second=request("second");
    until(()->scheduler.diagnosticsSnapshot().pools().get(RequestPriority.ASSEMBLY).queueSize()==1);
    assertEquals(java.util.List.of("first-start"),calls);release.countDown();
    assertEquals(200,first.get(3,TimeUnit.SECONDS).statusCode());assertEquals(200,second.get(3,TimeUnit.SECONDS).statusCode());
    assertEquals(java.util.List.of("first-start","first-end","second-start","second-end"),calls);
  }

  @RepeatedTest(10)
  void queuedCancellationCompletesHttpWithoutRunningSupplier() throws Exception {
    var running=startBlockingRequests();var first=running.getFirst();var second=running.getLast();
    var queued=request("ready");
    until(()->scheduler.diagnosticsSnapshot().pools().get(RequestPriority.TILE).queueSize()==1);
    scheduler.bumpGeneration(CancellationDomain.TILE);
    assertEquals(409,queued.get(3,TimeUnit.SECONDS).statusCode());
    assertEquals(0,queuedCalls.get());
    assertEquals(409,first.get(3,TimeUnit.SECONDS).statusCode());
    assertEquals(409,second.get(3,TimeUnit.SECONDS).statusCode());
    assertEquals(3,cancelledResponses.get());
    release.countDown();
    until(()->scheduler.diagnosticsSnapshot().pools().get(RequestPriority.TILE).activeCount()==0);
    assertEquals(0,successfulResponses.get());
    assertEquals(0,scheduler.diagnosticsSnapshot().cancellationDomains().get(CancellationDomain.TILE).trackedTaskCount());
    assertEquals(200,request("ready").get(3,TimeUnit.SECONDS).statusCode());
  }

  @RepeatedTest(10)
  void runningCancellationCompletesBeforeUninterruptibleSupplierReturns() throws Exception {
    var running=startBlockingRequests();var first=running.getFirst();var second=running.getLast();
    scheduler.bumpGeneration(CancellationDomain.TILE);
    assertEquals(409,first.get(3,TimeUnit.SECONDS).statusCode());
    assertEquals(409,second.get(3,TimeUnit.SECONDS).statusCode());
    assertEquals(1,release.getCount());
    release.countDown();
    until(()->scheduler.diagnosticsSnapshot().pools().get(RequestPriority.TILE).activeCount()==0);
    assertEquals(2,cancelledResponses.get());
    assertEquals(0,successfulResponses.get());
  }

  @Test
  void normalSuccessAndFailureCompleteAndUnregister() throws Exception {
    start();assertEquals(200,request("ready").get(3,TimeUnit.SECONDS).statusCode());
    assertEquals(500,request("fail").get(3,TimeUnit.SECONDS).statusCode());
    assertEquals(1,successfulResponses.get());assertEquals(0,cancelledResponses.get());
    assertEquals(0,scheduler.diagnosticsSnapshot().cancellationDomains().get(CancellationDomain.TILE).trackedTaskCount());
  }

  @RepeatedTest(10)
  void saturatedQueueRespondsAndDoesNotLeakTracking() throws Exception {
    var running=startBlockingRequests();var first=running.getFirst();var second=running.getLast();
    var queued=request("ready");
    until(()->scheduler.diagnosticsSnapshot().pools().get(RequestPriority.TILE).queueSize()==1);
    assertEquals(503,request("ready").get(3,TimeUnit.SECONDS).statusCode());
    assertEquals(3,scheduler.diagnosticsSnapshot().cancellationDomains().get(CancellationDomain.TILE).trackedTaskCount());
    release.countDown();
    for(var response:java.util.List.of(first,second,queued))assertEquals(200,response.get(3,TimeUnit.SECONDS).statusCode());
    assertEquals(3,successfulResponses.get());
    assertEquals(0,scheduler.diagnosticsSnapshot().cancellationDomains().get(CancellationDomain.TILE).trackedTaskCount());
  }
}
