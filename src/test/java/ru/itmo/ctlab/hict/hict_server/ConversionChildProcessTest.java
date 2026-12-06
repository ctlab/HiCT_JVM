package ru.itmo.ctlab.hict.hict_server;

import io.vertx.core.json.JsonObject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import ru.itmo.ctlab.hict.fixtures.ReinforcementHdf5Fixture;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.ChunkedFile;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.MatrixQueries;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.resolution.ResolutionDescriptor;

import javax.tools.ToolProvider;
import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

import static org.junit.jupiter.api.Assertions.*;

@Isolated("The child classpath and import memory budget are scoped to these tests")
class ConversionChildProcessTest {
  private static final String BUDGET = "hict.import.maxMemoryBytes";
  private static final String MARKER = "CV1_WORKER ";
  private static final Set<String> TERMINAL = Set.of("finished", "cancelled", "failed");
  @TempDir Path temp;
  private final ApiHttpIntegrationTest api = new ApiHttpIntegrationTest();
  private final String originalClassPath = System.getProperty("java.class.path");
  private final String originalBudget = System.getProperty(BUDGET);
  private String jobId;
  private volatile boolean blockCleanup;

  @BeforeEach
  void start() throws Exception {
    System.setProperty(BUDGET, Long.toString(256L << 20));
    api.tempDataDir = Files.createDirectory(temp.resolve("data with spaces"));
    api.conversionHandlers = v -> new ru.itmo.ctlab.hict.hict_server.handlers.conversion.LockedScratchConversionHandler(v,
      () -> blockCleanup && Files.isRegularFile(api.tempDataDir.resolve("result.hict.hdf5")),
      () -> blockCleanup);
    api.startValidationServer();
  }

  @AfterEach
  void stop() throws Exception {
    try {
      if (jobId != null) {
        var job = new JsonObject(api.get("/convert/jobs/" + jobId).body());
        if (!TERMINAL.contains(job.getString("status"))) {
          api.post("/convert/jobs/" + jobId + "/stop", "{}");
          await(j -> TERMINAL.contains(j.getString("status")), 10);
        }
      }
    } finally {
      System.setProperty("java.class.path", originalClassPath);
      if (originalBudget == null) System.clearProperty(BUDGET);
      else System.setProperty(BUDGET, originalBudget);
      api.tearDown();
    }
  }

  @Test
  void serverJobMatchesInProcessConversion() throws Exception {
    var reference = ReinforcementHdf5Fixture.create(api.tempDataDir, "input", List.of(4L, 10L));
    final long requestedMemory = 512L << 20;
    submit("input.mcool", requestedMemory);
    var job = await(j -> TERMINAL.contains(j.getString("status")), 30);
    assertEquals("finished", job.getString("status"), job.encode());
    assertEquals("input.mcool", job.getString("sourceFilename"));
    assertEquals("result.hict.hdf5", job.getString("outputFilename"));
    assertEquals("mcool-to-hict", job.getString("direction"));
    assertEquals(1.0, job.getDouble("overallProgress"));
    final var resources = job.getJsonObject("resources");
    assertNotNull(resources, job.encode());
    assertEquals(1, resources.getInteger("threads"));
    assertEquals(requestedMemory, resources.getLong("memoryBudgetBytes"));
    assertTrue(resources.getLong("reservedMemoryBytes") >= 0);
    assertTrue(job.getJsonArray("logs").stream().anyMatch(s -> s.toString().matches(".*Overall progress: [1-9][0-9]*% .*")));
    assertTrue(job.getJsonArray("logs").stream().anyMatch(s -> s.toString().contains("Resolution 4 write: 100%")));
    var output = api.tempDataDir.resolve("result.hict.hdf5");
    try (var expected = new ChunkedFile(new ChunkedFile.ChunkedFileOptions(reference, 1, 2));
         var actual = new ChunkedFile(new ChunkedFile.ChunkedFileOptions(output, 1, 2))) {
      assertArrayEquals(expected.getResolutions(), actual.getResolutions());
      assertEquals(expected.getAgpProcessor().getAssemblyAGPRecords(), actual.getAgpProcessor().getAssemblyAGPRecords());
      for (long resolution : List.of(4L, 10L)) {
        var expectedCounts = fixtureCounts(expected, resolution);
        var actualCounts = fixtureCounts(actual, resolution);
        assertEquals(expectedCounts.length, actualCounts.length);
        for (int row = 0; row < expectedCounts.length; row++) {
          assertArrayEquals(expectedCounts[row], actualCounts[row], resolution + " bp, row " + row);
        }
      }
    }
    var python = System.getenv("HICT_TEST_HDF5_PYTHON");
    if (python != null && !python.isBlank()) {
      var check = new ProcessBuilder(python, "scripts/bench/h5_equivalence.py", reference.toString(), output.toString())
        .redirectErrorStream(true).redirectOutput(temp.resolve("strict-check.txt").toFile()).start();
      try {
        assertTrue(check.waitFor(20, TimeUnit.SECONDS), "HDF5 checker timed out");
        assertEquals(0, check.exitValue(), Files.readString(temp.resolve("strict-check.txt")));
      } finally {
        if (check.isAlive()) check.destroyForcibly();
      }
    }
  }

  @Test
  void lockedScratchDoesNotDiscardPublishedOutput() throws Exception {
    blockCleanup = true;
    ReinforcementHdf5Fixture.create(api.tempDataDir, "input", List.of(4L, 10L));
    submit("input.mcool");
    var job = await(j -> TERMINAL.contains(j.getString("status")), 30);
    assertEquals("finished", job.getString("status"), job.encode());
    assertTrue(Files.isRegularFile(api.tempDataDir.resolve("result.hict.hdf5")));
    assertTrue(job.getJsonArray("logs").stream().anyMatch(line ->
      line.toString().contains("Cleanup will retry in the background")), job.encode());
  }

  private static long[][] fixtureCounts(ChunkedFile file, long resolution) {
    long bins = Math.ceilDiv(ReinforcementHdf5Fixture.LENGTH, resolution);
    var level = ResolutionDescriptor.fromBpResolution(resolution, file);
    var matrix = file.getMatrixQueries().getSubmatrix(level, 0, 0, bins, bins, false).matrix();
    return assertInstanceOf(MatrixQueries.LongMatrix.class, matrix).values();
  }

  @Test
  void childCrashFailsTheJobAndPreservesTheServer() throws Exception {
    var probe = startFault("crash.mcool");
    var worker = ownedProcess(probe.getLong("worker"), ProcessHandle.current());
    assertTrue(worker.destroyForcibly());
    var job = await(j -> TERMINAL.contains(j.getString("status")), 10);
    assertEquals("failed", job.getString("status"), job.encode());
    assertTrue(job.getString("error").matches(
      ".+\\RTechnical detail: exit code -?\\d+, peak memory (?:unavailable|[\\d,]+ bytes), log .+"), job.encode());
    assertFalse(worker.isAlive());
    assertUnpublished(probe);
    awaitScratchRemoval(probe);
    assertEquals(200, api.get("/convert/jobs").statusCode());
  }

  @Test
  void cancellationRemovesTheWorkerDescendantAndPartialOutputWithinFiveSeconds() throws Exception {
    var probe = startFault("cancel.mcool");
    var worker = ownedProcess(probe.getLong("worker"), ProcessHandle.current());
    var tool = ownedProcess(probe.getLong("tool"), worker);
    try {
      var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
      var response = api.post("/convert/jobs/" + jobId + "/stop", "{}");
      assertEquals(200, response.statusCode(), response.body());
      assertEquals("cancelling", new JsonObject(response.body()).getString("status"));
      var job = awaitUntil(j -> TERMINAL.contains(j.getString("status")), deadline);
      assertEquals("cancelled", job.getString("status"), job.encode());
      for (var handle : List.of(worker, tool)) {
        if (handle.isAlive()) handle.onExit().get(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
        assertFalse(handle.isAlive(), "Surviving process " + handle.pid());
      }
      assertUnpublished(probe);
      assertTrue(System.nanoTime() <= deadline, "Cancellation exceeded five seconds");
      awaitScratchRemoval(probe);
    } finally {
      if (tool.isAlive()) tool.destroyForcibly();
      if (worker.isAlive()) worker.destroyForcibly();
    }
  }

  private JsonObject startFault(String filename) throws Exception {
    var source = temp.resolve("McoolToHictConverter.java");
    try (var input = getClass().getResourceAsStream("/conversion-fault/McoolToHictConverter.java")) {
      assertNotNull(input);
      Files.copy(input, source);
    }
    var classes = Files.createDirectory(temp.resolve("fault classes"));
    assertEquals(0, ToolProvider.getSystemJavaCompiler().run(null, null, null, "-proc:none",
      "-cp", originalClassPath, "-d", classes.toString(), source.toString()));
    System.setProperty("java.class.path", classes + File.pathSeparator + originalClassPath);
    Files.writeString(api.tempDataDir.resolve(filename), "fault fixture");
    submit(filename);
    var job = await(j -> j.getJsonArray("logs").stream().anyMatch(line -> line.toString().contains(MARKER)), 30);
    var line = job.getJsonArray("logs").stream().map(Object::toString).filter(s -> s.contains(MARKER)).findFirst().orElseThrow();
    var probe = new JsonObject(line.substring(line.indexOf(MARKER) + MARKER.length()));
    assertEquals("1", probe.getString("child"));
    assertTrue(Files.isSameFile(Path.of(probe.getString("java")), Path.of(ProcessHandle.current().info().command().orElseThrow())));
    assertTrue(probe.getJsonArray("vmArgs").contains("-Xmx" + (1024L << 20)), probe.encode());
    assertEquals(.25, job.getDouble("overallProgress"));
    assertEquals("incomplete", Files.readString(Path.of(probe.getString("staged"))));
    assertFalse(Files.exists(api.tempDataDir.resolve("result.hict.hdf5")));
    return probe;
  }

  private static ProcessHandle ownedProcess(long pid, ProcessHandle parent) {
    return parent.children().filter(p -> p.pid() == pid && p.isAlive()).findFirst().orElseThrow();
  }

  private void assertUnpublished(JsonObject probe) {
    assertFalse(Files.exists(api.tempDataDir.resolve("result.hict.hdf5")));
    assertFalse(Files.exists(Path.of(probe.getString("staged")).getParent()));
  }

  private static void awaitScratchRemoval(JsonObject probe) throws InterruptedException {
    var scratch = Path.of(probe.getString("scratch"));
    var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(65);
    while (Files.exists(scratch) && System.nanoTime() < deadline) {
      Thread.sleep(100);
    }
    assertFalse(Files.exists(scratch), "Retired scratch should be removed: " + scratch);
  }

  private void submit(String filename) throws Exception {
    submit(filename, null);
  }

  private void submit(String filename, Long memoryLimitBytes) throws Exception {
    var request = new JsonObject().put("filename", filename).put("outputFilename", "result.hict.hdf5")
      .put("resolutions", "4,10").put("chunkSize", 64).put("compression", 1).put("parallelism", 1)
      .put("exportMode", "internal").put("buildResolutionPyramid", false).put("balanceInputCoolers", false);
    if (memoryLimitBytes != null) {
      request.put("memoryLimitBytes", memoryLimitBytes);
    }
    var response = api.post("/convert/jobs", request.encode());
    assertEquals(200, response.statusCode(), response.body());
    var body = new JsonObject(response.body());
    assertEquals("submitted", body.getString("status"));
    jobId = body.getString("jobId");
    assertNotNull(jobId);
  }

  private JsonObject await(Predicate<JsonObject> condition, int seconds) throws Exception {
    return awaitUntil(condition, System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds));
  }

  private JsonObject awaitUntil(Predicate<JsonObject> condition, long deadline) throws Exception {
    JsonObject job;
    do {
      var response = api.get("/convert/jobs/" + jobId);
      assertEquals(200, response.statusCode(), response.body());
      job = new JsonObject(response.body());
      if (condition.test(job)) return job;
      if (TERMINAL.contains(job.getString("status"))) break;
      Thread.sleep(20);
    } while (System.nanoTime() < deadline);
    return fail("Unexpected conversion state: " + job.encode());
  }
}
