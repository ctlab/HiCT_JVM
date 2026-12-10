package ru.itmo.ctlab.hict.hict_server.workers;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.swing.SwingUtilities;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class WorkerProcessTest {
  @TempDir Path directory;

  @Test void resolvesWorkersFromTheCurrentRuntimeWhenTheProcessCommandIsMissing() throws Exception {
    final var home = Path.of(System.getProperty("java.home"));
    final var executable = WorkerProcess.javaExecutable(Optional.empty(), home);
    assertEquals(home.resolve("bin"), executable.getParent());
    assertTrue(Files.isExecutable(executable));
    assertEquals(executable, WorkerProcess.javaExecutable(Optional.of(executable.toString()), directory));
    var missing = assertThrows(IOException.class, () -> WorkerProcess.javaExecutable(Optional.empty(), directory));
    assertTrue(missing.getMessage().contains("running Java installation"));
  }

  @Test void reservationsQueueAndReleaseWithinTheHostBudget() throws Exception {
    final long mib = WorkerMemoryBudget.MIB;
    final var budget = new WorkerMemoryBudget(1024 * mib, 256 * mib, 192 * mib);
    final var waiting = new java.util.concurrent.CountDownLatch(1);
    try (var executor = Executors.newVirtualThreadPerTaskExecutor();
         var first = budget.acquire(Long.MAX_VALUE, () -> false, () -> fail("First worker should fit"))) {
      assertEquals(192 * mib, first.heapBytes());
      final var second = executor.submit(() -> {
        try (var reserved = budget.acquire(Long.MAX_VALUE, () -> false, waiting::countDown)) {
          return reserved.heapBytes();
        }
      });
      assertTrue(waiting.await(2, TimeUnit.SECONDS));
      assertFalse(second.isDone());
      first.close();
      assertEquals(192 * mib, second.get(2, TimeUnit.SECONDS));
    }
  }

  @Test void exhaustedWorkerReportsTheHeapAndLeavesTheCallerAlive() throws Exception {
    final long heap = 48 * WorkerMemoryBudget.MIB;
    final var log = directory.resolve("memory.log");
    final var progress = new AtomicReference<WorkerProcess.Progress>();
    final var failure = assertTimeoutPreemptively(Duration.ofSeconds(8), () -> assertThrows(IOException.class,
      () -> WorkerProcess.run(new ProcessBuilder(fixtureCommand(heap, "allocate")), heap, log, true,
        ignored -> { }, progress::set, ignored -> { }, () -> false)));
    assertTrue(failure.getMessage().startsWith("This track needed more memory than HiCT allows for one job (48 MB)."), failure::getMessage);
    assertTrue(failure.getMessage().contains("Technical detail: exit code 70, peak memory"), failure::getMessage);
    assertTrue(Files.isRegularFile(log));
    assertEquals("Allocating test data", progress.get().step());
    assertTrue(progress.get().peakMemoryBytes() > 0);
  }

  @Test void cancellationStopsTheWorkerAndItsDescendant() throws Exception {
    SwingUtilities.invokeAndWait(() -> { });
    final long heap = 64 * WorkerMemoryBudget.MIB;
    final var cancelled = new AtomicBoolean();
    final var process = new AtomicReference<Process>();
    final var descendant = new AtomicLong();
    final var started = new java.util.concurrent.CountDownLatch(1);
    try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
      final var task = executor.submit(() -> {
        WorkerProcess.run(new ProcessBuilder(fixtureCommand(heap, "tree")), heap, directory.resolve("tree.log"), false,
          line -> {
            if (!line.startsWith("Test descendant ")) return;
            descendant.set(Long.parseLong(line.substring("Test descendant ".length())));
            started.countDown();
          }, ignored -> { }, next -> { if (next != null) process.set(next); }, cancelled::get);
        return null;
      });
      try {
        assertTrue(started.await(8, TimeUnit.SECONDS));
        final var child = ProcessHandle.of(descendant.get()).orElseThrow();
        assertTrue(child.isAlive());
        final var launcherEvent = new java.util.concurrent.CompletableFuture<Void>();
        SwingUtilities.invokeLater(() -> launcherEvent.complete(null));
        launcherEvent.get(200, TimeUnit.MILLISECONDS);
        cancelled.set(true);
        final var failure = assertThrows(ExecutionException.class, () -> task.get(2, TimeUnit.SECONDS));
        assertInstanceOf(CancellationException.class, failure.getCause());
        assertFalse(process.get().isAlive());
        child.onExit().get(2, TimeUnit.SECONDS);
      } finally {
        cancelled.set(true);
      }
    }
  }

  private static List<String> fixtureCommand(long heap, String mode) throws IOException {
    return List.of(WorkerProcess.javaExecutable().toString(), "-Xmx" + heap,
      "-cp", System.getProperty("hict.test.workerClasspath"), Fixture.class.getName(), mode);
  }

  public static final class Fixture {
    public static void main(String[] args) throws Exception {
      if (args[0].equals("hold")) {
        Thread.sleep(60_000);
        return;
      }
      final int exit = WorkerCommand.execute(args[0].equals("tree") ? "Preparing test process" : "Allocating test data", () -> {
        if (args[0].equals("tree")) {
          final var child = new ProcessBuilder(WorkerProcess.javaExecutable().toString(), "-Xmx32m",
            "-cp", System.getProperty("java.class.path"), Fixture.class.getName(), "hold").start();
          System.out.println("Test descendant " + child.pid());
          Thread.sleep(60_000);
        } else {
          final var retained = new ArrayList<byte[]>();
          while (true) retained.add(new byte[1 << 20]);
        }
        return 0;
      });
      System.exit(exit);
    }
  }
}
