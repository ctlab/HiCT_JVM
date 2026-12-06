package ru.itmo.ctlab.hict.hict_server.workers;

import ru.itmo.ctlab.hict.hict_server.launcher.settings.PerformancePresets;

import java.io.IOException;
import java.util.concurrent.CancellationException;
import java.util.function.BooleanSupplier;

/** Admits child JVMs against a single memory allowance shared by the server's job queues. */
public final class WorkerMemoryBudget {
  public static final String SETTING = "HICT_WORKER_MEMORY_LIMIT";
  public static final long MIB = 1L << 20;
  private static final long GIB = 1L << 30;
  private static final long MINIMUM_WORKER_HEAP = 64 * MIB;

  private final long availableBytes;
  private final long workerLimitBytes;
  private long reservedBytes;

  private static final class SystemBudget {
    private static final WorkerMemoryBudget INSTANCE = configuredBudget();
  }

  public static WorkerMemoryBudget system() {
    return SystemBudget.INSTANCE;
  }

  private static WorkerMemoryBudget configuredBudget() {
    final long physical = PerformancePresets.system().physicalBytes();
    final String setting = System.getProperty(SETTING, System.getenv(SETTING));
    final long workerLimit = setting == null || setting.isBlank()
      ? Math.min(physical / 4, 4 * GIB) : PerformancePresets.memoryBytes(setting);
    return new WorkerMemoryBudget(physical, Runtime.getRuntime().maxMemory(), workerLimit);
  }

  public static long serverHeapBytes(long physicalBytes) {
    return Math.max(physicalBytes / 4, Math.min(GIB, physicalBytes / 3));
  }

  WorkerMemoryBudget(long physicalBytes, long serverHeapBytes, long workerLimitBytes) {
    final long serverNativeAllowance = Math.min(256 * MIB, physicalBytes / 16);
    final long combined = physicalBytes / 10 * 7;
    this.availableBytes = Math.max(0, combined - serverHeapBytes - serverNativeAllowance);
    this.workerLimitBytes = workerLimitBytes;
  }

  public synchronized Reservation acquire(long requestedHeapBytes, BooleanSupplier cancelled,
                                            Runnable waiting) throws InterruptedException, IOException {
    // Keep room for the JVM, native libraries and the child's working buffers.
    final long heap = Math.min(Math.min(requestedHeapBytes, workerLimitBytes), availableBytes / 5 * 4);
    if (heap < MINIMUM_WORKER_HEAP) {
      throw new IOException("There is too little memory available for a HiCT worker. Close other maps or lower the server heap limit.");
    }
    final long reserved = heap + heap / 4;
    boolean reported = false;
    while (true) {
      if (cancelled.getAsBoolean()) throw new CancellationException();
      if (Thread.currentThread().isInterrupted()) throw new InterruptedException("Worker cancelled");
      if (reserved <= availableBytes - reservedBytes) {
        reservedBytes += reserved;
        return new Reservation(heap, reserved);
      }
      if (!reported) {
        waiting.run();
        reported = true;
      }
      wait(100);
    }
  }

  public final class Reservation implements AutoCloseable {
    private final long heapBytes;
    private long charge;

    private Reservation(long heapBytes, long charge) {
      this.heapBytes = heapBytes;
      this.charge = charge;
    }

    public long heapBytes() { return heapBytes; }

    @Override public void close() {
      synchronized (WorkerMemoryBudget.this) {
        reservedBytes -= charge;
        charge = 0;
        WorkerMemoryBudget.this.notifyAll();
      }
    }
  }
}
