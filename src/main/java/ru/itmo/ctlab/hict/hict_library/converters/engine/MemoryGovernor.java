package ru.itmo.ctlab.hict.hict_library.converters.engine;

import com.sun.management.GarbageCollectionNotificationInfo;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryPoolMXBean;
import java.lang.management.MemoryType;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.concurrent.CancellationException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import javax.management.ListenerNotFoundException;
import javax.management.NotificationEmitter;
import javax.management.NotificationListener;
import javax.management.openmbean.CompositeData;

/** Fair byte permits with a hard budget and a GC-driven in-flight limit. */
public final class MemoryGovernor implements AutoCloseable {
  private static final long REPORT_INTERVAL = TimeUnit.SECONDS.toNanos(10);
  private final ReentrantLock lock = new ReentrantLock(true);
  private final Condition changed = lock.newCondition();
  private final ArrayDeque<Object> waiting = new ArrayDeque<>();
  private final ArrayList<NotificationEmitter> emitters = new ArrayList<>();
  private final ConversionResources resources;
  private final Consumer<String> log;
  private final NotificationListener gcListener;

  private long limit;
  private long inflight;
  private long peakReserved;
  private long lastReport;
  private boolean reported;
  private boolean closed;
  private boolean pipelineWaiting;

  public MemoryGovernor(ConversionResources resources, Consumer<String> log) {
    this(resources, log, true);
  }

  MemoryGovernor(ConversionResources resources, Consumer<String> log, boolean observeGc) {
    this.resources = resources;
    this.log = log;
    this.limit = resources.budgetBytes();
    final var heapPools = ManagementFactory.getMemoryPoolMXBeans().stream()
      .filter(pool -> pool.getType() == MemoryType.HEAP)
      .map(MemoryPoolMXBean::getName)
      .collect(Collectors.toUnmodifiableSet());
    gcListener = (notification, handback) -> {
      if (notification.getType().equals(GarbageCollectionNotificationInfo.GARBAGE_COLLECTION_NOTIFICATION)) {
        final var gc = GarbageCollectionNotificationInfo.from((CompositeData) notification.getUserData());
        final long used = gc.getGcInfo().getMemoryUsageAfterGc().entrySet().stream()
          .filter(entry -> heapPools.contains(entry.getKey()))
          .mapToLong(entry -> entry.getValue().getUsed())
          .sum();
        afterGc(used);
      }
    };
    if (observeGc) {
      try {
        for (final var bean : ManagementFactory.getGarbageCollectorMXBeans()) {
          if (bean instanceof NotificationEmitter emitter) {
            emitter.addNotificationListener(gcListener, null, null);
            emitters.add(emitter);
          }
        }
      } catch (RuntimeException error) {
        close();
        throw error;
      }
    }
  }

  public Lease acquire(long bytes, BooleanSupplier cancelled) throws InterruptedException {
    validateRequest(bytes);
    final var turn = new Object();
    final Lease lease;
    final String report;
    lock.lockInterruptibly();
    try {
      waiting.addLast(turn);
      while (true) {
        if (closed || cancelled.getAsBoolean()) {
          throw new CancellationException("Conversion cancelled while waiting for memory");
        }
        // After an AIMD reduction, an oversized task can run alone within the hard budget.
        if (waiting.peekFirst() == turn && fits(bytes)) {
          inflight += bytes;
          peakReserved = Math.max(peakReserved, inflight);
          lease = new Lease(bytes);
          report = reportIfDue();
          break;
        }
        changed.await(100, TimeUnit.MILLISECONDS);
      }
    } finally {
      waiting.remove(turn);
      changed.signalAll();
      lock.unlock();
    }
    return reportLease(lease, report);
  }

  /** The I/O thread must stay free to commit results and release their permits. */
  Lease tryAcquireForPipeline(long bytes) {
    validateRequest(bytes);
    final Lease lease;
    final String report;
    lock.lock();
    try {
      if (closed) {
        throw new CancellationException("Conversion memory governor is closed");
      }
      pipelineWaiting = !waiting.isEmpty() || !fits(bytes);
      if (pipelineWaiting) {
        return null;
      }
      inflight += bytes;
      peakReserved = Math.max(peakReserved, inflight);
      lease = new Lease(bytes);
      report = reportIfDue();
    } finally {
      lock.unlock();
    }
    return reportLease(lease, report);
  }

  private void validateRequest(long bytes) {
    if (bytes < 1 || bytes > resources.budgetBytes()) {
      throw new IllegalArgumentException("Task memory must be positive and within the conversion budget");
    }
  }

  private boolean fits(long bytes) {
    return inflight == 0 || bytes <= limit - inflight;
  }

  private Lease reportLease(Lease lease, String report) {
    try {
      emit(report);
      return lease;
    } catch (RuntimeException failure) {
      lease.close();
      throw failure;
    }
  }

  void afterGc(long used) {
    final String report;
    lock.lock();
    try {
      if (closed) {
        return;
      }
      final long budget = resources.budgetBytes();
      final long heapBudget = resources.heapBudgetBytes();
      if (used > percent(heapBudget, 85)) {
        limit = Math.max(1, limit / 2);
      } else if (used < percent(heapBudget, 60) && (pipelineWaiting || !waiting.isEmpty())) {
        limit += Math.min(resources.preferredTaskBytes(), budget - limit);
      }
      changed.signalAll();
      report = reportIfDue();
    } finally {
      lock.unlock();
    }
    emit(report);
  }

  private static long percent(long value, int percent) {
    return (value / 100) * percent + (value % 100) * percent / 100;
  }

  public Snapshot snapshot() {
    lock.lock();
    try {
      return new Snapshot(inflight, limit, resources.budgetBytes(), waiting.size());
    } finally {
      lock.unlock();
    }
  }

  private String reportIfDue() {
    final long now = System.nanoTime();
    if (reported && now - lastReport < REPORT_INTERVAL) {
      return null;
    }
    reported = true;
    lastReport = now;
    return resourceReport();
  }

  private String resourceReport() {
    return "HICT_ENGINE inflight=" + inflight + " limit=" + limit
      + " budget=" + resources.heapBudgetBytes() + " threads=" + resources.threads()
      + " taskBudget=" + resources.budgetBytes() + " peakReserved=" + peakReserved;
  }

  private void emit(String report) {
    if (report != null) {
      log.accept(report);
    }
  }

  @Override
  public void close() {
    final String report;
    lock.lock();
    try {
      if (closed) {
        return;
      }
      closed = true;
      changed.signalAll();
      report = peakReserved > 0 ? resourceReport() : null;
    } finally {
      lock.unlock();
    }
    for (final var emitter : emitters) {
      try {
        emitter.removeNotificationListener(gcListener);
      } catch (ListenerNotFoundException ignored) {
        // The listener is already detached.
      }
    }
    emit(report);
  }

  public record Snapshot(long inflightBytes, long limitBytes, long budgetBytes, int waitingTasks) {
  }

  public final class Lease implements AutoCloseable {
    private final long bytes;
    private boolean returned;

    private Lease(long bytes) {
      this.bytes = bytes;
    }

    @Override
    public void close() {
      final String report;
      lock.lock();
      try {
        if (returned) {
          return;
        }
        returned = true;
        inflight -= bytes;
        changed.signalAll();
        report = reportIfDue();
      } finally {
        lock.unlock();
      }
      emit(report);
    }
  }
}
