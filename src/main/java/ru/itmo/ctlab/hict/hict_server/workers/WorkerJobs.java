package ru.itmo.ctlab.hict.hict_server.workers;

import ru.itmo.ctlab.hict.hict_server.handlers.conversion.ConversionScratch;
import ru.itmo.ctlab.hict.hict_server.jobs.BackgroundJob;

import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/** Jobs started by file requests that have no task service of their own. */
public final class WorkerJobs {
  private static final ConcurrentHashMap<String, Job> jobs = new ConcurrentHashMap<>();
  private static final int RETAINED_FINISHED_JOBS = 64;

  private WorkerJobs() { }

  public static void index(String kind, String operation, Path source, List<String> parameters,
                           boolean track, Consumer<String> logger) throws Exception {
    final var job = new Job(kind, source.getFileName().toString());
    jobs.put(job.id, job);
    try {
      WorkerProcess.runTask(operation, parameters, Long.MAX_VALUE, track, logger,
        progress -> job.progress = progress, job.cancelled::get);
      job.state = "finished";
    } catch (InterruptedException | CancellationException cancelled) {
      job.state = "cancelled";
      throw cancelled;
    } catch (Exception failure) {
      job.error = ConversionScratch.describe(failure);
      job.state = "failed";
      throw failure;
    } finally {
      job.finished = System.currentTimeMillis();
      jobs.values().stream().filter(entry -> entry.finished > 0).sorted(Comparator.comparingLong((Job entry) -> entry.finished).reversed())
        .skip(RETAINED_FINISHED_JOBS).forEach(entry -> jobs.remove(entry.id, entry));
    }
  }

  public static List<BackgroundJob> snapshot() {
    return jobs.values().stream().map(job -> {
      final var progress = job.progress;
      final String message = !job.state.equals("running") ? null : progress == null ? "Starting worker"
        : progress.stalled() ? "Not responding" : progress.step();
      return new BackgroundJob(job.id, job.kind, job.state, null, job.created, job.created, job.finished,
        message, job.error, List.of(), new BackgroundJob.Details(job.title, progress == null ? null : progress.completedBytes(), null, null));
    }).toList();
  }

  public static boolean cancel(String id) {
    final var job = jobs.get(id);
    if (job == null || job.finished > 0) return false;
    job.cancelled.set(true);
    return true;
  }

  public static void clear() {
    jobs.values().forEach(job -> job.cancelled.set(true));
    jobs.clear();
  }

  private static final class Job {
    private final String id = UUID.randomUUID().toString();
    private final long created = System.currentTimeMillis();
    private final String kind;
    private final String title;
    private final AtomicBoolean cancelled = new AtomicBoolean();
    private volatile long finished;
    private volatile String state = "running";
    private volatile String error;
    private volatile WorkerProcess.Progress progress;

    Job(String kind, String title) {
      this.kind = kind;
      this.title = title;
    }
  }
}
