package ru.itmo.ctlab.hict.hict_server.handlers.conversion;

import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.time.Clock;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ConversionHandlersHolderTest {

  @Test
  void showsRequestedThreadsAndPeakMemoryInFinishedStatusAndLog() {
    final var job = new ConversionHandlersHolder.ConversionJob(Clock.systemUTC(), "test", Path.of("source.mcool"),
      Path.of("result.hict.hdf5"), null, ConversionDirection.MCOOL_TO_HICT, 12, false, false, HictkLoadOptions.EMPTY);
    assertTrue(job.start());
    job.beginResources(4);
    assertEquals("limited by available CPUs", job.toDto().resources().threadLimitReason());
    ConversionHandlersHolder.parseProgress(job, "HICT_ENGINE inflight=1200 limit=3200 budget=4000 threads=3 taskBudget=3200 peakReserved=1200");
    assertEquals("limited by this conversion stage", job.toDto().resources().threadLimitReason());
    ConversionHandlersHolder.parseProgress(job, "HICT_ENGINE inflight=0 limit=3200 budget=4000 threads=4 taskBudget=3200 peakReserved=2600");
    ConversionHandlersHolder.parseProgress(job, "HICT_ENGINE inflight=100 limit=1000 budget=4000 threads=4");
    job.logFinalResources();
    job.finish("finished");
    final var result = job.toDto();
    assertEquals(12, result.resources().requestedThreads());
    assertEquals(4, result.resources().threads());
    assertEquals(2600L, result.resources().peakReservedMemoryBytes());
    assertTrue(result.logs().stream().anyMatch(line -> line.contains("Threads: requested 12 · used 4 (limited by available CPUs)")));
    assertTrue(result.logs().stream().anyMatch(line -> line.contains("Peak reserved memory: 2,600 bytes")));
  }

  @Test
  void cleanupExpiresOnlyJobsThatFinishedMoreThanAnHourAgo() {
    long now = 10_000_000L;
    assertFalse(ConversionHandlersHolder.isExpired(0, now));
    assertFalse(ConversionHandlersHolder.isExpired(now - 3_600_000, now));
    assertTrue(ConversionHandlersHolder.isExpired(now - 3_600_001, now));
  }

  @Test
  void clientFilenamePreservesDataDirectoryRelativeParent() {
    final var dataDirectory = Path.of("/work/HiCT");
    final var convertedPath = dataDirectory.resolve("data/arabiensis.0.hict.hdf5");

    assertEquals(
      Path.of("data", "arabiensis.0.hict.hdf5").toString(),
      ConversionHandlersHolder.toClientFilename(convertedPath, dataDirectory)
    );
  }

  @Test
  void clientFilenameFallsBackToBasenameOutsideDataDirectory() {
    assertEquals(
      "hict-converter-out-1.hict.hdf5",
      ConversionHandlersHolder.toClientFilename(
        Path.of("/tmp/hict-converter-out-1.hict.hdf5"),
        Path.of("/work/HiCT")
      )
    );
  }
}
