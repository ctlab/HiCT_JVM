package ru.itmo.ctlab.hict.hict_library.converters;

import io.vertx.core.json.JsonObject;
import ru.itmo.ctlab.hict.fixtures.ChildProcessFixture;

import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.util.function.Consumer;

/** Compiled only onto the fault-injection worker's classpath. The CLI and server are real. */
public class McoolToHictConverter {
  public void convert(ConversionOptions options, Consumer<String> log) throws Exception {
    Files.writeString(options.outputPath(), "incomplete");
    var process = ProcessHandle.current();
    var probe = new JsonObject().put("worker", process.pid())
      .put("java", process.info().command().orElseThrow())
      .put("child", System.getenv("HICT_CONVERSION_CHILD"))
      .put("vmArgs", ManagementFactory.getRuntimeMXBean().getInputArguments())
      .put("scratch", System.getProperty("java.io.tmpdir"))
      .put("staged", options.outputPath().toString());
    Process tool = null;
    try {
      if (options.inputPath().getFileName().toString().equals("cancel.mcool")) {
        tool = new ProcessBuilder(ChildProcessFixture.command("wait")).start();
        probe.put("tool", tool.pid());
      }
      log.accept("HICT_STAGE stage=read progress=0.5 overall=0.25 detail=Reading test input");
      log.accept("CV1_WORKER " + probe.encode());
      Thread.sleep(60_000);
      throw new IllegalStateException("The test did not stop the worker");
    } finally {
      if (tool != null) tool.destroyForcibly();
    }
  }
}
