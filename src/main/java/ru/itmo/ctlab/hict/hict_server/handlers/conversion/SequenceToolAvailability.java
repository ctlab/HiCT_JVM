package ru.itmo.ctlab.hict.hict_server.handlers.conversion;

import io.vertx.core.json.JsonObject;
import io.vertx.ext.web.handler.HttpException;
import java.nio.file.Path;

/** Readiness and submission use the same resolver; missing optional tools are expected errors. */
public final class SequenceToolAvailability {
  private SequenceToolAvailability() { }
  public static Path require(String command) {
    try { return new ExternalToolchainManager().requireSequenceCommand(command); }
    catch (java.io.IOException | IllegalStateException e) { throw missingTool(command, e); }
  }
  public static Path requireOverlay(boolean alignment) {
    if (alignment) return require("hict-moddotplot");
    try { return new ExternalToolchainManager().requireModDotPlotAdapter(); }
    catch (java.io.IOException | IllegalStateException e) { throw missingTool("hict-moddotplot", e); }
  }
  private static HttpException missingTool(String command, Exception cause) {
    var message = cause instanceof ExternalToolchainManager.ModDotPlotMacOSVersionException
      ? cause.getMessage() : explanation(command);
    return new HttpException(409, message, cause);
  }
  public static Path requireAligner() {
    try { return new ExternalToolchainManager().requireSequenceAligner(); }
    catch (IllegalStateException e) { throw new HttpException(409,
      "Alignment dotplots need minimap2 or mm2-plus. Install the complete HiCT portable package, or rebuild with ./gradlew natives shadowJar.", e); }
  }
  public static JsonObject inspect() {
    var tools = new JsonObject();
    for (String command : new String[]{"seqkit", "moddotplot", "blastn"}) {
      try { require(command); tools.put(command, new JsonObject().put("available", true)); }
      catch (HttpException e) { tools.put(command, new JsonObject().put("available", false).put("reason", e.getPayload())); }
    }
    for (boolean alignment : new boolean[]{false, true}) {
      var status = new JsonObject();
      try {
        requireOverlay(alignment);
        if (alignment) requireAligner();
        status.put("available", true);
      } catch (HttpException e) {
        status.put("available", false).put("reason", e.getPayload());
      }
      tools.put(alignment ? "dotplot" : "hict-moddotplot", status);
    }
    return tools;
  }
  private static String explanation(String command) {
    String feature = switch (command) {
      case "seqkit" -> "Exact and substitution search need SeqKit";
      case "blastn" -> "Gapped alignment search needs BLAST+";
      case "moddotplot" -> "The upstream ModDotPlot plotting command is unavailable";
      default -> "Dotplot generation needs HiCT's sequence-analysis helper";
    };
    return feature + ", which is unavailable in this installation. Install the complete current portable package or rebuild with ./gradlew natives shadowJar."
      + (command.equals("blastn") ? " Bundled BLAST is supported on Linux x86_64; other platforms can configure HICT_BLASTN_BIN." : "");
  }
}
